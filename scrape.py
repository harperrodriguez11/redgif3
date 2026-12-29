#!/usr/bin/env python3
"""
Checkpointed RedGifs scraper/downloader/uploader.

Safety design:
* one serialized GitHub Actions run owns the XLSX + SQLite checkpoint;
* up to 20 local download workers, but one shared API rate limiter;
* unique video IDs and file names prevent duplicate rows/download scheduling;
* downloads use .part files and atomic rename;
* Mega uploads use copyto + remote size verification before checkpointing;
* no destructive Mega cleanup unless CLEAN_FOLDERS is explicitly supplied;
* every creator/video/file state is persisted so timeout runs resume safely.
"""
import json, os, re, sys, time, sqlite3, shutil, subprocess, threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import requests
from openpyxl import Workbook, load_workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

MODE=os.getenv("MODE","add").lower()
SEED=list(dict.fromkeys(x.strip().strip("/").rsplit("/",1)[-1].lstrip("@")
    for x in os.getenv("SEED","").split(",") if x.strip()))
SEED=[x for x in SEED if x]
RESET_HISTORY=os.getenv("RESET_HISTORY","0")=="1"
CHAIN=int((os.getenv("CHAIN","0.0").split(".")[0]) or 0)
TARGET_CREATORS=max(1,int(os.getenv("TARGET_CREATORS","5")))
MAX_VIDEOS=max(0,int(os.getenv("MAX_VIDEOS","0")))
DOWNLOAD_VIDEOS=os.getenv("DOWNLOAD_VIDEOS","1")=="1"
DOWNLOAD_THUMBS=os.getenv("DOWNLOAD_THUMBS","1")=="1"
DOWNLOAD_DIR=Path(os.getenv("DOWNLOAD_DIR","downloads"))
DATA_FILE=os.getenv("DATA_FILE","redgif_data.xlsx")
DB_FILE=os.getenv("STATE_FILE","redgif_state.sqlite")
MEGA_REMOTES=[x.strip().rstrip(":") for x in os.getenv("MEGA_REMOTES","").split(",") if x.strip()]
MEGA_FOLDER=os.getenv("MEGA_FOLDER","redgif").strip("/")
MEGA_LIMIT=int(float(os.getenv("MEGA_LIMIT_GB","19.5"))*1024**3)
MEGA_MIN_FREE=int(float(os.getenv("MEGA_MIN_FREE_GB","0.35"))*1024**3)
CLEAN_FOLDERS=[x.strip().strip("/") for x in os.getenv("CLEAN_FOLDERS","").split(",") if x.strip()]
WORKERS=min(20,max(1,int(os.getenv("DOWNLOAD_WORKERS","20"))))
BATCH=max(1,int(os.getenv("BATCH","20")))
RUN_MINUTES=float(os.getenv("RUN_MINUTES","320"))
START=time.monotonic()
STOP=False
RETRY_LATER=False
PROGRESS=0
API="https://api.redgifs.com/v2"
UA=("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
COLS=["File Name","Caption","Hashtags","creator_path","video_id","mega_account","Status"]
CREATOR_COLS=["username","status","videos","files_on_mega","first_added"]
SHEET="Videos"; CREATOR_SHEET="Creators"
rows=[]; creators={}; url_cache={}
state_lock=threading.RLock()

def time_up():
    global STOP
    if time.monotonic()-START >= RUN_MINUTES*60: STOP=True
    return STOP

def output(k,v):
    p=os.getenv("GITHUB_OUTPUT")
    if p:
        with open(p,"a",encoding="utf-8") as f:f.write(f"{k}={v}\n")

def log(*a): print(*a,flush=True)

def db_init():
    with sqlite3.connect(DB_FILE) as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("""CREATE TABLE IF NOT EXISTS creators(
          username TEXT PRIMARY KEY,status TEXT NOT NULL,updated REAL NOT NULL)""")
        c.execute("""CREATE TABLE IF NOT EXISTS files(
          filename TEXT PRIMARY KEY,video_id TEXT NOT NULL,creator TEXT NOT NULL,
          state TEXT NOT NULL DEFAULT 'queued',remote TEXT,expected_size INTEGER,
          updated REAL NOT NULL)""")
        c.execute("""CREATE TABLE IF NOT EXISTS videos(
          video_id TEXT PRIMARY KEY,creator TEXT NOT NULL,caption TEXT,hashtags TEXT,
          created REAL NOT NULL)""")
        c.execute("""CREATE TABLE IF NOT EXISTS leases(
          key TEXT PRIMARY KEY,owner TEXT,expires REAL)""")

def db_creator(u,status):
    with sqlite3.connect(DB_FILE) as c:
        c.execute("INSERT INTO creators VALUES(?,?,?) ON CONFLICT(username) DO UPDATE SET status=excluded.status,updated=excluded.updated",(u.lower(),status,time.time()))

def db_video(gid,u,caption,tags):
    with sqlite3.connect(DB_FILE) as c:
        c.execute("INSERT OR IGNORE INTO videos VALUES(?,?,?,?,?)",(gid.lower(),u.lower(),caption,tags,time.time()))
        c.execute("INSERT OR IGNORE INTO files(filename,video_id,creator,state,updated) VALUES(?,?,?,'queued',?)",(gid+".mp4",gid.lower(),u.lower(),time.time()))
        c.execute("INSERT OR IGNORE INTO files(filename,video_id,creator,state,updated) VALUES(?,?,?,'queued',?)",(gid+"-poster.jpg",gid.lower(),u.lower(),time.time()))

def db_file(name,state,remote=None,size=None):
    with sqlite3.connect(DB_FILE) as c:
        c.execute("INSERT INTO files(filename,video_id,creator,state,remote,expected_size,updated) VALUES(?,?,?,?,?,?,?) ON CONFLICT(filename) DO UPDATE SET state=excluded.state,remote=COALESCE(excluded.remote,files.remote),expected_size=COALESCE(excluded.expected_size,files.expected_size),updated=excluded.updated",
          (name,Path(name).stem.replace("-poster",""),"",state,remote,size,time.time()))

def tags_from(t): return " ".join(sorted(set(x.lower() for x in re.findall(r"#\\w+",t or ""))))
def file_names(vid):return vid+".mp4",vid+"-poster.jpg"
def is_video(r):return r["File Name"].lower().endswith(".mp4")

def load_xlsx():
    if not Path(DATA_FILE).exists():return
    b=load_workbook(DATA_FILE,read_only=True,data_only=True)
    if SHEET in b.sheetnames:
        tab=list(b[SHEET].iter_rows(values_only=True))
        if tab:
            head=[str(x or "") for x in tab[0]]
            for vals in tab[1:]:
                d=dict(zip(head,[str(x or "") for x in vals]))
                if d.get("File Name"):
                    rows.append({k:d.get(k,"") for k in COLS})
    if CREATOR_SHEET in b.sheetnames:
        tab=list(b[CREATOR_SHEET].iter_rows(values_only=True))
        if tab:
            h=[str(x or "") for x in tab[0]]
            for vals in tab[1:]:
                d=dict(zip(h,[str(x or "") for x in vals]))
                if d.get("username"):creators[d["username"].lower()]=d
    b.close()

def save_xlsx():
    # Deduplicate defensively before writing: last verified record wins.
    unique={}
    for r in rows:unique[r["File Name"]]=r
    rows[:]=list(unique.values())
    b=Workbook();w=b.active;w.title=SHEET;w.append(COLS)
    for r in rows:
        w.append([ILLEGAL_CHARACTERS_RE.sub("",str(r.get(k,"")))[:32767] for k in COLS])
        for cell in w[w.max_row]:
            if cell.data_type=="f":cell.data_type="s"
    for col,width in zip("ABCDEFG",(48,45,60,24,36,16,14)):w.column_dimensions[col].width=width
    w.freeze_panes="A2"
    h=b.create_sheet(CREATOR_SHEET);h.append(CREATOR_COLS)
    for c in creators.values():h.append([c.get(k,"") for k in CREATOR_COLS])
    h.freeze_panes="A2"
    tmp=DATA_FILE+".tmp";b.save(tmp);os.replace(tmp,DATA_FILE)

def remember(u,status="queued"):
    k=u.lower()
    if k in creators:return False
    creators[k]=dict(zip(CREATOR_COLS,[u,status,"0","0",time.strftime("%Y-%m-%d")]))
    db_creator(u,status);return True

def import_db():
    with sqlite3.connect(DB_FILE) as c:
        for u,s,_ in c.execute("SELECT username,status,updated FROM creators"):
            if u not in creators:creators[u]=dict(zip(CREATOR_COLS,[u,s,"0","0",""]))
        existing={r["File Name"]:r for r in rows}
        for name,vid,creator,state,remote,size,_ in c.execute("SELECT filename,video_id,creator,state,remote,expected_size,updated FROM files"):
            if name not in existing:
                v=c.execute("SELECT caption,hashtags FROM videos WHERE video_id=?",(vid,)).fetchone()
                cap,tags=v if v else ("","")
                rows.append(dict(zip(COLS,[name,cap,tags,"/users/"+creator,vid,remote or "",state if state in ("gone","not found") else ""])))
            elif remote and not existing[name]["mega_account"]:existing[name]["mega_account"]=remote

class Pace:
    def __init__(self,gap):
        self.gap=max(.5,gap);self.next=0;self.lock=threading.Lock()
    def wait(self):
        with self.lock:
            now=time.monotonic();t=max(now,self.next);self.next=t+self.gap
        time.sleep(max(0,t-now))
    def limited(self,secs):
        with self.lock:self.gap=min(12,self.gap*1.6);self.next=max(self.next,time.monotonic()+secs)
    def calm(self):
        with self.lock:self.gap=max(float(os.getenv("API_GAP","2.5")),self.gap*.99)
PACE=Pace(float(os.getenv("API_GAP","2.5")))

def session():
    s=requests.Session();s.headers.update({"User-Agent":UA,"Referer":"https://www.redgifs.com/","Origin":"https://www.redgifs.com"});return s

def token(s):
    for n in range(5):
        try:
            r=s.get(API+"/auth/temporary",timeout=30)
            if r.status_code==429:PACE.limited(int(r.headers.get("Retry-After","30")));continue
            r.raise_for_status();return r.json()["token"]
        except Exception:
            if n==4:raise
            time.sleep(2**n)
    raise RuntimeError("token acquisition failed")

class RG:
    def __init__(self):self.s=session();self.t=None
    def get(self,path,**params):
        for n in range(8):
            if not self.t:self.t=token(self.s)
            PACE.wait()
            r=self.s.get(API+path,params=params,timeout=40,headers={"Authorization":"Bearer "+self.t})
            if r.status_code==401:self.t=None;continue
            if r.status_code==429:
                wait=min(240,max(int(r.headers.get("Retry-After","0") or 0),15*(n+1)))
                log("API 429: shared pause",wait,"seconds");PACE.limited(wait);continue
            if r.status_code>=500:time.sleep(min(60,3*(n+1)));continue
            r.raise_for_status();PACE.calm();return r.json()
        raise RuntimeError("API retries exhausted")

def api_user_gifs(rg,u,limit):
    out=[];seen=set();total=None
    for order in ["recent","oldest","top","trending","best","latest"]:
        page=1;got=0
        while not time_up():
            try:d=rg.get(f"/users/{u}/search",page=page,count=80,order=order,type="g")
            except Exception as e:
                if "400" in str(e) or "BadPageNumber" in str(e):break
                log(u,"partial API response; will resume next run:",str(e)[:100]);return out,False
            gifs=d.get("gifs") or [];total=total or d.get("total")
            for g in gifs:
                gid=g.get("id")
                if gid and gid.lower() not in seen:
                    seen.add(gid.lower());out.append(g)
                    if g.get("urls"):url_cache[gid.lower()]=g["urls"]
            log(u,order,"page",page,"unique",len(out))
            pages=d.get("pages") or 1
            if not gifs or page>=pages or page>=100 or (limit and len(out)>=limit) or (total and len(out)>=int(total)):break
            page+=1
        if limit and len(out)>=limit:break
        if total and len(out)>=int(total):break
        if order=="recent" and (not total or int(total)<=8000):break
        if got==0 and order!="recent":continue
    return (out[:limit] if limit else out),True

def discover(rg,need):
    result=[]
    for page in range(1,31):
        if len(result)>=need or time_up():break
        try:d=rg.get("/creators/search",page=page,order=os.getenv("CREATOR_ORDER","best"))
        except Exception as e:log("discover error",str(e)[:100]);break
        for x in d.get("items") or d.get("creators") or []:
            u=x.get("username")
            if u and remember(u) and len(result)<need:result.append(u)
    return result

def list_videos():
    global RETRY_LATER,PROGRESS
    rg=RG()
    if MODE=="discover" and CHAIN==0:
        log("discovered",len(discover(rg,TARGET_CREATORS)),"creators");save_xlsx()
    queued=[c for c in creators.values() if c.get("status")=="queued"]
    if MODE=="seed":queued=[c for c in queued if c["username"].lower() in {x.lower() for x in SEED}]
    for c in queued:
        if time_up():break
        u=c["username"];known={r["video_id"].lower() for r in rows if r["video_id"]}
        have=sum(1 for r in rows if r["creator_path"].rstrip("/").split("/")[-1].lower()==u.lower() and is_video(r))
        if MAX_VIDEOS and have>=MAX_VIDEOS:c["status"]="listed";db_creator(u,"listed");continue
        try:found,complete=api_user_gifs(rg,u,(MAX_VIDEOS+have) if MAX_VIDEOS else None)
        except Exception as e:
            log(u,"list failed",str(e)[:120]);c["status"]="not found" if "404" in str(e) else "queued";db_creator(u,c["status"]);RETRY_LATER|=c["status"]=="queued";continue
        for g in found:
            gid=g.get("id")
            if not gid or gid.lower() in known:continue
            cap=(g.get("description") or g.get("title") or "").strip()
            ts={"#"+re.sub(r"\\W+","",t.lower()) for t in (g.get("tags") or []) if t}
            ts|=set(tags_from(cap).split());tags=" ".join(sorted(x for x in ts if len(x)>1))
            if DOWNLOAD_VIDEOS:rows.append(dict(zip(COLS,[gid+".mp4",cap,tags,"/users/"+u,gid,"",""])))
            if DOWNLOAD_THUMBS:rows.append(dict(zip(COLS,[gid+"-poster.jpg",cap,tags,"/users/"+u,gid,"",""])))
            db_video(gid,u,cap,tags);known.add(gid.lower());PROGRESS+=1
        c["status"]="listed" if complete else "queued";db_creator(u,c["status"]);RETRY_LATER|=not complete
        save_xlsx();log(u,"added",len(found),"API records")

def rclone(*args,timeout=300):
    try:return subprocess.run(["rclone",*args],capture_output=True,text=True,timeout=timeout)
    except subprocess.TimeoutExpired:return subprocess.CompletedProcess(args,124,"","rclone timeout")

def remote_size(remote,path):
    x=rclone("lsjson",f"{remote}:{path}")
    if x.returncode:return None
    try:
        data=json.loads(x.stdout)
        if isinstance(data,list) and data and not data[0].get("IsDir"):return int(data[0].get("Size",-1))
    except Exception:pass
    return None

def mega_scan():
    # Scan the destination only; never purge or delete user files.
    found={}
    for remote in MEGA_REMOTES:
        x=rclone("lsjson",f"{remote}:{MEGA_FOLDER}","-R",timeout=600)
        if x.returncode:
            log("Mega listing warning",remote,x.stderr[-120:]);continue
        try:
            for f in json.loads(x.stdout):
                if not f.get("IsDir"):found.setdefault(f["Name"],(remote,int(f.get("Size",-1))))
        except Exception as e:log("Mega JSON parse issue",remote,str(e)[:80])
    for row in rows:
        if row["File Name"] in found:
            remote,size=found[row["File Name"]];local=DOWNLOAD_DIR/row["File Name"]
            if not local.exists() or local.stat().st_size==size:
                row["mega_account"]=remote;row["Status"]="uploaded";db_file(row["File Name"],"uploaded",remote,size)

def choose_remote(size,usage):
    for remote in MEGA_REMOTES:
        if remote not in usage:
            x=rclone("about",remote+":","--json")
            try:usage[remote]=int(json.loads(x.stdout).get("used") or 0) if x.returncode==0 else None
            except Exception:usage[remote]=None
        used=usage[remote]
        if used is not None and used+size+MEGA_MIN_FREE<=MEGA_LIMIT:return remote
    return None

def upload_one(path,remote):
    name=path.name;dest=f"{remote}:{MEGA_FOLDER}/{name}";size=path.stat().st_size
    # Existing exact file with matching size is already done.
    old=remote_size(remote,f"{MEGA_FOLDER}/{name}")
    if old==size:return remote,size
    x=rclone("copyto",str(path),dest,"--retries","4","--low-level-retries","8",timeout=1200)
    if x.returncode:log("upload failed",name,x.stderr[-180:]);return None,None
    verify=remote_size(remote,f"{MEGA_FOLDER}/{name}")
    if verify!=size:log("upload verification failed",name,"local",size,"remote",verify);return None,None
    return remote,size

def pending():
    return [r for r in rows if not r.get("mega_account") and r.get("Status") not in ("gone","not found")
      and ((DOWNLOAD_VIDEOS and is_video(r)) or (DOWNLOAD_THUMBS and not is_video(r)))]

def download_file(row):
    name=row["File Name"];dest=DOWNLOAD_DIR/name
    if dest.exists() and dest.stat().st_size>0:return True
    tmp=Path(str(dest)+".part");tmp.unlink(missing_ok=True)
    sess=session();vid=row["video_id"];urls=url_cache.get(vid.lower())
    for attempt in range(4):
        try:
            if not urls:
                rg=RG();g=rg.get("/gifs/"+vid.lower()).get("gif",{});urls=g.get("urls") or {}
            url=(urls.get("hd") or urls.get("sd")) if is_video(row) else (urls.get("poster") or urls.get("thumbnail"))
            if not url:row["Status"]="missing_url";return False
            with sess.get(url,stream=True,timeout=(30,150)) as r:
                if r.status_code==429:time.sleep(min(180,20*(attempt+1)));continue
                r.raise_for_status()
                with open(tmp,"wb") as f:
                    for chunk in r.iter_content(1024*1024):
                        if chunk:f.write(chunk)
            if tmp.stat().st_size<=0:raise RuntimeError("empty download")
            os.replace(tmp,dest);row["Status"]="downloaded";db_file(name,"downloaded",size=dest.stat().st_size);return True
        except Exception as e:
            log(name,"download retry",attempt+1,str(e)[:90]);tmp.unlink(missing_ok=True);time.sleep(min(20,2**attempt));urls=None
    row["Status"]="download_failed";db_file(name,"queued");return False

def download_upload():
    global PROGRESS
    DOWNLOAD_DIR.mkdir(parents=True,exist_ok=True);usage={}
    todo=pending();log("pending files:",len(todo),"workers:",WORKERS)
    # Process in bounded batches, checkpoint each batch, then upload verified files.
    for start in range(0,len(todo),BATCH):
        if time_up():break
        batch=todo[start:start+BATCH]
        with ThreadPoolExecutor(max_workers=min(WORKERS,len(batch) or 1)) as pool:
            futures=[pool.submit(download_file,r) for r in batch]
            for f in as_completed(futures):
                try:PROGRESS+=int(f.result())
                except Exception as e:log("worker exception",str(e)[:100])
        save_xlsx()
        ready=[DOWNLOAD_DIR/r["File Name"] for r in batch if (DOWNLOAD_DIR/r["File Name"]).is_file() and not r.get("mega_account")]
        for path in ready:
            if time_up():break
            size=path.stat().st_size;remote=choose_remote(size,usage)
            if not remote:log("Mega capacity reached; file remains queued:",path.name);break
            result=upload_one(path,remote)
            if result[0]:
                rem,verified_size=result
                for row in rows:
                    if row["File Name"]==path.name:row["mega_account"]=rem;row["Status"]="uploaded"
                db_file(path.name,"uploaded",rem,verified_size);usage[rem]=usage.get(rem,0)+verified_size
            save_xlsx()
        log("batch",start//BATCH+1,"completed; checkpoint saved")
        if time_up():break

def cleanup_explicit():
    # Destructive cleanup is opt-in and never touches the configured upload folder.
    for remote in MEGA_REMOTES:
        for folder in CLEAN_FOLDERS:
            if folder.lower()==MEGA_FOLDER.lower():log("refusing to delete upload folder",folder);continue
            log("explicit cleanup requested:",remote,folder)
            x=rclone("purge",f"{remote}:{folder}","--mega-hard-delete",timeout=600)
            if x.returncode:log("cleanup failed",x.stderr[-120:])

def run():
    global RETRY_LATER
    db_init();load_xlsx();import_db()
    if RESET_HISTORY:
        with sqlite3.connect(DB_FILE) as c:c.execute("DELETE FROM creators")
        creators.clear()
    if os.getenv("DATA_MODE","append")=="fresh":
        # Fresh means rebuild the workbook rows, not erase the persistent duplicate ledger.
        rows.clear()
        log("fresh workbook mode; SQLite duplicate ledger is retained for safety")
    for u in SEED:
        if u.lower() not in creators:remember(u,"queued")
        elif MODE=="seed" and creators[u.lower()].get("status") in ("not found","empty"):creators[u.lower()]["status"]="queued";db_creator(u,"queued")
    if MODE=="add":
        # Existing known creators with queued status continue; listed creators are skipped.
        pass
    if CLEAN_FOLDERS:cleanup_explicit()
    save_xlsx();output("saved","true")
    try:
        mega_scan()
        if MODE=="discover" and CHAIN==0:
            list_videos()
        else:list_videos()
        download_upload()
        waiting=len(pending());queued=sum(c.get("status")=="queued" for c in creators.values())
        left=waiting>0 or queued>0 or RETRY_LATER
        # Continue if meaningful work remains, including timeout; stop when Mega is full or no retryable work.
        more=left and not time_up()
        if more:
            log("unfinished work remains:",waiting,"files,",queued,"creators; next run will resume")
            time.sleep(45)
        else:log("no immediate continuation needed; pending:",waiting,"queued creators:",queued)
        output("continue","true" if more else "false")
    finally:
        save_xlsx()

if __name__=="__main__":
    if "--push-only" in sys.argv:
        db_init();load_xlsx();import_db();mega_scan();download_upload();save_xlsx()
    else:run()
