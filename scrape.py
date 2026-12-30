#!/usr/bin/env python3
"""Resumable RedGifs scraper with parallel hash-sharded download/upload workers.

  (no flag)   scrape + download/upload (single process)
  --prepare   scrape/list only; write the shared workbook for matrix workers
  --worker    download/upload this worker's deterministic shard
  --merge     merge worker workbooks into the prepared one and reconcile Mega
"""
import os, re, json, time, hashlib, sqlite3, subprocess, threading, sys
from contextlib import contextmanager
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from openpyxl import Workbook, load_workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

API = "https://api.redgifs.com/v2"
DATA_FILE = os.getenv("DATA_FILE", "redgif_data.xlsx")
DB_FILE = os.getenv("STATE_FILE", "redgif_state.sqlite")
DOWNLOAD_DIR = Path(os.getenv("DOWNLOAD_DIR", "downloads"))
MEGA_REMOTES = [x.strip().rstrip(":") for x in os.getenv("MEGA_REMOTES", "").split(",") if x.strip()]
MEGA_FOLDER = os.getenv("MEGA_FOLDER", "redgif").strip("/")

def username(text):
    text = text.strip().split("?")[0].split("#")[0].strip("/")
    return text.rsplit("/", 1)[-1].lstrip("@")

SEED = list(dict.fromkeys(u for u in map(username, os.getenv("SEED", "").split(",")) if u))
MODE = os.getenv("MODE", "add").lower()                  # add | discover | seed | resume
DATA_MODE = os.getenv("DATA_MODE", "append").lower()     # append | fresh
RESET_HISTORY = os.getenv("RESET_HISTORY", "0") == "1"
TARGET_CREATORS = max(0, int(os.getenv("TARGET_CREATORS") or 5))
MAX_VIDEOS = max(0, int(os.getenv("MAX_VIDEOS") or 0))
DOWNLOAD_VIDEOS = os.getenv("DOWNLOAD_VIDEOS", "1") == "1"
DOWNLOAD_THUMBS = os.getenv("DOWNLOAD_THUMBS", "1") == "1"
WORKERS = min(20, max(1, int(os.getenv("DOWNLOAD_WORKERS", "8"))))
BATCH = max(1, int(os.getenv("BATCH", "20")))
RUN_MINUTES = float(os.getenv("RUN_MINUTES", "300"))
WORKER_INDEX = int(os.getenv("WORKER_INDEX", "0"))
WORKER_COUNT = max(1, int(os.getenv("WORKER_COUNT", "1")))
MAX_ATTEMPTS = max(1, int(os.getenv("MAX_ATTEMPTS", "3")))
START = time.monotonic()
CLEAN_FOLDERS = [x.strip().strip("/") for x in os.getenv("CLEAN_FOLDERS", "").split(",") if x.strip()]
CLEAN_THEN = os.getenv("CLEAN_THEN", "stop").lower()     # stop | continue

COLS = ["File Name", "Caption", "Hashtags", "creator_path", "video_id", "mega_account", "Status", "Attempts"]
CREATOR_COLS = ["username", "status", "videos", "files_on_mega", "first_added"]
SKIP = ("gone", "not found", "failed")
rows, creators, url_cache = [], {}, {}
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"

SCHEMA = {
    "creators": "username TEXT PRIMARY KEY,status TEXT,updated REAL",
    "files": "filename TEXT PRIMARY KEY,video_id TEXT,creator TEXT,state TEXT,remote TEXT,size INTEGER,updated REAL",
    "videos": "video_id TEXT PRIMARY KEY,creator TEXT,caption TEXT,hashtags TEXT",
}

def time_up():
    return time.monotonic() - START >= RUN_MINUTES * 60

def output(k, v):
    p = os.getenv("GITHUB_OUTPUT")
    if p:
        with open(p, "a", encoding="utf-8") as f:
            f.write(f"{k}={v}\n")

def log(*a):
    print(*a, flush=True)

# ---------- state ----------
@contextmanager
def db():
    c = sqlite3.connect(DB_FILE, timeout=30)
    try:
        with c:
            yield c
    finally:
        c.close()

def db_init():
    with db() as c:
        # Single-file journal, so the uploaded artifact is always complete.
        c.execute("PRAGMA journal_mode=DELETE")
    with db() as c:
        for table, ddl in SCHEMA.items():
            want = [col.split()[0] for col in ddl.split(",")]
            info = c.execute(f"PRAGMA table_info({table})").fetchall()
            have = [r[1] for r in info]
            pk = [r[1] for r in info if r[5]]
            if info and (have != want or pk != want[:1]):
                log("migrating table", table, "old columns:", have)
                c.execute(f"ALTER TABLE {table} RENAME TO {table}_old")
                c.execute(f"CREATE TABLE {table}({ddl})")
                common = ",".join(x for x in want if x in have)
                if common:
                    c.execute(f"INSERT OR IGNORE INTO {table}({common}) SELECT {common} FROM {table}_old")
                c.execute(f"DROP TABLE {table}_old")
            else:
                c.execute(f"CREATE TABLE IF NOT EXISTS {table}({ddl})")

def db_files(records):
    """records: (row, remote, size) tuples, written in one transaction."""
    with db() as c:
        c.executemany("""
            INSERT INTO files(filename,video_id,creator,state,remote,size,updated)
            VALUES(?,?,?,'uploaded',?,?,?)
            ON CONFLICT(filename) DO UPDATE SET
              video_id=excluded.video_id, creator=excluded.creator, state=excluded.state,
              remote=excluded.remote, size=excluded.size, updated=excluded.updated
        """, [(r["File Name"], r["video_id"], username(r["creator_path"]).lower(), remote, size, time.time())
              for r, remote, size in records])

def db_creator(name, status):
    with db() as c:
        c.execute("""INSERT INTO creators(username,status,updated) VALUES(?,?,?)
                     ON CONFLICT(username) DO UPDATE SET status=excluded.status,updated=excluded.updated""",
                  (name.lower(), status, time.time()))

def read_sheet(path, name):
    b = load_workbook(path, read_only=True, data_only=True)
    try:
        if name not in b.sheetnames:
            return []
        it = b[name].iter_rows(values_only=True)
        head = [str(x or "") for x in next(it, [])]
        return [dict(zip(head, ["" if x is None else str(x) for x in vals])) for vals in it]
    finally:
        b.close()

def load_xlsx():
    if not Path(DATA_FILE).exists():
        return
    for d in read_sheet(DATA_FILE, "Videos"):
        if d.get("File Name"):
            rows.append({k: d.get(k, "") for k in COLS})
    for d in read_sheet(DATA_FILE, "Creators"):
        if d.get("username"):
            creators[d["username"].lower()] = d

def save_xlsx():
    # File Name is the unique key; an uploaded record takes precedence.
    merged = {}
    for r in rows:
        old = merged.get(r["File Name"])
        if old and old.get("mega_account") and not r.get("mega_account"):
            continue
        merged[r["File Name"]] = r
    rows[:] = list(merged.values())
    total, done = {}, {}
    for r in rows:
        u = username(r["creator_path"]).lower()
        total.setdefault(u, set()).add(r["video_id"])
        done[u] = done.get(u, 0) + bool(r.get("mega_account"))
    for u, c in creators.items():
        c["videos"], c["files_on_mega"] = str(len(total.get(u, ()))), str(done.get(u, 0))
    b = Workbook()
    w = b.active
    w.title = "Videos"
    w.append(COLS)
    for r in rows:
        w.append([ILLEGAL_CHARACTERS_RE.sub("", str(r.get(k, "")))[:32767] for k in COLS])
    w.freeze_panes = "A2"
    c = b.create_sheet("Creators")
    c.append(CREATOR_COLS)
    for x in creators.values():
        c.append([x.get(k, "") for k in CREATOR_COLS])
    c.freeze_panes = "A2"
    tmp = DATA_FILE + ".tmp"
    b.save(tmp)
    os.replace(tmp, DATA_FILE)

def set_creator(u, status):
    c = creators.get(u.lower())
    if not c:
        c = creators[u.lower()] = dict(zip(CREATOR_COLS, [u, status, "0", "0", time.strftime("%Y-%m-%d")]))
    c["status"] = status
    db_creator(u, status)

def wanted(r):
    return DOWNLOAD_VIDEOS if r["File Name"].lower().endswith(".mp4") else DOWNLOAD_THUMBS

def pending():
    return [r for r in rows if not r.get("mega_account") and r.get("Status") not in SKIP and wanted(r)]

def queued():
    return [c for c in creators.values() if c.get("status") == "queued"]

# ---------- RedGifs ----------
def session():
    s = requests.Session()
    s.headers.update({"User-Agent": UA, "Referer": "https://www.redgifs.com/", "Origin": "https://www.redgifs.com"})
    return s

class RG:
    """One shared temporary token for all threads."""
    def __init__(self):
        self.token = None
        self.lock = threading.Lock()

    def auth(self):
        with self.lock:
            if not self.token:
                r = session().get(API + "/auth/temporary", timeout=30)
                r.raise_for_status()
                self.token = r.json()["token"]
            return self.token

    def get(self, path, **params):
        for i in range(8):
            try:
                token = self.auth()
                r = session().get(API + path, params=params, timeout=45,
                                  headers={"Authorization": "Bearer " + token})
            except requests.RequestException:
                time.sleep(3 * (i + 1))
                continue
            if r.status_code == 401:
                self.token = None
                continue
            if r.status_code == 429:
                time.sleep(min(180, 15 * (i + 1)))
                continue
            if r.status_code >= 500:
                time.sleep(3 * (i + 1))
                continue
            r.raise_for_status()
            return r.json()
        raise RuntimeError("RedGifs API retries exhausted")

rg = RG()

def status_of(e):
    return getattr(getattr(e, "response", None), "status_code", None)

def list_creator(u):
    """Returns (videos, complete)."""
    found, seen = [], set()
    for order in ["recent", "oldest", "top", "trending", "best", "latest"]:
        page, total = 1, 0
        while True:
            if time_up():
                return found, False
            try:
                d = rg.get(f"/users/{u}/search", page=page, count=80, order=order, type="g")
            except requests.HTTPError as e:
                if order == "recent":
                    raise
                log("order skipped", u, order, status_of(e))
                break
            gifs = d.get("gifs") or []
            total = int(d.get("total") or total)
            for g in gifs:
                gid = g.get("id")
                if gid and gid.lower() not in seen:
                    seen.add(gid.lower())
                    found.append(g)
                    if g.get("urls"):
                        url_cache[gid.lower()] = g["urls"]
            if MAX_VIDEOS and len(found) >= MAX_VIDEOS:
                return found[:MAX_VIDEOS], True
            pages = d.get("pages") or 1
            if not gifs or page >= pages or page >= 100 or (total and len(found) >= total):
                break
            page += 1
        if total and (len(found) >= total or (order == "recent" and total <= 8000)):
            break
    return found, True

def discover():
    added = 0
    for page in range(1, 21):
        if added >= TARGET_CREATORS or time_up():
            break
        try:
            gifs = rg.get("/gifs/search", order="trending", count=80, page=page).get("gifs") or []
        except Exception as e:
            log("discovery failed", str(e)[:120])
            break
        for g in gifs:
            u = g.get("userName")
            if u and u.lower() not in creators and added < TARGET_CREATORS:
                set_creator(u, "queued")
                added += 1
        if not gifs:
            break
    log("discovered", added, "new creators")

def apply_inputs():
    if RESET_HISTORY:
        creators.clear()
        with db() as c:
            c.execute("DELETE FROM creators")
            c.execute("DELETE FROM videos")
    if DATA_MODE == "fresh":
        # Rebuild the file list; mega_scan marks files that are already uploaded.
        rows.clear()
        with db() as c:
            c.execute("DELETE FROM videos")
        for c in list(creators.values()):
            set_creator(c["username"], "queued")
    if MODE == "add":
        for c in list(creators.values()):
            set_creator(c["username"], "queued")
    for u in SEED:
        if MODE != "resume" or u.lower() not in creators:
            set_creator(u, "queued")
    if MODE == "discover":
        discover()

def scrape():
    known = {r["File Name"].lower() for r in rows}
    only = {u.lower() for u in SEED} if MODE == "seed" else None
    listed = 0
    for c in queued():
        if time_up():
            break
        u = c["username"]
        if only is not None and u.lower() not in only:
            continue
        try:
            videos, complete = list_creator(u)
        except Exception as e:
            if status_of(e) in (404, 410):
                set_creator(u, "not found")
            log("creator list failed", u, str(e)[:120])
            continue
        for g in videos:
            gid = g.get("id")
            if not gid:
                continue
            cap = (g.get("description") or g.get("title") or "").strip()
            tags = " ".join(sorted({"#" + re.sub(r"\W+", "", str(t).lower()) for t in (g.get("tags") or []) if t}))
            names = ([gid + ".mp4"] if DOWNLOAD_VIDEOS else []) + ([gid + "-poster.jpg"] if DOWNLOAD_THUMBS else [])
            for name in names:
                if name.lower() not in known:
                    rows.append(dict(zip(COLS, [name, cap, tags, "/users/" + u, gid, "", "queued", "0"])))
                    known.add(name.lower())
            with db() as d:
                d.execute("INSERT OR IGNORE INTO videos(video_id,creator,caption,hashtags) VALUES(?,?,?,?)",
                          (gid.lower(), u.lower(), cap, tags))
        if complete:
            set_creator(u, "listed")
            listed += 1
        save_xlsx()
        log(u, "listed" if complete else "partly listed", len(videos), "videos")
    return listed

# ---------- Mega ----------
def rclone(*args, timeout=300):
    try:
        return subprocess.run(["rclone", *args], capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return subprocess.CompletedProcess(args, 124, "", "rclone timeout")

def remote_size(remote, path):
    x = rclone("lsjson", f"{remote}:{path}")
    if x.returncode:
        return None
    try:
        d = json.loads(x.stdout)
        if isinstance(d, list) and d and not d[0].get("IsDir"):
            return int(d[0].get("Size", -1))
    except ValueError:
        pass
    return None

def mega_mkdir():
    # Create folders once, before parallel jobs, to avoid duplicate Mega folders.
    for remote in MEGA_REMOTES:
        x = rclone("mkdir", f"{remote}:{MEGA_FOLDER}")
        if x.returncode:
            log("mkdir warning", remote, x.stderr[-150:])

def clean_mega():
    """Permanently delete CLEAN_FOLDERS on every remote, then empty each trash."""
    if not MEGA_REMOTES:
        raise RuntimeError("cleanup requested but no Mega remotes are configured")
    bad = [f for f in CLEAN_FOLDERS if not f or ":" in f or any(x in (".", "..", "") for x in f.split("/"))]
    if bad:
        raise ValueError(f"unsafe cleanup folder names: {bad}")
    errors = []
    for remote in MEGA_REMOTES:
        for folder in CLEAN_FOLDERS:
            # Mega allows several folders with one name, so purge until none is left.
            for _ in range(10):
                x = rclone("purge", f"{remote}:{folder}", "--mega-hard-delete", timeout=1800)
                if x.returncode:
                    break
                log("deleted", f"{remote}:{folder}")
            if not x.returncode:
                errors.append(f"{remote}:{folder} still exists after 10 purges")
            elif "directory not found" not in x.stderr:
                errors.append(f"purge {remote}:{folder}: {x.stderr[-150:]}")
        x = rclone("cleanup", f"{remote}:", timeout=1800)
        if x.returncode:
            errors.append(f"empty trash {remote}: {x.stderr[-150:]}")
        else:
            log("trash emptied", remote)
    if errors:
        raise RuntimeError("cleanup incomplete:\n" + "\n".join(errors))
    # If the upload folder was deleted, its file records are no longer true.
    if any(MEGA_FOLDER == f or MEGA_FOLDER.startswith(f + "/") for f in CLEAN_FOLDERS):
        rows.clear()
        with db() as c:
            c.execute("DELETE FROM files")
            c.execute("DELETE FROM videos")

def mega_scan():
    found = {}
    for remote in MEGA_REMOTES:
        x = rclone("lsjson", f"{remote}:{MEGA_FOLDER}", "-R", "--files-only", timeout=600)
        if x.returncode:
            if "directory not found" not in x.stderr:
                log("Mega scan warning", remote, x.stderr[-150:])
            continue
        try:
            for f in json.loads(x.stdout):
                if int(f.get("Size", -1)) > 0:
                    found.setdefault(f["Name"], (remote, int(f["Size"])))
        except ValueError as e:
            log("Mega scan parse", remote, str(e)[:100])
    records = []
    for r in rows:
        if r["File Name"] in found:
            remote, size = found[r["File Name"]]
            local = DOWNLOAD_DIR / r["File Name"]
            if not local.exists() or local.stat().st_size == size:
                r["mega_account"], r["Status"] = remote, "uploaded"
                records.append((r, remote, size))
    db_files(records)

# ---------- download / upload ----------
def shard(row):
    key = (row.get("video_id") or row["File Name"]).lower()
    return int(hashlib.sha256(key.encode()).hexdigest()[:8], 16) % WORKER_COUNT

def fail(row, status):
    n = int(row.get("Attempts") or 0) + 1
    row["Attempts"] = str(n)
    row["Status"] = "failed" if n >= MAX_ATTEMPTS else status

def download_one(row):
    dest = DOWNLOAD_DIR / row["File Name"]
    if dest.exists() and dest.stat().st_size > 0:
        return True
    tmp = Path(str(dest) + ".part")
    vid = row["video_id"].lower()
    urls = url_cache.get(vid)
    status = "download_failed"
    for attempt in range(4):
        try:
            if not urls:
                urls = rg.get("/gifs/" + vid).get("gif", {}).get("urls") or {}
            if row["File Name"].lower().endswith(".mp4"):
                url = urls.get("hd") or urls.get("sd")
            else:
                url = urls.get("poster") or urls.get("thumbnail")
            if not url:
                status = "missing_url"
                break
            with session().get(url, stream=True, timeout=(30, 180)) as r:
                if r.status_code == 429:
                    time.sleep(25 * (attempt + 1))
                    continue
                r.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(1024 * 1024):
                        if chunk:
                            f.write(chunk)
            if tmp.stat().st_size <= 0:
                raise RuntimeError("empty download")
            os.replace(tmp, dest)
            row["Status"] = "downloaded"
            return True
        except Exception as e:
            tmp.unlink(missing_ok=True)
            if status_of(e) in (404, 410):
                row["Status"] = "gone"
                return False
            log("download retry", row["File Name"], attempt + 1, str(e)[:90])
            urls = None
            time.sleep(2 ** attempt)
    fail(row, status)
    return False

def upload_one(path):
    size = path.stat().st_size
    target = f"{MEGA_FOLDER}/{path.name}"
    for remote in MEGA_REMOTES:
        x = rclone("copyto", str(path), f"{remote}:{target}",
                   "--retries", "3", "--low-level-retries", "6", timeout=1200)
        if x.returncode:
            log("upload failed; trying another remote", path.name, remote, x.stderr[-120:])
            continue
        if remote_size(remote, target) == size:
            return remote, size
        log("upload verify mismatch", path.name, remote)
    return None, None

def work():
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    todo = [r for r in pending() if WORKER_COUNT == 1 or shard(r) == WORKER_INDEX]
    log("worker", WORKER_INDEX, "/", WORKER_COUNT, "pending shard", len(todo))
    for start in range(0, len(todo), BATCH):
        if time_up():
            break
        batch = todo[start:start + BATCH]
        with ThreadPoolExecutor(max_workers=min(WORKERS, len(batch))) as pool:
            fut = {pool.submit(download_one, r): r for r in batch}
            for f in as_completed(fut):
                try:
                    f.result()
                except Exception as e:
                    log("download worker exception", str(e)[:100])
                    fail(fut[f], "download_failed")
        for r in batch:
            p = DOWNLOAD_DIR / r["File Name"]
            if time_up() or not p.is_file() or p.stat().st_size <= 0:
                continue
            remote, size = upload_one(p)
            if remote:
                r["mega_account"], r["Status"] = remote, "uploaded"
                db_files([(r, remote, size)])
            else:
                # Not counted as an attempt: full storage must not discard files.
                r["Status"] = "downloaded_upload_pending"
            p.unlink()  # keep the runner disk from filling up
        save_xlsx()
        log("worker batch saved", start // BATCH + 1)

def merge_workers(paths):
    base = {r["File Name"]: r for r in rows}
    before = sum(bool(r.get("mega_account")) for r in rows)
    for p in paths:
        if not Path(p).exists():
            continue
        try:
            for d in read_sheet(p, "Videos"):
                old = base.get(d.get("File Name"))
                if old is None or old.get("mega_account"):
                    continue
                uploaded = d.get("Status") == "uploaded" and d.get("mega_account")
                newer = int(d.get("Attempts") or 0) > int(old.get("Attempts") or 0)
                if uploaded or newer or d.get("Status") in ("gone", "downloaded_upload_pending"):
                    for k in ("mega_account", "Status", "Attempts"):
                        old[k] = d.get(k, "")
        except Exception as e:
            log("merge skipped", p, str(e)[:100])
    mega_scan()
    save_xlsx()
    return sum(bool(r.get("mega_account")) for r in rows) - before

def report():
    output("pending", len(pending()))
    output("queued", len(queued()))
    log("pending files", len(pending()), "| queued creators", len(queued()),
        "| failed files", sum(r.get("Status") == "failed" for r in rows))

def main():
    db_init()
    load_xlsx()
    if "--merge" in sys.argv:
        output("uploaded", merge_workers(sys.argv[sys.argv.index("--merge") + 1:]))
    elif "--worker" in sys.argv:
        mega_scan()
        work()
        save_xlsx()
    elif CLEAN_FOLDERS and CLEAN_THEN != "continue":
        clean_mega()
        save_xlsx()
        output("listed", 0)
        output("pending", 0)
        return
    else:
        if CLEAN_FOLDERS:
            clean_mega()
        apply_inputs()
        mega_mkdir()
        output("listed", scrape())
        mega_scan()
        if "--prepare" not in sys.argv:
            work()
            mega_scan()
        save_xlsx()
    report()

if __name__ == "__main__":
    main()
