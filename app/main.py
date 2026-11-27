"""BMP Backup Manager: back up and restore local BMP instances running in Docker.

Each BMP instance (started by bmp-local) keeps its whole store on one volume mounted at
/home/corpo/BMP/CorporaterData. A backup stops BMP, tars that volume into the bmp-backups volume
with a short-lived helper container, and starts BMP again. A restore takes a safety backup of the
target first, then empties the target volume and unpacks the chosen backup into it.
"""

import datetime as dt
import json
import os
import re
import shutil
import tarfile
import threading
import uuid
from pathlib import Path, PurePosixPath

import docker
from docker.errors import ImageNotFound
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

BACKUP_DIR = Path(os.environ.get("BACKUP_DIR", "/backups"))
BACKUP_VOLUME = os.environ.get("BACKUP_VOLUME", "bmp-backups")
HELPER_IMAGE = os.environ.get("HELPER_IMAGE", "alpine:3.20")
IMAGE_MATCH = os.environ.get("BMP_IMAGE_MATCH", "bmp-internal")
DATA_PATH = "/home/corpo/BMP/CorporaterData"
STOP_TIMEOUT = int(os.environ.get("STOP_TIMEOUT", "90"))
UPLOAD_GROUP = "uploaded"

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$")
ID_RE = re.compile(r"^\d{8}-\d{6}(-\d{1,3})?$")

client = docker.from_env()
app = FastAPI(title="BMP Backup Manager")

# ---------------------------------------------------------------- jobs

jobs: dict[str, dict] = {}
jobs_lock = threading.Lock()
instance_locks: dict[str, threading.Lock] = {}


def _instance_lock(name: str) -> threading.Lock:
    with jobs_lock:
        return instance_locks.setdefault(name, threading.Lock())


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def _new_job(kind: str, instance: str, title: str) -> dict:
    job = {"id": uuid.uuid4().hex[:12], "kind": kind, "instance": instance, "title": title,
           "status": "running", "started": _now(), "finished": None, "log": []}
    with jobs_lock:
        jobs[job["id"]] = job
        # keep the list short
        for old in sorted(jobs.values(), key=lambda j: j["started"])[:-50]:
            jobs.pop(old["id"], None)
    return job


def _log(job: dict, msg: str) -> None:
    # UTC timestamp; the page shows it in the viewer's local time.
    job["log"].append({"t": _now(), "msg": msg})


def _start_job(kind: str, instance: str, title: str, fn, *args) -> dict:
    """Run fn(job, *args) in a thread while holding the instance lock."""
    lock = _instance_lock(instance)
    if not lock.acquire(blocking=False):
        raise HTTPException(409, f"Another job is already running on {instance}.")
    job = _new_job(kind, instance, title)

    def run():
        try:
            fn(job, *args)
            job["status"] = "done"
            _log(job, "Finished.")
        except Exception as exc:  # noqa: BLE001 - report every failure to the UI
            job["status"] = "failed"
            _log(job, f"FAILED: {exc}")
        finally:
            job["finished"] = _now()
            lock.release()

    threading.Thread(target=run, daemon=True).start()
    return job


# ---------------------------------------------------------------- docker helpers

def discover() -> dict[str, dict]:
    """Every container running a BMP image with its data folder on a named volume."""
    found: dict[str, dict] = {}
    for c in client.containers.list(all=True):
        image = c.attrs["Config"].get("Image", "")
        if IMAGE_MATCH not in image:
            continue
        mount = next((m for m in c.attrs.get("Mounts", [])
                      if m.get("Destination") == DATA_PATH and m.get("Type") == "volume"), None)
        if not mount:
            continue
        labels = c.attrs["Config"].get("Labels") or {}
        name = labels.get("com.docker.compose.project") or c.name
        bindings = (c.attrs["HostConfig"].get("PortBindings") or {}).get("8080/tcp") or []
        found[name] = {
            "name": name,
            "container": c.name,
            "container_id": c.id,
            "volume": mount["Name"],
            "image": image,
            "version": image.rsplit(":", 1)[-1] if ":" in image.rsplit("/", 1)[-1] else "",
            "status": c.status,
            "port": bindings[0].get("HostPort") if bindings else None,
        }
    return found


def _get_instance(name: str) -> dict:
    inst = discover().get(name)
    if not inst:
        raise HTTPException(404, f"No BMP instance named {name}.")
    return inst


def _ensure_helper_image() -> None:
    try:
        client.images.get(HELPER_IMAGE)
    except ImageNotFound:
        repo, _, tag = HELPER_IMAGE.partition(":")
        client.images.pull(repo, tag=tag or "latest")


def _run_helper(job: dict, script: str, volumes: dict) -> None:
    _ensure_helper_image()
    c = client.containers.run(HELPER_IMAGE, ["sh", "-c", script], volumes=volumes, detach=True)
    try:
        result = c.wait()
        out = c.logs().decode(errors="replace").strip()
        if out:
            _log(job, out[-2000:])
        if result.get("StatusCode") != 0:
            raise RuntimeError(f"helper container exited with {result.get('StatusCode')}")
    finally:
        c.remove(force=True)


def _stop(job: dict, inst: dict):
    container = client.containers.get(inst["container_id"])
    container.reload()
    if container.status == "running":
        _log(job, f"Stopping {inst['container']} ...")
        container.stop(timeout=STOP_TIMEOUT)
    return container


def _start(job: dict, container) -> None:
    _log(job, f"Starting {container.name} ...")
    container.start()
    _log(job, f"{container.name} started. BMP needs a minute before it answers.")


# ---------------------------------------------------------------- backup files

def _check_name(value: str, what: str) -> str:
    if not NAME_RE.match(value or ""):
        raise HTTPException(400, f"Invalid {what}.")
    return value


def _check_id(value: str) -> str:
    if not ID_RE.match(value or ""):
        raise HTTPException(400, "Invalid backup id.")
    return value


def _paths(group: str, bid: str) -> tuple[Path, Path]:
    _check_name(group, "group")
    _check_id(bid)
    base = BACKUP_DIR / group
    return base / f"{bid}.tar.gz", base / f"{bid}.json"


def _new_id(group: str) -> str:
    base = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d-%H%M%S")
    bid, n = base, 1
    while (BACKUP_DIR / group / f"{bid}.tar.gz").exists():
        bid, n = f"{base}-{n}", n + 1
    return bid


def _write_meta(path: Path, meta: dict) -> None:
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    tmp.replace(path)


def _read_meta(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def list_backups() -> list[dict]:
    out = []
    if not BACKUP_DIR.exists():
        return out
    for group_dir in BACKUP_DIR.iterdir():
        if not group_dir.is_dir() or not NAME_RE.match(group_dir.name):
            continue
        for meta_path in group_dir.glob("*.json"):
            if not ID_RE.match(meta_path.stem):
                continue
            if not (group_dir / f"{meta_path.stem}.tar.gz").exists():
                continue
            try:
                out.append(_read_meta(meta_path))
            except (OSError, ValueError):
                continue
    return sorted(out, key=lambda m: m.get("created", ""), reverse=True)


def _validate_archive(path: Path) -> None:
    """Accept only a gzip tar that holds a BMP data folder and stays inside it when unpacked."""
    has_space = False
    try:
        with tarfile.open(path, "r:gz") as tar:
            for m in tar:
                p = PurePosixPath(m.name)
                if p.is_absolute() or ".." in p.parts:
                    raise ValueError(f"unsafe path in archive: {m.name}")
                if m.issym() or m.islnk():
                    lp = PurePosixPath(m.linkname)
                    if lp.is_absolute() or ".." in lp.parts:
                        raise ValueError(f"unsafe link in archive: {m.name}")
                if m.isdev():
                    raise ValueError(f"device file in archive: {m.name}")
                parts = [x for x in p.parts if x != "."]
                if parts and parts[0] == "default.space":
                    has_space = True
    except tarfile.TarError as exc:
        raise ValueError(f"not a .tar.gz file ({exc})") from exc
    if not has_space:
        raise ValueError("archive has no default.space folder at its top; not a BMP data backup")


# ---------------------------------------------------------------- operations

def do_backup(job: dict, inst: dict, note: str, kind: str = "manual", restart: bool = True) -> dict:
    """Stop BMP, tar its data volume, start BMP again (unless restart is False)."""
    group = inst["name"]
    (BACKUP_DIR / group).mkdir(parents=True, exist_ok=True)
    bid = _new_id(group)
    tar_path, meta_path = _paths(group, bid)
    _log(job, f"Backing up {group} (volume {inst['volume']}) as {bid}.")
    container = _stop(job, inst)
    was_running = restart and inst["status"] == "running"
    try:
        _run_helper(job, f"set -e; tar czf /backups/{group}/{bid}.tar.gz.part -C /src . && "
                         f"mv /backups/{group}/{bid}.tar.gz.part /backups/{group}/{bid}.tar.gz",
                    {inst["volume"]: {"bind": "/src", "mode": "ro"},
                     BACKUP_VOLUME: {"bind": "/backups", "mode": "rw"}})
    finally:
        if was_running:
            _start(job, container)
    meta = {"id": bid, "group": group, "instance": group, "volume": inst["volume"],
            "image": inst["image"], "version": inst["version"], "created": _now(),
            "size": tar_path.stat().st_size, "note": note, "kind": kind}
    _write_meta(meta_path, meta)
    _log(job, f"Saved {group}/{bid}.tar.gz ({meta['size'] / 1048576:.1f} MB).")
    return meta


def do_restore(job: dict, group: str, bid: str, target: dict) -> None:
    tar_path, meta_path = _paths(group, bid)
    if not tar_path.exists():
        raise RuntimeError("backup file is gone")
    meta = _read_meta(meta_path)
    container = _stop(job, target)
    safety = None
    try:
        _log(job, f"Safety backup of {target['name']} before the restore.")
        # BMP is already stopped and stays stopped until the restore is done.
        source = "uploaded" if group == UPLOAD_GROUP else group
        safety = do_backup(job, target,
                           f"{target['name']} data, saved before the {source} backup {bid} "
                           f"was restored into it",
                           kind="auto", restart=False)
        _log(job, f"Replacing the data in volume {target['volume']} with {group}/{bid}.")
        _run_helper(job,
                    "set -e; owner=$(stat -c %u:%g /dst); "
                    "find /dst -mindepth 1 -delete; "
                    f"tar xzf /backups/{group}/{bid}.tar.gz -C /dst; "
                    'chown -R "$owner" /dst; echo "Unpacked, owner $owner."',
                    {target["volume"]: {"bind": "/dst", "mode": "rw"},
                     BACKUP_VOLUME: {"bind": "/backups", "mode": "ro"}})
    except Exception:
        if safety:
            _log(job, f"Restore failed. The data from before is in {safety['group']}/{safety['id']}.")
        else:
            _log(job, "Safety backup failed; the target data was not touched.")
        raise
    finally:
        _start(job, container)
    if meta.get("version") and target["version"] and meta["version"] != target["version"]:
        _log(job, f"Note: backup is from BMP {meta['version']}, {target['name']} runs {target['version']}.")


# ---------------------------------------------------------------- API

class BackupRequest(BaseModel):
    note: str = ""


class RestoreRequest(BaseModel):
    target: str
    confirm: str


class NoteRequest(BaseModel):
    note: str = ""


@app.get("/api/instances")
def api_instances():
    insts = sorted(discover().values(), key=lambda i: i["name"])
    backups = list_backups()
    for inst in insts:
        inst["last_backup"] = next((b["created"] for b in backups if b["group"] == inst["name"]), None)
        inst["busy"] = _instance_lock(inst["name"]).locked()
    return insts


@app.get("/api/backups")
def api_backups():
    return list_backups()


@app.get("/api/jobs")
def api_jobs():
    with jobs_lock:
        return sorted(jobs.values(), key=lambda j: j["started"], reverse=True)[:20]


@app.post("/api/instances/{name}/backup")
def api_backup(name: str, req: BackupRequest):
    inst = _get_instance(_check_name(name, "instance"))
    return _start_job("backup", name, f"Back up {name}", do_backup, inst, req.note.strip()[:500])


@app.post("/api/backups/{group}/{bid}/restore")
def api_restore(group: str, bid: str, req: RestoreRequest):
    tar_path, _ = _paths(group, bid)
    if not tar_path.exists():
        raise HTTPException(404, "No such backup.")
    if req.confirm != req.target:
        raise HTTPException(400, "Type the target instance name to confirm.")
    target = _get_instance(_check_name(req.target, "target"))
    return _start_job("restore", target["name"], f"Restore {group}/{bid} into {target['name']}",
                      do_restore, group, bid, target)


@app.patch("/api/backups/{group}/{bid}")
def api_note(group: str, bid: str, req: NoteRequest):
    _, meta_path = _paths(group, bid)
    if not meta_path.exists():
        raise HTTPException(404, "No such backup.")
    meta = _read_meta(meta_path)
    meta["note"] = req.note.strip()[:500]
    _write_meta(meta_path, meta)
    return meta


@app.delete("/api/backups/{group}/{bid}")
def api_delete(group: str, bid: str):
    tar_path, meta_path = _paths(group, bid)
    if not meta_path.exists():
        raise HTTPException(404, "No such backup.")
    if _instance_lock(group).locked():
        raise HTTPException(409, f"A job is running on {group}.")
    tar_path.unlink(missing_ok=True)
    meta_path.unlink(missing_ok=True)
    return {"deleted": f"{group}/{bid}"}


@app.get("/api/backups/{group}/{bid}/download")
def api_download(group: str, bid: str):
    tar_path, _ = _paths(group, bid)
    if not tar_path.exists():
        raise HTTPException(404, "No such backup.")
    return FileResponse(tar_path, media_type="application/gzip", filename=f"{group}_{bid}.tar.gz")


@app.post("/api/upload")
def api_upload(file: UploadFile = File(...), note: str = Form("")):
    group = UPLOAD_GROUP
    (BACKUP_DIR / group).mkdir(parents=True, exist_ok=True)
    bid = _new_id(group)
    tar_path, meta_path = _paths(group, bid)
    part = tar_path.with_name(tar_path.name + ".part")
    with part.open("wb") as fh:
        shutil.copyfileobj(file.file, fh, 1024 * 1024)
    try:
        _validate_archive(part)
    except ValueError as exc:
        part.unlink(missing_ok=True)
        raise HTTPException(400, f"Upload rejected: {exc}") from exc
    part.replace(tar_path)
    origin = re.sub(r"[^A-Za-z0-9_.-]", "_", file.filename or "upload")[:100]
    meta = {"id": bid, "group": group, "instance": origin, "volume": "", "image": "", "version": "",
            "created": _now(), "size": tar_path.stat().st_size,
            "note": note.strip()[:500] or f"Uploaded {origin}", "kind": "upload"}
    _write_meta(meta_path, meta)
    return meta


@app.get("/api/health")
def api_health():
    try:
        client.ping()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(503, f"Docker not reachable: {exc}") from exc
    return {"ok": True}


app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="static")
