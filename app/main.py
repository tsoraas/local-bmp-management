"""Local BMP Management: run, back up and restore local BMP instances running in Docker.

Each BMP instance (started by bmp-local) keeps its whole store on one volume mounted at
/home/corpo/BMP/CorporaterData. A backup stops BMP, tars that volume into the bmp-backups volume
with a short-lived helper container, and starts BMP again. A restore takes a safety backup of the
target first, then empties the target volume and unpacks the chosen backup into it.
"""

import datetime as dt
import gzip
import json
import mimetypes
import os
import re
import shutil
import subprocess
import tarfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath

import docker
from docker.errors import ImageNotFound
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, PlainTextResponse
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

mimetypes.add_type("font/woff2", ".woff2")  # the slim image does not know it; the page's brand font

client = docker.from_env()
app = FastAPI(title="Local BMP Management")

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

def _env(c, key: str) -> str:
    """One environment value of a container. Only named, non-secret keys are ever read."""
    for item in c.attrs["Config"].get("Env") or []:
        k, _, v = item.partition("=")
        if k == key:
            return v
    return ""


def discover(details: bool = False) -> dict[str, dict]:
    """Every container running a BMP image with its data folder on a named volume."""
    found: dict[str, dict] = {}
    containers = client.containers.list(all=True)
    for c in containers:
        image = c.attrs["Config"].get("Image", "")
        if IMAGE_MATCH not in image:
            continue
        mount = next((m for m in c.attrs.get("Mounts", [])
                      if m.get("Destination") == DATA_PATH and m.get("Type") == "volume"), None)
        if not mount:
            continue
        labels = c.attrs["Config"].get("Labels") or {}
        project = labels.get("com.docker.compose.project")
        name = project or c.name
        bindings = (c.attrs["HostConfig"].get("PortBindings") or {}).get("8080/tcp") or []
        port = bindings[0].get("HostPort") if bindings else None
        inst = {
            "name": name,
            "container": c.name,
            "container_id": c.id,
            "volume": mount["Name"],
            "image": image,
            "version": image.rsplit(":", 1)[-1] if ":" in image.rsplit("/", 1)[-1] else "",
            "status": c.status,
            "port": port,
            "project": project,
            "compose_dir": labels.get("com.docker.compose.project.working_dir", ""),
        }
        if details:
            xmx = re.search(r"-Xmx(\d+[kKmMgG]?)", _env(c, "JAVA_TOOL_OPTIONS"))
            others = [o for o in containers if o.id != c.id and project and
                      (o.attrs["Config"].get("Labels") or {}).get("com.docker.compose.project") == project]
            inst.update({
                "web_url": f"http://localhost:{port}/CorpoWebserver/" if port else None,
                "features": sorted(f.strip() for f in _env(c, "CORPO_FEATURE_TOGGLE").split(",") if f.strip()),
                "access_policies": _env(c, "CORPO_ACCESS_POLICY_ENABLED").lower() == "true",
                "memory": xmx.group(1).upper() if xmx else "",
                "memory_editable": _memory_setup(inst)[0] is not None,
                "bmp_modules": _bmp_modules(inst),
                "started_at": c.attrs["State"].get("StartedAt") if c.status == "running" else None,
                "modules": sorted({(o.attrs["Config"].get("Labels") or {}).get("com.docker.compose.service", o.name)
                                   + ("" if o.status == "running" else f" ({o.status})") for o in others}),
            })
        found[name] = inst
    return found


# ---------------------------------------------------------------- memory (bmp-local instances)

BMP_LOCAL_DIR = Path(os.environ.get("BMP_LOCAL_DIR", "/bmp-local"))
BMP_TOOLS_DIR = Path(os.environ.get("BMP_TOOLS_DIR", "/bmp-tools"))
HEAP_RE = re.compile(r"^(\d{3,6}M|\d{1,2}G)$")


def _memory_setup(inst: dict) -> tuple[Path | None, Path | None]:
    """(instance folder, compose folder) inside this container, or (None, None) when the
    instance was not started by bmp-local or its files are not mounted."""
    project = inst.get("project")
    if not project or not NAME_RE.match(project):
        return None, None
    inst_dir = BMP_LOCAL_DIR / "instances" / project
    if not (inst_dir / "bmp.env").is_file() or not (inst_dir / ".env").is_file():
        return None, None
    # The label holds the host path (C:\...\tools\tools__bmp-local\<hash>), or ours after a change.
    wd = inst.get("compose_dir", "").replace("\\", "/")
    if wd.startswith(str(BMP_TOOLS_DIR) + "/"):
        compose_dir = Path(wd)
    else:
        i = wd.find("tools__bmp-local/")
        compose_dir = BMP_TOOLS_DIR / wd[i:] if i >= 0 else None
    if not compose_dir or ".." in compose_dir.parts or not (compose_dir / "compose.yaml").is_file():
        return None, None
    return inst_dir, compose_dir


def _bmp_modules(inst: dict) -> list[str]:
    """The modules bmp-local started the instance with (BMP_MODULES in its .env)."""
    inst_dir, _ = _memory_setup(inst)
    if not inst_dir:
        return []
    for ln in (inst_dir / ".env").read_text(encoding="utf-8").splitlines():
        if ln.startswith("BMP_MODULES="):
            return [m for m in ln.partition("=")[2].split(",") if m]
    return []


def _set_heap_line(text: str, heap: str) -> str:
    """Set -Xmx in the JAVA_TOOL_OPTIONS line, keeping any other options on it."""
    lines, done = text.splitlines(), False
    for n, ln in enumerate(lines):
        if ln.startswith("JAVA_TOOL_OPTIONS="):
            opts = ln.partition("=")[2]
            opts = re.sub(r"-Xmx\S+", f"-Xmx{heap}", opts) if "-Xmx" in opts else f"{opts} -Xmx{heap}".strip()
            lines[n], done = f"JAVA_TOOL_OPTIONS={opts}", True
    if not done:
        lines.append(f"JAVA_TOOL_OPTIONS=-Xmx{heap}")
    return "\n".join(lines) + "\n"


def _set_kv_line(text: str, key: str, value: str) -> str:
    """Set KEY=value in an env file, replacing the existing line or adding one."""
    lines, done = text.splitlines(), False
    for n, ln in enumerate(lines):
        if ln.startswith(f"{key}="):
            lines[n], done = f"{key}={value}", True
    if not done:
        lines.append(f"{key}={value}")
    return "\n".join(lines) + "\n"


def do_set_memory(job: dict, inst: dict, heap: str) -> None:
    _update_bmp_env(job, inst, lambda text: _set_heap_line(text, heap), f"Set Java memory to {heap}")


def do_set_toggles(job: dict, inst: dict, toggles: list[str], access_policies: bool) -> None:
    def change(text: str) -> str:
        # keep the order the file already has; new toggles go at the end
        line = next((ln for ln in text.splitlines() if ln.startswith("CORPO_FEATURE_TOGGLE=")), "=")
        existing = [t for t in line.partition("=")[2].split(",") if t]
        ordered = [t for t in existing if t in toggles] + [t for t in toggles if t not in existing]
        text = _set_kv_line(text, "CORPO_FEATURE_TOGGLE", ",".join(ordered))
        has_line = any(ln.startswith("CORPO_ACCESS_POLICY_ENABLED=") for ln in text.splitlines())
        if access_policies or has_line:  # off and not set: leave the file alone (BMP's default is off)
            text = _set_kv_line(text, "CORPO_ACCESS_POLICY_ENABLED", "true" if access_policies else "false")
        return text
    old = set(_get_instance(inst["name"], details=True).get("features") or [])
    added, removed = sorted(set(toggles) - old), sorted(old - set(toggles))
    what = "; ".join(filter(None, [f"added {', '.join(added)}" if added else "",
                                   f"removed {', '.join(removed)}" if removed else "",
                                   f"access policies {'on' if access_policies else 'off'}"]))
    _update_bmp_env(job, inst, change, f"Feature toggles: {what}")


def _update_bmp_env(job: dict, inst: dict, change, what: str) -> None:
    """Change the instance's bmp-local bmp.env (keeping a copy) and recreate its BMP container."""
    inst_dir, compose_dir = _memory_setup(inst)
    if not inst_dir:
        raise RuntimeError("this instance's bmp-local files are not available to the app")
    bmp_env = inst_dir / "bmp.env"
    old = bmp_env.read_text(encoding="utf-8")
    backup = inst_dir / f"bmp.env.bak-{dt.datetime.now().strftime('%Y%m%d-%H%M%S')}"
    backup.write_text(old, encoding="utf-8")
    bmp_env.write_text(change(old), encoding="utf-8")
    _log(job, f"{what} in bmp.env (copy of the old file: {backup.name}).")
    cmd =["docker", "compose", "-p", inst["project"], "--env-file", str(inst_dir / ".env"),
           "-f", str(compose_dir / "compose.yaml"), "up", "-d", "--no-deps", "bmp"]
    # The .env file names the Windows path of the instance folder; point compose at ours.
    env = {**os.environ, "BMP_INSTANCE_DIR": str(inst_dir)}
    _log(job, f"Recreating {inst['container']} with the new setting (the data volume is kept) ...")
    since = int(time.time()) - 1
    res = subprocess.run(cmd, cwd=compose_dir, env=env, capture_output=True, text=True, timeout=600)
    out = (res.stdout + res.stderr).strip()
    if out:
        _log(job, out[-1500:])
    if res.returncode != 0:
        bmp_env.write_text(old, encoding="utf-8")
        raise RuntimeError(f"docker compose failed (exit {res.returncode}); bmp.env put back as it was")
    new = _get_instance(inst["name"])
    _wait_ready(job, client.containers.get(new["container_id"]), timeout=1800, since=since)


def _health(inst: dict) -> str:
    """ready / starting / stopped / unknown, asked from inside the BMP container."""
    if inst["status"] != "running":
        return "stopped"
    try:
        c = client.containers.get(inst["container_id"])
        status, _ = _bmp_get(c, "/sys/health/ready", 3)
    except Exception:  # noqa: BLE001 - shown as unknown
        return "unknown"
    return "ready" if status == 200 else "starting" if status in (0, 503) else "unknown"


def _get_instance(name: str, details: bool = False) -> dict:
    inst = discover(details).get(name)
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


# Two kinds of backup file: this app's tar of the data volume, and BMP's own workspace backup.
EXTS = {"volume": ".tar.gz", "corpobackup": ".corpobackup"}


def _meta_path(group: str, bid: str) -> Path:
    _check_name(group, "group")
    _check_id(bid)
    return BACKUP_DIR / group / f"{bid}.json"


def _paths(group: str, bid: str, fmt: str = "volume") -> tuple[Path, Path]:
    meta_path = _meta_path(group, bid)
    return meta_path.with_name(f"{bid}{EXTS[fmt]}"), meta_path


def _load(group: str, bid: str) -> tuple[dict, Path, Path]:
    """Meta, data file and meta file of an existing backup, or 404."""
    meta_path = _meta_path(group, bid)
    if not meta_path.exists():
        raise HTTPException(404, "No such backup.")
    meta = _read_meta(meta_path)
    fmt = meta.get("format", "volume")
    data_path, _ = _paths(group, bid, fmt if fmt in EXTS else "volume")
    if not data_path.exists():
        raise HTTPException(404, "The backup file is missing.")
    return meta, data_path, meta_path


def _new_id(group: str) -> str:
    base = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d-%H%M%S")
    bid, n = base, 1
    while (BACKUP_DIR / group / f"{bid}.json").exists() or any(
            (BACKUP_DIR / group / f"{bid}{ext}").exists() for ext in EXTS.values()):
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
            try:
                meta = _read_meta(meta_path)
            except (OSError, ValueError):
                continue
            meta.setdefault("format", "volume")
            if (group_dir / f"{meta_path.stem}{EXTS.get(meta['format'], '.tar.gz')}").exists():
                out.append(meta)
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


def _detect_format(path: Path) -> str:
    """'corpobackup' (gzip of a Java serialization stream) or 'volume' (checked tar.gz)."""
    try:
        with gzip.open(path, "rb") as fh:
            head = fh.read(4)
    except (OSError, EOFError) as exc:
        raise ValueError("not a gzip file; expected a .tar.gz or a .corpobackup") from exc
    if head == b"\xac\xed\x00\x05":
        return "corpobackup"
    _validate_archive(path)
    return "volume"


def _version_from_name(name: str) -> str:
    m = re.search(r"_v(\d+(?:\.\d+)+)", name or "")
    return m.group(1) if m else ""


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
            "size": tar_path.stat().st_size, "note": note, "kind": kind, "format": "volume"}
    _write_meta(meta_path, meta)
    _log(job, f"Saved {group}/{bid}.tar.gz ({meta['size'] / 1048576:.1f} MB).")
    return meta


def _safety_note(target: dict, group: str, bid: str) -> str:
    source = "uploaded" if group == UPLOAD_GROUP else group
    return f"{target['name']} data, saved before the {source} backup {bid} was restored into it"


def _bmp_get(container, path: str, timeout: int) -> tuple[int, str]:
    """GET http://localhost:8080<path> from inside the BMP container; (status, body)."""
    code, out = container.exec_run(
        ["curl", "-s", "--max-time", str(timeout), "-w", "\n%{http_code}", f"http://localhost:8080{path}"])
    text = (out or b"").decode(errors="replace").rstrip()
    body, _, status = text.rpartition("\n")
    try:
        return int(status), body.strip()
    except ValueError:
        return 0, text


def _start_failure(container, since: int) -> str | None:
    """BMP's own reason when it logged that it could not start the workspace, else None."""
    lines = container.logs(since=since).decode(errors="replace").splitlines()
    for i, ln in enumerate(lines):
        if "Could not start '" in ln:
            cause = next((x.strip() for x in lines[i + 1:i + 4] if "Exception" in x), "")
            return cause[:400] or ln.strip()[:400]
    return None


def _wait_ready(job: dict, container, timeout: int = 600, since: int | None = None) -> None:
    _log(job, f"Waiting for {container.name} to be ready ...")
    since = since or int(time.time()) - 1
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        container.reload()
        if container.status != "running":
            raise RuntimeError(f"{container.name} is {container.status}")
        if _bmp_get(container, "/sys/health/ready", 10)[0] == 200:
            _log(job, f"{container.name} is ready.")
            return
        failure = _start_failure(container, since)
        if failure:
            raise RuntimeError(f"BMP could not start the workspace: {failure}")
        time.sleep(3)
    raise RuntimeError(f"{container.name} was not ready after {timeout} s")


def do_restore_corpobackup(job: dict, group: str, bid: str, target: dict, meta: dict) -> None:
    """Hand a .corpobackup to BMP's own restore (/sys/control?command=restore)."""
    _log(job, f"Safety backup of {target['name']} before the restore.")
    safety = do_backup(job, target, _safety_note(target, group, bid), kind="auto")
    container = client.containers.get(target["container_id"])
    container.reload()
    if container.status != "running":
        _start(job, container)
    name = f"restore-{bid}.corpobackup"
    in_container = f"{DATA_PATH}/backup/{name}"
    try:
        _log(job, f"Copying the file into {target['volume']} as backup/{name}.")
        _run_helper(job,
                    "set -e; owner=$(stat -c %u:%g /dst); mkdir -p /dst/backup; "
                    f"cp /backups/{group}/{bid}.corpobackup /dst/backup/{name}; "
                    f'chown "$owner" /dst/backup /dst/backup/{name}',
                    {target["volume"]: {"bind": "/dst", "mode": "rw"},
                     BACKUP_VOLUME: {"bind": "/backups", "mode": "ro"}})
        _wait_ready(job, container)
        _log(job, "BMP is restoring the workspace. A large backup takes several minutes.")
        since = int(time.time()) - 1
        status, body = _bmp_get(container, f"/sys/control?command=restore&file={in_container}", 3600)
        lines = [ln for ln in container.logs(since=since).decode(errors="replace").splitlines()
                 if re.search(r"(?i)restor|upgrad", ln)]
        for ln in lines[-8:]:
            _log(job, "BMP: " + ln[-300:])
        if status != 200 or any(re.search(r"Could not restore|Error during restore", ln) for ln in lines):
            raise RuntimeError(f"BMP restore answered HTTP {status} {body[:300]}")
        # BMP closes the workspace after a restore and does not reopen it: restart the container.
        # On start BMP upgrades an older workspace, which can take a while.
        _log(job, "Restarting BMP so it opens the restored workspace (and upgrades it if it is older).")
        since = int(time.time()) - 1
        container.restart(timeout=STOP_TIMEOUT)
        _wait_ready(job, container, timeout=1800, since=since)
    except Exception:
        _log(job, f"Restore failed. {target['name']} may not work now. Restore "
                  f"{safety['group']}/{safety['id']} (auto) into it to get its data back.")
        raise
    finally:
        try:
            container.exec_run(["rm", "-f", in_container])
        except Exception:  # noqa: BLE001 - cleanup only
            pass
    _log(job, f"{target['name']} now runs the workspace from {meta.get('instance') or bid}.")


def do_restore(job: dict, group: str, bid: str, target: dict) -> None:
    meta, _, _ = _load(group, bid)
    if meta.get("format") == "corpobackup":
        do_restore_corpobackup(job, group, bid, target, meta)
        return
    container = _stop(job, target)
    safety = None
    try:
        _log(job, f"Safety backup of {target['name']} before the restore.")
        # BMP is already stopped and stays stopped until the restore is done.
        safety = do_backup(job, target, _safety_note(target, group, bid),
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
    insts = sorted(discover(details=True).values(), key=lambda i: i["name"])
    backups = list_backups()
    with ThreadPoolExecutor(max_workers=max(1, len(insts))) as pool:
        health = list(pool.map(_health, insts))
    for inst, h in zip(insts, health):
        inst["health"] = h
        inst["last_backup"] = next((b["created"] for b in backups if b["group"] == inst["name"]), None)
        inst["busy"] = _instance_lock(inst["name"]).locked()
    return insts


def _do_power(job: dict, inst: dict, action: str) -> None:
    container = client.containers.get(inst["container_id"])
    if action == "stop":
        _stop(job, inst)
        _log(job, f"{container.name} stopped.")
        return
    since = int(time.time()) - 1
    if action == "restart":
        _log(job, f"Restarting {container.name} ...")
        container.restart(timeout=STOP_TIMEOUT)
    else:
        _start(job, container)
    _wait_ready(job, container, timeout=1800, since=since)


@app.post("/api/instances/{name}/power/{action}")
def api_power(name: str, action: str):
    if action not in ("start", "stop", "restart"):
        raise HTTPException(400, "Unknown action.")
    inst = _get_instance(_check_name(name, "instance"))
    return _start_job(action, name, f"{action.capitalize()} {name}", _do_power, inst, action)


class MemoryRequest(BaseModel):
    heap: str


@app.post("/api/instances/{name}/memory")
def api_memory(name: str, req: MemoryRequest):
    heap = req.heap.strip().upper()
    if not HEAP_RE.match(heap):
        raise HTTPException(400, "Memory must look like 4096M or 8G.")
    inst = _get_instance(_check_name(name, "instance"))
    if not _memory_setup(inst)[0]:
        raise HTTPException(400, "This instance was not started by bmp-local, or its files are not mounted.")
    return _start_job("memory", name, f"Set memory of {name} to {heap}", do_set_memory, inst, heap)


TOGGLE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,59}$")
# bmp-local's module -> toggles (ALL_MODULES in bmp_local.py): the toggle needs that module's service.
MODULE_TOGGLES = {"workflows": ["hummingbird"], "rabbit": ["rabbit"], "viewcache": ["viewcache"],
                  "nodedata": ["batching_json"], "auth": ["tokenAuthentication"],
                  "forms": ["kestrel", "kestrel-next", "kestrel-integration"], "notifications": ["pigeon"],
                  "builder": ["applicationBuilder"], "starling": ["starling", "starling-rabbitmq"]}


class TogglesRequest(BaseModel):
    toggles: list[str]
    access_policies: bool = False


@app.get("/api/toggles")
def api_toggle_catalog():
    """Toggles to offer: bmp-local's defaults, the module toggles, and every toggle an instance uses."""
    defaults: list[str] = []
    insts = discover(details=True).values()
    for inst in insts:
        _, compose_dir = _memory_setup(inst)
        f = compose_dir / "feature-toggles.txt" if compose_dir else None
        if f and f.is_file():
            for ln in f.read_text(encoding="utf-8").splitlines():
                if not ln.strip().startswith("#"):
                    defaults += [t.strip() for t in ln.split(",") if TOGGLE_RE.match(t.strip())]
            break
    needs = {t: m for m, ts in MODULE_TOGGLES.items() for t in ts}
    used = sorted({t for i in insts for t in i.get("features") or []})
    names = sorted(set(defaults) | set(needs) | set(used), key=str.lower)
    return [{"name": t, "default": t in defaults, "module": needs.get(t, "")} for t in names]


@app.post("/api/instances/{name}/toggles")
def api_toggles(name: str, req: TogglesRequest):
    toggles = []
    for t in req.toggles:
        t = t.strip()
        if not TOGGLE_RE.match(t):
            raise HTTPException(400, f"Not a valid toggle name: {t[:60]}")
        if t not in toggles:
            toggles.append(t)
    inst = _get_instance(_check_name(name, "instance"))
    if not _memory_setup(inst)[0]:
        raise HTTPException(400, "This instance was not started by bmp-local, or its files are not mounted.")
    return _start_job("toggles", name, f"Change feature toggles of {name}", do_set_toggles,
                      inst, toggles, req.access_policies)


@app.get("/api/host")
def api_host():
    info = client.info()
    return {"mem_total": info.get("MemTotal"), "cpus": info.get("NCPU")}


@app.get("/api/instances/{name}/logs", response_class=PlainTextResponse)
def api_logs(name: str, lines: int = 300):
    inst = _get_instance(_check_name(name, "instance"))
    c = client.containers.get(inst["container_id"])
    text = c.logs(tail=max(10, min(lines, 2000))).decode(errors="replace")
    return re.sub(r"\x1b\[[0-9;]*m", "", text)  # drop terminal colour codes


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
    _load(group, bid)
    if req.confirm != req.target:
        raise HTTPException(400, "Type the target instance name to confirm.")
    target = _get_instance(_check_name(req.target, "target"))
    return _start_job("restore", target["name"], f"Restore {group}/{bid} into {target['name']}",
                      do_restore, group, bid, target)


@app.patch("/api/backups/{group}/{bid}")
def api_note(group: str, bid: str, req: NoteRequest):
    meta, _, meta_path = _load(group, bid)
    meta["note"] = req.note.strip()[:500]
    _write_meta(meta_path, meta)
    return meta


@app.delete("/api/backups/{group}/{bid}")
def api_delete(group: str, bid: str):
    _, data_path, meta_path = _load(group, bid)
    if _instance_lock(group).locked():
        raise HTTPException(409, f"A job is running on {group}.")
    data_path.unlink(missing_ok=True)
    meta_path.unlink(missing_ok=True)
    return {"deleted": f"{group}/{bid}"}


@app.get("/api/backups/{group}/{bid}/download")
def api_download(group: str, bid: str):
    meta, data_path, _ = _load(group, bid)
    ext = EXTS.get(meta.get("format", "volume"), ".tar.gz")
    return FileResponse(data_path, media_type="application/gzip", filename=f"{group}_{bid}{ext}")


@app.post("/api/upload")
def api_upload(file: UploadFile = File(...), note: str = Form("")):
    group = UPLOAD_GROUP
    (BACKUP_DIR / group).mkdir(parents=True, exist_ok=True)
    bid = _new_id(group)
    part = BACKUP_DIR / group / f"{bid}.upload.part"
    with part.open("wb") as fh:
        shutil.copyfileobj(file.file, fh, 1024 * 1024)
    try:
        fmt = _detect_format(part)
    except ValueError as exc:
        part.unlink(missing_ok=True)
        raise HTTPException(400, f"Upload rejected: {exc}") from exc
    data_path, meta_path = _paths(group, bid, fmt)
    part.replace(data_path)
    origin = re.sub(r"[^A-Za-z0-9_.-]", "_", file.filename or "upload")[:100]
    meta = {"id": bid, "group": group, "instance": origin, "volume": "", "image": "",
            "version": _version_from_name(origin) if fmt == "corpobackup" else "",
            "created": _now(), "size": data_path.stat().st_size,
            "note": note.strip()[:500] or f"Uploaded {origin}", "kind": "upload", "format": fmt}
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
