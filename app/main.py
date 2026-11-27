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
    _log(job, f"Recreating {inst['container']} with the new setting (the data volume is kept) ...")
    since = int(time.time()) - 1
    rc = _compose(job, inst["project"], inst_dir, compose_dir, "up", "-d", "--no-deps", "bmp")
    if rc != 0:
        bmp_env.write_text(old, encoding="utf-8")
        raise RuntimeError(f"docker compose failed (exit {rc}); bmp.env put back as it was")
    new = _get_instance(inst["name"])
    _wait_ready(job, client.containers.get(new["container_id"]), timeout=1800, since=since)


def _compose(job: dict, project: str, inst_dir: Path, compose_dir: Path, *args: str) -> int:
    """Run bmp-local's compose for one instance from inside this container; logs the output."""
    cmd = ["docker", "compose", "-p", project, "--env-file", str(inst_dir / ".env"),
           "-f", str(compose_dir / "compose.yaml"), *args]
    # The .env file names the host (Windows) path of the instance folder; point compose at ours.
    env = {**os.environ, "BMP_INSTANCE_DIR": str(inst_dir)}
    res = subprocess.run(cmd, cwd=compose_dir, env=env, capture_output=True, text=True, timeout=900)
    out = (res.stdout + res.stderr).strip()
    if out:
        _log(job, out[-1500:])
    return res.returncode


# ---------------------------------------------------------------- duplicate / remove

INSTANCE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,40}$")  # bmp_local.py's rule


def _read_kv(path: Path) -> dict[str, str]:
    kv: dict[str, str] = {}
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            m = re.match(r"^([A-Za-z_][A-Za-z0-9_]*)=(.*)$", line)
            if m:
                kv[m.group(1)] = m.group(2)
    return kv


def _write_kv(path: Path, kv: dict, header: str) -> None:
    body = "\n".join([f"# {header}"] + [f"{k}={v}" for k, v in kv.items()]) + "\n"
    path.write_text(body, encoding="utf-8", newline="\n")


def _new_secret() -> str:
    import base64
    import secrets as pysecrets
    return re.sub(r"[^A-Za-z0-9]", "", base64.b64encode(pysecrets.token_bytes(24)).decode())[:24]


def _used_ports() -> set[int]:
    """Host ports published by any container (running or not) and claimed by any bmp-local instance."""
    used: set[int] = set()
    for c in client.containers.list(all=True):
        for binds in (c.attrs["HostConfig"].get("PortBindings") or {}).values():
            for b in binds or []:
                if str(b.get("HostPort", "")).isdigit():
                    used.add(int(b["HostPort"]))
    inst_root = BMP_LOCAL_DIR / "instances"
    for d in inst_root.iterdir() if inst_root.is_dir() else []:
        kv = _read_kv(d / ".env")
        for k in ("BMP_PORT", "BMP_DIRECT_PORT"):
            if kv.get(k, "").isdigit():
                used.add(int(kv[k]))
    return used


def _name_taken(name: str) -> str | None:
    if (BMP_LOCAL_DIR / "instances" / name).exists():
        return f"bmp-local already has an instance folder named {name}"
    if client.containers.list(all=True, filters={"label": f"com.docker.compose.project={name}"}):
        return f"Docker already has containers for {name}"
    if client.volumes.list(filters={"name": f"{name}_bmp-data"}):
        return f"Docker already has a volume {name}_bmp-data"
    return None


def _instance_settings(inst_dir: Path) -> dict:
    """An instance's bmp-local settings without its passwords: .env values, bmp.env as text and the names
    (only) of its secrets. Stored with a base installation, used to make new instances. Only for instances
    without modules: the module files (mysql.env, humbrd.env, ...) hold passwords and are not needed by
    BMP alone; bmp_local.py up writes them fresh."""
    files = {"bmp.env": (inst_dir / "bmp.env").read_text(encoding="utf-8")}
    return {"env": _read_kv(inst_dir / ".env"), "files": files,
            "secret_keys": list(_read_kv(inst_dir / "secrets.env"))}


def _write_instance_settings(new_dir: Path, new: str, port: int, settings: dict, origin: str) -> None:
    """Write a bmp-local instance folder for `new` on `port` from stored settings, with new passwords."""
    import base64
    stamp = dt.datetime.now().isoformat(timespec="seconds")
    env = dict(settings["env"])
    host_dir = env.get("BMP_INSTANCE_DIR", "").rstrip("/")
    env.update({"BMP_INSTANCE": new, "BMP_PORT": str(port), "BMP_DIRECT_PORT": str(port),
                "BMP_INSTANCE_DIR": (host_dir.rsplit("/", 1)[0] + "/" + new) if "/" in host_dir else str(new_dir)})
    _write_kv(new_dir / ".env", env, f"Instance {new} - {origin} by Local BMP Management {stamp}")
    text = settings.get("files", {}).get("bmp.env")
    if text is not None:
        (new_dir / "bmp.env").write_text(text, encoding="utf-8", newline="\n")
    secrets = {k: _new_secret() for k in settings.get("secret_keys", []) if re.fullmatch(r"[A-Z0-9_]+", k)}
    if "AICHAT_KEY" in secrets:
        secrets["AICHAT_KEY"] = base64.b64encode(os.urandom(32)).decode()
    _write_kv(new_dir / "secrets.env", secrets,
              f"Instance {new} - passwords made by Local BMP Management. Local only; never share, never commit.")


def _any_compose_dir() -> Path | None:
    for inst in discover().values():
        _, compose_dir = _memory_setup(inst)
        if compose_dir:
            return compose_dir
    return None


def do_save_base(job: dict, inst: dict, note: str) -> None:
    inst_dir, _ = _memory_setup(inst)
    meta = do_backup(job, inst, note or f"Base installation from {inst['name']}", kind="base")
    meta["settings"] = _instance_settings(inst_dir)
    meta["base_from"] = inst["name"]
    _write_meta(_meta_path(meta["group"], meta["id"]), meta)
    _log(job, f"Saved as a base installation (version {inst['version']}, settings of {inst['name']}).")


def do_new_from_base(job: dict, meta: dict, data_path: Path, new: str, port: int) -> None:
    compose_dir = _any_compose_dir()
    if not compose_dir:
        raise RuntimeError("bmp-local's compose files are not available to the app")
    settings = meta["settings"]
    tag = settings["env"].get("BMP_VERSION", "")
    if not any(i["tag"] == tag for i in _local_images()):
        raise RuntimeError(f"BMP {tag} is not on this PC; get it with bmp_local.py up --version {tag}")
    new_dir = BMP_LOCAL_DIR / "instances" / new
    created = False
    try:
        new_dir.mkdir(parents=True)  # fails if it exists: then nothing of ours to clean up
        created = True
        _write_instance_settings(new_dir, new, port, settings, f"made from base {meta['group']}/{meta['id']}")
        _log(job, f"Settings for {new} written (port {port}, BMP {tag}, memory and toggles of the base).")
        if _compose(job, new, new_dir, compose_dir, "up", "--no-start", "--no-deps", "bmp") != 0:
            raise RuntimeError("docker compose could not create the new instance")
        new_volume = f"{new}_bmp-data"
        _log(job, f"Unpacking the base into {new_volume} ...")
        _run_helper(job,
                    "set -e; find /dst -mindepth 1 -delete; "
                    f"tar xzf /backups/{meta['group']}/{meta['id']}.tar.gz -C /dst; "
                    'chown -R 101:101 /dst; echo "Unpacked $(du -sh /dst | cut -f1)."',
                    {new_volume: {"bind": "/dst", "mode": "rw"}, BACKUP_VOLUME: {"bind": "/backups", "mode": "ro"}})
        container = client.containers.get(_get_instance(new)["container_id"])
        since = int(time.time()) - 1
        _start(job, container)
        _wait_ready(job, container, timeout=1800, since=since)
        _log(job, f"{new} runs on http://localhost:{port}/CorpoWebserver/")
    except Exception:
        if created:
            _log(job, f"Cleaning up the half-made {new} ...")
            try:
                _compose(job, new, new_dir, compose_dir, "down", "-v")
            except Exception:  # noqa: BLE001 - best effort
                pass
            shutil.rmtree(new_dir, ignore_errors=True)
        raise


def do_duplicate(job: dict, src: dict, new: str, port: int) -> None:
    src_dir, compose_dir = _memory_setup(src)
    src_lock = _instance_lock(src["name"])
    if not src_lock.acquire(timeout=2):
        raise RuntimeError(f"a job is running on {src['name']}")
    new_dir = BMP_LOCAL_DIR / "instances" / new
    created = False
    try:
        # 1. Settings, as bmp-local would have written them for the new name and port.
        new_dir.mkdir(parents=True)  # fails if it exists: then nothing of ours to clean up
        created = True
        _write_instance_settings(new_dir, new, port, _instance_settings(src_dir), f"copied from {src['name']}")
        _log(job, f"Settings for {new} written (port {port}, same version, memory and toggles as {src['name']}).")

        # 2. Container and volume, not started yet.
        if _compose(job, new, new_dir, compose_dir, "up", "--no-start", "--no-deps", "bmp") != 0:
            raise RuntimeError("docker compose could not create the new instance")
        new_volume = f"{new}_bmp-data"

        # 3. Data: the source stops while its volume is copied, as for a backup.
        container = _stop(job, src)
        try:
            _log(job, f"Copying the data of {src['volume']} into {new_volume} ...")
            _run_helper(job, "set -e; cp -a /src/. /dst/; echo \"Copied $(du -sh /dst | cut -f1).\"",
                        {src["volume"]: {"bind": "/src", "mode": "ro"}, new_volume: {"bind": "/dst", "mode": "rw"}})
        finally:
            if src["status"] == "running":
                _start(job, container)

        # 4. Start the copy.
        new_inst = _get_instance(new)
        new_container = client.containers.get(new_inst["container_id"])
        since = int(time.time()) - 1
        _start(job, new_container)
        _wait_ready(job, new_container, timeout=1800, since=since)
        _log(job, f"{new} runs on http://localhost:{port}/CorpoWebserver/")
    except Exception:
        if created:
            _log(job, f"Cleaning up the half-made {new} ...")
            try:
                _compose(job, new, new_dir, compose_dir, "down", "-v")
            except Exception:  # noqa: BLE001 - best effort
                pass
            shutil.rmtree(new_dir, ignore_errors=True)
        raise
    finally:
        src_lock.release()


def do_remove(job: dict, inst: dict) -> None:
    inst_dir, compose_dir = _memory_setup(inst)
    _log(job, f"Backup of {inst['name']} before it is removed.")
    safety = do_backup(job, inst, f"{inst['name']} before it was removed", kind="auto", restart=False)
    _log(job, f"Removing containers and volumes of {inst['name']} ...")
    if _compose(job, inst["project"], inst_dir, compose_dir, "--profile", "*", "down", "-v") != 0:
        raise RuntimeError(f"docker compose down failed; {inst['name']} is stopped but not removed")
    shutil.rmtree(inst_dir)
    _log(job, f"Removed {inst['name']} and its bmp-local folder. Its data is in backup "
              f"{safety['group']}/{safety['id']}.")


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


class DuplicateRequest(BaseModel):
    new_name: str
    port: int


class RemoveRequest(BaseModel):
    confirm: str


def _duplicable(inst: dict) -> str | None:
    """Why this instance cannot be duplicated, or None."""
    if not _memory_setup(inst)[0]:
        return "this instance was not started by bmp-local"
    if _bmp_modules(inst):
        return "only instances without modules (BMP alone) can be duplicated"
    return None


@app.get("/api/instances/{name}/duplicate-defaults")
def api_duplicate_defaults(name: str):
    inst = _get_instance(_check_name(name, "instance"))
    base = re.sub(r"[^a-z0-9_-]", "-", inst["name"].lower())[:34]
    new, n = f"{base}-copy", 2
    while _name_taken(new):
        new, n = f"{base}-copy{n}", n + 1
    used, port = _used_ports(), 8080
    while port in used:
        port += 1
    return {"new_name": new, "port": port, "reason": _duplicable(inst)}


@app.post("/api/instances/{name}/duplicate")
def api_duplicate(name: str, req: DuplicateRequest):
    src = _get_instance(_check_name(name, "instance"))
    why = _duplicable(src)
    if why:
        raise HTTPException(400, f"Cannot duplicate: {why}.")
    new = req.new_name.strip()
    if not INSTANCE_NAME_RE.match(new):
        raise HTTPException(400, "Name: lower-case letters, digits, - and _ only (bmp-local's rule), at most 41.")
    taken = _name_taken(new)
    if taken:
        raise HTTPException(409, f"Cannot use {new}: {taken}.")
    if not 1024 < req.port < 65536:
        raise HTTPException(400, "Port must be between 1025 and 65535.")
    if req.port in _used_ports():
        raise HTTPException(409, f"Port {req.port} is already used by a container or another instance.")
    if _instance_lock(src["name"]).locked():
        raise HTTPException(409, f"A job is running on {src['name']}.")
    return _start_job("duplicate", new, f"Duplicate {src['name']} as {new}", do_duplicate, src, new, req.port)


class BaseRequest(BaseModel):
    note: str = ""


class NewInstanceRequest(BaseModel):
    base_group: str
    base_id: str
    new_name: str
    port: int


@app.post("/api/instances/{name}/base")
def api_save_base(name: str, req: BaseRequest):
    inst = _get_instance(_check_name(name, "instance"))
    why = _duplicable(inst)
    if why:
        raise HTTPException(400, f"Cannot save as a base installation: {why}.")
    return _start_job("base", inst["name"], f"Save {inst['name']} as base installation", do_save_base,
                      inst, req.note.strip()[:500])


@app.get("/api/bases")
def api_bases():
    used, port = _used_ports(), 8080
    while port in used:
        port += 1
    n, new = 1, "bmp-new"
    while _name_taken(new):
        n, new = n + 1, f"bmp-new{n}"
    images = {i["tag"] for i in _local_images()}
    bases = [b for b in list_backups() if b.get("kind") == "base" and b.get("settings")]
    for b in bases:
        tag = b["settings"]["env"].get("BMP_VERSION", "")
        b["image_here"] = tag in images
        b.pop("settings", None)  # not needed by the page
    return {"bases": bases, "new_name": new, "port": port}


@app.post("/api/instances-new")
def api_new_instance(req: NewInstanceRequest):
    meta, data_path, _ = _load(req.base_group, req.base_id)
    if meta.get("kind") != "base" or not meta.get("settings"):
        raise HTTPException(400, "That backup is not a base installation.")
    new = req.new_name.strip()
    if not INSTANCE_NAME_RE.match(new):
        raise HTTPException(400, "Name: lower-case letters, digits, - and _ only (bmp-local's rule), at most 41.")
    taken = _name_taken(new)
    if taken:
        raise HTTPException(409, f"Cannot use {new}: {taken}.")
    if not 1024 < req.port < 65536:
        raise HTTPException(400, "Port must be between 1025 and 65535.")
    if req.port in _used_ports():
        raise HTTPException(409, f"Port {req.port} is already used by a container or another instance.")
    return _start_job("new", new, f"New instance {new} from base", do_new_from_base, meta, data_path, new, req.port)


class ResetAdminRequest(BaseModel):
    new: str


BMP_API_VERSION = "1.1.1"
PW_RE = re.compile(r"^[^\r\n]{8,128}$")


def _bmp_http(port: str, path: str, data: bytes, headers: dict) -> tuple[int, bytes]:
    """POST to an instance through its published port on this PC (from this container)."""
    import urllib.error
    import urllib.request
    req = urllib.request.Request(f"http://host.docker.internal:{port}{path}", data=data, headers=headers,
                                 method="POST")
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except (urllib.error.URLError, OSError) as e:
        raise HTTPException(502, f"Could not reach BMP on port {port}: {e}")


@app.post("/api/instances/{name}/reset-admin")
def api_reset_admin(name: str, req: ResetAdminRequest):
    """Reset the BMP admin user's password without knowing the old one, through BMP's own control endpoint
    (/sys/control command=reset, which Corporater's hosting uses). It also unlocks the admin user.
    The password goes in the request body only; it is never logged or stored."""
    from urllib.parse import urlencode
    inst = _get_instance(_check_name(name, "instance"))
    if not PW_RE.match(req.new):
        raise HTTPException(400, "New password: 8-128 characters, no line breaks.")
    if inst["status"] != "running" or not inst.get("port"):
        raise HTTPException(409, f"{inst['name']} must be running.")
    container = client.containers.get(inst["container_id"])
    since = int(time.time()) - 1
    body = urlencode({"command": "reset", "referrer": "merlin", "password": req.new}).encode()
    code, _ = _bmp_http(inst["port"], "/sys/control", body,
                        {"Content-Type": "application/x-www-form-urlencoded"})
    # BMP answers 200 whatever happened; its log says whether the reset went through.
    lines = container.logs(since=since).decode(errors="replace").splitlines()
    done = any("Reset by POST complete" in ln for ln in lines)
    if code != 200 or not done:
        cause = next((ln.strip() for ln in lines if "Exception" in ln and "password" not in ln.lower()), "")
        if any("Error during reset" in ln for ln in lines):
            raise HTTPException(400, "BMP refused the new password; it probably does not meet BMP's password "
                                     "policy (length, digits, special characters). " + cause[:200])
        raise HTTPException(502, f"BMP did not reset the password (HTTP {code}). " + cause[:200])
    # prove it: sign in to BMP's API with the new password
    code, _ = _bmp_http(inst["port"], "/CorpoWebserver/claude-api/v1/token",
                        json.dumps({"username": "admin", "password": req.new}).encode(),
                        {"Content-Type": "application/json", "X-Bmp-Mcp-Version": BMP_API_VERSION})
    verified = code == 200
    return {"reset": True, "instance": inst["name"], "verified": verified,
            "note": "" if verified else f"Reset done, but the test sign-in answered HTTP {code}."}


@app.post("/api/instances/{name}/remove")
def api_remove(name: str, req: RemoveRequest):
    inst = _get_instance(_check_name(name, "instance"))
    if req.confirm != inst["name"]:
        raise HTTPException(400, "Type the instance name to confirm.")
    if not _memory_setup(inst)[0]:
        raise HTTPException(400, "This instance was not started by bmp-local; remove it there.")
    return _start_job("remove", inst["name"], f"Remove {inst['name']}", do_remove, inst)


# ---------------------------------------------------------------- BMP images on this PC

LOCAL_TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def _local_images() -> list[dict]:
    """bmp-internal images on this PC, with the instances whose container uses each."""
    users: dict[str, list[str]] = {}
    for inst in discover().values():
        users.setdefault(inst["version"], []).append(inst["name"])
    out = []
    # one filtered list call; images.list() would inspect every image on the PC one by one
    for img in client.api.images(filters={"reference": [f"*/{IMAGE_MATCH}", IMAGE_MATCH]}):
        created = dt.datetime.fromtimestamp(img.get("Created", 0), dt.timezone.utc).isoformat()
        for ref in img.get("RepoTags") or []:
            repo, _, tag = ref.rpartition(":")
            if repo.endswith("/" + IMAGE_MATCH) or repo == IMAGE_MATCH:
                out.append({"tag": tag, "ref": ref, "id": img["Id"], "size": img.get("Size"),
                            "created": created, "used_by": users.get(tag, [])})
    return sorted(out, key=lambda i: i.get("created") or "", reverse=True)


@app.get("/api/images")
def api_images():
    return _local_images()


@app.delete("/api/images/{tag}")
def api_image_delete(tag: str):
    if not LOCAL_TAG_RE.match(tag):
        raise HTTPException(400, "Invalid tag.")
    img = next((i for i in _local_images() if i["tag"] == tag), None)
    if not img:
        raise HTTPException(404, "No such BMP image on this PC.")
    used = [c.name for c in client.containers.list(all=True) if c.attrs["Config"].get("Image") == img["ref"]]
    if used:
        raise HTTPException(409, f"Still used by {', '.join(used)}.")
    client.images.remove(img["ref"])
    return {"deleted": img["ref"]}


# ---------------------------------------------------------------- change version

class VersionRequest(BaseModel):
    tag: str
    confirm: str


def do_change_version(job: dict, inst: dict, tag: str) -> None:
    inst_dir, compose_dir = _memory_setup(inst)
    old_tag = inst["version"]
    _log(job, f"Safety backup of {inst['name']} before moving from {old_tag} to {tag}.")
    safety = do_backup(job, inst, f"{inst['name']} on {old_tag}, before moving to {tag}", kind="auto",
                       restart=False)
    env_file = inst_dir / ".env"
    old = env_file.read_text(encoding="utf-8")
    backup = inst_dir / f".env.bak-{dt.datetime.now().strftime('%Y%m%d-%H%M%S')}"
    backup.write_text(old, encoding="utf-8")
    env_file.write_text(_set_kv_line(old, "BMP_VERSION", tag), encoding="utf-8")
    _log(job, f"BMP_VERSION set to {tag} in .env (copy of the old file: {backup.name}).")
    since = int(time.time()) - 1
    try:
        if _compose(job, inst["project"], inst_dir, compose_dir, "up", "-d", "--no-deps", "bmp") != 0:
            raise RuntimeError("docker compose could not recreate the container")
        _log(job, "BMP starts on the new version and upgrades the workspace if needed; this can take minutes.")
        new = _get_instance(inst["name"])
        _wait_ready(job, client.containers.get(new["container_id"]), timeout=3600, since=since)
        _log(job, f"{inst['name']} now runs {tag}.")
    except Exception:
        _log(job, f"Going back to {old_tag} ...")
        env_file.write_text(old, encoding="utf-8")
        _compose(job, inst["project"], inst_dir, compose_dir, "up", "-d", "--no-deps", "bmp")
        _log(job, f"{inst['name']} is back on {old_tag}. If BMP had already upgraded the workspace, restore "
                  f"{safety['group']}/{safety['id']} (auto) into it.")
        raise


@app.post("/api/instances/{name}/version")
def api_change_version(name: str, req: VersionRequest):
    inst = _get_instance(_check_name(name, "instance"))
    if req.confirm != inst["name"]:
        raise HTTPException(400, "Type the instance name to confirm.")
    if not _memory_setup(inst)[0]:
        raise HTTPException(400, "This instance was not started by bmp-local.")
    tag = req.tag.strip()
    if not LOCAL_TAG_RE.match(tag) or not any(i["tag"] == tag for i in _local_images()):
        raise HTTPException(400, f"{tag} is not on this PC. Pull it first.")
    if tag == inst["version"]:
        raise HTTPException(400, f"{inst['name']} already runs {tag}.")
    return _start_job("version", inst["name"], f"Move {inst['name']} to {tag}", do_change_version, inst, tag)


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
