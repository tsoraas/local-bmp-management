# BMP Backup Manager

A small web app for backing up and restoring the local BMP instances that run in Docker
(the ones started with bmp-local, e.g. `deployment-dev` and `deployment-qa`).

Open http://localhost:8096

## Start and stop

```
docker compose up -d --build   # start (or rebuild after a change)
docker compose down            # stop; backups stay in the bmp-backups volume
```

## What it does

- **Finds instances by itself.** Every container running a `bmp-internal` image whose
  `/home/corpo/BMP/CorporaterData` is on a named volume. New bmp-local instances show up
  without any setup.
- **Backup.** Stops BMP, packs the data volume into `bmp-backups/<instance>/<UTC time>.tar.gz`
  with a short-lived `alpine` container, starts BMP again. BMP is down for a few seconds.
  A `.json` file next to each backup holds the note, BMP image version and size.
- **Restore** into the same instance or another one. You type the target name to confirm.
  The app first takes a safety backup of the target (marked "auto"), then empties the volume,
  unpacks the backup, keeps the original file owner and starts BMP. It warns when the backup
  came from a different BMP version than the target runs.
- **Download / upload** backups, with a progress bar. Two file types are accepted:
  - **Volume backup** (`.tar.gz`, made by this app): must contain a `default.space` folder at the
    top and nothing that points outside it.
  - **BMP workspace backup** (`.corpobackup`, made by BMP itself, e.g. from a customer or another
    server). The BMP version is read from the `_vX.Y.Z` part of the file name.
- **Restoring a `.corpobackup`**: after the safety backup, the app copies the file into the target's
  `CorporaterData/backup` folder, asks BMP to restore it (`/sys/control?command=restore&file=...`
  on BMP's own port, from inside the container), then restarts BMP so it opens the workspace.
  BMP upgrades an older workspace on that start. If BMP logs "Could not start", the job fails
  with BMP's reason; restore the (auto) backup into the instance to get its data back.
- **Notes** on each backup, editable later.

Only one job runs per instance at a time. The job log is kept in memory (lost on restart of
the app; the backups are not).

## Limits

- Only the BMP data volume is backed up. Instances started with extra modules (MySQL,
  RabbitMQ, activity log) have more volumes that are not included yet.
- No sign-in. The port is bound to 127.0.0.1 because the app controls Docker through the
  socket; do not expose it.
- No scheduled backups yet.
- Very old workspaces may not upgrade: a 5.2.3 `.corpobackup` failed to start on a master build
  with a `CollisionException` on `Scenario.view` during BMP's upgrade (BMP issue, not this app).
- BMP's `/sys/control` answers without sign-in on its own port. bmp-local binds that port to
  127.0.0.1, so only this PC can reach it.

## Where the backups are

In the Docker volume `bmp-backups`. To copy them all out:

```
docker run --rm -v bmp-backups:/b -v "%cd%":/out alpine cp -r /b /out/bmp-backups
```

## Files

- `app/main.py` – API (FastAPI) and backup/restore logic
- `app/static/index.html` – the page
- `docker-compose.yml`, `Dockerfile`, `requirements.txt`
