# Backups

```sh
systole backup systole-copy.db
```

This downloads a copy of the whole database from the running server (from 0.3.0, not released yet). Jobs go on meanwhile. The copy has every job that was confirmed before the backup began, and is checked before it is sent. It is an ordinary Systole database in one file.

The command needs the server's own `SYSTOLE_TOKEN`, so start the server with one. An app's token can't take a backup. Set `SYSTOLE_URL` for a server elsewhere. The file gets its name only once all of it is on the disk, and an existing one is left alone unless you add `--force`.

In Docker, make the copy inside the container and take it out:

```sh
docker exec systole /systole backup /data/copy.db --force
docker cp systole:/data/copy.db .
```

`/data/copy.db` stays in the volume until the next one replaces it, so the volume needs room for it as well.

**A backup holds everything:** payloads, results, webhook secrets and the URLs of alerts, as plain text. Encrypt it before it leaves your machines.

### What stays after deleting

Systole deletes jobs after a while, and can [redact](design.md#redacted-jobs) them sooner. SQLite only marks that space as free. Until it is used again, old payloads can still be read from `systole.db` and `systole.db-wal`, and a backup copies them too. A backup from before the job was redacted has it whole, so also decide how long you keep backups.

To remove what is left from the file, stop the server and run:

```sh
sqlite3 systole.db VACUUM
```

This writes the database anew and needs as much free space again. It does not erase the old blocks of the disk itself: for that, use an encrypted disk.

## Every night

Save this as `/usr/local/bin/systole-backup`:

```sh
#!/bin/sh
set -eu
umask 077
PATH=/usr/local/bin:/usr/bin:/bin
export SYSTOLE_TOKEN="$(cat /etc/systole/token)"
cd /var/backups/systole
file="systole-$(date +%F).db"
systole backup --force "$file"
rclone copyto "$file" "offsite:systole/$file"
find . -name 'systole-*.db*' -mtime +14 -delete
```

and run it from cron:

```text
15 3 * * * /usr/local/bin/systole-backup
```

Cron knows few folders, so `PATH` has to name the ones with `systole` and `rclone`. `rclone` stands for whatever copies files to your other storage. Keep a copy on another machine: a disk that breaks takes its backups with it. The script stops at the first step that fails, so old copies are deleted only after a new one has arrived.

`systole_backups_total{result="ok"}` counts the backups that were sent, for an [alert](metrics.md#alerts) when there was none for a day.

## Restore

1. Stop the workers and the server.
2. Move **all** files of the old database away, as many of these as there are: `systole.db`, `systole.db-wal`, `systole.db-shm` and `systole.db.lock`. An old `-wal` beside a restored file would damage it.
3. Copy the backup to `systole.db`, owned by the user that runs the server.
4. Start the server, then the workers.

The server is then where it was when the backup was made:

- Jobs added since are gone. Add them again if you know them from elsewhere.
- Jobs completed since run again. So do the ones that were running.
- New jobs get the ids of the lost ones. An id that your app saved after the backup can now mean another job.
- App tokens, pauses and limits are the old ones too. Remove again what you have removed since.

To look into a copy, use `sqlite3 -readonly copy.db 'PRAGMA integrity_check'`. It can leave an empty `copy.db-wal` and a `copy.db-shm`, which you can delete. Don't start a server on it just to look: that server would run its schedules and send its webhooks.

## What you can lose

Systole keeps its data on one machine. A crash or a power cut loses no confirmed job. A broken disk or a lost machine loses everything since the last copy that lies elsewhere. With a copy each night that is up to a day, so take one more often if that is too much. A small database takes well under a second.

## Room and time

The server first makes the copy beside its database. It needs free space for the database, twice its log (`-wal`) and 64 MiB more, and says so at once if there is less. If you save the backup on the same disk, that takes the size of the database once more. The copy has no name while it is sent, so its space is free again when the download ends or breaks off. The next start removes what a crash leaves.

If other data fills the disk meanwhile and less than 64 MiB is left, the server breaks the backup off, so that jobs keep their room.

While the files are copied, the log can't be folded into the database, and grows. If it passes 512 MiB, the backup gives up and jobs go on. Try again when there is less to do.

Only one backup runs at a time. The first byte comes after the copy is made and checked, which takes a while for a large database. A proxy in between needs a long enough read timeout. Without the command line it is `GET /v1/backup`: `curl --fail` notices a download that was cut off, but still leaves the part it got.

## Other ways

- **Disk snapshots** work if they are atomic, that is, if they catch the database and its `-wal` at the same instant. LVM, ZFS, Btrfs and the snapshots of cloud disks do. A restored one is like a machine after a power cut.
- **Copying the files with `cp` or `rsync`** works only while the server is stopped. Beside a running server the copy can be damaged without any sign of it.
- **`sqlite3 systole.db .backup`** on the same machine reads the database safely too.
- **Litestream** and other tools that add tables of their own to the database don't work. The server goes on, but refuses to start again, because it only opens files whose every table it knows. If that happened, stop the tool and remove its tables: `sqlite3 systole.db 'DROP TABLE _litestream_seq; DROP TABLE _litestream_lock'`.
