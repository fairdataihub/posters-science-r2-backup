# Bunny Storage → R2 backup

[`scripts/s3_backup.ts`](./scripts/s3_backup.ts) takes a daily snapshot of a Bunny Storage zone into a Cloudflare R2 bucket. It can also be run by hand. [`scripts/s3_restore.ts`](./scripts/s3_restore.ts) downloads a snapshot back.

Each snapshot is a **complete list** of every file in the storage zone as it was that day. Each version of a file is stored only once, however many snapshots include it. A daily run only uploads files that are new or changed. This keeps R2 storage close to the size of the zone itself and needs very few billable R2 operations.

## Layout in R2

```text
objects/
  images/team/photo.jpg@20261007T101500.000Z-48213   ← one version of a file
  images/team/photo.jpg@20261103T091200.000Z-50117   ← a later version
snapshots/
  2026-10-07.json        ← the snapshot for that day
  2026-10-08.json
```

A snapshot file (a manifest) maps every path in the zone to the stored version it had that day:

```json
{
  "format": 2,
  "date": "2026-10-08",
  "objects": 34543,
  "bytes": 11843823765,
  "basedOn": "2026-10-07",
  "uploaded": 2,
  "reused": 34541,
  ...
  "files": {
    "images/team/photo.jpg": {"object":"objects/images/team/photo.jpg@20261007T101500.000Z-48213","size":48213,"lastModified":"2026-10-07T10:15:00.000Z","etag":"…"}
  }
}
```

The manifest is written only after every file it lists is stored, so if it exists, the snapshot is complete. `uploaded` counts files that are new or changed since `basedOn`. `reused` counts files that point at a version an earlier snapshot already stored.

Version names are made from the file's modification time on Bunny and its size. Versions carried over from the old layout (see [Migration](#migration-from-the-old-layout)) are named after their ETag instead, e.g. `photo.jpg@e3b0c44…`.

## How a run works

1. List every file in the Bunny Storage zone. If the zone is empty, stop with an error so an empty snapshot can't push out good ones (`--allow-empty` overrides this).
2. Read every manifest in R2, and list the stored versions under `objects/`.
3. For each file on Bunny:
   - **Unchanged since the previous snapshot:** point at the version that snapshot uses. Nothing is copied or uploaded.
   - **New or changed:** download it from Bunny into a new version under `objects/`.
4. Write `snapshots/<today>.json` if every file succeeded.
5. Delete manifests that fall outside the retention policy, then delete stored versions that no manifest points to.

Bunny is only ever read, never written. Use the storage zone's **read-only password**.

## Updated files

A file counts as changed if its size differs from the previous snapshot's entry, or if Bunny's last-modified time is later than the entry's `lastModified`. A changed file is stored as a new version next to the old one.

**Stored versions are never overwritten.** Snapshots taken before an edit keep pointing at the old version. To get it back, restore from a snapshot taken before the change.

## Deleted files

A file deleted from Bunny simply isn't in the next manifest. Its stored version stays as long as an earlier, still-kept snapshot points at it:

- With the defaults, a deleted file can be recovered from the daily snapshots for 30 days after the deletion.
- After that, the monthly snapshots still hold it for up to 12 months, as long as it existed on the day of a monthly snapshot (the last snapshot of each month).

Deleting everything on Bunny doesn't create an empty snapshot: the run refuses and fails instead (see step 1 above).

## Retention

After each run, the script keeps:

- **Daily:** the `KEEP_DAILY` (30) most recent complete snapshots.
- **Monthly:** the latest complete snapshot of each of the `KEEP_MONTHLY` (12) most recent months.

Other manifests are deleted. Then any stored file version that no remaining manifest points to is deleted, unless it was written in the last 24 hours (it may belong to a run that failed and will be resumed).

Retention counts **complete snapshots**, not calendar days. If the backup fails for a week, nothing is pruned during that week, so a broken backup can't age out the good snapshots.

On 2026-10-08, with a year of daily snapshots, the 40 kept would be:

```text
monthly: 2025-11-30, 2025-12-31, 2026-01-31 … 2026-08-31     (10)
daily:   2026-09-09 … 2026-10-08                             (30, includes Sep 30 and today)
```

## Failures and resuming

- Bunny limits S3 requests to 500 per second and replies with `SlowDown` when that's exceeded. Throttled and transient errors are retried up to 6 times with backoff.
- A file that still fails is logged as `FAILED <key>`. The run carries on but doesn't write today's manifest, and it exits with code 1.
- Re-running on the same day **resumes**: versions stored by the failed run are reused and only the missing files are downloaded. If today's manifest already exists, a rerun builds on it and only picks up changes made since.
- If the snapshot is never completed, the next day's run builds on the last _complete_ snapshot. Versions the failed run stored are reused if they still match, otherwise they are cleaned up after 24 hours.

## Running it

The scripts read their settings from environment variables, all listed in [`.env.example`](./.env.example). They don't load `.env` by themselves, so pass them in from Doppler or with Node's `--env-file` flag:

```sh
# Show what would be downloaded, migrated and pruned
doppler run -- pnpm scripts:s3_backup --dry-run
pnpm tsx --env-file=.env scripts/s3_backup.ts --dry-run

# Take today's snapshot
doppler run -- pnpm scripts:s3_backup
```

| Variable                                    | Description                                                         |
| ------------------------------------------- | ------------------------------------------------------------------- |
| `BUNNY_ENDPOINT`                            | Bunny S3 endpoint, `https://<region>-s3.storage.bunnycdn.com`       |
| `BUNNY_BUCKET`                              | Storage zone name                                                   |
| `BUNNY_ACCESS_KEY_ID`                       | Storage zone name (Bunny uses it as the key ID)                     |
| `BUNNY_SECRET_ACCESS_KEY`                   | Storage zone **read-only** password                                 |
| `BUNNY_REGION`                              | Bunny region code, e.g. `la`, `de`, `ny`                            |
| `R2_ENDPOINT`                               | `https://<account_id>.r2.cloudflarestorage.com`                     |
| `R2_BUCKET`                                 | R2 bucket name                                                      |
| `R2_ACCESS_KEY_ID` / `R2_SECRET_ACCESS_KEY` | R2 API token with **Object Read & Write** on the bucket             |
| `R2_REGION`                                 | `auto`                                                              |
| `SNAPSHOT_PREFIX`                           | Folder for manifests in R2 (default `snapshots/`)                   |
| `OBJECTS_PREFIX`                            | Folder for stored file versions in R2 (default `objects/`)          |
| `KEEP_DAILY`                                | Most recent snapshots to keep (default 30)                          |
| `KEEP_MONTHLY`                              | Months to keep the last snapshot of each month for (default 12)     |
| `CONCURRENCY`                               | Parallel downloads from Bunny (default 8)                           |
| `COPY_CONCURRENCY`                          | Parallel copies inside R2 when migrating the old layout (default 64) |

Each zone needs its own bucket, or at least its own `SNAPSHOT_PREFIX` and `OBJECTS_PREFIX`. Cleanup deletes any version under `OBJECTS_PREFIX` that its own manifests don't point to.

## Restoring

Download a snapshot into a local folder with every file at its original path, then upload that folder to Bunny with the storage zone's full-access password:

```sh
# Which snapshots exist
doppler run -- pnpm scripts:s3_restore --list

# The newest snapshot, into ./restore-<date>/
doppler run -- pnpm scripts:s3_restore

# A given date, only part of the zone, into a chosen folder
doppler run -- pnpm scripts:s3_restore --date 2026-10-08 --only images/team/ --out ./restore

# Then, for example
rclone copy ./restore-2026-10-08/ bunny:<storage-zone>/
```

Use `rclone sync` instead of `copy` to also remove files that weren't in the snapshot. The restore checks each file's size, and skips files already in the folder with the right size, so an interrupted restore can simply be run again.

**A single file by hand:** open `snapshots/<date>.json` in the R2 dashboard, find the file's path under `files`, and download the `object` it names. Remove the `@…` suffix from the name.

## Migration from the old layout

Earlier versions of this script stored a full copy of the zone in `snapshots/<date>/` every day. The first run of this version converts those automatically:

1. For each old snapshot that retention keeps, oldest first, every file is copied into `objects/` once per distinct version (same path and same ETag means same contents), and `snapshots/<date>.json` is rewritten as a manifest.
2. The old `snapshots/<date>/` folder is deleted once its manifest is written. Old snapshots outside retention, and folders that never completed, are just deleted.

If a copy fails, that snapshot is left in the old layout untouched, the run exits with code 1, and the next run tries again. Run with `--dry-run` first to see what it will do.
