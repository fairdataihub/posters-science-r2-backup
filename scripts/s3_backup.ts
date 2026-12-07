/**
 * Take a dated snapshot of one S3-compatible bucket in another
 * (e.g. Bunny Storage -> Cloudflare R2), then prune old snapshots.
 *
 * - Each version of a file is stored once, at `<OBJECTS_PREFIX><key>@<version>`.
 * - A snapshot is `<SNAPSHOT_PREFIX><YYYY-MM-DD>.json`: a manifest mapping every
 *   file in the source to its stored copy. It is written only once every file
 *   is stored, so a manifest always describes a complete snapshot.
 * - Files unchanged since the previous snapshot reuse its stored copy; only new
 *   or changed files are downloaded from the source.
 * - Keeps the newest KEEP_DAILY snapshots, plus the newest snapshot of each of
 *   the last KEEP_MONTHLY months. Other manifests are deleted, then stored
 *   copies that no remaining manifest refers to.
 * - Snapshots in the old layout (a full copy in `<SNAPSHOT_PREFIX><date>/`) are
 *   converted to manifests, then their folders are deleted.
 *
 * Usage:
 *   pnpm scripts:s3_backup [--dry-run] [--allow-empty]
 *
 * Environment variables:
 *   BUNNY_ENDPOINT, BUNNY_BUCKET, BUNNY_ACCESS_KEY_ID, BUNNY_SECRET_ACCESS_KEY, BUNNY_REGION?
 *   R2_ENDPOINT, R2_BUCKET, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_REGION?
 *   SNAPSHOT_PREFIX?  where manifests live in the destination (default "snapshots/")
 *   OBJECTS_PREFIX?   where stored copies live in the destination (default "objects/")
 *   KEEP_DAILY?       number of most recent snapshots to keep (default 30)
 *   KEEP_MONTHLY?     number of months to keep a monthly snapshot for (default 12)
 *   CONCURRENCY?      parallel downloads from the source (default 8)
 *   COPY_CONCURRENCY? parallel copies inside the destination (default 64)
 */
import {
  CopyObjectCommand,
  DeleteObjectsCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3';
import { Upload } from '@aws-sdk/lib-storage';
import type { Readable } from 'stream';
import {
  OBJECTS_PREFIX,
  SNAPSHOT_PREFIX,
  createClient,
  formatBytes,
  getJson,
  isManifest,
  listObjects,
  listSnapshotDates,
  manifestKey,
  requireEnv,
  runPool,
  serializeManifest,
  stripEtag,
  type Manifest,
  type ManifestEntry,
  type ObjectInfo,
} from './s3_common';

const DRY_RUN = process.argv.includes(`--dry-run`);
const ALLOW_EMPTY = process.argv.includes(`--allow-empty`);

const KEEP_DAILY = Number(process.env.KEEP_DAILY) || 30;
const KEEP_MONTHLY = Number(process.env.KEEP_MONTHLY) || 12;
const CONCURRENCY = Number(process.env.CONCURRENCY) || 8;
// Copies stay inside R2 and don't count against Bunny's rate limit
const COPY_CONCURRENCY = Number(process.env.COPY_CONCURRENCY) || 64;

// Unreferenced copies younger than this are left alone: they may belong to a
// run that is still going or that failed and will be resumed
const GC_GRACE_MS = 24 * 60 * 60 * 1000;

/** Old-layout `<date>.json` completion marker. */
interface LegacyMarker {
  source?: string;
  copiedFrom?: string | null;
  copied?: number;
  downloaded?: number;
  vanished?: string[];
  completedAt?: string;
}

function versionedKey(key: string, version: string): string {
  return `${OBJECTS_PREFIX}${key}@${version}`;
}

/** Version id for a source file: its modification time and size. */
function sourceVersion(info: ObjectInfo): string {
  return `${info.lastModified.toISOString().replace(/[-:]/g, ``)}-${info.size}`;
}

/** Newest KEEP_DAILY snapshots + newest snapshot of each of the last KEEP_MONTHLY months. */
function selectSnapshotsToKeep(complete: string[]): Set<string> {
  const newestFirst = [...complete].sort().reverse();
  const keep = new Set(newestFirst.slice(0, KEEP_DAILY));
  const months = new Set<string>();

  for (const date of newestFirst) {
    const month = date.slice(0, 7);
    if (months.has(month)) continue;
    if (months.size >= KEEP_MONTHLY) break;
    months.add(month);
    keep.add(date);
  }

  return keep;
}

async function deleteKeys(
  client: S3Client,
  bucket: string,
  keys: string[],
): Promise<void> {
  const batches: string[][] = [];
  for (let i = 0; i < keys.length; i += 1000) {
    batches.push(keys.slice(i, i + 1000));
  }
  await runPool(batches, 8, async (batch) => {
    const res = await client.send(
      new DeleteObjectsCommand({
        Bucket: bucket,
        Delete: { Objects: batch.map((Key) => ({ Key })), Quiet: true },
      }),
    );
    if (res.Errors?.length) {
      throw new Error(
        `Failed to delete ${res.Errors.length} objects, e.g. ${res.Errors[0].Key}: ${res.Errors[0].Message}`,
      );
    }
  });
}

/** True if an S3 error means the object does not exist. */
function isNotFound(error: unknown): boolean {
  const e = error as { name?: string; $metadata?: { httpStatusCode?: number } };
  return (
    e?.name === `NoSuchKey` ||
    e?.name === `NotFound` ||
    e?.$metadata?.httpStatusCode === 404
  );
}

function copySource(bucket: string, key: string): string {
  return `${bucket}/${encodeURIComponent(key).replace(/%2F/g, `/`)}`;
}

function sumSizes(files: Record<string, ManifestEntry>): number {
  return Object.values(files).reduce((sum, entry) => sum + entry.size, 0);
}

async function main() {
  // Uploads of downloaded files can use several parts each
  const src = createClient(`BUNNY`, CONCURRENCY * 2);
  const dst = createClient(`R2`, COPY_CONCURRENCY + CONCURRENCY * 4);
  const srcBucket = requireEnv(`BUNNY_BUCKET`);
  const dstBucket = requireEnv(`R2_BUCKET`);
  const today = new Date().toISOString().slice(0, 10);
  const failures: string[] = [];

  console.log(`Listing source ${srcBucket}...`);
  const srcObjects = await listObjects(src, srcBucket);
  if (srcObjects.size === 0 && !ALLOW_EMPTY) {
    throw new Error(
      `Source bucket is empty; refusing to snapshot (pass --allow-empty to override)`,
    );
  }

  console.log(`Listing snapshots and stored copies in ${dstBucket}...`);
  const { manifests: manifestDates, folders } = await listSnapshotDates(
    dst,
    dstBucket,
  );
  // Stored copies, keyed by their full key
  const stored = new Map<string, ObjectInfo>();
  for (const [key, info] of await listObjects(dst, dstBucket, OBJECTS_PREFIX)) {
    stored.set(OBJECTS_PREFIX + key, info);
  }

  const snapshots = new Map<string, Manifest>();
  const legacy = new Map<string, LegacyMarker>();
  await runPool(manifestDates, 4, async (date) => {
    const value = await getJson<unknown>(dst, dstBucket, manifestKey(date));
    if (isManifest(value)) snapshots.set(date, value);
    else legacy.set(date, value as LegacyMarker);
  });

  // ---- Convert old-layout snapshots (full copy per date) to manifests ----

  // Decide without today's snapshot, so a failed run can't push out good ones
  const keepLegacy = selectSnapshotsToKeep([...snapshots.keys(), ...legacy.keys()]);
  // Old-layout snapshots that should be kept but couldn't be converted
  const unconverted = new Set<string>();

  for (const date of [...legacy.keys()].sort()) {
    if (!keepLegacy.has(date)) continue;
    const marker = legacy.get(date)!;
    const prefix = `${SNAPSHOT_PREFIX}${date}/`;
    const files = await listObjects(dst, dstBucket, prefix);
    const entries: Record<string, ManifestEntry> = {};
    const toCopy: [from: string, to: string, info: ObjectInfo][] = [];

    for (const [key, info] of files) {
      // Same file and ETag means same contents, so each version is copied once
      const version = info.etag
        ? `e${info.etag}`
        : `${info.lastModified.getTime()}-${info.size}`;
      const object = versionedKey(key, version);
      entries[key] = {
        object,
        size: info.size,
        // When this copy was written, the source file was unchanged
        lastModified: info.lastModified.toISOString(),
        etag: info.etag,
      };
      if (!stored.has(object)) {
        toCopy.push([prefix + key, object, info]);
        // Reserve it so a duplicate within this snapshot isn't queued twice
        stored.set(object, { ...info, lastModified: new Date() });
      }
    }

    console.log(
      `Converting snapshot ${date}: ${files.size} files, ${toCopy.length} new copies`,
    );
    const failed: string[] = [];
    if (!DRY_RUN) {
      await runPool(toCopy, COPY_CONCURRENCY, async ([from, to]) => {
        try {
          await dst.send(
            new CopyObjectCommand({
              Bucket: dstBucket,
              CopySource: copySource(dstBucket, from),
              Key: to,
            }),
          );
        } catch (error) {
          failed.push(from);
          stored.delete(to);
          console.error(`FAILED converting ${from}:`, (error as Error).message);
        }
      });
    }
    if (failed.length) {
      failures.push(...failed);
      unconverted.add(date);
      continue;
    }

    const manifest: Manifest = {
      format: 2,
      date,
      source: marker.source ?? srcBucket,
      objects: files.size,
      bytes: sumSizes(entries),
      basedOn: marker.copiedFrom ?? null,
      uploaded: marker.downloaded ?? 0,
      reused: marker.copied ?? 0,
      vanished: marker.vanished ?? [],
      completedAt: marker.completedAt ?? new Date().toISOString(),
      migratedAt: new Date().toISOString(),
      files: entries,
    };
    if (!DRY_RUN) {
      await dst.send(
        new PutObjectCommand({
          Bucket: dstBucket,
          Key: manifestKey(date),
          ContentType: `application/json`,
          Body: serializeManifest(manifest),
        }),
      );
    }
    snapshots.set(date, manifest);
    legacy.delete(date);
  }

  // Remove old-layout folders: converted, outside retention, or never completed
  for (const date of folders) {
    if (unconverted.has(date)) continue;
    const prefix = `${SNAPSHOT_PREFIX}${date}/`;
    const keys = [...(await listObjects(dst, dstBucket, prefix)).keys()].map(
      (key) => prefix + key,
    );
    const reason = snapshots.has(date)
      ? `converted`
      : legacy.has(date)
        ? `outside retention`
        : `incomplete`;
    console.log(
      `${DRY_RUN ? `Would delete` : `Deleting`} old-layout folder ${date}/ (${keys.length} files, ${reason})`,
    );
    if (!DRY_RUN) await deleteKeys(dst, dstBucket, keys);
  }
  for (const date of legacy.keys()) {
    if (unconverted.has(date)) continue;
    if (!DRY_RUN) await deleteKeys(dst, dstBucket, [manifestKey(date)]);
    legacy.delete(date);
  }

  // ---- Today's snapshot ----

  // A same-day rerun builds on today's own manifest, so it only redoes changes
  const base = [...snapshots.keys()]
    .filter((date) => date <= today)
    .sort()
    .at(-1);
  const baseFiles = base ? snapshots.get(base)!.files : {};

  const files: Record<string, ManifestEntry> = {};
  const toDownload: [key: string, object: string, info: ObjectInfo][] = [];
  let downloadBytes = 0;
  let resumed = 0;

  for (const [key, info] of srcObjects) {
    const previous = baseFiles[key];
    if (
      previous &&
      previous.size === info.size &&
      new Date(previous.lastModified) >= info.lastModified
    ) {
      if (stored.has(previous.object)) {
        files[key] = previous;
        continue;
      }
      console.warn(`MISSING ${previous.object}; downloading ${key} again`);
    }

    const object = versionedKey(key, sourceVersion(info));
    const existing = stored.get(object);
    if (existing && existing.size === info.size) {
      // Stored by an earlier run that didn't finish
      files[key] = {
        object,
        size: info.size,
        lastModified: info.lastModified.toISOString(),
        etag: existing.etag,
      };
      resumed++;
      continue;
    }

    toDownload.push([key, object, info]);
    downloadBytes += info.size;
  }

  const totalBytes = [...srcObjects.values()].reduce(
    (sum, o) => sum + o.size,
    0,
  );
  console.log(
    `Snapshot ${today}: ${srcObjects.size} files (${formatBytes(totalBytes)}) | ` +
      `unchanged since ${base ?? `-`}: ${srcObjects.size - toDownload.length - resumed} | ` +
      `already stored: ${resumed} | ` +
      `download: ${toDownload.length} (${formatBytes(downloadBytes)})`,
  );
  if (DRY_RUN) {
    for (const [key, object, info] of toDownload) {
      console.log(`  download ${key}`);
      files[key] = {
        object,
        size: info.size,
        lastModified: info.lastModified.toISOString(),
      };
    }
  }

  let done = 0;
  const downloadFailures: string[] = [];
  // Files deleted from the source between listing and download
  const vanished: string[] = [];

  const existsInSource = async (key: string): Promise<boolean> => {
    try {
      await src.send(new HeadObjectCommand({ Bucket: srcBucket, Key: key }));
      return true;
    } catch (error) {
      if (isNotFound(error)) return false;
      throw error;
    }
  };

  const download = async ([key, object, info]: (typeof toDownload)[number]) => {
    try {
      const obj = await src.send(
        new GetObjectCommand({ Bucket: srcBucket, Key: key }),
      );
      const res = await new Upload({
        client: dst,
        params: {
          Bucket: dstBucket,
          Key: object,
          Body: obj.Body as Readable,
          ContentType: obj.ContentType,
          ContentLength: info.size,
        },
      }).done();
      const etag = stripEtag(res.ETag);
      files[key] = {
        object,
        size: info.size,
        lastModified: info.lastModified.toISOString(),
        etag,
      };
      stored.set(object, { size: info.size, lastModified: new Date(), etag });
      done++;
      if (done % 100 === 0 || done === toDownload.length) {
        console.log(`[${done}/${toDownload.length}]`);
      }
    } catch (error) {
      if (isNotFound(error)) {
        // Only skip if the file is really gone. Bunny can keep listing a
        // file whose contents it can no longer serve; that must fail the run.
        if (!(await existsInSource(key))) {
          vanished.push(key);
          console.warn(`SKIPPED ${key}: deleted from source during backup`);
          return;
        }
        downloadFailures.push(key);
        console.error(
          `FAILED ${key}: listed on source but download returns 404 (file unreadable at source)`,
        );
        return;
      }
      downloadFailures.push(key);
      console.error(`FAILED ${key}:`, (error as Error).message);
    }
  };

  if (!DRY_RUN) await runPool(toDownload, CONCURRENCY, download);
  failures.push(...downloadFailures);

  if (downloadFailures.length === 0) {
    // Stats compare with the last snapshot before today, even on a rerun
    const prior = [...snapshots.keys()]
      .filter((date) => date < today)
      .sort()
      .at(-1);
    const priorFiles = prior ? snapshots.get(prior)!.files : {};
    const objects = Object.keys(files).length;
    const uploaded = Object.entries(files).filter(
      ([key, entry]) => priorFiles[key]?.object !== entry.object,
    ).length;
    const manifest: Manifest = {
      format: 2,
      date: today,
      source: srcBucket,
      objects,
      bytes: sumSizes(files),
      basedOn: prior ?? null,
      uploaded,
      reused: objects - uploaded,
      vanished,
      completedAt: new Date().toISOString(),
      files,
    };
    if (!DRY_RUN) {
      await dst.send(
        new PutObjectCommand({
          Bucket: dstBucket,
          Key: manifestKey(today),
          ContentType: `application/json`,
          Body: serializeManifest(manifest),
        }),
      );
      console.log(`Snapshot ${today} complete.`);
    }
    snapshots.set(today, manifest);
  }

  // ---- Prune old snapshots, then copies nothing refers to ----

  const keep = selectSnapshotsToKeep([...snapshots.keys()]);
  for (const date of [...snapshots.keys()].sort()) {
    if (date === today || keep.has(date)) continue;
    console.log(`${DRY_RUN ? `Would prune` : `Pruned`} snapshot ${date}`);
    if (!DRY_RUN) await deleteKeys(dst, dstBucket, [manifestKey(date)]);
    snapshots.delete(date);
  }

  if (snapshots.size > 0) {
    const referenced = new Set<string>();
    for (const manifest of [...snapshots.values(), { files }]) {
      for (const entry of Object.values(manifest.files)) {
        referenced.add(entry.object);
      }
    }
    const cutoff = Date.now() - GC_GRACE_MS;
    const garbage = [...stored].filter(
      ([key, info]) =>
        !referenced.has(key) && info.lastModified.getTime() < cutoff,
    );
    if (garbage.length) {
      const bytes = garbage.reduce((sum, [, info]) => sum + info.size, 0);
      console.log(
        `${DRY_RUN ? `Would delete` : `Deleting`} ${garbage.length} stored copies no snapshot refers to (${formatBytes(bytes)})`,
      );
      if (!DRY_RUN) {
        await deleteKeys(
          dst,
          dstBucket,
          garbage.map(([key]) => key),
        );
      }
    }
  }

  console.log(
    `Done. ${done} downloaded, ${vanished.length} vanished, ${failures.length} failed.`,
  );
  if (failures.length) process.exit(1);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
