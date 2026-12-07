/**
 * Shared helpers for scripts/s3_backup.ts and scripts/s3_restore.ts.
 */
import {
  GetObjectCommand,
  ListObjectsV2Command,
  S3Client,
} from '@aws-sdk/client-s3';

export interface ObjectInfo {
  size: number;
  lastModified: Date;
  etag?: string;
}

/** One file in a snapshot. */
export interface ManifestEntry {
  /** Full key of the stored copy in the destination bucket */
  object: string;
  size: number;
  /**
   * The file was known to be unchanged on the source as of this time. A source
   * file modified later than this (or with a different size) is a new version.
   */
  lastModified: string;
  etag?: string;
}

/** `<SNAPSHOT_PREFIX><date>.json`: a complete snapshot. */
export interface Manifest {
  format: 2;
  date: string;
  source: string;
  objects: number;
  bytes: number;
  /** Snapshot that unchanged files were carried over from */
  basedOn: string | null;
  /** Files downloaded from the source for this snapshot */
  uploaded: number;
  /** Files that point at a copy stored by an earlier snapshot */
  reused: number;
  vanished: string[];
  completedAt: string;
  migratedAt?: string;
  files: Record<string, ManifestEntry>;
}

export const SNAPSHOT_PREFIX = process.env.SNAPSHOT_PREFIX || `snapshots/`;
export const OBJECTS_PREFIX = process.env.OBJECTS_PREFIX || `objects/`;
export const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

export function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Missing env var ${name}`);
  }
  return value;
}

export function createClient(
  prefix: `BUNNY` | `R2`,
  maxSockets: number,
): S3Client {
  return new S3Client({
    // Default pool is 50 sockets; size it to the number of parallel requests
    requestHandler: { httpsAgent: { keepAlive: true, maxSockets } },
    endpoint: requireEnv(`${prefix}_ENDPOINT`),
    region: process.env[`${prefix}_REGION`] || `auto`,
    forcePathStyle: true,
    // Bunny throttles at 500 RPS with 503 SlowDown; back off and retry
    retryMode: `adaptive`,
    maxAttempts: 6,
    // Only send/validate checksums when an operation requires them
    requestChecksumCalculation: `WHEN_REQUIRED`,
    responseChecksumValidation: `WHEN_REQUIRED`,
    credentials: {
      accessKeyId: requireEnv(`${prefix}_ACCESS_KEY_ID`),
      secretAccessKey: requireEnv(`${prefix}_SECRET_ACCESS_KEY`),
    },
  });
}

export function stripEtag(etag: string | undefined): string | undefined {
  return etag?.replace(/"/g, ``) || undefined;
}

/** List objects under a prefix, keyed by path relative to that prefix. */
export async function listObjects(
  client: S3Client,
  bucket: string,
  prefix = ``,
): Promise<Map<string, ObjectInfo>> {
  const objects = new Map<string, ObjectInfo>();
  let token: string | undefined;

  do {
    const res = await client.send(
      new ListObjectsV2Command({
        Bucket: bucket,
        Prefix: prefix || undefined,
        ContinuationToken: token,
      }),
    );
    for (const obj of res.Contents ?? []) {
      if (!obj.Key || obj.Key.endsWith(`/`)) continue;
      objects.set(obj.Key.slice(prefix.length), {
        size: obj.Size ?? 0,
        lastModified: obj.LastModified ?? new Date(0),
        etag: stripEtag(obj.ETag),
      });
    }
    token = res.IsTruncated ? res.NextContinuationToken : undefined;
  } while (token);

  return objects;
}

/**
 * Dates under SNAPSHOT_PREFIX: `<date>.json` files, and `<date>/` folders
 * left by the old layout that stored a full copy per snapshot.
 */
export async function listSnapshotDates(client: S3Client, bucket: string) {
  const manifests = new Set<string>();
  const folders = new Set<string>();
  let token: string | undefined;

  do {
    const res = await client.send(
      new ListObjectsV2Command({
        Bucket: bucket,
        Prefix: SNAPSHOT_PREFIX,
        Delimiter: `/`,
        ContinuationToken: token,
      }),
    );
    for (const { Prefix } of res.CommonPrefixes ?? []) {
      const date = Prefix?.slice(SNAPSHOT_PREFIX.length, -1) ?? ``;
      if (DATE_RE.test(date)) folders.add(date);
    }
    for (const { Key } of res.Contents ?? []) {
      const date = Key?.slice(SNAPSHOT_PREFIX.length, -`.json`.length) ?? ``;
      if (Key?.endsWith(`.json`) && DATE_RE.test(date)) manifests.add(date);
    }
    token = res.IsTruncated ? res.NextContinuationToken : undefined;
  } while (token);

  return { manifests: [...manifests].sort(), folders: [...folders].sort() };
}

export function manifestKey(date: string): string {
  return `${SNAPSHOT_PREFIX}${date}.json`;
}

export async function getJson<T>(
  client: S3Client,
  bucket: string,
  key: string,
): Promise<T> {
  const res = await client.send(
    new GetObjectCommand({ Bucket: bucket, Key: key }),
  );
  return JSON.parse(await res.Body!.transformToString()) as T;
}

export function isManifest(value: unknown): value is Manifest {
  const m = value as Partial<Manifest> | null;
  return (
    m?.format === 2 && typeof m.files === `object` && m.files !== null
  );
}

export async function readManifest(
  client: S3Client,
  bucket: string,
  date: string,
): Promise<Manifest> {
  const value = await getJson<unknown>(client, bucket, manifestKey(date));
  if (!isManifest(value)) {
    throw new Error(`${manifestKey(date)} is not a snapshot manifest`);
  }
  return value;
}

/** Metadata pretty-printed, then one line per file so it stays readable. */
export function serializeManifest(manifest: Manifest): string {
  const { files, ...meta } = manifest;
  const head = JSON.stringify(meta, null, 2).slice(0, -2);
  const lines = Object.keys(files)
    .sort()
    .map((key) => `    ${JSON.stringify(key)}: ${JSON.stringify(files[key])}`);
  return `${head},\n  "files": {\n${lines.join(`,\n`)}\n  }\n}\n`;
}

export async function runPool<T>(
  items: T[],
  limit: number,
  worker: (item: T) => Promise<void>,
): Promise<void> {
  let index = 0;
  const runners = Array.from(
    { length: Math.min(limit, items.length) },
    async () => {
      while (index < items.length) {
        await worker(items[index++]);
      }
    },
  );
  await Promise.all(runners);
}

export function formatBytes(bytes: number): string {
  const units = [`B`, `KB`, `MB`, `GB`, `TB`];
  let i = 0;
  while (bytes >= 1024 && i < units.length - 1) {
    bytes /= 1024;
    i++;
  }
  return `${bytes.toFixed(1)} ${units[i]}`;
}
