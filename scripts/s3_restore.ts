/**
 * Download one snapshot made by scripts/s3_backup.ts into a local folder,
 * with every file at its original path.
 *
 * Usage:
 *   pnpm scripts:s3_restore [--date YYYY-MM-DD] [--only <path prefix>] [--out <dir>] [--list]
 *
 *   --date   snapshot to restore (default: the newest one)
 *   --only   restore only files whose path starts with this prefix
 *   --out    folder to write into (default: restore-<date>)
 *   --list   print the snapshots available and exit
 *
 * Environment variables:
 *   R2_ENDPOINT, R2_BUCKET, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_REGION?
 *   SNAPSHOT_PREFIX?, OBJECTS_PREFIX?, CONCURRENCY? (default 16)
 */
import { GetObjectCommand } from '@aws-sdk/client-s3';
import { createWriteStream } from 'fs';
import { mkdir, stat } from 'fs/promises';
import path from 'path';
import type { Readable } from 'stream';
import { pipeline } from 'stream/promises';
import {
  DATE_RE,
  createClient,
  formatBytes,
  listSnapshotDates,
  readManifest,
  requireEnv,
  runPool,
} from './s3_common';

function arg(name: string): string | undefined {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

const CONCURRENCY = Number(process.env.CONCURRENCY) || 16;

async function main() {
  const dst = createClient(`R2`, CONCURRENCY);
  const bucket = requireEnv(`R2_BUCKET`);
  const { manifests } = await listSnapshotDates(dst, bucket);

  if (process.argv.includes(`--list`)) {
    console.log(manifests.join(`\n`) || `No snapshots`);
    return;
  }

  const date = arg(`date`) ?? manifests.at(-1);
  if (!date || !DATE_RE.test(date)) throw new Error(`No snapshot to restore`);
  if (!manifests.includes(date)) {
    throw new Error(
      `No snapshot for ${date}. Available: ${manifests.join(`, `)}`,
    );
  }

  const manifest = await readManifest(dst, bucket, date);
  const only = arg(`only`) ?? ``;
  const out = path.resolve(arg(`out`) ?? `restore-${date}`);
  const files = Object.entries(manifest.files).filter(([key]) =>
    key.startsWith(only),
  );
  const bytes = files.reduce((sum, [, entry]) => sum + entry.size, 0);
  console.log(
    `Restoring ${files.length} files (${formatBytes(bytes)}) from snapshot ${date} into ${out}`,
  );

  let done = 0;
  const failures: string[] = [];
  await runPool(files, CONCURRENCY, async ([key, entry]) => {
    const target = path.resolve(out, key);
    try {
      if (!target.startsWith(out + path.sep)) {
        throw new Error(`path leaves the output folder`);
      }
      // Skip files already restored by an earlier, interrupted run
      const existing = await stat(target).catch(() => null);
      if (existing?.size !== entry.size) {
        await mkdir(path.dirname(target), { recursive: true });
        const res = await dst.send(
          new GetObjectCommand({ Bucket: bucket, Key: entry.object }),
        );
        await pipeline(res.Body as Readable, createWriteStream(target));
        const written = await stat(target);
        if (written.size !== entry.size) {
          throw new Error(
            `expected ${entry.size} bytes, got ${written.size}`,
          );
        }
      }
      done++;
      if (done % 100 === 0 || done === files.length) {
        console.log(`[${done}/${files.length}]`);
      }
    } catch (error) {
      failures.push(key);
      console.error(`FAILED ${key}:`, (error as Error).message);
    }
  });

  console.log(`Done. ${done} restored, ${failures.length} failed.`);
  if (failures.length) process.exit(1);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
