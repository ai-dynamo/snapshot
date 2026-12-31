<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Model Streamer configuration

PageBroker accepts an optional `--model-streamer-config /path/streamer.json`
startup argument for S3 restore batching and native reader tuning alongside
`--storage-config /path/s3.json`. The tuning applies to the startup S3 store and
to the S3 stores that requests name. Filesystem storage uses POSIX and does not use
Model Streamer. The former `filesystem` tuning group is rejected.
Both optional arguments may appear in either order. Existing invocations work
without a tuning file.

```sh
pagebroker /run/pagebroker.sock /staging /storage \
  --max-concurrent-requests 16 \
  --storage-config /config/s3.json \
  --model-streamer-config /config/streamer.json
```

The deployment owner supplies/mounts the files and passes these arguments.
PageBroker validates them and translates tuning into the pinned native C API
and process environment. Settings are fixed until restart; replacing a file
does not reload it. Credentials remain external and are resolved through the
existing [S3 configuration](S3.md#configuration-and-credentials).

## Input contract

Every field is optional; `{}` supplies no overrides. Files are bounded to 64 KiB.
Unknown fields, duplicate members, incorrect types and out-of-range values fail
startup. Diagnostics identify configuration fields without printing their values.

This example illustrates the schema, not recommended performance settings:

```json
{
  "restoreBatchBytes": 10000000000,
  "restorePreparationSlots": 3,
  "restorePreallocate": true,
  "readChunkBytes": 8388608,
  "processGroupSize": 1,
  "s3Reader": {
    "concurrency": 2,
    "targetGbps": 10,
    "maxConnections": 8,
    "maxInflightMiB": 512,
    "maxRetries": 3,
    "retryWindowSeconds": 0,
    "lowSpeedTimeoutMs": 2000,
    "lowSpeedBytesPerSecond": 1
  },
  "logging": {"level": "WARNING", "toStderr": true}
}
```

Native variable names below omit the common `RUNAI_STREAMER_` prefix.

| JSON field | Native setting | Accepted values |
| --- | --- | --- |
| `restoreBatchBytes` | PageBroker batch/admission budget; no native variable | Positive unsigned 64-bit integer in bytes; default 10000000000 (10 GB) |
| `restorePreparationSlots` | PageBroker preparation capacity; no native variable | Integer, 1–20; default 3 |
| `restorePreallocate` | PageBroker staging-file reservation; no native variable | JSON boolean; default `true` |
| `readChunkBytes` | `CHUNK_BYTESIZE` | Integer, 2 MiB–1 GiB; native S3 reads floor it to 5 MiB |
| `processGroupSize` | `PROCESS_GROUP_SIZE` | Positive unsigned 32-bit integer |
| `s3Reader.concurrency` | `OBJ_CONCURRENCY` | Integer, 1–1024 |
| `s3Reader.targetGbps` | `S3_TARGET_GBPS` | Positive unsigned 32-bit integer, Gbps per native client |
| `s3Reader.maxConnections` | `S3_MAX_CONNECTIONS` | Positive unsigned 32-bit integer, per native client |
| `s3Reader.maxInflightMiB` | `S3_MAX_INFLIGHT_MIB` | Integer, 1–1048576 MiB |
| `s3Reader.maxRetries` | `S3_MAX_RETRIES` | Integer, 0–10; **zero selects the CRT default** |
| `s3Reader.retryWindowSeconds` | `S3_TIMEOUT` | Integer, 0–86400; zero disables additional chunk retries |
| `s3Reader.lowSpeedTimeoutMs` | `S3_REQUEST_TIMEOUT_MS` | Integer, 1–86400000 ms |
| `s3Reader.lowSpeedBytesPerSecond` | `S3_LOW_SPEED_LIMIT` | Positive unsigned 32-bit integer |
| `logging.level` | `LOG_LEVEL` | `SPAM`, `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `logging.toStderr` | `LOG_TO_STDERR` | JSON boolean; native environment accepts `0` or `1` |

The bounds also apply to recognized inherited environment settings. Native
sentinel zeros for connections, throughput, inflight size and low-speed settings
are not accepted by this contract; omit a field/variable to use its fallback.

## Precedence and compatibility

`restoreBatchBytes`, `restorePreparationSlots` and `restorePreallocate` are
PageBroker settings with no environment fallback.
For each native tuning field: JSON overrides its native environment variable, then
PageBroker's existing S3 fallback applies where defined, otherwise the library
uses its default. The legacy `RUNAI_STREAMER_CONCURRENCY` supplies object-storage
concurrency only when its specific setting is absent. Explicit values are checked before any native environment mutation.

When S3 storage is configured, omitted reader settings retain these fallbacks:

| Reader field | PageBroker fallback |
| --- | --- |
| `maxConnections` | 4, independent of upload concurrency |
| `maxInflightMiB` | 512 per native client, independent of the upload buffer budget |
| `readChunkBytes` | Smaller of 16 MiB and `limits.uploadPartBytes` |
| `lowSpeedTimeoutMs` | `limits.requestSeconds * 1000` |
| `maxRetries` | 3 |
| `retryWindowSeconds` | 0 |

Explicit reader values no longer get overwritten by upload limits. Unlike older
versions, recognized native environment overrides also take precedence over
these S3 fallbacks. Shared S3 endpoint, region, credentials, addressing and CA
settings still come from the existing storage configuration/provider resolution.
Reader tuning does not change SDK upload limits.

## Restore batching

`restoreBatchBytes` controls the target download batch size (default: 10 GB).
Files larger than this value are downloaded whole.

`restorePreparationSlots` controls how many batches each restore can prepare
ahead, including the active batch (default: 3). Higher values may improve
throughput but can increase memory use and contention.

Neither limit is per restore:

- Each S3 connection downloads at most `restoreBatchBytes` at once. Restores
  of the same connection share this amount. Raise it to download more in
  parallel.
- PageBroker holds at most `restorePreparationSlots` batches at once,
  prepared or being downloaded, whatever the number of restores and S3
  stores. A restore that finds no free slot waits for a batch to finish. A
  file larger than a batch is one batch.

`restorePreallocate` controls how a restore creates each staging file. With
`true` (default), PageBroker reserves the whole file with `posix_fallocate`
before the reader writes it. If the staging volume fills after admission, the
next reservation gets `ENOSPC` and the restore fails with `STORAGE_ERROR`,
instead of crashing PageBroker with `SIGBUS`; files already reserved finish.
Reservation runs in the thread that prepares batches; on tmpfs it zeroes every
page, so a large checkpoint waits for it before its files download. With
`false`, PageBroker only sizes each file, and the reader threads allocate pages
as they write. A write past the volume's capacity then raises `SIGBUS`, which
stops PageBroker and every transfer on the node instead of failing the restore,
so set `false` only when the staging volume can hold all of these at once:

- `stagingBytes`, the budget every staged restore draws from.
- One page per non-empty file in every checkpoint staged at the same time.
  Admission, where PageBroker checks a restore's size against `stagingBytes`
  and the volume's free space before staging it, counts each file's logical
  size, but the filesystem allocates whole pages. Use the huge-page size in
  `/sys/kernel/mm/transparent_hugepage/hpage_pmd_size` when the tmpfs can get
  huge pages: it is mounted with `huge=always`, `within_size` or `advise`, or
  `/sys/kernel/mm/transparent_hugepage/shmem_enabled` is `force`. Otherwise use
  `getconf PAGESIZE`.
- Every checkpoint capture that can run on the node at the same time. A capture
  reserves one byte at admission and its full size only at Commit, when the
  agent tells PageBroker to upload the finished capture to the store, so its
  CRIU and GPU files are outside the budget while they are written.

Without that headroom, keep `true`.

S3 node cache fills also use `restorePreallocate`. They share batches and
transaction slots with restores and use the cache disk outside the
`stagingBytes` budget. PageBroker checks that the copy leaves 1 GiB free
at admission. Other writers can still use that space. With preallocation
enabled, a reservation that runs out of disk space fails the fill with
`INSUFFICIENT_STORAGE`. With it disabled, a mapped write to a full cache
disk can stop PageBroker with `SIGBUS`.

`false` shortens restores whose staging files are large. On a tmpfs mounted
with `huge=always`, a restore of a 338 GB checkpoint with two 158.5 GB files
took 1m16s with `true` and 49s with `false` at the default batching. With
`restoreBatchBytes: 400000000000` and `s3Reader.concurrency: 32`, it took 1m25s
and 38s; repeated tuned restores took 38–48s, the slowest on the first read
after upload. Those numbers come from one setup, two B200s reading about
20 GB/s from an S3-compatible store, and the two settings were not compared on
tmpfs without huge pages.

Configure these under `pageBroker.transferEngine.modelStreamer` in Helm values
or through the tuning JSON above. Changes require a PageBroker restart.
With any of these settings, the staging volume must hold the entire snapshot.
With `restorePreallocate: false`, it must hold everything listed above, which
includes the snapshot.

## Native behavior

`readChunkBytes` controls object-storage reads. The native
inflight window is per client and does not cap total broker staging or SDK memory.
Low-speed timeout is a stall detector, not a total request deadline. The extra
retry window begins with the chunk's first submission and does not interrupt
an inflight request. Broker transaction deadlines still apply.

PageBroker applies process settings before constructing native workers and
validates them when replacing a failed restore coordinator. Direct C++
callers should resolve/apply `model_streamer::settings::Options` once before constructing
engines; conflicting process options are rejected. Engines cannot independently
choose different process-wide profiles. Native session admission, destination
mapping lifetime and cancellation/draining rules remain in force.

GPU staging, registered-buffer controls and Python-only settings are not exposed
by this CPU destination configuration.
