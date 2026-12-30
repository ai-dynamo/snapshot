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

`restoreBatchBytes` sets the target download batch size (10 GB by default).
PageBroker downloads each oversized staged file in a single batch.
It reads streamed GPU data in chunks into reusable pinned buffers.

PageBroker shares `restorePreparationSlots` (default 3) across all restores
and S3 stores. Each staged batch holds a slot from file preparation until
PageBroker releases its mappings. A range read into a caller-owned buffer
uses no preparation slot. The caller must keep the buffer until the read
drains.

Each connection admits up to eight active submissions. Staged files and
range reads share the connection's `restoreBatchBytes` budget. An oversized
submission runs alone. This limit bounds active downloads on a connection.
It does not cap total process memory.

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

`false` shortens restores whose staging files are large. On a tmpfs mounted
with `huge=always`, a fully staged restore of a 338 GB checkpoint with two 158.5 GB files
took 1m16s with `true` and 49s with `false` at the default batching. With
`restoreBatchBytes: 400000000000` and `s3Reader.concurrency: 32`, it took 1m25s
and 38s; repeated tuned restores took 38–48s, the slowest on the first read
after upload. Those numbers come from one setup, two B200s reading about
20 GB/s from an S3-compatible store, and the two settings were not compared on
tmpfs without huge pages.

Configure these under `pageBroker.transferEngine.modelStreamer` in Helm values
or through the tuning JSON above. Changes require a PageBroker restart.
Disabling preallocation does not change how many bytes need local space.

## Stream GPU Data During Restore

PageBroker automatically streams recognized GPU payloads for bound S3
CustomStorage restores when the GPU engine is available.
CPU requests, metadata inspection, PVC, cache access, and full copies keep their
existing behavior. The snapshot format and checkpoint path do not change.

PageBroker stages CPU images, `manifest.yaml`, GPU `manifest.txt` files, directories,
and other files. Model Streamer reads GPU ranges into the existing pinned
buffers. CUDA copies each range to the device before the buffer is reused.
The transaction keeps the staging session available for GPU work. Each file
reader acquires the current coordinator for the same connection. A new open
can replace a failed coordinator. In-flight reads fail without a retry.
Range reads share native admission with staged downloads and release buffers only
after native access and CUDA copying finish. No extra pool or worker is added.

Staging admission counts the remaining local files. Keep space for those files,
filesystem page overhead, concurrent operations, and container memory overhead.
Checkpoint creation still needs its existing full staging capacity.
See [S3 Storage Contract](S3.md#streamed-gpu-restore) for late failures and cleanup.
Measure peak tmpfs usage, broker memory, and latency separately.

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
