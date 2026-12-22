<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Serving Performance With io_uring Restrictions and Restore

Snapshot's
[Workload Contract](../../docs/reference/workload-contract.md#pod-requirements)
requires blocking io_uring because CRIU cannot checkpoint its state. We measured
how that restriction and a subsequent restore affect inference throughput and
latency after warmup.

## Abstract

We measured throughput in completed requests per second on vLLM, SGLang, and
Dynamo-vLLM.

We compared blocked serving with allowed serving, then restored-blocked
serving with blocked serving. All 18 primary throughput estimates were
within about 1% of their respective baselines. The 95% confidence intervals
could not rule out a loss greater than 3% in three blocking comparisons and
two restore comparisons. Average latency, token spacing, and CPU cost per
request showed no consistent blocking penalty.

An initial Dynamo-vLLM p99 request-latency increase after restore prompted a
ten-pair follow-up. Here, p99 is the 99th percentile. The follow-up estimated
a 2.95% increase in p99 latency, with a 95% confidence interval of −4.14% to
+10.56%. The interval includes zero and latency increases greater than 3%.

## Experimental Design

We ran the benchmarks from October 21 to 29, 2026. The main sweeps used the
following configurations.

| Dimension            | Configuration                                                                 |
| -------------------- | ----------------------------------------------------------------------------- |
| Models               | Qwen3-0.6B, Qwen3-8B, Qwen3.8-27B-FP8                                         |
| Serving systems      | vLLM 0.27.1; SGLang 0.5.22; Dynamo-vLLM using vLLM 0.28.0                     |
| Hardware             | One full NVIDIA H100 80 GB per serving workload; MIG disabled                 |
| Load generator       | AIPerf 0.13.0                                                                 |
| Input/output lengths | 128/16, 2048/128, and 128/512 tokens                                          |
| Concurrent requests  | 1, 8, 32, and 128                                                             |
| Repetitions          | Five launch/restore blocks per model and serving system                       |
| Timing               | 30-second warmup, 90-second profiling, up to 60 seconds of drain              |
| Client               | Eight-CPU limit, 16 GiB RAM, up to eight AIPerf workers, one record processor |

Each main sweep compared three conditions.

1. **Allowed:** ordinary serving with io_uring permitted.
2. **Blocked:** ordinary serving with `io_uring_setup`, `io_uring_enter`, and
   `io_uring_register` denied with `EPERM`.
3. **Restored-blocked:** serving restored from a snapshot with those system
   calls blocked.

The blocked-versus-allowed comparison evaluates the system-call restriction. The
restored-blocked-versus-blocked comparison evaluates the additional effect of
restore while blocking remains constant. It does not isolate an
io_uring-specific restore effect.

For standalone vLLM and SGLang, the restriction applied to the native HTTP
server and engine processes. For Dynamo-vLLM, it applied to the GPU worker. The
frontend kept its allowed policy. All conditions used native sleep or
memory-saver support and matched frontend resources, ingress, and mesh settings.

A measurement cell is one run at a specified model, system, condition, request
length, concurrency, and repetition. Each model sweep completed 540 accepted
cells: three systems × three conditions × three request-length combinations ×
four concurrency levels × five repetitions. The three sweeps therefore contain
**1,620 cells and 7,914,553 profiling requests**. Accepted measurements reported
no request errors. The analysis excludes pilot runs and rejected measurements.

## Statistical Analysis

The prespecified primary workload was **128 input tokens, 16 output tokens, and
concurrency 128**. Main-sweep effects are geometric means of five within-block
ratios, with 95% Student-t confidence intervals calculated on log ratios.
Launch/restore blocks, rather than individual requests, were the statistical
units. The analysis treats each model and serving system separately.

A throughput loss greater than 3% was the prespecified practical regression
threshold. An interval crossing that threshold is inconclusive even when the
point estimate is near zero. An interval including zero does not establish
equivalence.

Latency, token-spacing, and CPU comparisons from the main sweeps were secondary
and exploratory. Their intervals are individual comparisons without
multiple-testing adjustment. Percentile effects compare per-run percentiles;
they are not pooled-request percentiles.

## Throughput

The following table reports primary-workload percentage changes and 95%
confidence intervals. Negative values indicate lower throughput.

| Model   | Serving system | Blocked versus allowed  | Restored-blocked versus blocked |
| ------- | -------------- | ----------------------: | ------------------------------: |
| 0.6B    | vLLM           | +0.40% [−1.02%, +1.84%] | −0.13% [−2.16%, +1.93%]         |
| 0.6B    | SGLang         | −0.53% [−5.59%, +4.79%] | +0.84% [−3.79%, +5.69%]         |
| 0.6B    | Dynamo-vLLM    | −0.13% [−4.12%, +4.03%] | +0.35% [−2.44%, +3.22%]         |
| 8B      | vLLM           | −0.20% [−1.07%, +0.66%] | +0.40% [−0.27%, +1.08%]         |
| 8B      | SGLang         | +0.34% [−0.32%, +1.01%] | −0.24% [−1.04%, +0.57%]         |
| 8B      | Dynamo-vLLM    | −0.71% [−5.32%, +4.13%] | +0.01% [−3.82%, +3.99%]         |
| 27B FP8 | vLLM           | −0.16% [−0.61%, +0.29%] | +0.03% [−2.49%, +2.62%]         |
| 27B FP8 | SGLang         | −0.66% [−1.92%, +0.61%] | +0.30% [−0.65%, +1.26%]         |
| 27B FP8 | Dynamo-vLLM    | +0.41% [−0.41%, +1.23%] | −0.16% [−0.98%, +0.67%]         |

All six primary 27B intervals excluded a throughput loss greater than 3%. Five
smaller-model comparisons remained inconclusive: both 0.6B SGLang comparisons,
0.6B Dynamo-vLLM blocking, and both 8B Dynamo-vLLM comparisons.

The broader 27B matrix showed the same general pattern across all 12
request-length/concurrency combinations per serving system. Blocking throughput
estimates ranged from −0.41% to +0.33% for vLLM and −0.66% to +0.20% for SGLang.
Dynamo-vLLM estimates ranged from −1.20% to +1.72%. Ten of twelve Dynamo
blocking intervals, and all twelve vLLM and SGLang blocking intervals,
individually excluded a loss greater than 3%.

## Request Latency and Time to First Token

Across the nine primary blocking comparisons, mean request-latency changes
ranged from **−0.34% to +0.77%**. Mean time-to-first-token (TTFT) changes ranged
from **−1.07% to +1.29%**. The table reports primary-workload point estimates.

| Model   | Serving system | Mean request latency, blocked/allowed | p99 request latency, blocked/allowed | Mean request latency, restored/blocked | p99 request latency, restored/blocked |
| ------- | -------------- | ------------------------------------: | -----------------------------------: | -------------------------------------: | ------------------------------------: |
| 0.6B    | vLLM           | −0.34%                                | −1.16%                               | −0.01%                                 | −0.27%                                |
| 0.6B    | SGLang         | +0.52%                                | −0.16%                               | −0.82%                                 | −0.69%                                |
| 0.6B    | Dynamo-vLLM    | +0.22%                                | +1.18%                               | −0.34%                                 | −5.16%                                |
| 8B      | vLLM           | +0.20%                                | +0.34%                               | −0.44%                                 | −0.54%                                |
| 8B      | SGLang         | −0.34%                                | −1.89%                               | +0.23%                                 | +2.06%                                |
| 8B      | Dynamo-vLLM    | +0.77%                                | +7.50%                               | −0.17%                                 | −1.22%                                |
| 27B FP8 | vLLM           | +0.22%                                | +1.66%                               | −0.08%                                 | −0.77%                                |
| 27B FP8 | SGLang         | +0.61%                                | +0.62%                               | −0.24%                                 | −0.30%                                |
| 27B FP8 | Dynamo-vLLM    | −0.34%                                | −2.63%                               | +0.17%                                 | +6.10%                                |

Positive latency changes indicate slower responses. To see the confidence
intervals, generate `all-model-paired-metrics.csv` as described in
[io_uring Benchmark Analysis](README.md#recompute-the-comparisons).

No primary blocking comparison had a 95% interval entirely above zero for mean
or p99 request latency or TTFT. Some intervals were wide. The 8B Dynamo-vLLM
+7.50% p99 request-latency estimate had an interval of −16.48% to +38.37%. Its
+11.66% p99 TTFT estimate had an interval of −25.30% to +66.90%.

In the original 27B Dynamo-vLLM restore comparison, p99 request latency
increased **6.10% [2.33%, 10.02%]**. This prompted the separate follow-up below.

## Token Spacing and Streaming Gaps

Across primary blocking comparisons, mean inter-token latency (ITL) changes
ranged from **−1.92% to +2.12%**, with no individual 95% interval entirely above
zero.

Tail ITL estimates were substantially noisier. For example, the 0.6B Dynamo-vLLM
blocking comparison had a p99 ITL estimate of **+68.23%**, with an interval of
**−28.58% to +296.25%**.

Some restore comparisons showed improvements, including 8B vLLM mean ITL at
**−2.11% [−3.47%, −0.73%]**. Such secondary findings should not be generalized
into a restore benefit across configurations.

AIPerf ITL summarizes per-request token spacing; it does not directly measure
the worst individual streaming stall. The follow-up therefore also analyzed the
largest observed inter-chunk gap per request. Missing gap observations were not
treated as zero, and gap percentiles are conditional on requests with observed
gaps.

## CPU Efficiency

CPU efficiency is control group (cgroup) CPU time divided by request completions
within each component's profiling-sample interval. Serving CPU cost includes the
worker and, for Dynamo, the frontend. It excludes ingress and mesh sidecars.
This approximates steady-state CPU cost rather than whole-system resource use.

All CPU comparisons, including the saved 27B metrics, use completed requests as
the denominator. The table reports primary-workload point estimates.

| Model   | Serving system | CPU time/request, blocked versus allowed | CPU time/request, restored-blocked versus blocked |
| ------- | -------------- | ---------------------------------------: | ------------------------------------------------: |
| 0.6B    | vLLM           | −0.45%                                   | +0.21%                                            |
| 0.6B    | SGLang         | +0.94%                                   | −0.70%                                            |
| 0.6B    | Dynamo-vLLM    | +0.45%                                   | −3.07%                                            |
| 8B      | vLLM           | +0.16%                                   | −0.29%                                            |
| 8B      | SGLang         | −1.27%                                   | +1.14%                                            |
| 8B      | Dynamo-vLLM    | +0.10%                                   | −3.79%                                            |
| 27B FP8 | vLLM           | −1.67%                                   | −0.17%                                            |
| 27B FP8 | SGLang         | +1.20%                                   | −0.36%                                            |
| 27B FP8 | Dynamo-vLLM    | −1.91%                                   | −2.24%                                            |

Primary blocking estimates ranged from **−1.91% to +1.20%**. No individual
interval established increased serving CPU cost from blocking.

Dynamo's restore comparisons showed reduced CPU cost for 0.6B, **−3.07% [−5.39%,
−0.70%]**, and 8B, **−3.79% [−5.42%, −2.14%]**. The 27B estimate was also
negative, **−2.24%**, but its interval crossed zero. These exploratory results
do not establish an efficiency benefit across configurations.

## Targeted Dynamo Restore Experiment

The follow-up used Qwen3.8-27B-FP8 and compared ordinary blocked serving with
restored-blocked serving over **ten paired repetitions**. Both conditions
blocked io_uring.

Each condition passed through concurrency 1, 8, and 32 before a five-minute
concurrency-128 profile. Conditioning cells used 30 seconds of warmup and 90
seconds of profiling. The concurrency-128 cell used 30 seconds of warmup and 300
seconds of profiling.

The prespecified primary endpoint was p99 request latency for requests starting
**120–300 seconds into profiling**. Early and full-profile windows were
secondary. The saved analysis uses the first profiling request to approximate
phase start. The package lacks the actual phase-start timestamp, so the offset
and its effect on window membership are unknown. The windows measure serving
after conditioning, rather than time since restore.

The experiment completed **80 accepted cells**, including **518,327
concurrency-128 profiling requests**. The primary steady window included 310,037
requests. Effects used paired log ratios with 95% Student-t intervals across ten
repetitions. The table reports restored-blocked changes relative to ordinary
blocked serving.

| Metric                                       | Restored versus ordinary | 95% confidence interval |
| -------------------------------------------- | -----------------------: | ----------------------: |
| Full-profile throughput                      | +0.50%                   | −0.16% to +1.17%        |
| Steady-window p99 request latency (primary)  | +2.95%                   | −4.14% to +10.56%       |
| Full-profile p99 request latency             | +0.52%                   | −4.05% to +5.30%        |
| Steady-window p95 request latency            | −2.07%                   | −6.66% to +2.75%        |
| Steady-window p99 TTFT                       | +0.22%                   | −0.68% to +1.12%        |
| Steady-window p99 decode duration            | +5.21%                   | −1.54% to +12.43%       |
| Steady-window p99 largest observed chunk gap | +3.20%                   | −15.74% to +26.39%      |

The effect varied between pairs. Two pairs showed approximately 26% and 20%
higher steady-window p99 after restore. The final five pairs averaged 2.45%
lower p99. The table reports exploratory subsets.

| Exploratory subset                                     | Steady-window p99 change | 95% confidence interval |
| ------------------------------------------------------ | -----------------------: | ----------------------: |
| Excluding two pairs with recovery-related idle periods | +1.19%                   | −5.04% to +7.84%        |
| Four pairs using the same physical GPU                 | −1.64%                   | −9.17% to +6.51%        |
| Final five pairs                                       | −2.45%                   | −6.74% to +2.04%        |

The primary interval crosses the prespecified 3% latency margin. Decode-duration
and chunk-gap intervals also include degradation above 3%.

## Observed io_uring Activity

Allowed vLLM and SGLang server observations showed sampled queue-counter
advances. Blocked workers had no retained rings in accepted checks. These
observations demonstrate a policy difference on exercised paths.

Dynamo's sampled allowed worker and frontend observations showed no
queue-counter advances. Its results therefore provide weaker evidence about
applications that actively depend on io_uring.

Queue counters do not identify operation types, measure system-call execution
time, or identify a fallback mechanism. These observations cannot explain the
performance results.

## Validation and Limitations

Accepted main-sweep measurements passed their acceptance validators and reported
no request errors. For the targeted follow-up, the archived validation run
verified all 80 raw-export hashes and recomputed the report from raw records.
The packaged validation receipt records that prior run; it is not a package-only
recomputation. No follow-up cells were invalid, and no CPU quota-pressure flags
were raised. Low nonzero throttling was observed in some samples; the absence of
a pressure flag is not a claim of zero throttling.

The consolidated secondary analysis contains **3,736 paired metric
comparisons**, including 312 primary-workload metric rows. The analysis omits
comparisons without five positive finite metric pairs; it does not treat missing
token-spacing observations as zero. The
[validation record](analysis/validation.json)
documents agreement with previously published results for 208 primary
estimates from the two smaller models.

The following constraints affect interpretation.

- **Warmed serving:** cold model loading, checkpoint creation time, restore
  duration, and disk-heavy workloads are outside the serving-performance
  measurements.
- **Hardware assignment:** cross-condition launches could use different physical
  GPUs within a verified H100 pool. Each measurement retained one GPU
  throughout, and device identities were recorded. The earliest 0.6B
  measurements used a fixed-device policy before an approved pool policy was
  introduced.
- **Frontend resources:** Dynamo's frontend retained a one-CPU limit and showed
  quota pressure in earlier testing. Results describe that complete endpoint
  configuration rather than an unconstrained worker's maximum capacity.
- **Restore scope:** restore changes process state and adds a seccomp layer. Its
  effects cannot be attributed exclusively to io_uring.
- **Synthetic workloads:** cached text workloads and fixed token lengths do not
  establish results for every production request distribution or I/O pattern.
- **Tail precision:** low-volume p99 measurements outside the primary workload
  are flagged in the data. Secondary comparisons are exploratory and unadjusted
  for multiplicity.
- **Streaming measurements:** per-request token-spacing summaries and observed
  chunk gaps measure different aspects of delivery; missing gap observations are
  not zero.
- **Interrupted execution:** recovery idle periods affected two follow-up pairs;
  sensitivity checks retain their uncertainty. A failed native restore was
  excluded before measurement. Accepted performance samples do not estimate
  restore reliability.
- **Unmeasured outcomes:** the analysis does not establish model-output
  accuracy, whole-system energy cost, or capacity beyond concurrency 128.

## Reproduce the Comparisons

Use [io_uring Benchmark Analysis](README.md#recompute-the-comparisons) to
generate the consolidated CSV and JSON and the follow-up results. The scripts
use saved per-run metrics. The package omits raw request exports, so the
scripts cannot independently recalculate request windows or percentiles.

The original archive validation receipt is
[`final-analysis-validation.json`](analysis/final-analysis-validation.json).
Model revisions and execution versions are recorded in the freeze files for
the [0.6B](analysis/0.6b/formal-freeze.json),
[8B](analysis/8b/formal-freeze.json), [27B](analysis/27b/formal-freeze.json),
and [follow-up](analysis/tail/formal-freeze.json) experiments.

Tables round percentages for presentation. The generated outputs retain full
precision.

## Next Steps

- [io_uring Benchmark Analysis](README.md) - Recompute the packaged comparisons.
- [Performance](../../docs/overview/performance.md) - Compare cold-start and
  restore times.
