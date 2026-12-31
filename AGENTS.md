<!--
SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# AGENTS.md

Guidance for AI coding agents working in this repository. Human contributors
should start with [CONTRIBUTING.md](CONTRIBUTING.md); everything there applies
here too.

> Note: "agent" in this file means an AI coding assistant. The `agent/` module
> is a different thing entirely — the node-level Snapshot agent daemon.

## Writing GitHub issues

Before you draft, open, or edit a Snapshot issue, read
[Writing an Issue](CONTRIBUTING.md#writing-an-issue) and use the fields in the
matching [issue form](.github/ISSUE_TEMPLATE), even through the CLI or API.

Write one issue about one specific problem. Keep only details that help a
maintainer reproduce it, decide what to change, or check the result. Cut
generic background, repeated summaries, and unsupported claims. Do not invent
reproduction steps, causes, impact, or test results. Say what is unknown when
it matters. Leave optional fields blank if they add no useful detail.

Use short, active sentences and exact technical terms. Treat 80-100% ASD-STE100
adherence as a writing target, not a measured score.

## What this project is

Snapshot is a Kubernetes-native checkpoint and restore system for NVIDIA GPU
workloads. It checkpoints a fully initialized GPU pod — running process, CPU and
GPU memory — and restores that state on another compatible node. It provides
primitives, not orchestration.

## Agent skills

Repository agent skills live in `.agents/skills/` and are versioned with the
checkout. Use the `snep` skill when drafting or revising a Snapshot Enhancement
Proposal (SNEP); it guides the proposal section by section and follows the
process in `docs/design/README.md`.

## Repository layout

| Path | Go module | What lives there |
| --- | --- | --- |
| `api/` | yes | CRD types (`PodSnapshot`, `PodSnapshotContent`, `SnapshotJob`) and generated CRD YAML in `api/v1alpha1/crds` |
| `coordinator/` | yes | Coordination sessions: the session contract, its client, and the server that holds them over embedded NATS |
| `agent/` | yes | Node-level daemon that drives CRIU and CUDA checkpointing. **Linux only (amd64, arm64)** |
| `operator/` | yes | Cluster controller that reconciles the CRDs |
| `charts/snapshot/` | — | Helm chart; `charts/snapshot/crds` is a generated copy of the CRDs |
| `e2e/` | — | Python end-to-end suite (uv/pyproject), not Go |
| `docs/` | — | User and developer documentation |
| `hack/` | — | Build tooling, license boilerplate, base-package capture |

Four separate Go modules — `api`, `coordinator`, `agent`, and `operator` — each
with its own `go.mod` and its own `Makefile`. The root `Makefile` fans out to
all four.

## Build and test

Run everything from the repository root. Go 1.27.5 — the version is pinned in
`hack/tools.mk`, `go.work`, all four `go.mod` files, the agent and operator
Dockerfiles, and the workflows, and they must agree.

```bash
make check        # default goal: the full local gate (see below)
make test         # unit tests across api, coordinator, agent, operator
make build        # build agent and operator binaries, compile coordinator
make lint         # golangci-lint across all four modules
make fmt          # format
make generate     # regenerate CRDs from api/ types
```

`make check` is the one that matters before opening a pull request. It runs, in
order: `verify-crds`, `install-tools`, `generate`, `pagebroker-check-generated`,
`add-license-headers`, `fmt`, `tidy`, `verify-license-headers`, `lint`,
`govulncheck`, `helm-lint`, `verify-toc`, `verify-troubleshooting-steps`, and
`verify-changelog`.
It deliberately does not run in parallel
(`.NOTPARALLEL:`) because the stages mutate files that later stages read.

To scope work to one module, use its own Makefile — `make -C operator test`.

### Building the agent from macOS

The agent is Linux-only (amd64 and arm64). `make build` cross-compiles its Go
binaries on a Mac, but its tests and the `cuinterpose` library need Linux. Use
the containerized targets for those:

```bash
make linux-build   # builds agent/ inside a golang container, then cuinterpose
make linux-test    # runs agent/ tests inside a golang container
```

Both require Docker.

## Conventions that will fail CI if you miss them

1. **Every commit must be signed off (DCO).** Use `git commit -s`. A commit with
   no `Signed-off-by` trailer fails the DCO check and cannot be merged. See
   [CONTRIBUTING.md](CONTRIBUTING.md#developer-certificate-of-origin-dco).

2. **Every commit must also be cryptographically signed.** This is separate from
   the sign-off, and `git commit -s` does not give you it. `main` requires
   verified signatures and has no bypass list, so a branch with one `Unverified`
   commit never merges, while the DCO check passes and CI stays green. Set
   `commit.gpgsign` to `true`, and register the key with GitHub **as a signing
   key**. Check a commit by its headers, because `git log --show-signature`
   reports a signed commit as unsigned until `gpg.ssh.allowedSignersFile` is set:

   ```sh
   git cat-file commit HEAD | sed '/^$/q' | grep -q '^gpgsig ' && echo signed
   ```

   [CONTRIBUTING.md](CONTRIBUTING.md#signing-your-commits-cryptographically) has
   the setup and how to re-sign a branch you already pushed.

3. **Every pull request must link an approved issue.** The
   `Validate Issue Reference` check fails when a pull request references no
   issue, or only issues that are closed or not yet labeled `approved`. Wait
   for a maintainer to apply the label. It covers only the scope of the issue.

   CI does not check who has permission to work on the issue. Follow
   [Working on an Issue](CODE_OF_CONDUCT.md#working-on-an-issue).
   Check the assignee and ask in the issue. Wait for explicit maintainer
   approval before you implement the change or open a pull request. Silence
   does not mean approval.

   If someone else is assigned, get explicit permission from the maintainer
   to take over or start a competing implementation. If a pull request exists,
   comment on it to direct discussion of scope and ownership to the issue.

4. **SPDX license headers are required on new files.** `make add-license-headers`
   adds them from `hack/boilerplate.addlicense.txt`; `verify-license-headers`
   checks them in CI. Generated CRDs are exempt.

5. **CRDs are generated, not hand-edited.** Edit the types under `api/v1alpha1`,
   then run `make generate`. The chart copy in `charts/snapshot/crds` must stay
   in sync with `api/v1alpha1/crds` — `verify-crds` fails on drift and tells you
   to run `make generate` and commit the result.

6. **The agent base image is pinned in one place.** `AGENT_BASE_IMAGE` is read
   out of `agent/Dockerfile`. If you change it, re-run
   `make capture-base-packages` so the committed package baseline matches;
   `verify-base-packages` enforces this.

## Preferred and deprecated patterns

Concrete examples of the shape a change should take here. Each is enforced
somewhere — a linter, a `make` target, or a CI job — so getting it wrong shows
up as a failure rather than a review comment.

**Read the control directory from the canonical environment variable.**
`LegacySnapshotControlDirEnv` exists only so workload images built against the
old name keep working during the migration window. New code must not read it;
`operator/.golangci.yml` scopes the deprecation exclusion to the single file
allowed to reference it.

```go
// Good
dir := os.Getenv(podcontract.SnapshotControlDirEnv)        // SNAPSHOT_CONTROL_DIR

// Bad — deprecated, kept only for backward compatibility
dir := os.Getenv(podcontract.LegacySnapshotControlDirEnv)  // DYN_SNAPSHOT_CONTROL_DIR
```

**Log through the context logger, not stdout.** Reconcilers get a logger
carrying the request's identity; printing loses it. There is no `fmt.Print` in
`operator/internal` or `agent/internal` — do not add the first one.

```go
// Good
log.FromContext(ctx).Error(err, "Failed to list PodSnapshots", "pod", key)

// Bad — no request context, invisible to log scraping
fmt.Printf("failed to list PodSnapshots for %s: %v\n", key, err)
```

**Generate CRDs; never hand-edit them.** `verify-crds` diffs the two copies and
fails on drift.

```sh
# Good — edit the Go types, then regenerate both copies
vim api/v1alpha1/podsnapshot_types.go && make generate

# Bad — the next `make generate` overwrites it, and CI fails first
vim charts/snapshot/crds/nvidia.com_podsnapshots.yaml
```

**Pin base images by digest.** A tag is mutable, so the image that ships is
whatever the registry served that day. Docker resolves `tag@digest` by digest
and never validates the tag against it, so the two must move together.

```dockerfile
# Good
FROM ubuntu:24.04@sha256:224a1869083a311ef3f13648a154ba79832fbef6364d31493642ca03082da254

# Bad — mutable tag
FROM ubuntu:24.04
```

**Move the Go toolchain version everywhere at once.** Bumping one place leaves
the shipped binary built by a toolchain CI never validated, so
`.github/dependabot.yml` ignores major and minor updates to the `golang` image
specifically to stop that happening automatically.

```sh
# Good — find every reference first, change them together
rg -l '1\.27\.1' go.work */go.mod hack/tools.mk agent/Dockerfile .github/workflows

# Bad — the operator now builds on a toolchain nothing else agrees with
vim operator/Dockerfile   # FROM golang:1.28-alpine
```

**Document a feature's version floor on the Prerequisites page, not just
in an error message.** Snapshot's general minimum driver and GPU Operator
version lives in the README's
[Prerequisites](README.md#prerequisites) and in
[Baseline Prerequisites](docs/get-started/prerequisites.md#baseline-prerequisites). A feature that needs more than that
floor must add a row to
[docs/get-started/prerequisites.md](docs/get-started/prerequisites.md) in the same
change — see
[CONTRIBUTING.md](CONTRIBUTING.md#documenting-a-feature-specific-version-floor).
A version requirement that only exists as a runtime failure string is
invisible to anyone deciding whether to adopt the feature.

```go
// Good — floor is documented in docs/get-started/prerequisites.md and enforced here
if !driverSupports(minLaunchJobDriverVersion) {
    return fmt.Errorf("cuda-checkpoint --launch-job requires NVIDIA driver %s or newer", minLaunchJobDriverVersion)
}

// Bad — the 610 floor exists only in this string; nothing else references it
echo "cuda-checkpoint --launch-job requires NVIDIA driver 610 or newer" >&2
```

## Secrets and credentials

**Never commit credentials, secrets, API keys, tokens, kubeconfigs, or `.env`
files.** This repository contains none, and no change should introduce any.
Specifically:

- Do not add a `.env` file, a kubeconfig, a cloud credential file, or a private
  key to the tree, and do not paste any of them into code, tests, fixtures,
  comments, commit messages, or pull request descriptions.
- Do not hardcode a registry password, GitHub token, or NGC/NVIDIA API key.
  Workflows read credentials from GitHub Actions secrets
  (`${{ secrets.* }}`); local runs read them from your own environment.
- Do not echo secrets in workflow `run:` blocks or test output — a value printed
  in a public CI log is disclosed.
- Test fixtures use obviously fake placeholders. Never copy a real token into
  one, even an expired one.
- If you find a committed secret, do not fix it in a public pull request. Treat
  it as a vulnerability and follow [SECURITY.md](SECURITY.md); the credential
  needs rotating, and a public commit reverting it advertises the leak.

When a task genuinely needs a credential, read it from an environment variable
and document the variable name — never the value.

## Documentation and names

Before you add or change Markdown under `docs/`, a README, or a changelog entry,
or add a version requirement such as a minimum driver or CUDA version, read
[docs/development/writing-docs.md](docs/development/writing-docs.md). A
changelog entry is a file in `changelog.d/unreleased/`, not an edit to
`CHANGELOG.md`; see [changelog.d/README.md](changelog.d/README.md).
For all new and rewritten documentation, including SNEPs, target 80-100%
adherence to ASD-STE100 Simplified Technical English. Preserve technical
meaning. Treat this range as a writing target, not a measured score. Do not
claim measured or certified compliance without validation.

For a clarity-only rewrite, keep existing code, identifiers, and commands
unchanged, including command options.

Before you introduce a name (a field, Helm value, annotation, label,
environment variable, event reason, flag, file, or a new term in prose), read
[docs/development/naming.md](docs/development/naming.md). A name that a user
sees describes the capability, not the mechanism behind it.

## Working style

- Match the surrounding code. The repository favors explanatory comments on
  non-obvious decisions — see the `.NOTPARALLEL:` and `AGENT_BASE_IMAGE`
  comments in the root `Makefile` for the register to aim for.
- Add or update tests alongside behavior changes. Controller logic under
  `agent/internal` and `operator/internal` has substantial table-driven test
  coverage; follow the existing patterns rather than inventing new harnesses.
- The operator's Pod informer cache is trimmed. `TrimPodForCache` in
  `operator/internal/controller/pod_cache.go` keeps metadata (minus
  `managedFields`), `spec.nodeName`, `status.phase`,
  `status.podIP`, the container and init-container statuses, and four
  conditions: `Ready`, `nvidia.com/RestoreStarted`, `nvidia.com/Restored` and
  `nvidia.com/GroupRestoreFailed`. It keeps the whole spec for Pods with
  `nvidia.com/restore-from-group` so the operator can validate their restore
  contract. The operator claims such Pods with an optimistic merge patch
  between copies of the same cached object. Cached Pods are never sent to
  Update or Apply. Extend the transform and its test if a controller needs
  another field.
- Do not edit generated files (`zz_generated*.go`, both CRD directories).
- Do not bump dependencies as a side effect of an unrelated change; Dependabot
  handles routine updates.
- Never put a security vulnerability in a public issue or pull request — follow
  [SECURITY.md](SECURITY.md).

## Where to look first

- [README.md](README.md) — what the system does and how it is used
- [docs/development/development-environment.md](docs/development/development-environment.md) — set up a checkout, and what each host can build and test
- [docs/development/build-from-source.md](docs/development/build-from-source.md) — full build instructions
- [docs/reference](docs/reference) — API reference
- [docs/operate](docs/operate) — install, storage, and operational guides
- [e2e/README.md](e2e/README.md) — running the end-to-end suite
