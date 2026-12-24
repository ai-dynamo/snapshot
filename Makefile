# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

include hack/tools.mk

.DEFAULT_GOAL := check

# check mutates files across stages (generate, license, fmt, tidy); running
# them in parallel would let lint observe partially-rewritten files.
.NOTPARALLEL:

# Image / chart publishing knobs (overridden by the publish workflows).
REGISTRY          ?= ghcr.io/ai-dynamo/snapshot
VERSION           ?= latest
TAGS              ?= $(VERSION)
DOCKER_BUILD_ARGS ?=

# Base image for the agent, read from the Dockerfile so the digest lives in one
# place. capture-base-packages and docker-build-agent must agree on it, or the
# committed package baseline would describe a different image than we build on.
AGENT_BASE_IMAGE ?= $(shell sed -n 's/^ARG AGENT_BASE_IMAGE=//p' agent/Dockerfile)

# The agent supports linux/amd64 and linux/arm64, and the package baseline is
# captured per platform, so pin it rather than inheriting whatever the buildx
# builder defaults to.
AGENT_PLATFORM ?= linux/amd64
AGENT_BASE_PACKAGES = agent/compliance/base-packages$(if $(filter linux/arm64,$(AGENT_PLATFORM)),.arm64).tsv

.PHONY: tidy generate test test-integration build lint verify-generate verify-crds verify-toc update-toc verify-troubleshooting-steps changelog verify-changelog check fmt add-license-headers \
        verify-license-headers govulncheck helm-lint docker-build-agent docker-build-operator docker-build-pagebroker \
        capture-base-packages verify-base-packages docker-export-agent-bundle \
        linux-build linux-test pagebroker-check-generated cpu-e2e

CRD_SRC_DIR   := api/v1alpha1/crds
CHART_CRD_DIR := charts/snapshot/crds

LINUX_GO_IMAGE ?= golang:$(GO_VERSION)

tidy:
	$(MAKE) -C api tidy
	$(MAKE) -C coordinator tidy
	$(MAKE) -C agent tidy
	$(MAKE) -C operator tidy

generate: $(CONTROLLER_GEN)
	$(MAKE) -C api generate

test:
	$(MAKE) -C api test
	$(MAKE) -C coordinator test
	$(MAKE) -C agent test
	$(MAKE) -C operator test

# Run the operator, coordinator, and agent integration tests with envtest.
test-integration:
	$(MAKE) -C operator test-integration
	$(MAKE) -C coordinator test-integration
	$(MAKE) -C agent test-integration

build:
	$(MAKE) -C coordinator build
	$(MAKE) -C agent build
	$(MAKE) -C operator build

lint: $(GOLANGCI_LINT)
	$(MAKE) -C api lint
	$(MAKE) -C coordinator lint
	$(MAKE) -C agent lint
	$(MAKE) -C operator lint

fmt:
	$(MAKE) -C api fmt
	$(MAKE) -C coordinator fmt
	$(MAKE) -C agent fmt
	$(MAKE) -C operator fmt

# A license header on controller-gen output would be stripped by the next generate,
# so both CRD copies are exempt. The rest of the chart carries SPDX headers.
# Changelog entries are short-lived data that changie writes and deletes.
LICENSE_IGNORES := -ignore '**/zz_generated*.go' -ignore '**/.gitkeep' \
                   -ignore '$(CHART_CRD_DIR)/**' -ignore '$(CRD_SRC_DIR)/**' \
                   -ignore 'changelog.d/unreleased/**'

add-license-headers: $(ADDLICENSE)
	$(ADDLICENSE) -f hack/boilerplate.addlicense.txt $(LICENSE_IGNORES) . .github/workflows

verify-license-headers: $(ADDLICENSE)
	$(ADDLICENSE) -f hack/boilerplate.addlicense.txt -check $(LICENSE_IGNORES) . .github/workflows
	@# addlicense picks its comment style from the file extension, so it silently
	@# skips extensionless Makefiles and .mk files rather than failing on them.
	@# Without this they drift uncovered, which is how six of them lost headers.
	@missing=$$(find . -path ./.git -prune -o \( -name Makefile -o -name '*.mk' \) -print \
	  | while read -r f; do \
	      head -2 "$$f" | grep -q 'SPDX-License-Identifier' || echo "  $$f"; \
	    done); \
	if [ -n "$$missing" ]; then \
	  echo "ERROR: missing SPDX license header:"; echo "$$missing"; \
	  echo "Add the two-line header from hack/boilerplate.addlicense.txt"; \
	  exit 1; \
	fi
	@# addlicense checks only that a header is present, not its shape, so a
	@# folded SPDX-License-Identifier passes it. Check the shape separately.
	@sh hack/verify-spdx-format.sh

# Ordered before generate: afterwards it would compare freshly repaired copies.
verify-crds:
	@diff -r -x '*.go' $(CRD_SRC_DIR) $(CHART_CRD_DIR) || \
	  (echo "ERROR: $(CHART_CRD_DIR) has drifted from $(CRD_SRC_DIR) — run 'make generate' and commit"; exit 1)

# install-tools makes controller-gen/golangci-lint/addlicense/helm available to
# the stages before they run. govulncheck + helm-lint are read-only, so they run
# after the mutating stages and before the clean-tree assert.
check: verify-crds install-tools generate pagebroker-check-generated add-license-headers fmt tidy verify-license-headers lint govulncheck helm-lint verify-toc verify-troubleshooting-steps verify-changelog
	@test -z "$$(git status --porcelain)" || \
	  (echo "ERROR: tree dirty after check — commit the changes below"; git status --porcelain; git diff; exit 1)

verify-generate: verify-crds generate
	@test -z "$$(git status --porcelain)" || \
	  (echo "ERROR: generated files out of date — run 'make generate' and commit"; git status --porcelain; git diff; exit 1)

govulncheck: $(GOVULNCHECK)
	for m in api coordinator agent operator; do (cd $$m && $(GOVULNCHECK) ./...) || exit 1; done

helm-lint: $(HELM)
	$(HELM) lint charts/snapshot/

pagebroker-check-generated:
	$(MAKE) -C agent pagebroker-check-generated

# Refresh or check the generated tables of contents in Snapshot Enhancement
# Proposals (SNEPs). Keeping this separate makes authoring proposals convenient while
# ensuring CI catches a stale TOC.
update-toc: $(MDTOC)
	@sh hack/update-toc.sh

verify-toc: $(MDTOC)
	@sh hack/verify-toc.sh

# Each step the agent can name in a checkpoint or restore failure has a
# troubleshooting entry; the list is read from agent/internal/executor/step.go.
verify-troubleshooting-steps:
	@sh hack/verify-troubleshooting-steps.sh

# Pull requests add changelog entries as files under changelog.d/unreleased/,
# so no two of them edit the same lines of CHANGELOG.md. verify-changelog
# renders every entry into a version section without writing it, so an entry
# that cannot be placed fails the pull request. At release time, changelog
# writes that section for VERSION, inserts it under [Unreleased] in
# CHANGELOG.md, and deletes the entry files. The rest of CHANGELOG.md is edited
# by hand.
changelog: CHANGELOG_VERSION = $(patsubst v%,%,$(VERSION))
changelog: $(CHANGIE)
	@test "$(VERSION)" != latest || \
	  (echo "ERROR: set VERSION to the release version, such as 'make changelog VERSION=0.4.0'"; exit 1)
	@! grep -qF '## [$(CHANGELOG_VERSION)]' CHANGELOG.md || \
	  (echo "ERROR: CHANGELOG.md already has a $(CHANGELOG_VERSION) section"; exit 1)
	@sed -n '/^## \[Unreleased\]/,$$p' CHANGELOG.md | sed 1d | grep -q '^## \[' || \
	  (echo "ERROR: CHANGELOG.md needs a '## [Unreleased]' heading above the newest release"; exit 1)
	@! sed -n '/^## \[Unreleased\]/,/^## \[/p' CHANGELOG.md | sed '1d;$$d' | grep -q . || \
	  (echo "ERROR: move the entries under [Unreleased] in CHANGELOG.md to changelog.d/unreleased/ first"; exit 1)
	$(CHANGIE) batch "$(CHANGELOG_VERSION)"
	awk -v section=changelog.d/$(CHANGELOG_VERSION).md \
	  '!done && seen && /^## \[/ { while ((getline line < section) > 0) print line; print ""; done = 1 } \
	   /^## \[Unreleased\]/ { seen = 1 } { print } END { exit !done }' \
	  CHANGELOG.md > CHANGELOG.md.tmp
	mv CHANGELOG.md.tmp CHANGELOG.md
	rm changelog.d/$(CHANGELOG_VERSION).md

verify-changelog: $(CHANGIE)
	@$(CHANGIE) batch 0.0.0-check --dry-run --allow-no-changes > /dev/null

# Run build/test inside a Linux container (local dev only; CI runs on Linux natively).
linux-build:
	docker run --rm \
	  --user "$$(id -u):$$(id -g)" \
	  -e HOME=/tmp -e GOCACHE=/tmp/go-build \
	  -v "$(CURDIR):/workspace" -w /workspace \
	  $(LINUX_GO_IMAGE) \
	  make -C agent go-build
	# buildx uses the host Docker connection, which is not passed into the Go container.
	$(MAKE) -C agent cuinterpose-build

linux-test:
	docker run --rm \
	  --user "$$(id -u):$$(id -g)" \
	  -e HOME=/tmp -e GOCACHE=/tmp/go-build \
	  -v "$(CURDIR):/workspace" -w /workspace \
	  $(LINUX_GO_IMAGE) \
	  make -C agent test
	$(MAKE) -C agent cuinterpose-test

# Build, spin up a k3d cluster, install Snapshot, and run the CPU e2e suite.
# Needs a linux/amd64 or linux/arm64 Docker daemon; CI runs the same sequence
# in e2e-cpu.yaml.
cpu-e2e:
	@bash hack/cpu-e2e.sh

# Refresh the agent's base-image package baseline. Run whenever AGENT_BASE_IMAGE
# changes; verify-base-packages fails the agent build if you forget.
capture-base-packages:
	@sh hack/capture-base-packages.sh "$(AGENT_BASE_IMAGE)" $(AGENT_BASE_PACKAGES) "$(AGENT_PLATFORM)"
	@echo "baseline: $$(grep -vc '^#' $(AGENT_BASE_PACKAGES)) packages"

# Standalone check of the committed baseline, for a base-image bump you want to
# validate without building the agent. The build enforces it either way: the
# Dockerfile's base-packages stage runs the same script and fails the same way,
# which is why this is not a prerequisite of docker-build-agent. Doing it there
# costs nothing on a warm cache; doing it here needs its own pull.
verify-base-packages:
	@set -e; \
	tmp=$$(mktemp); trap 'rm -f "$$tmp"' EXIT; \
	sh hack/capture-base-packages.sh "$(AGENT_BASE_IMAGE)" "$$tmp" "$(AGENT_PLATFORM)"; \
	diff -u $(AGENT_BASE_PACKAGES) "$$tmp" || \
	  (echo "ERROR: $(AGENT_BASE_PACKAGES) is stale for $(AGENT_BASE_IMAGE) — run 'make capture-base-packages AGENT_PLATFORM=$(AGENT_PLATFORM)' and commit"; exit 1)

# Shared by the agent image and the bundle export below, which must resolve to
# the same build up to the agent stage. Held in one variable because a flag
# that drifted between them would send the export down a different cache path:
# it would go cold, and then verify a bundle that is not the one being pushed.
# Only --target and the output differ.
AGENT_BUILD_FLAGS = --platform "$(AGENT_PLATFORM)" -f agent/Dockerfile \
	  --build-arg "GO_VERSION=$(GO_VERSION)" \
	  --build-arg "AGENT_BASE_IMAGE=$(AGENT_BASE_IMAGE)" \
	  --build-context=api=./api --build-context=coordinator=./coordinator --build-context=compliance=./hack/compliance

docker-build-agent:
	docker buildx build $(DOCKER_BUILD_ARGS) $(AGENT_BUILD_FLAGS) \
	  --target agent \
	  $(foreach t,$(TAGS),-t $(REGISTRY)/agent:$(t)) agent/

# The restore bundle, extracted to BUNDLE_DEST, for hack/verify-bundle-glibc.sh.
# Same build as above up to the agent stage, so a warm cache makes this close
# to free; the point is to get the bundle without putting a CUDA-based image
# into a Docker daemon just to copy one directory out of it.
BUNDLE_DEST ?= ./.agent-bundle
docker-export-agent-bundle:
	docker buildx build $(DOCKER_BUILD_ARGS) $(AGENT_BUILD_FLAGS) \
	  --target bundle-export \
	  --output "type=local,dest=$(BUNDLE_DEST)" agent/

docker-build-operator:
	docker buildx build $(DOCKER_BUILD_ARGS) --platform "$(AGENT_PLATFORM)" -f operator/Dockerfile \
	  $(foreach t,$(TAGS),-t $(REGISTRY)/operator:$(t)) .

docker-build-pagebroker:
	docker buildx build $(DOCKER_BUILD_ARGS) --platform "$(AGENT_PLATFORM)" -f agent/pagebroker/Dockerfile \
	  $(foreach t,$(TAGS),-t $(REGISTRY)/pagebroker:$(t)) agent/pagebroker/
