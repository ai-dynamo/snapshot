# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Build context is the repository root so the Go workspace can resolve the
# api/ and agent/ modules used by the operator. Every module go.work lists is
# copied, used or not, or the workspace fails to load.
# Tracks the toolchain pinned in go.work, every go.mod file, hack/tools.mk,
# agent/Dockerfile, and the workflows. Move them together, never this one alone.
FROM golang:1.27.5-alpine3.24@sha256:b06f2e2c1335c73a9a528db388690cf5190e2d93d1352bfe962ddd2cfc21b968 AS builder
ARG GO_BUILD_TAGS
WORKDIR /workspace
COPY go.work go.work.sum ./
COPY api/ api/
COPY coordinator/ coordinator/
COPY agent/ agent/
COPY operator/ operator/
WORKDIR /workspace/operator
# CGO_ENABLED=0 keeps the binaries free of any libc linkage, so the musl-based
# builder can't produce something the glibc-based runtime below won't load.
RUN CGO_ENABLED=0 go build -tags "${GO_BUILD_TAGS}" -o bin/manager ./cmd/manager
RUN CGO_ENABLED=0 go build -o bin/crd-installer ./cmd/crdinstaller

# The runtime image is distroless (no shell), so the source tree and the
# attribution file are assembled here and copied in ready-made.
FROM builder AS sources
RUN mkdir -p /sources/go && go work vendor -o /sources/go/vendor
COPY operator/compliance/README.source.txt /sources/README.txt
COPY operator/compliance/gen-attribution.sh /tmp/gen-attribution.sh
COPY hack/compliance/go-licenses.sh /tmp/go-licenses.sh
RUN sh /tmp/gen-attribution.sh /sources/go/vendor /legal/THIRD-PARTY.txt /tmp/go-licenses.sh

FROM nvcr.io/nvidia/distroless/go:v4.2.2@sha256:ffe46bddf05acbd5b2fa680c9bec4cc6f11c86e4d8bd4273b127025aeee521e2
COPY --from=builder /workspace/operator/bin/manager /manager
COPY --from=builder /workspace/operator/bin/crd-installer /crd-installer
COPY --from=sources /sources /legal/source
COPY --from=sources /legal/THIRD-PARTY.txt /legal/THIRD-PARTY.txt
# The gcr.io distroless :nonroot tag set this implicitly; nvcr.io's does not.
USER 65532:65532
ENTRYPOINT ["/manager"]
