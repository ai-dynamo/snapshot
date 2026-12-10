#!/bin/sh
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Extract a rootfs diff with the agent's bundled tar inside a placeholder older
# than AGENT_BASE_IMAGE, then start criu, tar and ip the way restore starts them.
#
# runtime.restoreTarCmd runs the bundled tar under the bundled loader so the
# placeholder's glibc never has to satisfy it, and the shim/ symlinks to
# nsrestore do the same for the criu go-criu starts by path and for the tar and
# ip criu starts from PATH. Nothing else proves that: the
# agent image's own post-condition resolves the bundle against the build
# stage's glibc, which always satisfies the loader, so a bundle shipped without
# its libc/ builds green there and fails only at restore.
#
# Usage: verify-bundle-glibc.sh <agent-image-or-bundle-dir> [placeholder-image]
#
# A directory is the agent Dockerfile's bundle-export stage, already extracted.
# An image is read with `docker create`, which needs it in the local daemon --
# fine locally, but CI pushes the agent image to a registry rather than loading
# it, so CI passes the directory.

set -eu

BUNDLE_SRC=${1:?usage: verify-bundle-glibc.sh <agent-image-or-bundle-dir> [placeholder-image]}
# Ubuntu 22.04 is glibc 2.35, below the GLIBC_2.38 the agent's tar needs.
PLACEHOLDER=${2:-ubuntu:22.04@sha256:5ec03bb3441e8b0bf3b4f9cd4629a1ae763010dc3035bb8da3ae6cf026486401}

workdir=$(mktemp -d)
cleanup() {
    [ -n "${cid:-}" ] && docker rm -f "$cid" >/dev/null 2>&1
    rm -rf "$workdir"
}
trap cleanup EXIT

if [ -d "$BUNDLE_SRC" ]; then
    cp -a "$BUNDLE_SRC" "$workdir/bundle"
else
    cid=$(docker create "$BUNDLE_SRC")
    docker cp "$cid:/snapshot-binaries" "$workdir/bundle"
fi

# Whichever way it arrived, an empty bundle must not read as a clean pass.
for f in tar criu ip nsrestore shim/criu shim/tar shim/ip; do
    [ -e "$workdir/bundle/$f" ] || {
        echo "no bundled $f under $BUNDLE_SRC" >&2
        exit 1
    }
done

# The bundle names its own architecture: it carries the loader of the platform
# it was built for.
if [ -e "$workdir/bundle/libc/ld-linux-aarch64.so.1" ]; then
    arch=arm64
    loader=ld-linux-aarch64.so.1
elif [ -e "$workdir/bundle/libc/ld-linux-x86-64.so.2" ]; then
    arch=amd64
    loader=ld-linux-x86-64.so.2
else
    echo "no known loader under $BUNDLE_SRC/libc" >&2
    exit 1
fi

# The assertions are on what the restore produces, not on the argv: the flags
# below mirror runtime.ApplyRootfsDiff, and a capability or xattr lost here
# means the extract-side mask regressed there.
docker run --rm --platform "linux/$arch" -e DEBIAN_FRONTEND=noninteractive -e LOADER="$loader" \
    -v "$workdir/bundle:/bundle:ro" "$PLACEHOLDER" sh -eu -c '
    apt-get update -qq >/dev/null
    apt-get install -y -qq attr libcap2-bin >/dev/null

    echo "placeholder: $(. /etc/os-release; echo "$PRETTY_NAME"), glibc $(ldd --version | head -1 | grep -o "[0-9]\+\.[0-9]\+$")"

    mkdir -p /src/app /dst
    echo payload > /src/app/prog
    chmod 0755 /src/app/prog
    setcap cap_net_raw+ep /src/app/prog
    setfattr -n user.snapshot.cached -v yes /src/app/prog
    # As runtime.CaptureRootfsDiff writes it.
    tar --xattrs --xattrs-exclude="trusted.*" -C /src -cf /diff.tar .

    if /bundle/tar --version >/dev/null 2>&1; then
        echo "NOTE: a direct exec worked, so this placeholder is no longer older than the agent" >&2
    fi

    "/bundle/libc/$LOADER" \
      --library-path /bundle/libc:/bundle/lib \
      /bundle/tar \
      --xattrs --xattrs-include="user.*" --xattrs-include="security.capability" \
      --numeric-owner --skip-old-files --blocking-factor=2048 \
      -C /dst -xf /diff.tar

    [ "$(cat /dst/app/prog)" = payload ]
    getfattr -d --absolute-names /dst/app/prog | grep -q "user.snapshot.cached=\"yes\""
    getcap /dst/app/prog | grep -q cap_net_raw
    echo "bundled tar extracted the rootfs diff with xattrs and capabilities intact"

    if LD_LIBRARY_PATH=/bundle/lib /bundle/criu --version >/dev/null 2>&1; then
        echo "NOTE: criu started directly, so this placeholder no longer shows the PT_INTERP failure" >&2
    fi

    # As nsrestore sets it up (useInjectedBundle): shim/ ahead of the bundle
    # root on PATH, and lib/ not on LD_LIBRARY_PATH.
    export PATH="/bundle/shim:/bundle:$PATH"

    # go-criu starts criu by absolute path.
    /bundle/shim/criu --version
    # criu starts tar for tmpfs images, and ip for links and routes, by bare
    # name from PATH, so they must resolve to the shims and still run.
    for tool in tar ip; do
        [ "$(command -v "$tool")" = "/bundle/shim/$tool" ] || {
            echo "$tool resolves to $(command -v "$tool"), not the shim" >&2
            exit 1
        }
    done
    mkdir /tmpfs-src /tmpfs-dst
    echo tmpfs > /tmpfs-src/file
    # As criu restores a tmpfs image: tar extracts a gzip archive from stdin.
    /usr/bin/tar -C /tmpfs-src -czf - . | tar -C /tmpfs-dst --extract --gzip --no-unquote --no-wildcards -f -
    [ "$(cat /tmpfs-dst/file)" = tmpfs ]
    ip -V
    # Placeholder binaries inherit the same environment. mkdir links
    # libselinux, which lib/ also holds: with lib/ on LD_LIBRARY_PATH it
    # would load the agent-built copy, which needs a newer glibc than this
    # placeholder has. TestUseInjectedBundle keeps lib/ off it; this shows
    # why that matters, then that mkdir loads its own libselinux without it.
    if LD_LIBRARY_PATH=/bundle/lib mkdir /placeholder-tool-with-lib 2>/dev/null; then
        echo "NOTE: mkdir loaded the bundle libselinux, so this placeholder no longer shows why lib/ stays off LD_LIBRARY_PATH" >&2
    fi
    mkdir /placeholder-tool-ran
    echo "criu, tar and ip start through their shims under the bundled loader"
'
