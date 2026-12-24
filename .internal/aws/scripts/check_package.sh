#!/usr/bin/env bash
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.

# Smoke-test a Lambda package built by `make package` in the AWS Lambda Python
# runtime image of each architecture. For each one, it checks that:
#
# - every native extension has a counterpart for the other architecture;
# - the dependencies' .pyc files are hash-based, so they stay valid once zipped;
# - each native extension imports and resolves to this architecture's build;
# - the ESF handler imports.
#
# Requires docker. Running an architecture other than the host's needs emulation
# (Docker Desktop has it; on Linux, install QEMU with binfmt).

set -euo pipefail

if [[ $# -lt 1 ]]; then
    echo "Usage: $0 zip-file [architecture...]"
    echo "    zip-file: package to check, e.g. local_esf.zip"
    echo "    architecture: x86_64 and/or arm64 (default: both)"
    exit 1
fi

ZIP="$1"
shift
ARCHS=("$@")
if [[ ${#ARCHS[@]} -eq 0 ]]; then
    ARCHS=(x86_64 arm64)
fi

WORK_DIR=$(mktemp -d "${TMPDIR:-/tmp}/esf-check.XXXXXXXXXX")
trap 'rm -rf "${WORK_DIR}"' EXIT
unzip -q "${ZIP}" -d "${WORK_DIR}/task"

for arch in "${ARCHS[@]}"; do
    case "${arch}" in
        x86_64) platform=linux/amd64 ;;
        arm64) platform=linux/arm64 ;;
        *) echo "ERROR: unknown architecture ${arch}" >&2; exit 1 ;;
    esac
    echo "Checking ${ZIP} on ${arch}"
    docker run --rm -i --platform "${platform}" \
        -v "${WORK_DIR}/task:/var/task:ro" \
        --entrypoint python3 \
        "public.ecr.aws/lambda/python:3.12-${arch}" -I - <<'EOF'
import importlib
import pathlib
import platform
import sys

TASK = pathlib.Path("/var/task")
sys.path.insert(0, str(TASK))
ARCHS = ("x86_64", "aarch64")
machine = platform.machine()
errors = []

extensions = [p for p in TASK.rglob("*.so") if not any(part.endswith(".libs") for part in p.parts)]
own = []
for so in extensions:
    rel = so.relative_to(TASK)
    arch = next((a for a in ARCHS if so.name.endswith(f"-{a}-linux-gnu.so")), None)
    if arch is None:
        errors.append(f"{rel} is not tagged with an architecture")
        continue
    other = ARCHS[1 - ARCHS.index(arch)]
    if not so.with_name(so.name.replace(f"-{arch}-", f"-{other}-")).exists():
        errors.append(f"{rel} has no {other} counterpart")
    if arch == machine:
        own.append(so)

# Byte 4-7 of a .pyc are the PEP 552 flags: 3 means checked-hash.
pycs = list(TASK.rglob("*.pyc"))
stale = [p for p in pycs if int.from_bytes(p.read_bytes()[4:8], "little") != 3]
if stale:
    errors.append(f"{len(stale)} of {len(pycs)} .pyc files are not checked-hash, e.g. {stale[0].relative_to(TASK)}")

for so in own:
    rel = so.relative_to(TASK)
    module = ".".join(rel.parent.parts + (so.name.split(".")[0],))
    try:
        loaded = importlib.import_module(module).__file__ or ""
    except Exception as e:
        errors.append(f"cannot import {module}: {e!r}")
        continue
    if not loaded.endswith(f"-{machine}-linux-gnu.so"):
        errors.append(f"{module} loaded {loaded}")

try:
    import main_aws  # noqa: F401
    from handlers.aws.handler import lambda_handler  # noqa: F401
except Exception as e:
    errors.append(f"cannot import the handler: {e!r}")

if errors:
    print(f"FAIL ({machine}):")
    print("\n".join(f"    {e}" for e in errors))
    sys.exit(1)
print(f"OK ({machine}): {len(own)} native extensions imported, {len(pycs)} checked-hash .pyc, handler imported")
EOF
done
