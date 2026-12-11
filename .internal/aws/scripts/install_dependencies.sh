#!/usr/bin/env bash
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.

# Installs the Lambda runtime dependencies for both x86_64 and arm64 into a
# single directory, so one deployment package runs on either architecture.
#
# This works because CPython tags compiled extensions with the platform
# (e.g. orjson.cpython-312-x86_64-linux-gnu.so vs
# orjson.cpython-312-aarch64-linux-gnu.so) and only loads the one matching
# the running interpreter. The script fails if the two installs collide on
# any file other than per-wheel metadata, which would happen if a dependency
# ships untagged or abi3 (.abi3.so) extensions, or resolves to different
# versions per architecture.

set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo "Usage: $0 target-dir [requirements-file]"
    echo "    target-dir: directory to install the dependencies into (created if missing)"
    echo "    requirements-file: pip requirements file (default: requirements.txt)"
    exit 1
fi

TARGET_DIR="$1"
REQUIREMENTS="${2:-requirements.txt}"
PYTHON_VERSION="${PYTHON_VERSION:-3.12}"
# AWS recommends manylinux_2_28 for the Python 3.12+ runtimes (Amazon Linux 2023).
# pip does not fall back to wheels for older glibc versions on its own when
# --platform is given, so manylinux2014 (glibc 2.17) is accepted explicitly too.
MANYLINUX_TAGS=(manylinux_2_28 manylinux2014)
ARCHS=(x86_64 aarch64)

WORK_DIR=$(mktemp -d "${TMPDIR:-/tmp}/esf-deps.XXXXXXXXXX")
trap 'rm -rf "${WORK_DIR}"' EXIT

for arch in "${ARCHS[@]}"; do
    platforms=()
    for tag in "${MANYLINUX_TAGS[@]}"; do
        platforms+=(--platform "${tag}_${arch}")
    done
    echo "Installing ${REQUIREMENTS} for ${arch}"
    pip3 install --quiet --disable-pip-version-check \
        --target "${WORK_DIR}/${arch}" \
        "${platforms[@]}" \
        --implementation cp \
        --python-version "${PYTHON_VERSION}" \
        --only-binary=:all: \
        -r "${REQUIREMENTS}"
done

# Files present in both installs must be identical, except for wheel metadata
# (WHEEL and RECORD carry the platform tag and the hashes of the tagged .so files)
# and bytecode caches.
collisions=()
while IFS= read -r -d '' file; do
    rel="${file#"${WORK_DIR}/${ARCHS[0]}/"}"
    case "${rel}" in
        *.dist-info/WHEEL | *.dist-info/RECORD | *__pycache__/*) continue ;;
    esac
    other="${WORK_DIR}/${ARCHS[1]}/${rel}"
    if [[ -e "${other}" ]] && ! cmp -s "${file}" "${other}"; then
        collisions+=("${rel}")
    fi
done < <(find "${WORK_DIR}/${ARCHS[0]}" -type f -print0)

if [[ ${#collisions[@]} -gt 0 ]]; then
    echo "ERROR: the x86_64 and arm64 dependency trees conflict on these files:" >&2
    printf '    %s\n' "${collisions[@]}" >&2
    echo "A dependency probably ships untagged or abi3 native extensions, or resolved to different versions." >&2
    echo "It cannot share a single multi-architecture package." >&2
    exit 1
fi

mkdir -p "${TARGET_DIR}"
for arch in "${ARCHS[@]}"; do
    # -p keeps modification times: every __pycache__/*.pyc records the mtime of its
    # .py source, and a mismatch makes Python recompile the module from source on
    # each cold start (/var/task is read-only, so the result is never cached).
    cp -Rp "${WORK_DIR}/${arch}/." "${TARGET_DIR}/"
done

# Every native extension must name its architecture, otherwise one interpreter
# would try to load a library built for the other one. Shared libraries vendored
# by auditwheel live in <package>.libs/ with content-hashed names and are fine.
untagged=$(find "${TARGET_DIR}" -name '*.so' -not -path '*.libs/*' \
    -not -name '*-x86_64-linux-gnu.so' -not -name '*-aarch64-linux-gnu.so')
if [[ -n "${untagged}" ]]; then
    echo "ERROR: these native extensions are not tagged with an architecture:" >&2
    echo "${untagged}" | sed 's/^/    /' >&2
    exit 1
fi

echo "Installed x86_64 and arm64 dependencies into ${TARGET_DIR}"
