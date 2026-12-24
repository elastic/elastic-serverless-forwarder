#!/usr/bin/env bash
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.

# Installs the Lambda runtime dependencies for both x86_64 and arm64 into a
# single directory, so one deployment package runs on either architecture.
#
# This works because CPython tags compiled extensions with the platform
# (e.g. meteorjson.cpython-312-x86_64-linux-gnu.so vs
# meteorjson.cpython-312-aarch64-linux-gnu.so) and only loads the one matching
# the running interpreter. The script fails if the two installs collide on
# any file other than per-wheel metadata, which would happen if a dependency
# ships untagged or abi3 (.abi3.so) extensions, or resolves to different
# versions per architecture.

set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo "Usage: $0 target-dir [requirements-file]"
    echo "    target-dir: directory to install the dependencies into (must be missing or empty)"
    echo "    requirements-file: pip requirements file (default: requirements.txt)"
    exit 1
fi

TARGET_DIR="$1"
REQUIREMENTS="${2:-requirements.txt}"

# Refuse to merge into existing content: leftovers from an earlier or failed
# build would end up in the package without anyone noticing.
if [[ -e "${TARGET_DIR}" && ( ! -d "${TARGET_DIR}" || -n "$(ls -A "${TARGET_DIR}")" ) ]]; then
    echo "ERROR: ${TARGET_DIR} already exists and is not an empty directory" >&2
    exit 1
fi
# Must match the Lambda runtime (Runtime: python3.12 in the templates).
# Not read from the environment: images such as python:3.12 export
# PYTHON_VERSION with the patch level (e.g. 3.12.16).
LAMBDA_PYTHON_VERSION=3.12
# AWS recommends manylinux_2_28 for the Python 3.12+ runtimes (Amazon Linux 2023).
# pip does not fall back to wheels for older glibc versions on its own when
# --platform is given, so manylinux2014 (glibc 2.17) is accepted explicitly too.
MANYLINUX_TAGS=(manylinux_2_28 manylinux2014)
ARCHS=(x86_64 aarch64)

# pip and compileall run under an interpreter of the target Python version: the
# bytecode must match the Lambda runtime for the .pyc files to be used, and pip
# must belong to the interpreter that was checked, not whichever pip3 is on PATH.
PYTHON_BIN="${PYTHON_BIN:-python${LAMBDA_PYTHON_VERSION}}"
if ! command -v "${PYTHON_BIN}" >/dev/null 2>&1; then
    PYTHON_BIN=python3
fi
if [[ "$("${PYTHON_BIN}" -c 'import sys; print("%d.%d" % sys.version_info[:2])')" != "${LAMBDA_PYTHON_VERSION}" ]]; then
    echo "ERROR: Python ${LAMBDA_PYTHON_VERSION} is required to compile the dependencies (set PYTHON_BIN)" >&2
    exit 1
fi

WORK_DIR=$(mktemp -d "${TMPDIR:-/tmp}/esf-deps.XXXXXXXXXX")
trap 'rm -rf "${WORK_DIR}"' EXIT

for arch in "${ARCHS[@]}"; do
    platforms=()
    for tag in "${MANYLINUX_TAGS[@]}"; do
        platforms+=(--platform "${tag}_${arch}")
    done
    echo "Installing ${REQUIREMENTS} for ${arch}"
    "${PYTHON_BIN}" -m pip install --quiet --disable-pip-version-check --no-compile \
        --target "${WORK_DIR}/${arch}" \
        "${platforms[@]}" \
        --implementation cp \
        --python-version "${LAMBDA_PYTHON_VERSION}" \
        --only-binary=:all: \
        -r "${REQUIREMENTS}"
done

# Files present in both installs must be identical, except for wheel metadata:
# - WHEEL and RECORD carry the platform tag and the hashes of the tagged .so files;
# - SBOMs (PEP 770, dist-info/sboms/) list the components of each build, which can
#   differ per architecture. Both are kept, with the architecture in the name.
collisions=()
sboms=()
while IFS= read -r -d '' file; do
    rel="${file#"${WORK_DIR}/${ARCHS[0]}/"}"
    case "${rel}" in
        *.dist-info/WHEEL | *.dist-info/RECORD) continue ;;
    esac
    other="${WORK_DIR}/${ARCHS[1]}/${rel}"
    if [[ -e "${other}" ]] && ! cmp -s "${file}" "${other}"; then
        case "${rel}" in
            *.dist-info/sboms/*) sboms+=("${rel}") ;;
            *) collisions+=("${rel}") ;;
        esac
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
    cp -Rp "${WORK_DIR}/${arch}/." "${TARGET_DIR}/"
done

# e.g. meteorjson.cyclonedx.json -> meteorjson.cyclonedx.x86_64.json and meteorjson.cyclonedx.aarch64.json
for rel in ${sboms[@]+"${sboms[@]}"}; do
    rm "${TARGET_DIR}/${rel}"
    for arch in "${ARCHS[@]}"; do
        cp -p "${WORK_DIR}/${arch}/${rel}" "${TARGET_DIR}/${rel%.*}.${arch}.${rel##*.}"
    done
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

# Precompile with hash-based invalidation (PEP 552). Timestamp-based .pyc files
# record the mtime of their .py source, and packaging does not preserve it: `sam
# package` sets every zip entry to 1980-01-01. Stale .pyc files make Python
# recompile every dependency from source on each cold start, as /var/task is
# read-only and the result is never cached. checked-hash validates against the
# source content instead, so the bytecode stays valid however the files are zipped.
"${PYTHON_BIN}" -m compileall -q -j 0 --invalidation-mode checked-hash "${TARGET_DIR}"

echo "Installed x86_64 and arm64 dependencies into ${TARGET_DIR}"
