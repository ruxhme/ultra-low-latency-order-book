#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
build_jobs="${HFT_BUILD_JOBS:-2}"
cmake_prefix_path="${CMAKE_PREFIX_PATH:-}"

if [[ "$(uname -s)" == "Darwin" ]] && command -v brew >/dev/null 2>&1; then
    boost_prefix="$(brew --prefix boost)"
    openssl_prefix="$(brew --prefix openssl@3)"
    cmake_prefix_path="${boost_prefix};${openssl_prefix}${cmake_prefix_path:+;${cmake_prefix_path}}"
fi

cmake_prefix_args=()
if [[ -n "${cmake_prefix_path}" ]]; then
    cmake_prefix_args+=("-DCMAKE_PREFIX_PATH=${cmake_prefix_path}")
fi

cmake -S "${repo_root}" -B "${repo_root}/build" \
    -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON "${cmake_prefix_args[@]}"
cmake --build "${repo_root}/build" --parallel "${build_jobs}"
ctest --test-dir "${repo_root}/build" --output-on-failure

cmake -S "${repo_root}" -B "${repo_root}/build-asan" \
    -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=ON -DHFT_ENABLE_SANITIZERS=ON \
    "${cmake_prefix_args[@]}"
cmake --build "${repo_root}/build-asan" --parallel "${build_jobs}"
ASAN_OPTIONS=halt_on_error=1 UBSAN_OPTIONS=halt_on_error=1 \
    ctest --test-dir "${repo_root}/build-asan" --output-on-failure
