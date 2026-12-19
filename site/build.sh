#!/usr/bin/env bash
set -euo pipefail

source_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
output_dir=${1:?Pass the Pages output directory}

install -Dm644 "$source_dir/index.html" "$output_dir/index.html"
install -Dm644 "$source_dir/index.html" "$output_dir/404.html"
