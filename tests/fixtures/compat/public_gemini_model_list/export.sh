#!/bin/bash
set -euo pipefail

fixture_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
checkout=/tmp/oxyproxy-plan.By3tcP/CLIProxyAPI
revision=1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd
if [[ $(git -C "$checkout" rev-parse HEAD) != "$revision" ]]; then
  printf 'Pinned Go checkout revision mismatch\n' >&2
  exit 1
fi

overlay=$(mktemp "$fixture_dir/.overlay.XXXXXX")
trap 'rm -f "$overlay"' EXIT
printf '{"Replace":{"%s/internal/api/oxy_gemini_model_list_export_test.go":"%s/model_list_export_test.go"}}\n' "$checkout" "$fixture_dir" > "$overlay"
cd -- "$checkout"
OXY_GEMINI_MODEL_LIST_OUT="$fixture_dir/model_list.json" \
  go test -overlay "$overlay" ./internal/api -run '^TestOxyGeminiModelListExport$' -count=1
