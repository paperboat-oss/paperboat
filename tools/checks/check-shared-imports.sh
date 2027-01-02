#!/usr/bin/env bash
# Shared is embeddable: no CLI, relay, edge, helper or server module may enter its production or test import closure.
set -euo pipefail
cd "$(dirname "$0")/../../shared"
for target in linux darwin windows; do
  modules=$(GOOS="$target" CGO_ENABLED=0 go list -deps -test -f '{{if .Module}}{{.Module.Path}}{{end}}' ./...)
  while IFS= read -r module; do
    case "$module" in
      github.com/paperboat-oss/paperboat|github.com/paperboat-oss/paperboat/cli|github.com/paperboat-oss/paperboat/relay|github.com/paperboat-oss/paperboat/edge|github.com/paperboat-oss/paperboat/helper|github.com/paperboat-oss/paperboat/server)
        echo "shared import boundary failed on $target: $module" >&2
        exit 1
        ;;
    esac
  done <<< "$modules"
  echo "shared import boundary: $target PASS"
done
