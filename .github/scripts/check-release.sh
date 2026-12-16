#!/usr/bin/env bash
set -euo pipefail

version=$(mix run --no-compile --no-deps-check --no-start -e 'IO.write(Mix.Project.config()[:version])')
if [[ "$GITHUB_REF_TYPE" == tag ]]; then
  if [[ "$GITHUB_REF_NAME" != "v$version" ]]; then
    echo "::error::Expected tag v$version to match mix.exs"
    exit 1
  fi
  if ! git merge-base --is-ancestor HEAD origin/main; then
    echo "::error::Release commit must be on main"
    exit 1
  fi
fi

status=$(curl --silent --show-error --retry 3 --max-time 20 -o /dev/null \
  -w '%{http_code}' "https://hex.pm/api/packages/ash_mongodb/releases/$version")
case "$status" in
  404) echo 'unpublished=true' >> "$GITHUB_OUTPUT" ;;
  200)
    echo "::notice::ash_mongodb $version already exists on Hex. Skipping publication."
    echo 'unpublished=false' >> "$GITHUB_OUTPUT"
    ;;
  *) echo "::error::Unexpected response from Hex (HTTP $status)"; exit 1 ;;
esac
