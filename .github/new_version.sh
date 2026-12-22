#!/usr/bin/env bash
# Works out if this pull request needs a new image, and which number it gets.
# Usage: new_version.sh <image> <files that go into the image>
set -euo pipefail

image=$1
shift

version_in() { grep -A 2 -- "- name: $image\$" "$1" | grep newTag | cut -d '"' -f 2; }

git show origin/main:kustomization.yaml > /tmp/main.yaml
old=$(version_in /tmp/main.yaml || true)
new=$(version_in kustomization.yaml)

if [ "$new" != "$old" ]; then
  echo "number=$new"
elif ! git diff --quiet origin/main -- "$@"; then
  echo "The code changed, so raise newTag for $image in kustomization.yaml." >&2
  exit 1
fi
