#!/usr/bin/env bash
set -euo pipefail

root="$(git rev-parse --show-toplevel)"
cd "$root"

chmod +x \
  scripts/check-commit-identity.sh \
  scripts/install-hooks.sh \
  .githooks/commit-msg \
  .githooks/pre-push

git config core.hooksPath .githooks
git config --unset-all commit.template >/dev/null 2>&1 || true

printf '%s\n' 'Git hooks installed. core.hooksPath=.githooks'
