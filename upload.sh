#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

MSG="${1:-update $(date '+%Y-%m-%d %H:%M:%S')}"

if [ -z "$(git status --porcelain)" ]; then
    echo "没有需要提交的修改"
else
    git add -A
    git commit -m "$MSG"
fi

git pull --rebase origin main
git push origin main

echo "已上传: $MSG"
