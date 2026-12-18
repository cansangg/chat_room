#!/usr/bin/env bash
set -e

if ! docker info >/dev/null 2>&1; then
  echo "错误：Docker 未启动，请先打开 Docker Desktop。"
  exit 1
fi

docker compose up -d --build
echo "启动完成！访问地址: http://127.0.0.1:8080"
docker compose ps
docker compose logs -f --tail=1 chat_server