#!/usr/bin/env bash
# Gera a imagem do bridge a partir do código (docker/Dockerfile, dois estágios).
#
#   scripts/build.sh                       # imagem skykeep-bridge:local
#   RUN_TESTS=1 scripts/build.sh           # roda `cargo test` antes de compilar
#   BUILD_JOBS=2 scripts/build.sh          # limita o cargo a 2 processos (máquina pequena)
#   BRIDGE_IMAGE=meu/bridge:1 scripts/build.sh --no-cache   # outro nome; o resto vai ao docker
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
exec docker build -f "$here/docker/Dockerfile" \
  --build-arg RUN_TESTS="${RUN_TESTS:-0}" \
  --build-arg BUILD_JOBS="${BUILD_JOBS:-0}" \
  -t "${BRIDGE_IMAGE:-skykeep-bridge:local}" \
  "$@" "$here"
