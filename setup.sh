#!/usr/bin/env bash
# Полная установка окружения для разработки. Повторный запуск безопасен.
#   1) uv в ~/.local/bin (сверка контрольной суммы с релизом на GitHub)
#   2) venv на Python 3.12 + зависимости из requirements-dev.lock
#   3) Chromium для Playwright и его системные библиотеки
#   4) локальные Postgres 16 и Redis 7 (scripts/dev-services.sh)
#   5) .env из .env.example и миграции
set -euo pipefail
cd "$(dirname "$0")"

if ! command -v uv >/dev/null; then
  tmp="$(mktemp -d)"
  base=https://github.com/astral-sh/uv/releases/latest/download
  curl -sSLf -o "$tmp/uv.tar.gz" "$base/uv-x86_64-unknown-linux-gnu.tar.gz"
  curl -sSLf -o "$tmp/uv.sha256" "$base/uv-x86_64-unknown-linux-gnu.tar.gz.sha256"
  (cd "$tmp" && echo "$(cut -d' ' -f1 uv.sha256)  uv.tar.gz" | sha256sum -c -)
  tar -xzf "$tmp/uv.tar.gz" -C "$tmp"
  mkdir -p ~/.local/bin && install -m 755 "$tmp"/uv-*/uv "$tmp"/uv-*/uvx ~/.local/bin/
  rm -rf "$tmp"
  export PATH="$HOME/.local/bin:$PATH"
fi

[ -x venv/bin/python ] || uv venv --python 3.12 venv
export VIRTUAL_ENV="$PWD/venv"
uv pip install -q -r requirements-dev.lock
uv pip install -q --no-deps -e .

venv/bin/playwright install chromium
if command -v sudo >/dev/null; then
  sudo venv/bin/playwright install-deps chromium >/dev/null
fi

scripts/dev-services.sh start

[ -f .env ] || cp .env.example .env
venv/bin/alembic upgrade head

echo
echo "Готово. Тесты: venv/bin/pytest -q"
echo "Сервисы: venv/bin/python -m app {web|worker|scheduler|bot|listener}"
