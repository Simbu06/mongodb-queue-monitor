#!/usr/bin/env bash
set -eu
umask 077
cd -- "$(dirname -- "$0")"
if [ ! -x .venv/bin/python ] || [ "${1:-}" = "setup" ]; then
    python3 -m venv .venv
    .venv/bin/python -m pip install -r requirements.txt
fi
case "${1:-}" in
    setup|tests) exec .venv/bin/python -B -m unittest -v ;;
    *) exec .venv/bin/python -B monitor.py "$@" ;;
esac
