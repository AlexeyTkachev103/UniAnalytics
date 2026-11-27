#!/bin/sh
set -eu
umask 077
cd -- "$(dirname -- "$0")"
[ "$#" -ne 1 ] || [ "$1" != '--help' ] || {
    printf 'Usage: ./start.sh [manual|background|restart|reset|stop] [--port 5000] [--airflow-port 8080] [--https-host DOMAIN] [--no-build]\n'
    exit 0
}
if [ "$(id -u)" -eq 0 ]; then
    printf 'Run as a non-root Linux Docker user.\n' >&2
    exit 1
fi
docker compose version >/dev/null
if [ -L .private ] || [ -L .private/venv ]; then
    printf 'Refusing a symlink at .private or .private/venv.\n' >&2
    exit 1
fi
mkdir -p .private
chmod 700 .private
if [ ! -x .private/venv/bin/python ]; then
    python3 -m venv .private/venv
fi
if ! cmp -s private_requirements.txt .private/venv/requirements.installed; then
    .private/venv/bin/python -m pip install --disable-pip-version-check -r private_requirements.txt
    cp private_requirements.txt .private/venv/requirements.installed
fi
exec .private/venv/bin/python deploy.py "$@"
