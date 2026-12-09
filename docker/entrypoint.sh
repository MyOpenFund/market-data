#!/bin/sh
# No arguments: write the crontab from DAILY_CRON and run it under supercronic.
# With arguments (e.g. `market-data daily --check`): run them as given.
set -eu

if [ "$#" -gt 0 ]; then
    exec "$@"
fi

: "${DAILY_CRON:=30 4 * * 2-6}"
case "$DAILY_CRON" in
    *[!0-9A-Za-z\ \*/,-]*) echo "DAILY_CRON: invalid characters" >&2; exit 2 ;;
esac

# The root filesystem is read-only in the NAS recipe: the crontab lives in /tmp.
crontab_file="${CRONTAB_FILE:-/tmp/crontab}"
printf '%s market-data daily --write\n' "$DAILY_CRON" > "$crontab_file"
exec supercronic "$crontab_file"
