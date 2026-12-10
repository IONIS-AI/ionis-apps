#!/usr/bin/env bash
# wsprdaemon-backfill.sh — WSPR spots at minutes 0-9 of each hour, 2023-10-01 to 2025-06-01, from
# WsprDaemon's own receiver uploads, into wspr.wsprdaemon_raw. A one-off, run from a checkout; not packaged.
#
# WHY. In wspr.bronze, minutes 0-9 of every hour are about 75-80% depleted from 2023-10 to 2025-05 (except
# 2025-01): about 393M spots. The loss is at wsprnet itself (wspr.live, WsprDaemon's wsprnet copy and bronze
# agree), so no wsprnet copy fills it. WsprDaemon's receivers uploaded to WsprDaemon directly, with no such
# gap. Rob Robinett (AI6VN) consented to this use; the data is CC BY 4.0. Credit, wherever it is used:
#   "Spot and noise data from WsprDaemon (https://wsprdaemon.org), CC BY 4.0."
# Analysis: /mnt/ionis-models/analyses/m2-completeness/.
#
# WHAT. Two separate steps, so every load has its raw file to be checked against:
#   download  One UTC day per request, minutes 0-9 only, every column as WsprDaemon serves it, as Parquet,
#             kept unmodified in ARCHIVE/<YYYY-MM-DD>.parquet (archive-pool/wspr-data, backed up to
#             TrueNAS). A day already archived is never fetched again. A request in progress writes only
#             under ARCHIVE/.partial/, which is emptied when a run starts and when it exits, and a day
#             reaches the archive only by a rename once it is complete and readable: a stopped download
#             leaves nothing half-written beside the raw files.
#   load      Each archived day into wspr.wsprdaemon_raw, with source='wsprdaemon', checked row for row
#             against its file. A day already loaded is skipped. wspr.bronze is not touched: which of these
#             spots bronze lacks is decided afterwards, by match rules into wspr.backfill_wsprdaemon.
# Both resume where they stopped. One run at a time (a lock in ARCHIVE).
#
# HOW HARD WE ASK. WsprDaemon is run by volunteers; its nginx allows 40 requests a minute per address. This
# makes one request at a time and starts them at least PACE seconds apart (15 s: 4 a minute, a tenth of the
# limit). A 429 or 503 with Retry-After is waited out as asked (clamped to 1 minute..1 hour); any other
# failure tries the second server once and then stops the run rather than retrying. Never parallel.
#
#   scripts/wsprdaemon-backfill.sh download|load [first-day [end-day]]
#                                         (default 2023-10-01 2025-06-01, end exclusive)
set -euo pipefail

STEP=${1:-}
[[ $STEP = download || $STEP = load ]] || { echo "usage: $0 download|load [first-day [end-day]]" >&2; exit 2; }
FIRST=${2:-2023-10-01}
END=${3:-2025-06-01}
ARCHIVE=${WSPRDAEMON_ARCHIVE:-/mnt/wspr-data/wsprdaemon/spots-minute-0-9}
SERVERS=(https://wd1.wsprdaemon.org https://wd2.wsprdaemon.org)
CH=http://127.0.0.1:8123
PACE=${WSPRDAEMON_PACE:-15}
UA="ionis-ai-wspr-backfill/1 (IONIS-AI; WsprDaemon consent per AI6VN)"
COLUMNS="time, band, rx_sign, rx_lat, rx_lon, rx_loc, tx_sign, tx_lat, tx_lon, tx_loc, distance, azimuth, rx_azimuth, frequency, power, snr, drift, version, code, frequency_mhz, rx_id, v_lat, v_lon, c2_noise, sync_quality, dt, decode_cycles, jitter, rms_noise, blocksize, metric, osd_decode, nhardmin, ipass, proxy_upload, ov_count, rx_status, band_m, id, ingested_at"

[[ $FIRST =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ && $END =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "dates are YYYY-MM-DD" >&2; exit 2; }
[[ $PACE =~ ^[0-9]+$ ]] && (( PACE >= 15 )) || { echo "WSPRDAEMON_PACE is at least 15 seconds" >&2; exit 2; }

ch() {  # ch <sql> [curl args...]: ClickHouse on this machine
  local sql=$1; shift
  curl -sS --fail-with-body --max-time 600 --data-binary "$sql" "$@" "$CH/"
}


mkdir -p "$ARCHIVE" "$ARCHIVE/.partial"
exec 9>"$ARCHIVE/.lock"
flock -n 9 || { echo "wsprdaemon-backfill: another run holds $ARCHIVE/.lock" >&2; exit 1; }
PARTIAL=$ARCHIVE/.partial
rm -f "$PARTIAL"/*
trap 'rm -f "$PARTIAL"/*' EXIT
trap 'exit 143' INT TERM HUP
[ -f "$ARCHIVE/README.md" ] || cat > "$ARCHIVE/README.md" <<'EOF'
# WsprDaemon spots, minutes 0-9 of each hour, 2023-10-01 to 2025-06-01

One file per UTC day, exactly as served by `wsprdaemon.spots` (`SELECT * ... WHERE toMinute(time) < 10`,
`FORMAT Parquet`), fetched by ionis-apps `scripts/wsprdaemon-backfill.sh` with the consent of Rob Robinett,
AI6VN. Loaded into ClickHouse `wspr.wsprdaemon_raw`.

Spot and noise data from WsprDaemon (https://wsprdaemon.org), CC BY 4.0.
EOF

last_start=0
fetch_day() {  # fetch_day <day> <final>: one request (two at most, across the servers) into .partial; 0 on success
  local day=$1 final=$2 out next sql url status retry wait
  out=$PARTIAL/$day.parquet
  next=$(date -u -d "$day + 1 day" +%F)
  sql="SELECT * FROM wsprdaemon.spots WHERE time >= '$day 00:00:00' AND time < '$next 00:00:00' AND toMinute(time) < 10 FORMAT Parquet"
  url=$(python3 -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1]))' "$sql")
  for server in "${SERVERS[@]}"; do
    while :; do
      wait=$(( last_start + PACE - $(date +%s) )); (( wait > 0 )) && sleep "$wait"
      last_start=$(date +%s)
      status=$(curl -sS --max-time 600 -A "$UA" -D "$out.headers" -o "$out.part" -w '%{http_code}' \
        "$server/?query=$url" || echo 000)
      if [ "$status" = 200 ]; then
        # Decode every column, not only the footer's row count, before the file may enter the archive.
        clickhouse-local --input-format Parquet -q "SELECT * FROM table FORMAT Null" < "$out.part" >/dev/null 2>&1 || {
          echo "  $day: $server sent a file that is not readable Parquet" >&2; break; }
        if ! mv "$out.part" "$final"; then
          echo "wsprdaemon-backfill: could not move $day into $ARCHIVE" >&2; return 1
        fi
        rm -f "$out.headers"; return 0
      fi
      retry=$(tr -d '\r' < "$out.headers" 2>/dev/null | awk -F': *' 'tolower($1)=="retry-after"{print $2}' | tail -1)
      if [[ ($status = 429 || $status = 503) && $retry =~ ^[0-9]+$ ]]; then
        (( retry < 60 )) && retry=60; (( retry > 3600 )) && retry=3600
        echo "  $day: $server asked us to wait ($status, Retry-After $retry s); waiting" >&2
        sleep "$retry"; continue
      fi
      echo "  $day: $server answered HTTP $status" >&2
      break
    done
  done
  rm -f "$out.part" "$out.headers"
  return 1
}

load_day() {  # load_day <parquet>: the file's rows into wspr.wsprdaemon_raw, through ClickHouse on this machine
  local insert
  insert=$(python3 -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1]))' \
    "INSERT INTO wspr.wsprdaemon_raw ($COLUMNS) FORMAT Parquet")
  curl -sS --fail-with-body --max-time 600 -o /dev/null -H 'Content-Type: application/octet-stream' \
    --data-binary "@$1" "$CH/?query=$insert"
}

download() {
  local day=$FIRST fetched=0 held=0
  while [[ $day < $END ]]; do
    if [ -s "$ARCHIVE/$day.parquet" ]; then
      held=$((held + 1))
    else
      fetch_day "$day" "$ARCHIVE/$day.parquet" || {
        echo "wsprdaemon-backfill: download stopped at $day (fetch failed); rerun to resume" >&2; exit 1; }
      echo "$day: downloaded"; fetched=$((fetched + 1))
    fi
    day=$(date -u -d "$day + 1 day" +%F)
  done
  echo "wsprdaemon-backfill: $fetched days downloaded, $held already archived"
}

load() {
  local day=$FIRST loaded=0 skipped=0 missing=0 rows_total=0 file have rows got
  ch "CREATE TABLE IF NOT EXISTS wspr.wsprdaemon_raw (
    time DateTime, band Int16, rx_sign LowCardinality(String), rx_lat Float32, rx_lon Float32,
    rx_loc LowCardinality(String), tx_sign LowCardinality(String), tx_lat Float32, tx_lon Float32,
    tx_loc LowCardinality(String), distance Int32, azimuth Int16, rx_azimuth Int16, frequency UInt64,
    power Int8, snr Int8, drift Int8, version LowCardinality(Nullable(String)), code Int8,
    frequency_mhz Float64, rx_id LowCardinality(String), v_lat Float32, v_lon Float32, c2_noise Float32,
    sync_quality UInt16, dt Float32, decode_cycles UInt32, jitter Int16, rms_noise Float32,
    blocksize UInt16, metric Int32, osd_decode UInt8, nhardmin UInt16, ipass UInt8, proxy_upload UInt8,
    ov_count UInt32, rx_status LowCardinality(String), band_m Int16, id UInt64, ingested_at DateTime,
    fetched_day Date DEFAULT toDate(time),
    source LowCardinality(String) DEFAULT 'wsprdaemon'
  ) ENGINE = MergeTree PARTITION BY toYYYYMM(time) ORDER BY (time, rx_sign, tx_sign)
  COMMENT 'WSPR spots at minutes 0-9, 2023-10..2025-05, from WsprDaemon receiver uploads (scripts/wsprdaemon-backfill.sh in ionis-apps). Spot and noise data from WsprDaemon (https://wsprdaemon.org), CC BY 4.0. Raw: which of these bronze lacks is in wspr.backfill_wsprdaemon.'"
  while [[ $day < $END ]]; do
    file=$ARCHIVE/$day.parquet
    if [ ! -s "$file" ]; then
      missing=$((missing + 1)); day=$(date -u -d "$day + 1 day" +%F); continue
    fi
    have=$(ch "SELECT count() FROM wspr.wsprdaemon_raw WHERE fetched_day = '$day'")
    if (( have > 0 )); then
      skipped=$((skipped + 1)); day=$(date -u -d "$day + 1 day" +%F); continue
    fi
    rows=$(clickhouse-local --input-format Parquet -q "SELECT count() FROM table" < "$file" 2>/dev/null) || {
      echo "wsprdaemon-backfill: $file is not readable Parquet; stopping (the raw file is left for inspection)" >&2; exit 1; }
    load_day "$file" || { echo "wsprdaemon-backfill: loading $day failed; stopping" >&2; exit 1; }
    got=$(ch "SELECT count() FROM wspr.wsprdaemon_raw WHERE fetched_day = '$day'")
    [ "$got" = "$rows" ] || { echo "wsprdaemon-backfill: $day loaded $got of $rows rows; stopping" >&2; exit 1; }
    echo "$day: $rows spots"
    loaded=$((loaded + 1)); rows_total=$((rows_total + rows))
    day=$(date -u -d "$day + 1 day" +%F)
  done
  echo "wsprdaemon-backfill: $loaded days loaded ($rows_total spots), $skipped already loaded, $missing not downloaded yet"
}

"$STEP"
