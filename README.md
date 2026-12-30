# ionis-apps

Go downloaders and ingesters for the IONIS project's raw data.

## Overview

Command-line tools for ingesting and processing amateur radio propagation data from multiple sources: WSPR, WsprDaemon, Reverse Beacon Network, contest logs (CQ/ARRL), PSK Reporter, and solar and geomagnetic data. All ingestion tools use the ch-go native ClickHouse protocol with LZ4 compression for maximum throughput. The PSK Reporter MQTT collector writes to disk (gzip JSONL) for durability and replayability.

These tools load the **raw ("bronze") layer**, which holds what each source sent. On 19 December 2026 all 24 raw
tables passed an independent audit. The cleaned ("silver") layer is built from them in
[ionis-core](https://github.com/IONIS-AI/ionis-core), which also holds the
[IONIS Data Spec](https://github.com/IONIS-AI/ionis-core/blob/main/docs/IONIS-DATA-SPEC-TABLES.md) that defines every table.

## Applications

### WSPR Tools

| Command | Source Format | Throughput | Description |
|---------|--------------|------------|-------------|
| `wspr-reload` | archive, wspr.live files, 2026-05 export | — | Rebuild wspr.bronze from its kept inputs into a new table |
| `wspr-live-ingest` | wspr.live .jsonl.gz | — | Each day's spots into wspr.bronze, by the reload's rules |
| `wspr-download` | — | — | Parallel archive downloader (reload input) |
| `wspr-live-download` | — | — | Fetches each day's spots from wspr.live |
| `wsprdaemon-download` | — | — | Fetches WsprDaemon's spots and noise, one UTC day of one table per request |
| `wsprdaemon-ingest` | WsprDaemon Parquet | — | Loads WsprDaemon's spots and noise as served |

### Contest Tools

| Command | Description |
|---------|-------------|
| `contest-download` | Downloads public Cabrillo logs (CQ WW, WPX, ARRL DX, and 12 other contests): only what the listings added, one request every 3 s, each arrival recorded with its SHA-256 |
| `contest-ingest` | Parses and ingests Cabrillo v1/v2/v3 into ClickHouse (258K rps, watermark) |

### RBN Tools

| Command | Description |
|---------|-------------|
| `rbn-download` | Downloads daily RBN ZIP archives (2009-present) |
| `rbn-ingest` | Ingests RBN CSV into ClickHouse (10.32 Mrps, watermark) |

### PSK Reporter Tools

| Command | Description |
|---------|-------------|
| `pskr-capture` | MQTT capture of every message exactly as received (TLS, connection events in the file) → hourly gzip JSONL |
| `pskr-capture-ingest` | Capture files → `pskr.capture_bronze`, one row per line; `-standby` adds a standby capture's messages the table lacks, by `sq` |

`pskr-collector` and `pskr-ingest` were retired in 4.9.0. The collector's grid check erased valid grids; `pskr.bronze` is frozen at its last load (2026-09-26 15:24:47 UTC).

### Solar Tools

| Command | Description |
|---------|-------------|
| `solar-kp-download` / `solar-kp-ingest` | Kp/ap, GFZ definitive archive (1932-) → `solar.kp_bronze` |
| `solar-sfi-download` / `solar-sfi-ingest` | F10.7, Penticton (2004-) → `solar.sfi_bronze` |
| `solar-ssn-download` / `solar-ssn-ingest` | Sunspot number, SIDC (1818-) → `solar.ssn_bronze` |
| `goes-xrs-download` / `goes-xrs-ingest` | GOES X-ray 1-min, NCEI archive 2017– → `solar.goes_xrs_1m_bronze` |
| `solar-hp30-download` / `solar-hp30-ingest` | Hp30, the half-hourly geomagnetic index |
| `solar-versions` | Keeps every version of each solar index value, with when it was first received |
| `dscovr-ingest` | Real-time solar wind, every 15 minutes |
| `dscovr-archive-download` / `dscovr-archive-ingest` | Archived DSCOVR solar wind (NCEI) |
| `solar-download` | SWPC nowcast JSON, read by `solar-live-update` |

### Utility Tools

| Command | Description |
|---------|-------------|
| `db-validate` | ClickHouse schema and data validation |
| `lake-sync` | Copies each recorded download into the raw archive, with its checksum |

## Data Pipeline Summary

**Raw layer: about 31.9 billion rows on 19 December 2026.** WsprDaemon spots overlap WSPR, and noise rows are
measurements rather than spots, so distinct signal reports number roughly 26 billion.

| Source | Rows | Tool |
|--------|-----:|------|
| WSPR (WSPRnet archive and wspr.live) | 13.30B | `wspr-live-ingest`, `wspr-reload` |
| PSK Reporter, earlier collector (frozen) | 7.25B | retired |
| WsprDaemon spots | 4.19B | `wsprdaemon-ingest` |
| PSK Reporter, current capture | 2.92B | `pskr-capture-ingest` |
| Reverse Beacon Network | 2.39B | `rbn-ingest` |
| WsprDaemon noise measurements | 1.39B | `wsprdaemon-ingest` |
| Contest logs (QSOs) | 0.40B | `contest-ingest` |
| Solar and geomagnetic, with revision histories | 33M | `solar-*`, `dscovr-*`, `goes-xrs-*` |

## Idempotent Pipeline (v3.0.5+)

Every data source follows a paired **download → ingest** pattern. Downloaders write files to disk (never touch ClickHouse). Ingesters read files from disk and load into ClickHouse (never touch the network). All ingesters track progress via `{db}.ingest_log` watermark tables (ReplacingMergeTree).

| Source | Downloader | Ingester | Watermark Table |
|--------|-----------|----------|-----------------|
| WSPR | `wspr-live-download` | `wspr-live-ingest` | `wspr.ingest_log` |
| WsprDaemon | `wsprdaemon-download` | `wsprdaemon-ingest` | `wspr.wsprdaemon_ingest_log` (run together by `wsprdaemon-refresh.timer`) |
| RBN | `rbn-download` | `rbn-ingest` | `rbn.ingest_log` |
| Contest | `contest-download` | `contest-ingest` | `contest.ingest_log` (run together weekly by `contest-refresh.timer`; `contest-ingest -reconcile` reports listing vs disk vs loaded) |
| PSKR | `pskr-capture` | `pskr-capture-ingest` | `pskr.capture_ingest_log` |
| Solar (per source) | `solar-{kp,sfi,ssn,hp30}-download`, `goes-xrs-download` | `solar-{kp,sfi,ssn,hp30}-ingest`, `goes-xrs-ingest` | — (each pair run together by its refresh timer) |

### Ingest Modes

All watermark-enabled ingesters support three modes:

```text
--incremental   (default) Skip files already in watermark. For WSPR, re-ingest
                if file has grown (cumulative monthly archives).
--full          Process all files. Drop partitions before reload, update watermark.
--prime         Bootstrap watermark for existing files without loading data.
--dry-run       List files that would be processed, then exit.
```

### Watermark Schema

Each `{db}.ingest_log` table uses the same schema:

```sql
CREATE TABLE {db}.ingest_log (
    file_path    String,         -- Relative path from source dir
    file_size    UInt64,         -- Bytes at load time (detects growth)
    row_count    UInt64,         -- Rows loaded (0 = primed entry)
    loaded_at    DateTime,       -- UTC timestamp
    elapsed_ms   UInt32,         -- Processing time
    hostname     LowCardinality(String)  -- Which host ingested
) ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY (file_path);
```

## Band Normalization (v2.1.0+)

All CSV ingesters normalize the band column from the frequency field using `internal/bands.GetBand()`, producing correct ADIF band IDs (102-111 for HF).

## Requirements

- Go 1.24+
- ClickHouse server
- ionis-core (database schemas)

## Building

```bash
make all       # Build all binaries
make wspr      # Build WSPR tools only
make solar     # Build Solar tools only
make pskr      # Build PSK Reporter tools only
make help      # Show help
```

## Installation

### From COPR (Recommended)

```bash
sudo dnf copr enable ki7mt/ionis-ai
sudo dnf install ionis-apps-wspr
sudo dnf install ionis-apps-solar
sudo dnf install ionis-apps-contest   # contest logs and RBN
sudo dnf install ionis-apps-pskr
```

### Upgrading from ki7mt-ai-lab-apps

The `ionis-apps` package includes `Obsoletes: ki7mt-ai-lab-apps` for seamless upgrade:

```bash
sudo dnf copr enable ki7mt/ionis-ai
sudo dnf upgrade --refresh
```

### From Source

```bash
sudo make install
```

## Related Repositories

| Repository | Purpose |
|------------|---------|
| [ionis-core](https://github.com/IONIS-AI/ionis-core) | The data spec, schemas, silver build and checks |
| [ionis-cuda](https://github.com/IONIS-AI/ionis-cuda) | CUDA signature embedding engine |
| [ionis-training](https://github.com/IONIS-AI/ionis-training) | PyTorch model training |
| [ionis-validate](https://github.com/IONIS-AI/ionis-validate) | Model validation suite (PyPI) |
| [ionis-docs](https://github.com/IONIS-AI/ionis-docs) | Documentation site |

## License

GPL-3.0-or-later — See [COPYING](COPYING)

## Author

Greg Beam, KI7MT
