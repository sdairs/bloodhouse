#!/usr/bin/env bash
# Fetch official ClickBench schema/queries and build deterministic 10k/100k
# datasets (Parquet + TabSeparated) from the official hits_0.parquet partition.
set -euo pipefail

export TZ=UTC

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEFAULT_DATA_DIR="${SCRIPT_DIR}/data"
CH="${CLICKHOUSE_BIN:-/home/al/bloodhouse/oracle/bin/clickhouse}"
if [[ ! -x "$CH" && -x "${SCRIPT_DIR}/../bin/clickhouse" ]]; then
    CH="${SCRIPT_DIR}/../bin/clickhouse"
fi

DATA_DIR="$DEFAULT_DATA_DIR"
FORCE=0

usage() {
    cat <<EOF
Usage: $(basename "$0") [--data-dir DIR] [--force]

Options:
  --data-dir DIR   Directory for hits_*.parquet/hits_*.tsv and hits_0.parquet
                   (default: ${DEFAULT_DATA_DIR})
  --force          Re-download official files and regenerate datasets
  -h, --help       Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --data-dir)
            [[ $# -ge 2 ]] || { echo "error: --data-dir requires a value" >&2; exit 2; }
            DATA_DIR="$2"
            shift 2
            ;;
        --data-dir=*)
            DATA_DIR="${1#*=}"
            shift
            ;;
        --force)
            FORCE=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "error: unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

mkdir -p "$DATA_DIR"

if [[ ! -x "$CH" ]]; then
    echo "error: ClickHouse binary not executable: $CH" >&2
    echo "       (running oracle/clickbench/fetch_clickbench.sh may require oracle/fetch_clickhouse.sh)" >&2
    exit 1
fi

CREATE_SQL="${SCRIPT_DIR}/create.sql"
QUERIES_SQL="${SCRIPT_DIR}/queries.sql"
CREATE_URL="https://raw.githubusercontent.com/ClickHouse/ClickBench/main/clickhouse/create.sql"
QUERIES_URL="https://raw.githubusercontent.com/ClickHouse/ClickBench/main/clickhouse/queries.sql"

download_file() {
    local url="$1" dest="$2"
    local tmp="${dest}.tmp.$$"
    rm -f "$tmp"
    echo "Downloading ${url} -> ${dest}"
    curl -fsSL --retry 3 --retry-delay 5 -o "$tmp" "$url"
    mv "$tmp" "$dest"
}

# 1. Official schema and queries -------------------------------------------------
if [[ "$FORCE" -eq 1 || ! -s "$CREATE_SQL" ]]; then
    download_file "$CREATE_URL" "$CREATE_SQL"
else
    echo "Using existing ${CREATE_SQL}"
fi
if [[ "$FORCE" -eq 1 || ! -s "$QUERIES_SQL" ]]; then
    download_file "$QUERIES_URL" "$QUERIES_SQL"
else
    echo "Using existing ${QUERIES_SQL}"
fi

query_count="$(awk 'NF { c++ } END { print c + 0 }' "$QUERIES_SQL")"
if [[ "$query_count" -ne 43 ]]; then
    echo "error: expected 43 non-empty lines in ${QUERIES_SQL}, found ${query_count}" >&2
    exit 1
fi
echo "Verified ${QUERIES_SQL}: ${query_count} queries (Q0..Q42)"

# 2. Official source partition ---------------------------------------------------
HITS0="${DATA_DIR}/hits_0.parquet"
HITS0_URL="https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet"
need_hits0=1
if [[ "$FORCE" -eq 0 && -f "$HITS0" ]]; then
    size="$(stat -c%s "$HITS0")"
    if [[ "$size" -gt 100000000 ]]; then
        echo "Using existing ${HITS0} (${size} bytes)"
        need_hits0=0
    else
        echo "Existing ${HITS0} is too small (${size} bytes); re-downloading"
    fi
fi
if [[ "$need_hits0" -eq 1 ]]; then
    tmp="${HITS0}.tmp.$$"
    rm -f "$tmp"
    echo "Downloading ${HITS0_URL} -> ${HITS0}"
    curl -fsSL --retry 3 --retry-delay 5 -o "$tmp" "$HITS0_URL"
    mv "$tmp" "$HITS0"
fi

size="$(stat -c%s "$HITS0")"
if [[ "$size" -le 100000000 ]]; then
    echo "error: ${HITS0} is unexpectedly small (${size} bytes)" >&2
    exit 1
fi

# 3. Generate deterministic 10k/100k datasets -----------------------------------
sql_escape() {
    # Escape single quotes for use inside a ClickHouse SQL string literal.
    printf "%s" "$1" | sed "s/'/''/g"
}

generate_dataset() {
    local scale="$1"
    local limit="$2"
    local out_tsv="${DATA_DIR}/hits_${scale}.tsv"
    local out_pq="${DATA_DIR}/hits_${scale}.parquet"

    if [[ "$FORCE" -eq 0 && -s "$out_tsv" && -s "$out_pq" ]]; then
        echo "Using existing hits_${scale}.tsv and hits_${scale}.parquet"
        return
    fi

    echo "Generating hits_${scale} (${limit} rows) from ${HITS0}..."
    local tmp_state
    tmp_state="$(mktemp -d "${TMPDIR:-/tmp}/clickbench_fetch.XXXXXX")"

    local pq_lit tsv_lit pqout_lit
    pq_lit="$(sql_escape "$HITS0")"
    tsv_lit="$(sql_escape "$out_tsv")"
    pqout_lit="$(sql_escape "$out_pq")"

    # Column order in hits_0.parquet matches create.sql's 105 data columns.
    # The raw parquet stores EventDate as UInt16 days-since-epoch and the three
    # timestamp columns as Unix seconds; normalize them to create.sql's Date /
    # DateTime types so both TSV and Parquet load into the unmodified schema.
    local sql
    sql="SET input_format_parquet_preserve_order = 1;
SET max_threads = 1;
CREATE TABLE src ENGINE = Memory AS
SELECT * REPLACE (
    toDateTime(assumeNotNull(EventTime)) AS EventTime,
    toDate(assumeNotNull(EventDate)) AS EventDate,
    toDateTime(assumeNotNull(ClientEventTime)) AS ClientEventTime,
    toDateTime(assumeNotNull(LocalEventTime)) AS LocalEventTime
)
FROM file('${pq_lit}', Parquet)
LIMIT ${limit};
SELECT * FROM src INTO OUTFILE '${tsv_lit}' TRUNCATE FORMAT TabSeparated;
SELECT * FROM src INTO OUTFILE '${pqout_lit}' TRUNCATE FORMAT Parquet;
"

    if ! "$CH" local --path "$tmp_state" --multiquery --query "$sql"; then
        rm -rf "$tmp_state"
        echo "error: failed to generate hits_${scale}" >&2
        exit 1
    fi
    rm -rf "$tmp_state"

    local rows
    rows="$(awk 'END { print NR }' "$out_tsv")"
    if [[ "$rows" -ne "$limit" ]]; then
        echo "error: ${out_tsv} has ${rows} rows, expected ${limit}" >&2
        exit 1
    fi
    local pq_rows
    pq_rows="$("$CH" local --query "SELECT count() FROM file('$(sql_escape "$out_pq")', Parquet) FORMAT TabSeparated")"
    if [[ "$pq_rows" -ne "$limit" ]]; then
        echo "error: ${out_pq} has ${pq_rows} rows, expected ${limit}" >&2
        exit 1
    fi
    echo "Generated ${out_tsv} (${rows} rows) and ${out_pq} (${pq_rows} rows)"
}

generate_dataset 10k 10000
generate_dataset 100k 100000

echo "ClickBench data ready in ${DATA_DIR}"
ls -lh "${DATA_DIR}/hits_0.parquet" \
       "${DATA_DIR}/hits_10k.tsv" "${DATA_DIR}/hits_10k.parquet" \
       "${DATA_DIR}/hits_100k.tsv" "${DATA_DIR}/hits_100k.parquet"
