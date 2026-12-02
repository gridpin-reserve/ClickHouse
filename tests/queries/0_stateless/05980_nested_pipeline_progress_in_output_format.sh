#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE big (n UInt64) ENGINE = MergeTree ORDER BY n AS SELECT number FROM numbers(100000);
    CREATE TABLE dst (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE TABLE mv_src (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE TABLE mv_dst (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE MATERIALIZED VIEW mv TO mv_dst AS
        WITH RECURSIVE r AS (SELECT n FROM mv_src UNION ALL SELECT n + 1 FROM r WHERE n < 3)
        SELECT n FROM r
        SETTINGS enable_analyzer = 1;
    CREATE TABLE mv_alias ENGINE = Alias('mv_src');
    CREATE TABLE mv_distributed AS mv_src ENGINE = Distributed(test_shard_localhost, currentDatabase(), mv_src);
"

get_counter()
{
    local value
    value=$(grep -o "\"$1\": *\"\?[0-9]*" | grep -o '[0-9]*$' | tail -n1)
    echo "${value:-0}"
}

framed_last_progress()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&framing_output_format=JSONEachPacketString&$1" -d "$2" | grep '"packet":"progress"' | tail -n1
}

RECURSIVE_CTE="
    WITH RECURSIVE r AS (
        SELECT toUInt64(0) AS i
        UNION ALL
        SELECT r.i + 1 FROM r, (SELECT sum(n + 1) AS s FROM big) AS b
        WHERE r.i < 5 AND b.s > 0)
    SELECT count() FROM r
    SETTINGS enable_analyzer = 1, optimize_use_implicit_projections = 0, optimize_trivial_count_query = 0"

# The rows read by the recursive steps depend on the join order, so compare with the total in `X-ClickHouse-Summary`,
# which `http_wait_end_of_query` makes final. The minimum is what the recursive steps read in any join order.
print_cte_progress()
{
    local response summary reported
    response=$(${CLICKHOUSE_CURL} -sS -i "${CLICKHOUSE_URL}&http_wait_end_of_query=1&$2" -d "$3")
    summary="$(echo "$response" | grep 'X-ClickHouse-Summary' | get_counter read_rows)/$(echo "$response" | grep 'X-ClickHouse-Summary' | get_counter written_rows)"
    reported="$(echo "$response" | grep -v 'X-ClickHouse-Summary' | get_counter "$4")/$(echo "$response" | grep -v 'X-ClickHouse-Summary' | get_counter written_rows)"
    if [ "$reported" = "$summary" ] && [ "${summary%/*}" -ge "$5" ]; then echo -e "$1\t1"; else echo -e "$1\t0 (reported $reported, summary $summary)"; fi
}

FRAMED="framing_output_format=JSONEachPacketString"

print_cte_progress "recursive CTE, FORMAT JSON" "" "${RECURSIVE_CTE} FORMAT JSON" rows_read 100000
print_cte_progress "recursive CTE, framed" "${FRAMED}" "${RECURSIVE_CTE} FORMAT JSONEachRow" read_rows 100000
# The `INSERT` itself reads one row, the rest are read by the recursive steps in the view.
print_cte_progress "recursive CTE in a materialized view, framed" "${FRAMED}&async_insert=0" \
    "INSERT INTO mv_src SELECT toUInt64(0)" read_rows 2
# These tables run their own `INSERT` into `mv_src`.
print_cte_progress "the same through Alias, framed" "${FRAMED}&async_insert=0" \
    "INSERT INTO mv_alias SELECT toUInt64(0)" read_rows 2
print_cte_progress "the same through Distributed, framed" \
    "${FRAMED}&async_insert=0&distributed_foreground_insert=1&prefer_localhost_replica=1" \
    "INSERT INTO mv_distributed SELECT toUInt64(0)" read_rows 2
# The `INSERT` of `CREATE ... AS SELECT` runs before the output format exists.
print_cte_progress "CREATE TABLE AS SELECT, framed" "${FRAMED}" \
    "CREATE TABLE created (n UInt64) ENGINE = Memory AS SELECT number FROM numbers(10)" read_rows 10

print_insert_progress()
{
    local progress
    progress=$(framed_last_progress "$2" "$3")
    echo -e "$1\t$(echo "$progress" | get_counter read_rows)\t$(echo "$progress" | get_counter written_rows)"
}

print_insert_progress "sync INSERT SELECT, framed" "async_insert=0" "INSERT INTO dst SELECT n FROM big"

ASYNC_INSERT_SELECT="async_insert=1&wait_for_async_insert=1&async_insert_select_as_async_insert=1&optimize_trivial_insert_select=0&max_threads=1"

print_insert_progress "async INSERT SELECT, framed" "${ASYNC_INSERT_SELECT}&max_block_size=1000" \
    "INSERT INTO dst SELECT number FROM numbers(10)"

print_insert_progress "async INSERT SELECT with fallback, framed" "${ASYNC_INSERT_SELECT}&max_block_size=4" \
    "INSERT INTO dst SELECT number FROM numbers(32)"

print_insert_progress "async INSERT VALUES, framed" "async_insert=1&wait_for_async_insert=1" \
    "INSERT INTO dst VALUES (1), (2), (3)"
