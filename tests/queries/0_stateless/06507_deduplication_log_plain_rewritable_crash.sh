#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: uses a failpoint in a private `clickhouse-local` process.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

work_dir=$(mktemp -d "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT
mkdir "$work_dir/logs"

# Keep the log on the first disk and force the data parts onto the second one.
# The next object storage commit after enabling the failpoint is then the log overwrite.
cat > "$work_dir/config.xml" <<XML
<clickhouse>
    <storage_configuration>
        <disks><logs>
            <type>object_storage</type>
            <object_storage_type>local</object_storage_type>
            <metadata_type>plain_rewritable</metadata_type>
            <path>$work_dir/logs/</path>
        </logs></disks>
        <policies><mixed><volumes>
            <first><disk>logs</disk><max_data_part_size_bytes>1</max_data_part_size_bytes></first>
            <second><disk>default</disk></second>
        </volumes></mixed></policies>
    </storage_configuration>
</clickhouse>
XML

args=(--config-file "$work_dir/config.xml" --path "$work_dir/data" --async_insert 0)
retry="
    INSERT INTO d.t SETTINGS insert_deduplication_token = 'one' VALUES (1);
    INSERT INTO d.t SETTINGS insert_deduplication_token = 'two' VALUES (2);
"
third="INSERT INTO d.t SETTINGS insert_deduplication_token = 'three' VALUES (3);"
rows="SELECT arraySort(groupArray(k)) FROM d.t;"

# Fill the window. Wait for the failed insert to finish, then kill the process while it
# waits for stdin. A graceful shutdown would repair the log and hide the bug.
coproc LOCAL {
    exec ${CLICKHOUSE_LOCAL} "${args[@]}" --query "
        CREATE DATABASE d ENGINE = Atomic;
        CREATE TABLE d.t (k UInt64) ENGINE = MergeTree ORDER BY k
            SETTINGS storage_policy = 'mixed', non_replicated_deduplication_window = 2;
        SYSTEM STOP MERGES d.t;
        ${retry}
        SYSTEM ENABLE FAILPOINT disk_object_storage_fail_commit_metadata_transaction;
        ${third} -- { serverError FAULT_INJECTED }
        ${rows}
        SELECT count() FROM file(0, TSV, 'k UInt8');
    "
}
pid=$LOCAL_PID
read -r -t 60 before <&"${LOCAL[0]}"
echo "$before"
kill -KILL "$pid"
status=0
wait "$pid" 2>/dev/null || status=$?
test "$status" = 137

# The failed insert must not evict the oldest token. Reuse its part number with a
# different token and restart again to check that the repair was persisted.
${CLICKHOUSE_LOCAL} "${args[@]}" --query "
    ${retry}
    ${rows}
    INSERT INTO d.t SETTINGS insert_deduplication_token = 'four' VALUES (4);
    OPTIMIZE TABLE d.t FINAL;
"
# A merged part still covers the last successful insert.
${CLICKHOUSE_LOCAL} "${args[@]}" --query "
    INSERT INTO d.t SETTINGS insert_deduplication_token = 'four' VALUES (4);
    INSERT INTO d.t SETTINGS insert_deduplication_token = 'two' VALUES (2);
    ${third}
    ${third}
    ${rows}
    DROP TABLE d.t SYNC;
"
