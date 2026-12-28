#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# On a disk that cannot append, the current file of the deduplication log is overwritten by every insert until it is large
# enough, then the next file is started, and the old one is removed when the new one covers the window.

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work_dir}"
mkdir -p "${work_dir}/disk"

function run()
{
    ${CLICKHOUSE_LOCAL} --path "${work_dir}/data" --max_block_size 1 --min_insert_block_size_rows 1 --max_insert_threads 1 --async_insert 0 --deduplicate_insert_select force_enable --query "$1" \
        -- --custom_local_disks_base_directory="${work_dir}/"
}

function log_files()
{
    find "${work_dir}/disk" -name 'deduplication_log_*.txt' -printf '%f\n' | sort -V
}

retry="
    INSERT INTO d.dedup SETTINGS insert_deduplication_token = 'first' VALUES (0);
    INSERT INTO d.dedup SETTINGS insert_deduplication_token = 'second' VALUES (0);
    SELECT count() FROM d.dedup;
"

# Every row of `INSERT SELECT` is a separate block with its own record in the log.
# The size of a file of the log is limited by 64 KiB, which is about 1100 records.
echo '-- the window needs both files, and both retries are duplicates after a restart'
run "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.dedup (key UInt64) ENGINE = MergeTree ORDER BY key
    SETTINGS disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = object_storage, object_storage_type = local,
                         metadata_type = plain_rewritable, path = '${work_dir}/disk/'),
             non_replicated_deduplication_window = 300, parts_to_delay_insert = 100000, parts_to_throw_insert = 100000;
    INSERT INTO d.dedup SELECT number FROM numbers(950) ORDER BY ALL;
    INSERT INTO d.dedup SETTINGS insert_deduplication_token = 'first' VALUES (0);
    INSERT INTO d.dedup SELECT number FROM numbers(1000, 250) ORDER BY ALL;
    INSERT INTO d.dedup SETTINGS insert_deduplication_token = 'second' VALUES (0);
"
log_files
run "${retry}"

echo '-- the newer files cover the window, the oldest one is removed, and only the second insert is still in the window'
run "INSERT INTO d.dedup SELECT number FROM numbers(2000, 250) ORDER BY ALL"
log_files
run "${retry}"

run "DROP TABLE d.dedup SYNC"
rm -rf "${work_dir}"
