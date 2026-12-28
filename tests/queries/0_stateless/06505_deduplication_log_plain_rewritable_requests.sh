#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A disk that cannot append gets the current file of the deduplication log overwritten by every insert. The log must not
# create a file per insert, because then every insert also removes an outdated file, which takes a copy and several deletes.

endpoint="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/"

function insert()
{
    ${CLICKHOUSE_CLIENT} --async_insert 0 --insert_deduplication_token "$1" --query_id "${CLICKHOUSE_TEST_UNIQUE_NAME}_$2" --query "INSERT INTO dedup VALUES ($1)"
}

function count_log_files()
{
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM s3('${endpoint}**/deduplication_log_*.txt', 'clickhouse', 'clickhouse', 'One')"
}

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS dedup SYNC;
    CREATE TABLE dedup (key Int32) ENGINE = MergeTree ORDER BY key PARTITION BY key % 2
    SETTINGS disk = disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = s3_plain_rewritable, endpoint = '${endpoint}',
                         access_key_id = clickhouse, secret_access_key = clickhouse),
             non_replicated_deduplication_window = 3;
    SYSTEM STOP MERGES dedup;
"

for i in {1..10}; do insert "$i" "first_$i"; done
insert 10 duplicate

echo '-- 10 rows, one file of the log'
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM dedup"
count_log_files

echo '-- the inserts do not copy or delete objects'
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT count(), sum(ProfileEvents['S3CopyObject']), sum(ProfileEvents['S3DeleteObjects'])
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND query_id LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}_first_%'
"

echo '-- the window is the same after the log is loaded again: 8, 9 and 10 are duplicates, 7 is not'
${CLICKHOUSE_CLIENT} --query "DETACH TABLE dedup SYNC; ATTACH TABLE dedup; SYSTEM STOP MERGES dedup"
for i in 8 9 10 7; do insert "$i" "second_$i"; done
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM dedup"

echo '-- the window is 9, 10, 7 now; removed parts are not deduplicated, also after the log is loaded again'
${CLICKHOUSE_CLIENT} --query "ALTER TABLE dedup DROP PARTITION 1"
${CLICKHOUSE_CLIENT} --query "DETACH TABLE dedup SYNC; ATTACH TABLE dedup; SYSTEM STOP MERGES dedup"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM dedup"
for i in 7 9; do insert "$i" "third_$i"; done
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM dedup"

echo '-- the window can be changed'
${CLICKHOUSE_CLIENT} --query "ALTER TABLE dedup MODIFY SETTING non_replicated_deduplication_window = 1"
${CLICKHOUSE_CLIENT} --query "DETACH TABLE dedup SYNC; ATTACH TABLE dedup; SYSTEM STOP MERGES dedup"
for i in 9 7; do insert "$i" "fourth_$i"; done
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM dedup"

${CLICKHOUSE_CLIENT} --query "DROP TABLE dedup SYNC"
