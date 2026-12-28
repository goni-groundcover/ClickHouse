#include <base/pathToString.h>
#include <filesystem>
#include <Disks/IDisk.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/WriteMode.h>
#include <Disks/supportWritingWithAppend.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <Storages/MergeTree/MergeTreeDeduplicationLog.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <algorithm>
#include <boost/algorithm/string/join.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>

#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_FSYNC;
}

namespace FailPoints
{
    extern const char deduplication_log_fail_durable_drop_sync[];
}

namespace
{

/// On a disk that cannot append, a log is overwritten as a whole by every operation until it reaches this size.
/// The time and the price of a small upload almost do not depend on its size, so a log should be large enough to make
/// the creation and the removal of log files rare, and small enough to keep the uploads small.
constexpr size_t MAX_OVERWRITTEN_LOG_SIZE = 64 * 1024;

/// On a disk that cannot append, how many outdated logs an operation can remove. An operation creates at most one log, so any
/// limit greater than one gets rid of all outdated logs eventually. There can be as many of them as records in the window
/// after an upgrade from a version that created a log per operation, and it would take too long to remove them all at once.
constexpr size_t MAX_LOGS_TO_DROP_PER_OPERATION = 2;

/// Deduplication operation part was dropped or added
enum class MergeTreeDeduplicationOp : uint8_t
{
    ADD = 1,
    DROP = 2,
};

/// Record for deduplication on disk
struct MergeTreeDeduplicationLogRecord
{
    MergeTreeDeduplicationOp operation{};
    std::string part_name;
    std::string block_id;
};

void writeRecord(const MergeTreeDeduplicationLogRecord & record, WriteBuffer & out)
{
    writeIntText(static_cast<uint8_t>(record.operation), out);
    writeChar('\t', out);
    writeString(record.part_name, out);
    writeChar('\t', out);
    writeString(record.block_id, out);
    writeChar('\n', out);
    out.next();
}

void readRecord(MergeTreeDeduplicationLogRecord & record, ReadBuffer & in)
{
    uint8_t op = 0;
    readIntText(op, in);
    record.operation = static_cast<MergeTreeDeduplicationOp>(op);
    assertChar('\t', in);
    readString(record.part_name, in);
    assertChar('\t', in);
    readString(record.block_id, in);
    assertChar('\n', in);
}

void overwriteLog(const DiskPtr & disk, const std::string & path, std::string_view content)
{
    /// The previous contents of the file must not be lost if the server is killed in the middle of the write.
    WriteSettings write_settings;
    write_settings.object_storage_write_atomically = true;

    const size_t buf_size = std::clamp<size_t>(content.size(), 1, DBMS_DEFAULT_BUFFER_SIZE);
    auto writer = disk->writeFile(path, buf_size, WriteMode::Rewrite, write_settings);
    try
    {
        writer->write(content.data(), content.size());
        writer->finalize();
        writer->sync();
    }
    catch (...)
    {
        writer->cancel();
        throw;
    }
}

std::string getLogPath(const std::string & prefix, size_t number)
{
    std::filesystem::path path(prefix);
    path /= std::filesystem::path(std::string{"deduplication_log_"} + std::to_string(number) + ".txt");
    return pathToGenericString(path);
}

size_t getLogNumber(const std::string & path_str)
{
    std::filesystem::path path(path_str);
    std::string filename = pathToGenericString(path.stem());
    Strings filename_parts;
    boost::split(filename_parts, filename, boost::is_any_of("_"));

    return parse<size_t>(filename_parts[2]);
}

}

MergeTreeDeduplicationLog::MergeTreeDeduplicationLog(
    const std::string & logs_dir_, size_t deduplication_window_, const MergeTreeDataFormatVersion & format_version_, DiskPtr disk_)
    : logs_dir(logs_dir_)
    , deduplication_window(deduplication_window_)
    , rotate_interval(deduplication_window_ * 2) /// actually it doesn't matter
    , format_version(format_version_)
    , deduplication_map(deduplication_window)
    , disk(disk_)
    , disk_supports_writing_with_append(supportWritingWithAppend(disk))
    , can_overwrite_atomically(!disk_supports_writing_with_append && disk->getObjectStorage()->supportsAtomicWrite())
{
    if (deduplication_window != 0 && !disk->existsDirectory(logs_dir))
        disk->createDirectories(logs_dir);
}

void MergeTreeDeduplicationLog::load(const PartExists & part_exists)
{
    /// Table state: not charged to the query that happens to touch it, and kept in the arena for state
    /// that outlives queries rather than fragmenting the ones serving them.
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    if (!disk->existsDirectory(logs_dir))
    {
        if (auto * object_storage = dynamic_cast<DiskObjectStorage *>(disk.get()))
        {
            // MetadataStorageType::Plain does not have directory concept. When checking `logs_dir` existence, it might return false.
            if (object_storage->getMetadataStorage()->getType() != MetadataStorageType::Plain)
                return;
        }
    }

    for (auto it = disk->iterateDirectory(logs_dir); it->isValid(); it->next())
    {
        const auto & path = it->path();
        auto log_number = getLogNumber(path);
        existing_logs[log_number] = {path, 0};
    }

    /// We should know which logs are exist even in case
    /// of deduplication_window = 0
    if (!existing_logs.empty())
        current_log_number = existing_logs.rbegin()->first;

    if (deduplication_window != 0)
    {
        /// Order important, we load history from the begging to the end
        for (auto & [log_number, desc] : existing_logs)
        {
            std::optional<size_t> truncate_to;
            const bool check_tail = can_overwrite_atomically && log_number == current_log_number;
            try
            {
                desc.entries_count = loadSingleLog(desc.path, check_tail ? part_exists : PartExists{}, truncate_to);
            }
            catch (...)
            {
                /// A transient failure must not make us skip recovery and start a newer log.
                if (check_tail && (isRetryableException(std::current_exception()) || isIOErrorException(std::current_exception())))
                    throw;
                tryLogCurrentException(__PRETTY_FUNCTION__, "Error while loading MergeTree deduplication log on path " + desc.path);
            }

            if (truncate_to)
            {
                /// A later insert can reuse the missing part's block number. Repair the log before accepting
                /// inserts and fail the attach if the repair fails, so the next attach checks the same tail.
                LOG_WARNING(getLogger("MergeTreeDeduplicationLog"),
                    "Removing records for a missing final part from deduplication log {} at offset {}", desc.path, *truncate_to);
                if (*truncate_to == 0)
                    disk->removeFileIfExists(desc.path);
                else
                {
                    StringWithMemoryTracking prefix(*truncate_to, '\0');
                    disk->readFile(desc.path, getReadSettings())->readStrict(prefix.data(), prefix.size());
                    overwriteLog(disk, desc.path, prefix);
                }
            }
        }

        if (!disk_supports_writing_with_append)
        {
            /// Leave the recovered log closed. The next operation creates a new file.
            startNewLog();
            return;
        }

        /// Start new log, drop previous
        rotateAndDropIfNeeded();

        /// If the current log is unfinished, an appending writer for it is opened lazily on the first
        /// written record (see `prepareToWrite`). Opening it eagerly here would add a phantom blob to the
        /// log file on object storages when the table is shut down without writing any record: finalizing
        /// an empty `WriteMode::Append` buffer registers the blob in the metadata without uploading any
        /// object, and a subsequent load would fail to read it (e.g. with `NoSuchKey` on S3).
    }
}

size_t MergeTreeDeduplicationLog::loadSingleLog(
    const std::string & path, const PartExists & part_exists, std::optional<size_t> & truncate_to)
{
    auto read_buf = disk->readFile(path, getReadSettings());

    /// `MergeTreeSink` publishes the log before renaming the part under the parts lock. A crash or
    /// failed metadata commit can leave the final part's records on disk without the part. Defer
    /// the whole group until we know it is committed, so it cannot evict valid ids from a full window.
    VectorWithMemoryTracking<std::string> pending_ids;
    std::string pending_part;
    size_t pending_offset = 0;
    auto apply_pending = [&]
    {
        auto info = MergeTreePartInfo::fromPartName(pending_part, format_version);
        for (const auto & id : pending_ids)
            deduplication_map.insert(id, info);
        pending_ids.clear();
    };

    size_t total_entries = 0;
    while (!read_buf->eof())
    {
        const size_t offset = read_buf->count();
        MergeTreeDeduplicationLogRecord record;
        readRecord(record, *read_buf);
        if (!pending_ids.empty() && (record.operation != MergeTreeDeduplicationOp::ADD || pending_part != record.part_name))
            apply_pending();

        if (record.operation == MergeTreeDeduplicationOp::DROP)
            deduplication_map.erase(record.block_id);
        else if (part_exists)
        {
            if (pending_ids.empty())
            {
                pending_part = std::move(record.part_name);
                pending_offset = offset;
            }
            pending_ids.push_back(std::move(record.block_id));
        }
        else
            deduplication_map.insert(record.block_id, MergeTreePartInfo::fromPartName(record.part_name, format_version));
        total_entries++;
    }

    if (!pending_ids.empty())
    {
        if (!part_exists(MergeTreePartInfo::fromPartName(pending_part, format_version)))
        {
            truncate_to = pending_offset;
            return total_entries - pending_ids.size();
        }
        apply_pending();
    }
    return total_entries;
}

void MergeTreeDeduplicationLog::rotate()
{
    /// We don't deduplicate anything so we don't need any writers
    if (deduplication_window == 0)
        return;

    /// Open the new log before finalizing the current one. If opening fails, nothing has changed
    /// and `current_writer` still points to a live buffer, so the log stays usable.
    /// Otherwise, `current_writer` would be left finalized and the next write to it would fail
    /// with the logical error "Cannot write to finalized buffer".
    size_t new_log_number = current_log_number + 1;
    MergeTreeDeduplicationLogNameDescription new_log_description{getLogPath(logs_dir, new_log_number), 0};
    auto new_writer = disk->writeFile(new_log_description.path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite);
    existing_logs.emplace(new_log_number, new_log_description);

    /// Nothing below can throw.
    /// `finalize` throws a logical error on a canceled buffer, which has nothing left to flush.
    if (current_writer && !current_writer->isCanceled())
    {
        try
        {
            current_writer->finalize();
            current_writer->sync();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__, "Error while writing MergeTree deduplication log on path " + existing_logs[current_log_number].path + ", lost records: " + DB::toString(existing_logs[current_log_number].entries_count));
            current_writer->cancel();
            records_may_be_lost = true;
        }
    }

    current_log_number = new_log_number;
    current_writer = std::move(new_writer);
}

void MergeTreeDeduplicationLog::dropOutdatedLogs(size_t max_logs_to_drop)
{
    size_t current_sum = 0;
    size_t remove_from_value = 0;
    /// Go from end to the beginning
    for (auto itr = existing_logs.rbegin(); itr != existing_logs.rend(); ++itr)
    {
        /// Never drop the current active log — it may still be open for writing
        if (itr->first == current_log_number)
        {
            current_sum += itr->second.entries_count;
            continue;
        }

        if (current_sum >= deduplication_window)
        {
            /// We have more logs than required, all older files (excluding current) can be dropped
            remove_from_value = itr->first;
            break;
        }

        auto & description = itr->second;
        current_sum += description.entries_count;
    }

    /// If we found some logs to drop
    if (remove_from_value != 0)
    {
        /// Go from the beginning to the end and drop all outdated logs
        for (auto itr = existing_logs.begin(); itr != existing_logs.end() && max_logs_to_drop > 0; --max_logs_to_drop)
        {
            size_t number = itr->first;
            LOG_DEBUG(getLogger("MergeTreeDeduplicationLog"), "Dropping outdated deduplication log {}", itr->second.path);
            /// A writer that was canceled instead of finalized never published its path on an
            /// object-storage disk, so the log this entry names may not exist.
            disk->removeFileIfExists(itr->second.path);
            itr = existing_logs.erase(itr);
            if (remove_from_value == number)
                break;
        }
    }

}

void MergeTreeDeduplicationLog::rotateAndDropIfNeeded()
{
    chassert(disk_supports_writing_with_append);

    /// If we don't have logs at all or already have enough records in current
    if (existing_logs.empty() || existing_logs[current_log_number].entries_count >= rotate_interval)
    {
        rotate();
        dropOutdatedLogs();
    }
}

void MergeTreeDeduplicationLog::rotateAndDropIfNeededAfterWrite()
{
    /// The records are already written and applied to the in-memory map, so failing here would
    /// report an operation that has actually succeeded as failed. For an insert this means that the
    /// block IDs stay published for a part that never became active, and a retry of the insert
    /// would be wrongly deduplicated. Rotation is only housekeeping, and it is retried on the next
    /// operation, because `rotate` leaves the state untouched when it fails.
    try
    {
        rotateAndDropIfNeeded();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, "Error while rotating MergeTree deduplication log in " + logs_dir + ", will retry on the next operation");
    }
}

void MergeTreeDeduplicationLog::prepareToWrite()
{
    chassert(disk_supports_writing_with_append);

    /// A failed flush cancels the writer, and a canceled buffer rejects every later write, so a dead
    /// writer must be replaced.
    if (current_writer && (current_writer->isCanceled() || current_writer->isFinalized()))
    {
        /// A canceled writer has failed to flush, so the records written to it may be lost.
        if (current_writer->isCanceled())
            records_may_be_lost = true;
        rotate();
    }
    else if (!current_writer)
    {
        /// There is no writer for an unfinished log until the first record is written to it, so open
        /// it here (see the comment in `load`).
        if (!existing_logs.empty())
            current_writer = disk->writeFile(existing_logs.rbegin()->second.path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Append);
        else
            rotate();
    }

    chassert(current_writer != nullptr);
}

void MergeTreeDeduplicationLog::startNewLog()
{
    ++current_log_number;
    current_log_content.clear();
    current_log_is_unpublished = false;
}

void MergeTreeDeduplicationLog::publishCurrentLog(size_t num_new_records)
{
    /// Remember the log before writing it: a failed write may leave the file, and it has to be removed with the other old logs.
    auto & description = existing_logs.try_emplace(
        current_log_number, MergeTreeDeduplicationLogNameDescription{getLogPath(logs_dir, current_log_number), 0}).first->second;
    description.entries_count += num_new_records;

    /// Reset only when everything is written, so it remains set if anything below throws.
    current_log_is_unpublished = true;

    overwriteLog(disk, description.path, current_log_content);
    current_log_is_unpublished = false;
}

void MergeTreeDeduplicationLog::rotateAndDropAfterPublish() noexcept
{
    chassert(!current_log_is_unpublished);

    /// The operation has already succeeded, and this is only housekeeping, which is retried on the next operation
    /// (see also `rotateAndDropIfNeededAfterWrite`).
    try
    {
        /// A backend that truncates its target before writing must never reuse a published log.
        if (!can_overwrite_atomically || current_log_content.size() >= MAX_OVERWRITTEN_LOG_SIZE)
            startNewLog();

        dropOutdatedLogs(MAX_LOGS_TO_DROP_PER_OPERATION);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, "Error while removing outdated MergeTree deduplication logs in " + logs_dir + ", will retry on the next operation");
    }
}

void MergeTreeDeduplicationLog::addPartAndPublish(const std::vector<std::string> & block_ids, const MergeTreePartInfo & part_info)
{
    MergeTreeDeduplicationLogRecord record;
    record.operation = MergeTreeDeduplicationOp::ADD;
    record.part_name = part_info.getPartNameAndCheckFormat(format_version);

    WriteBufferFromOwnString records;
    for (const auto & block_id : block_ids)
    {
        record.block_id = block_id;
        writeRecord(record, records);
    }

    const size_t previous_size = current_log_content.size();
    current_log_content += records.str();

    try
    {
        publishCurrentLog(block_ids.size());
    }
    catch (...)
    {
        /// The insert fails, so its records must not be published by the next operation. The state of the file is unknown now:
        /// it may have the new records if the upload succeeded but the metadata commit failed. The next write or
        /// `shutdown` replaces them. After a crash, `load` checks the final part before replaying its records.
        current_log_content.resize(previous_size);
        existing_logs[current_log_number].entries_count -= block_ids.size();
        throw;
    }

    for (const auto & block_id : block_ids)
        deduplication_map.insert(block_id, part_info);

    rotateAndDropAfterPublish();
}

void MergeTreeDeduplicationLog::dropPartAndPublish(const MergeTreePartInfo & drop_part_info, bool sync_to_disk, bool include_covered_parts)
{
    WriteBufferFromOwnString records;
    std::vector<std::string> block_ids;

    for (const auto & [block_id, part_info] : deduplication_map)
    {
        if (include_covered_parts ? drop_part_info.contains(part_info) : drop_part_info == part_info)
        {
            MergeTreeDeduplicationLogRecord record;
            record.operation = MergeTreeDeduplicationOp::DROP;
            record.part_name = part_info.getPartNameAndCheckFormat(format_version);
            record.block_id = block_id;
            writeRecord(record, records);
            block_ids.push_back(block_id);
        }
    }

    /// The previous operation could fail to write its records, and a durable removal has to make them durable too.
    if (block_ids.empty() && !(sync_to_disk && current_log_is_unpublished))
        return;

    current_log_content += records.str();
    for (const auto & block_id : block_ids)
        deduplication_map.erase(block_id);

    /// Unlike in `addPart`, the records stay in `current_log_content` if they fail to be written, so the next operation
    /// writes them. The part is removed anyway, and a retry of its insert must not be deduplicated.
    try
    {
        publishCurrentLog(block_ids.size());
    }
    catch (...)
    {
        if (sync_to_disk)
            throw;

        /// The part is usually removed from the table already, so it is too late to fail, and the caller
        /// would not remove the other parts from the log.
        tryLogCurrentException(__PRETTY_FUNCTION__, "Error while writing MergeTree deduplication log in " + logs_dir + ", will retry on the next operation");
        return;
    }

    rotateAndDropAfterPublish();
}

bool MergeTreeDeduplicationLog::containsAny(const std::vector<std::string> & block_ids)
{
    std::lock_guard lock(state_mutex);

    if (deduplication_window == 0)
        return false;

    for (const auto & block_id : block_ids)
        if (deduplication_map.contains(block_id))
            return true;

    return false;
}

std::vector<MergeTreeDeduplicationLog::AddPartResult> MergeTreeDeduplicationLog::addPart(const std::vector<std::string> & block_ids, const MergeTreePartInfo & part_info)
{
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    std::lock_guard lock(state_mutex);

    /// We support zero case because user may want to disable deduplication with
    /// ALTER MODIFY SETTING query. It's much more simpler to handle zero case
    /// here then destroy whole object, check for null pointer from different
    /// threads and so on.
    if (deduplication_window == 0)
        return {};

    std::vector<MergeTreeDeduplicationLog::AddPartResult> result;

    /// If we already have this block let's deduplicate it
    for (const auto & block_id : block_ids)
    {
        if (deduplication_map.contains(block_id))
        {
            auto info = deduplication_map.get(block_id);
            result.emplace_back(info, block_id);
        }
    }

    if (!result.empty())
        return result;

    if (stopped)
    {
        throw Exception(ErrorCodes::ABORTED, "Storage has been shutdown when we add this part.");
    }

    if (!disk_supports_writing_with_append)
    {
        addPartAndPublish(block_ids, part_info);
        return {};
    }

    prepareToWrite();

    for (const auto & block_id : block_ids)
    {
        /// Create new record
        MergeTreeDeduplicationLogRecord record;
        record.operation = MergeTreeDeduplicationOp::ADD;
        record.part_name = part_info.getPartNameAndCheckFormat(format_version);
        record.block_id = block_id;
        /// Write it to disk
        writeRecord(record, *current_writer);
        /// We have one more record in current log
        existing_logs[current_log_number].entries_count++;
        /// Add to deduplication map
        deduplication_map.insert(record.block_id, part_info);
    }

    rotateAndDropIfNeededAfterWrite();

    return {};
}

void MergeTreeDeduplicationLog::dropPart(const MergeTreePartInfo & drop_part_info, bool sync_to_disk, bool include_covered_parts)
{
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    std::lock_guard lock(state_mutex);

    /// We support zero case because user may want to disable deduplication with
    /// ALTER MODIFY SETTING query. It's much more simpler to handle zero case
    /// here then destroy whole object, check for null pointer from different
    /// threads and so on.
    if (deduplication_window == 0)
        return;

    if (stopped)
    {
        throw Exception(ErrorCodes::ABORTED, "Storage has been shutdown when we drop this part.");
    }

    if (!disk_supports_writing_with_append)
    {
        dropPartAndPublish(drop_part_info, sync_to_disk, include_covered_parts);
        return;
    }

    /// A previous durable removal failed after removing its records from memory, so this call would not write them again,
    /// and a later successful sync of the log does not make the earlier records durable.
    if (sync_to_disk && durable_drop_failed)
        throw Exception(ErrorCodes::CANNOT_FSYNC,
            "Cannot durably remove part {} from the deduplication log, because a previous durable removal failed",
            drop_part_info.getPartNameForLogs());

    /// Reset only after everything is synced, so it remains set if anything below throws.
    if (sync_to_disk)
        durable_drop_failed = true;

    for (auto itr = deduplication_map.begin(); itr != deduplication_map.end(); /* no increment here, we erasing from map */)
    {
        const auto & part_info = itr->value;
        /// Part is covered by dropped part, let's remove it from
        /// deduplication history
        if (include_covered_parts ? drop_part_info.contains(part_info) : drop_part_info == part_info)
        {
            prepareToWrite();

            /// Create drop record
            MergeTreeDeduplicationLogRecord record;
            record.operation = MergeTreeDeduplicationOp::DROP;
            record.part_name = part_info.getPartNameAndCheckFormat(format_version);
            record.block_id = itr->key;
            /// Write it to disk
            writeRecord(record, *current_writer);
            /// We have one more record on disk
            existing_logs[current_log_number].entries_count++;

            /// Increment itr before erase, otherwise it will invalidated
            ++itr;
            /// Remove block_id from in-memory table
            deduplication_map.erase(record.block_id);

            /// A rotation syncs the log it finalizes, and a failure to sync it sets `records_may_be_lost`, which is checked below.
            rotateAndDropIfNeededAfterWrite();
        }
        else
        {
            ++itr;
        }
    }

    if (!sync_to_disk)
        return;

    /// Everything written so far is synced, even if there were no records to remove. The records of the part may have been
    /// evicted from the window by newer records rather than removed, and if those newer records were lost after a power loss,
    /// the old records would be restored on load, although the part is detached.
    if (records_may_be_lost || (current_writer && current_writer->isCanceled()))
        throw Exception(ErrorCodes::CANNOT_FSYNC,
            "Cannot durably remove part {} from the deduplication log, because some records of the log may be lost",
            drop_part_info.getPartNameForLogs());

    fiu_do_on(FailPoints::deduplication_log_fail_durable_drop_sync,
    {
        throw Exception(ErrorCodes::CANNOT_FSYNC, "Injected failure to sync the deduplication log");
    });

    if (current_writer && !current_writer->isFinalized())
        current_writer->sync();

    /// The records may be in a log that was created just now, so its directory entry must be durable too.
    if (auto guard = disk->getDirectorySyncGuard(logs_dir))
        guard->sync();

    durable_drop_failed = false;
}

void MergeTreeDeduplicationLog::setDeduplicationWindowSize(size_t deduplication_window_)
{
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    std::lock_guard lock(state_mutex);

    if (stopped)
        return;

    const bool window_changed = deduplication_window != deduplication_window_;

    /// `load` replays the logs with the new window, which can bring back block ids that are no longer in memory,
    /// so the block ids that stay in the window are written to a new log, and all the older logs are dropped.
    if (window_changed && (deduplication_window != 0 || !existing_logs.empty()))
    {
        size_t evicted = deduplication_map.size() > deduplication_window_ ? deduplication_map.size() - deduplication_window_ : 0;
        size_t snapshot_log_number = current_log_number + 1;
        MergeTreeDeduplicationLogNameDescription snapshot_log_description{getLogPath(logs_dir, snapshot_log_number), 0};
        auto snapshot_writer = disk->writeFile(snapshot_log_description.path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite);

        /// The new log is added to `existing_logs` only when it is complete, so if anything fails, the old logs stay as they were.
        try
        {
            for (const auto & [block_id, part_info] : deduplication_map)
            {
                if (evicted > 0)
                {
                    --evicted;
                    continue;
                }

                MergeTreeDeduplicationLogRecord record;
                record.operation = MergeTreeDeduplicationOp::ADD;
                record.part_name = part_info.getPartNameAndCheckFormat(format_version);
                record.block_id = block_id;
                writeRecord(record, *snapshot_writer);
                snapshot_log_description.entries_count++;
            }

            snapshot_writer->finalize();
            snapshot_writer->sync();
        }
        catch (...)
        {
            snapshot_writer->cancel();
            disk->removeFileIfExists(snapshot_log_description.path);
            throw;
        }

        /// The current log is dropped below with the other old logs, so its writer is not needed anymore.
        if (current_writer)
            current_writer->cancel();
        current_writer.reset();

        existing_logs.emplace(snapshot_log_number, snapshot_log_description);
        current_log_number = snapshot_log_number;

        for (auto itr = existing_logs.begin(); itr != existing_logs.end() && itr->first < snapshot_log_number;)
        {
            LOG_DEBUG(getLogger("MergeTreeDeduplicationLog"), "Dropping outdated deduplication log {}", itr->second.path);
            /// A writer that was canceled instead of finalized never published its path on an
            /// object-storage disk, so the log this entry names may not exist.
            disk->removeFileIfExists(itr->second.path);
            itr = existing_logs.erase(itr);
        }
    }

    deduplication_window = deduplication_window_;
    rotate_interval = deduplication_window * 2;

    /// If settings was set for the first time with ALTER MODIFY SETTING query
    if (deduplication_window != 0 && !disk->existsDirectory(logs_dir))
        disk->createDirectories(logs_dir);

    deduplication_map.setMaxSize(deduplication_window);

    if (!disk_supports_writing_with_append)
    {
        /// The log with the snapshot is complete.
        if (window_changed)
            startNewLog();
        return;
    }

    rotateAndDropIfNeeded();

    /// If the current log is unfinished, an appending writer for it is opened lazily on the first
    /// written record (see `prepareToWrite` and the comment in `load`).
}


void MergeTreeDeduplicationLog::shutdown()
{
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    std::lock_guard lock(state_mutex);
    if (stopped)
        return;

    stopped = true;

    if (current_log_is_unpublished)
    {
        try
        {
            publishCurrentLog(/*num_new_records=*/ 0);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__, "Error while writing MergeTree deduplication log in " + logs_dir);
        }
    }

    if (current_writer)
    {
        /// If an error has occurred during finalize, we'd like to have the exception set for reset.
        /// Otherwise, we'll be in a situation when a finalization didn't happen, and we didn't get
        /// any error, causing logical error (see ~MemoryBuffer()).
        try
        {
            /// `finalize` throws a logical error on a canceled buffer, which has nothing left to flush.
            if (!current_writer->isCanceled())
            {
                current_writer->finalize();
                current_writer->sync();
            }
            current_writer.reset();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
            current_writer->cancel();
            current_writer.reset();
        }
    }
}

MergeTreeDeduplicationLog::~MergeTreeDeduplicationLog()
{
    shutdown();

    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    deduplication_map.clear();
    existing_logs.clear();
}

}
