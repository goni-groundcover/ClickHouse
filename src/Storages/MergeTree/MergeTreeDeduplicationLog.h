#pragma once
#include <base/StringViewHash.h>
#include <Core/Types.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Disks/IDisk.h>
#include <functional>
#include <limits>
#include <map>
#include <list>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace DB
{

/// Description of dedupliction log
struct MergeTreeDeduplicationLogNameDescription
{
    /// Path to log
    std::string path;

    /// How many entries we have in log
    size_t entries_count{};
};

/// Simple string-key HashTable with fixed size based on STL containers.
/// Preserves order using linked list and remove elements
/// on overflow in FIFO order.
template <typename V>
class LimitedOrderedHashMap
{
private:
    struct ListNode
    {
        std::string key;
        V value;
    };
    using Queue = std::list<ListNode>;
    using IndexMap = std::unordered_map<std::string_view, typename Queue::iterator, StringViewHash>;

    Queue queue;
    IndexMap map;
    size_t max_size;
public:
    using iterator = typename Queue::iterator;
    using const_iterator = typename Queue::const_iterator;
    using reverse_iterator = typename Queue::reverse_iterator;
    using const_reverse_iterator = typename Queue::const_reverse_iterator;

    explicit LimitedOrderedHashMap(size_t max_size_)
        : max_size(max_size_)
    {}

    [[nodiscard]] bool contains(const std::string & key) const
    {
        return map.find(key) != map.end();
    }

    [[nodiscard]] V get(const std::string & key) const
    {
        return map.at(key)->value;
    }

    [[nodiscard]] size_t size() const
    {
        return queue.size();
    }

    void setMaxSize(size_t max_size_)
    {
        max_size = max_size_;
        while (size() > max_size)
        {
            map.erase(queue.front().key);
            queue.pop_front();
        }
    }

    bool erase(const std::string & key)
    {
        auto it = map.find(key);
        if (it == map.end())
            return false;

        auto queue_itr = it->second;
        map.erase(it);
        queue.erase(queue_itr);

        return true;
    }

    bool insert(const std::string & key, const V & value)
    {
        auto it = map.find(key);
        if (it != map.end())
            return false;

        if (size() == max_size)
        {
            map.erase(queue.front().key);
            queue.pop_front();
        }

        ListNode elem{key, value};
        auto itr = queue.insert(queue.end(), elem);
        map.emplace(itr->key, itr);
        return true;
    }

    void clear()
    {
        map.clear();
        queue.clear();
    }

    iterator begin() { return queue.begin(); }
    [[nodiscard]] const_iterator begin() const { return queue.cbegin(); }
    iterator end() { return queue.end(); }
    [[nodiscard]] const_iterator end() const { return queue.cend(); }

    reverse_iterator rbegin() { return queue.rbegin(); }
    [[nodiscard]] const_reverse_iterator rbegin() const { return queue.crbegin(); }
    reverse_iterator rend() { return queue.rend(); }
    [[nodiscard]] const_reverse_iterator rend() const { return queue.crend(); }
};

/// Fixed-size log for deduplication in non-replicated MergeTree.
/// Stores records on disk for zero-level parts in human-readable format:
///  operation   part_name       partition_id_check_sum
///  1           88_18_18_0      88_10619499460461868496_9553701830997749308
///  2           77_14_14_0      77_15147918179036854170_6725063583757244937
///  2           77_15_15_0      77_14977227047908934259_8047656067364802772
///  1           77_20_20_0      77_15147918179036854170_6725063583757244937
/// Also stores them in memory in hash table with limited size.
///
/// On a disk that supports appending, records are appended to the current log file. On disks that can only replace
/// a file atomically (`s3_plain_rewritable`), the contents of the current log are also kept in memory, and every operation
/// overwrites the file with all of them. The size of a log file is limited there, so an operation costs one small upload.
/// Creating a file per operation instead would also cost a removal of an outdated file per operation, which takes several
/// requests to the object storage, and would keep a file for every record of the window.
class MergeTreeDeduplicationLog
{
public:
    MergeTreeDeduplicationLog(
        const std::string & logs_dir_,
        size_t deduplication_window_,
        const MergeTreeDataFormatVersion & format_version_,
        DiskPtr disk_);

    struct AddPartResult
    {
        MergeTreePartInfo part_info;
        std::string block_id;
    };
    /// Add part into in-memory hash table and to disk
    /// Return empty block_id and part info if insertion was successful.
    /// Otherwise, in case of duplicate, return block_id with the collision and previous part name with same hash (useful for logging)
    std::vector<AddPartResult> addPart(const std::vector<std::string> & block_id, const MergeTreePartInfo & part);

    /// Whether at least one of the block ids is already present, so `addPart` would report a duplicate.
    bool containsAny(const std::vector<std::string> & block_ids);

    /// Remove all covered parts from in memory table and add DROP records to the disk.
    /// Without `include_covered_parts`, only the entries of exactly this part are removed.
    /// With `sync_to_disk`, every record written so far is fsynced before returning, even if there was nothing to remove:
    /// the covered records may have been evicted from the window by newer records, and the eviction is durable only if they are.
    /// A failure to sync is propagated. After such a failure, every later call with `sync_to_disk` throws,
    /// because the removal may not be durable.
    void dropPart(const MergeTreePartInfo & drop_part_info, bool sync_to_disk = false, bool include_covered_parts = true);

    /// Load history from disk. Ignores broken logs.
    /// When recovering an overwritten file, check that the last logged insert reached the table before replaying it.
    using PartExists = std::function<bool(const MergeTreePartInfo &)>;
    void load(const PartExists & part_exists = {});

    void setDeduplicationWindowSize(size_t deduplication_window_);

    void shutdown();

    ~MergeTreeDeduplicationLog();
private:
    const std::string logs_dir;
    /// Size of deduplication window
    size_t deduplication_window;

    /// How often we create new logs. Not very important,
    /// default value equals deduplication_window * 2
    size_t rotate_interval;
    const MergeTreeDataFormatVersion format_version;

    /// Current log number. Always growing number.
    size_t current_log_number = 0;

    /// All existing logs in order of their numbers
    std::map<size_t, MergeTreeDeduplicationLogNameDescription> existing_logs;

    /// In memory hash-table
    LimitedOrderedHashMap<MergeTreePartInfo> deduplication_map;

    /// Writer to the current log file. Not used if the disk does not support appending.
    std::unique_ptr<WriteBufferFromFileBase> current_writer;

    /// All the records of the current log. Used only if the disk does not support appending.
    std::string current_log_content;

    /// The file of the current log may differ from `current_log_content`, because it failed to be overwritten.
    /// Used only if the disk does not support appending.
    bool current_log_is_unpublished{false};

    /// Overall mutex because we can have a lot of concurrent inserts
    std::mutex state_mutex;

    /// Disk where log is stored
    DiskPtr disk;
    const bool disk_supports_writing_with_append;
    const bool can_overwrite_atomically;

    bool stopped{false};

    /// A durable removal (`dropPart` with `sync_to_disk`) did not complete: its records are already removed from memory,
    /// but they may be lost on disk, and syncing the log again does not prove otherwise. Further durable removals fail.
    bool durable_drop_failed{false};

    /// Some records written by this process may be lost on disk: a log failed to be flushed or synced, and its writer
    /// was canceled. Durable removals fail then, because they rely on all the records written so far being durable.
    bool records_may_be_lost{false};

    /// Start new log
    void rotate();

    /// Remove old logs with non-needed records for deduplication_window, starting from the oldest one,
    /// but not more than `max_logs_to_drop` of them.
    void dropOutdatedLogs(size_t max_logs_to_drop = std::numeric_limits<size_t>::max());

    /// Execute both previous methods if needed
    void rotateAndDropIfNeeded();

    /// The same after writing records, when a failure must not be reported as a failure of the operation
    void rotateAndDropIfNeededAfterWrite();

    /// Make sure `current_writer` can accept records, opening or replacing it if it cannot.
    /// The writer is opened lazily on the first written record: finalizing an appending writer
    /// that has written nothing leaves a phantom blob in the log file's metadata on object storages.
    void prepareToWrite();

    /// The methods below are used only if the disk does not support appending.

    /// Switch to a new log with the next number. Its file is created by the first `publishCurrentLog`.
    void startNewLog();

    /// Overwrite the file of the current log with `current_log_content`, which has `num_new_records` more records than before.
    void publishCurrentLog(size_t num_new_records);

    /// Switch to a new log if the current one is large enough, and remove outdated logs. Does not throw.
    void rotateAndDropAfterPublish() noexcept;

    /// Implementation of `addPart` after the check for duplicates.
    void addPartAndPublish(const std::vector<std::string> & block_ids, const MergeTreePartInfo & part_info);

    /// Implementation of `dropPart`.
    void dropPartAndPublish(const MergeTreePartInfo & drop_part_info, bool sync_to_disk, bool include_covered_parts);

    /// Load single log from disk. In case of corruption throws exceptions
    size_t loadSingleLog(const std::string & path, const PartExists & part_exists, std::optional<size_t> & truncate_to);
};

}
