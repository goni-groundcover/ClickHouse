#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/BlobLinkCounts.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>

#include <Common/UniqueLock.h>

namespace DB
{

FsMetadata::FsMetadata(CurrentMetrics::Metric metric_directories_name, CurrentMetrics::Metric metric_files_name)
    : blob_link_counts(std::make_shared<BlobLinkCounts>())
    , latest_snapshot(std::make_shared<FsSnapshot>(blob_link_counts))
    , remote_layout_directories_count(metric_directories_name, 0)
    , remote_layout_files_count(metric_files_name, 0)
{
}

std::vector<std::string> FsMetadata::applyJournal(const FsJournal & journal)
{
    std::vector<std::string> unlinked_blob_keys;
    /// Destroying it may take a while, so it outlives the locks.
    std::shared_ptr<const FsSnapshot> replaced_snapshot;

    {
        UniqueLock publish_lock(publish_mutex);
        const auto base = takeReadOnlySnapshot();

        /// The nodes of the latest snapshot are never mutated in place, so readers holding it are not affected.
        auto new_snapshot = std::make_shared<FsSnapshot>(base->getRoot(), blob_link_counts);
        new_snapshot->setBackupsOfPendingReplaceTargets(base->getBackupsOfPendingReplaceTargets());
        /// Takes time proportional to the number of the changed files, so the readers must not wait for it.
        new_snapshot->replay(journal);

        const auto [directories_delta, files_delta] = new_snapshot->getRemoteLayoutDeltas();
        const auto blob_link_deltas = new_snapshot->getBlobLinkDeltas();
        /// The deltas become a part of the committed counts; drop them so reads through the committed snapshot do not re-apply them.
        new_snapshot->resetDeltas();

        UniqueLock lock(mutex);
        unlinked_blob_keys = blob_link_counts->apply(blob_link_deltas);
        replaced_snapshot = std::move(latest_snapshot);
        latest_snapshot = std::move(new_snapshot);
        ++version;
        remote_layout_directories_count.add(directories_delta);
        remote_layout_files_count.add(files_delta);
    }

    return unlinked_blob_keys;
}

void FsMetadata::applyLayout(
    std::unordered_map<std::string, DirectoryRemoteInfo> remote_layout,
    std::shared_ptr<const BlobObjectKeyRemap> backups_of_pending_replace_targets)
{
    std::unordered_map<std::string, uint32_t> new_blob_link_counts;
    for (const auto & [path, info] : remote_layout)
        for (const auto & [file_name, file_info] : info.files)
            ++new_blob_link_counts[getBlobKey(info, file_name, file_info)];

    auto new_tree = std::make_shared<FsSnapshot>(blob_link_counts);
    for (auto & [path, info] : remote_layout)
        new_tree->recordDirectoryPath(path, std::move(info));
    new_tree->setBackupsOfPendingReplaceTargets(std::move(backups_of_pending_replace_targets));

    const auto [directories_count, files_count] = new_tree->getRemoteLayoutDeltas();

    /// It describes the whole disk, and destroying it may take a while, so it outlives the locks.
    std::shared_ptr<const FsSnapshot> replaced_snapshot;

    {
        UniqueLock publish_lock(publish_mutex);
        UniqueLock lock(mutex);
        blob_link_counts->replace(new_blob_link_counts);
        replaced_snapshot = std::move(latest_snapshot);
        latest_snapshot = std::move(new_tree);
        ++version;
        remote_layout_directories_count.changeTo(directories_count);
        remote_layout_files_count.changeTo(files_count);
    }
}

std::shared_ptr<FsSnapshot> FsMetadata::takeReadWriteSnapshot() const
{
    UniqueLock lock(mutex);
    return std::make_shared<FsSnapshot>(latest_snapshot->getRoot(), blob_link_counts);
}

std::shared_ptr<const FsSnapshot> FsMetadata::takeReadOnlySnapshot() const
{
    UniqueLock lock(mutex);
    return latest_snapshot;
}

std::pair<std::shared_ptr<const FsSnapshot>, UInt64> FsMetadata::takeReadOnlySnapshotWithVersion() const
{
    UniqueLock lock(mutex);
    return {latest_snapshot, version};
}

UInt64 FsMetadata::getVersion() const
{
    UniqueLock lock(mutex);
    return version;
}

}
