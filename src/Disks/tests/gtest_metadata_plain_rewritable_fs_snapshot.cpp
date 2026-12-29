#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/BlobLinkCounts.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsMetadata.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/PersistentMap.h>
#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions/PathLocks.h>

#include <fmt/ranges.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <future>
#include <map>
#include <random>
#include <set>
#include <thread>

namespace CurrentMetrics
{
    extern const Metric DiskPlainRewritableLocalDirectoryMapSize;
    extern const Metric DiskPlainRewritableLocalFileCount;
}

using namespace DB;

TEST(FsSnapshot, BranchesRemainIndependent)
{
    auto blob_link_counts = std::make_shared<BlobLinkCounts>();
    FsSnapshot original(blob_link_counts);
    original.recordDirectoryPath("table/part", {.remote_path = "remote", .etag = "etag", .files = {}});
    original.recordFile("table/part/data", {123, 456, ""});

    FsSnapshot renamed(original.getRoot(), blob_link_counts);
    FsSnapshot removed(original.getRoot(), blob_link_counts);
    renamed.moveDirectory("table/part", "other/part");
    removed.removeFile("table/part/data");
    removed.recordFile("table/part/new", {789, 123, ""});

    ASSERT_TRUE(original.existsFile("table/part/data"));
    EXPECT_FALSE(original.existsFile("table/part/new"));
    EXPECT_FALSE(original.existsDirectory("other"));
    EXPECT_EQ(original.getFileRemoteInfo("table/part/data")->bytes_size, 123);
    EXPECT_TRUE(renamed.existsFile("other/part/data"));
    EXPECT_FALSE(renamed.existsDirectory("table"));
    EXPECT_FALSE(removed.existsFile("table/part/data"));
    EXPECT_TRUE(removed.existsFile("table/part/new"));

    FsSnapshot before_removal(renamed.getRoot(), blob_link_counts);
    renamed.removeDirectory("other");
    EXPECT_TRUE(renamed.listDirectory("").empty());
    EXPECT_TRUE(before_removal.existsFile("other/part/data"));
    EXPECT_THROW(original.moveDirectory("table", "table/part/child"), std::exception);
    EXPECT_THROW(original.recordFile("table/part/data", {0, 0, ""}), std::exception);
    EXPECT_TRUE(original.existsFile("table/part/data"));
}

TEST(FsSnapshot, ConcurrentRemovalsOfLinksFindTheLastLink)
{
    FsMetadata fs(CurrentMetrics::end(), CurrentMetrics::end());
    std::unordered_map<std::string, DirectoryRemoteInfo> layout;
    layout["a"] = {.remote_path = "ra", .etag = "", .files = {{"data", {1, 0, "shared"}}}, .has_explicit_file_list = true};
    layout["b"] = {.remote_path = "rb", .etag = "", .files = {{"data", {1, 0, "shared"}}}, .has_explicit_file_list = true};
    fs.applyLayout(std::move(layout));

    /// Two transactions on different directories start from the same committed state, so each sees the other link left.
    auto first = fs.takeReadWriteSnapshot();
    auto second = fs.takeReadWriteSnapshot();
    first->resetToRoot(fs.takeReadOnlySnapshot()->getRoot());
    second->resetToRoot(fs.takeReadOnlySnapshot()->getRoot());
    ASSERT_EQ(first->getBlobLinkCount("shared"), 2);
    ASSERT_EQ(second->getBlobLinkCount("shared"), 2);
    first->removeFile("a/data");
    first->removeBlobLink("shared");
    second->removeFile("b/data");
    second->removeBlobLink("shared");

    EXPECT_TRUE(fs.applyJournal(first->getJournal()).empty());
    EXPECT_EQ(fs.applyJournal(second->getJournal()), std::vector<std::string>{"shared"});
    EXPECT_FALSE(fs.takeReadOnlySnapshot()->existsFile("a/data"));
    EXPECT_FALSE(fs.takeReadOnlySnapshot()->existsFile("b/data"));
}

TEST(FsSnapshot, WideDirectorySharesUnchangedEntries)
{
    auto blob_link_counts = std::make_shared<BlobLinkCounts>();
    FsSnapshot original(blob_link_counts);
    for (size_t i = 0; i < 10000; ++i)
        original.recordDirectoryPath("table/" + std::to_string(i), {.remote_path = std::to_string(i), .etag = "", .files = {}});

    auto children = original.getRoot()->subdirectories.findChild("table")->subdirectories;
    FsSnapshot changed(original.getRoot(), blob_link_counts);
    changed.recordFile("table/5000/data", {123, 456, ""});

    size_t copied_entries = 0;
    children.forEachChild([&](const auto &, const auto & child)
    {
        if (child.use_count() > 1)
            ++copied_entries;
    });
    /// One update must share siblings, not copy the whole directory map.
    EXPECT_LT(copied_entries, 32);
    EXPECT_FALSE(original.existsFile("table/5000/data"));
    EXPECT_TRUE(changed.existsFile("table/5000/data"));
    EXPECT_EQ(original.listDirectory("table").size(), 10000);
    EXPECT_EQ(changed.listDirectory("table").size(), 10000);
}

TEST(FsSnapshot, WideDirectoryRemovalSharesUnchangedEntries)
{
    auto blob_link_counts = std::make_shared<BlobLinkCounts>();
    FsSnapshot original(blob_link_counts);
    for (size_t i = 0; i < 10000; ++i)
        original.recordDirectoryPath("table/" + std::to_string(i), {.remote_path = std::to_string(i), .etag = "", .files = {}});

    auto children = original.getRoot()->subdirectories.findChild("table")->subdirectories;
    FsSnapshot changed(original.getRoot(), blob_link_counts);
    changed.removeDirectory("table/5000");

    size_t copied_entries = 0;
    children.forEachChild([&](const auto &, const auto & child)
    {
        if (child.use_count() > 1)
            ++copied_entries;
    });
    /// Removing one child must share siblings, just like updating one child.
    EXPECT_LT(copied_entries, 32);
    EXPECT_TRUE(original.existsDirectory("table/5000"));
    EXPECT_FALSE(changed.existsDirectory("table/5000"));
    EXPECT_EQ(original.listDirectory("table").size(), 10000);
    EXPECT_EQ(changed.listDirectory("table").size(), 9999);
}

TEST(FsSnapshot, DirectoryWithManyFilesSharesUnchangedEntries)
{
    static constexpr size_t FILES = 10000;

    auto blob_link_counts = std::make_shared<BlobLinkCounts>();
    FsSnapshot original(blob_link_counts);
    std::unordered_map<std::string, FileRemoteInfo> files;
    for (size_t i = 0; i < FILES; ++i)
        files[std::to_string(i)] = {i, 456, ""};
    original.recordDirectoryPath("table/part", {.remote_path = "remote", .etag = "", .files = std::move(files)});

    FsSnapshot added(original.getRoot(), blob_link_counts);
    added.recordFile("table/part/new", {123, 456, ""});
    FsSnapshot removed(original.getRoot(), blob_link_counts);
    removed.removeFile("table/part/5000");

    const auto original_info = original.getDirectoryRemoteInfo("table/part");
    std::set<const void *> original_entries;
    for (const auto & entry : original_info->files)
        original_entries.insert(&entry);
    ASSERT_EQ(original_entries.size(), FILES);

    /// A change of one file must share the other files with the previous version, not copy all of them: a transaction that
    /// creates or removes all the files of a part changes them one by one.
    for (const auto * changed : {&added, &removed})
    {
        const auto changed_info = changed->getDirectoryRemoteInfo("table/part");
        size_t copied_entries = 0;
        for (const auto & entry : changed_info->files)
            if (!original_entries.contains(&entry))
                ++copied_entries;
        EXPECT_LT(copied_entries, 32);
    }

    EXPECT_EQ(original.listDirectory("table/part").size(), FILES);
    EXPECT_EQ(added.listDirectory("table/part").size(), FILES + 1);
    EXPECT_EQ(removed.listDirectory("table/part").size(), FILES - 1);
    EXPECT_TRUE(added.existsFile("table/part/new"));
    EXPECT_FALSE(removed.existsFile("table/part/5000"));
}

TEST(FsSnapshot, PersistentMapMatchesOrderedMap)
{
    std::mt19937 random(123); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic seed for reproducible test

    auto check = [](const PersistentMap<int> & map, const std::map<std::string, int> & reference)
    {
        EXPECT_EQ(map.size(), reference.size());
        EXPECT_EQ(map.empty(), reference.empty());
        EXPECT_TRUE(std::ranges::equal(map, reference));
        for (auto it = reference.begin(); it != reference.end(); ++it)
        {
            EXPECT_EQ(map.at(it->first), it->second);
            /// The iterator is positioned in the middle of the map, so it has to know what comes next.
            EXPECT_TRUE(std::ranges::equal(map.find(it->first), map.end(), it, reference.end()));
        }
    };

    /// Build a map of each size at once, then change it.
    for (size_t size = 0; size < 64; ++size)
    {
        std::unordered_map<std::string, int> values;
        for (size_t i = 0; i < size; ++i)
            values.emplace(std::to_string(i), static_cast<int>(i));
        std::map<std::string, int> expected(values.begin(), values.end());
        PersistentMap<int> actual(std::move(values));
        check(actual, expected);

        for (size_t i = 0; i < 20; ++i)
        {
            const auto snapshot = actual;
            const auto before = expected;
            const auto key = std::to_string(random() % 64);
            const int value = static_cast<int>(random());
            switch (random() % 3)
            {
                case 0:
                    EXPECT_EQ(actual.emplace(key, value), expected.emplace(key, value).second);
                    break;
                case 1:
                    actual.insert_or_assign(key, value);
                    expected.insert_or_assign(key, value);
                    break;
                default:
                    EXPECT_EQ(actual.erase(key), expected.erase(key));
                    EXPECT_FALSE(actual.contains(key));
                    EXPECT_EQ(actual.find(key), actual.end());
                    EXPECT_THROW(std::ignore = actual.at(key), std::out_of_range);
                    break;
            }
            check(actual, expected);
            check(snapshot, before);
        }
    }
}

TEST(FsSnapshot, ConcurrentCommitsAreAtomicAndNotLost)
{
    static constexpr size_t THREADS = 4;
    static constexpr size_t SMALL_COMMITS = 100;
    static constexpr size_t LARGE_COMMITS = 5;
    static constexpr size_t FILES = 1000;
    static constexpr size_t COMMITS = THREADS * SMALL_COMMITS + LARGE_COMMITS;

    const auto directories_before = CurrentMetrics::get(CurrentMetrics::DiskPlainRewritableLocalDirectoryMapSize);
    const auto files_before = CurrentMetrics::get(CurrentMetrics::DiskPlainRewritableLocalFileCount);
    FsMetadata fs(CurrentMetrics::DiskPlainRewritableLocalDirectoryMapSize, CurrentMetrics::DiskPlainRewritableLocalFileCount);

    auto commit = [&](const std::string & directory, size_t files)
    {
        auto transaction = fs.takeReadWriteSnapshot();
        transaction->resetToRoot(fs.takeReadOnlySnapshot()->getRoot());
        transaction->recordDirectoryPath(directory, {.remote_path = directory, .etag = "", .files = {}});
        for (size_t i = 0; i < files; ++i)
            transaction->recordFile(fmt::format("{}/{}", directory, i), {1, 0, ""});
        EXPECT_TRUE(fs.applyJournal(transaction->getJournal()).empty());
    };

    std::vector<std::thread> threads;
    for (size_t thread = 0; thread < THREADS; ++thread)
    {
        threads.emplace_back([&, thread]
        {
            for (size_t i = 0; i < SMALL_COMMITS; ++i)
                commit(fmt::format("small/{}_{}", thread, i), 1);
        });
    }
    threads.emplace_back([&]
    {
        for (size_t i = 0; i < LARGE_COMMITS; ++i)
            commit(fmt::format("large/{}", i), FILES);
    });

    /// Every commit increments the version and creates one directory with all of its files.
    UInt64 previous_version = 0;
    while (previous_version < COMMITS && !HasFailure())
    {
        const auto [snapshot, version] = fs.takeReadOnlySnapshotWithVersion();
        EXPECT_GE(version, previous_version);
        previous_version = version;

        const auto large_directories = snapshot->listDirectory("large");
        EXPECT_EQ(snapshot->listDirectory("small").size() + large_directories.size(), version);
        for (const auto & directory : large_directories)
            EXPECT_EQ(snapshot->getDirectoryRemoteInfo("large/" + directory)->files.size(), FILES);
        std::this_thread::yield();
    }

    for (auto & thread : threads)
        thread.join();

    EXPECT_EQ(CurrentMetrics::get(CurrentMetrics::DiskPlainRewritableLocalDirectoryMapSize) - directories_before, COMMITS);
    EXPECT_EQ(
        CurrentMetrics::get(CurrentMetrics::DiskPlainRewritableLocalFileCount) - files_before,
        THREADS * SMALL_COMMITS + LARGE_COMMITS * FILES);
}

TEST(PathLocks, FilesAreCoveredByTheirDirectory)
{
    using Paths = std::vector<std::string>;

    auto check = [](const Paths & lhs, const Paths & rhs, bool conflict)
    {
        for (const auto & [held, requested] : {std::pair(lhs, rhs), std::pair(rhs, lhs)})
        {
            /// A failed check may take the whole timeout, one is enough.
            if (HasFailure())
                return;

            SCOPED_TRACE(fmt::format("held: {}, requested: {}", fmt::join(held, ", "), fmt::join(requested, ", ")));

            PathLocks locks;
            auto guard = locks.lock(held);
            auto acquired = std::async(std::launch::async, [&] { auto other_guard = locks.lock(requested); });
            const auto status = acquired.wait_for(conflict ? std::chrono::milliseconds(20) : std::chrono::minutes(1));

            /// The destructor of the future waits for the second request, so release the first one before any check can fail.
            guard = PathLocks::Guard();
            EXPECT_EQ(status, conflict ? std::future_status::timeout : std::future_status::ready);
            EXPECT_EQ(acquired.wait_for(std::chrono::minutes(1)), std::future_status::ready);
        }
    };

    /// `-` is less than `/`, so there are other paths between a directory and its files in the sorted order.
    const Paths part{"table/part", "table/part-1", "table/part-1/data", "table/part/data", "table/part/dir/data"};
    check(part, {"table/part_2", "table/part_2/data"}, false);
    check(part, {"table/par", "table/part-", "other/part/data", "data"}, false);
    check(part, {"table/part/data"}, true);
    check(part, {"table/part/new"}, true);
    check(part, {"table/part-1/new"}, true);
    check(part, {"other", "table"}, true);
    check(part, {"", "other"}, true);

    /// The directory itself is not requested.
    const Paths files{"table/part/data", "table/part/dir/data"};
    check(files, {"table/part/new", "table/part/dir/new"}, false);
    check(files, {"table/part/data"}, true);
    check(files, {"table/part/dir"}, true);
    check(files, {"table/part/data/nested"}, true);
}

TEST(FsSnapshot, DirectoryMapMatchesOrderedMap)
{
    FsDirectoryEntries actual;
    std::map<std::string, std::shared_ptr<FsNode>> expected;
    std::mt19937 random(123); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic seed for reproducible test

    auto check = [](const auto & map, const auto & reference)
    {
        std::map<std::string, std::shared_ptr<FsNode>> entries;
        map.forEachChild([&](const auto & name, const auto & value) { entries.emplace(name, value); });
        EXPECT_EQ(entries, reference);
        EXPECT_EQ(map.isEmpty(), reference.empty());
        for (const auto & [name, value] : reference)
            EXPECT_EQ(map.findChild(name), value);
    };

    for (size_t i = 0; i < 10000; ++i)
    {
        const auto snapshot = actual;
        const auto before = expected;
        const auto name = std::to_string(random() % 128);
        if (random() % 2)
        {
            auto value = std::make_shared<FsNode>();
            actual.putChild(name, value);
            expected[name] = value;
        }
        else
        {
            actual.removeChild(name);
            expected.erase(name);
            EXPECT_FALSE(actual.findChild(name));
        }
        check(actual, expected);
        check(snapshot, before);
    }

    while (!expected.empty())
    {
        actual.removeChild(expected.begin()->first);
        expected.erase(expected.begin());
        check(actual, expected);
    }
}

TEST(FsSnapshot, FileLookupMatchesDirectoryInfo)
{
    auto blob_link_counts = std::make_shared<BlobLinkCounts>();
    FsSnapshot snapshot(blob_link_counts);
    snapshot.recordDirectoryPath("table/part", {.remote_path = "remote", .etag = "etag", .files = {}});
    snapshot.recordFile("table/part/data", {123, 456, ""});
    snapshot.recordFile("table/part/link", {789, 456, "other/data"});

    const auto directory = snapshot.getDirectoryRemoteInfo("table/part");
    ASSERT_TRUE(directory);
    for (const auto & [name, info] : directory->files)
    {
        const auto file = snapshot.getFileBlobKeyAndRemoteInfo("table/part/" + name);
        ASSERT_TRUE(file);
        EXPECT_EQ(file->first, getBlobKey(*directory, name, info));
        EXPECT_EQ(file->second.bytes_size, info.bytes_size);
    }
    EXPECT_EQ(snapshot.getFileBlobKeyAndRemoteInfo("table/part/data")->first, "remote/data");
    EXPECT_EQ(snapshot.getFileBlobKeyAndRemoteInfo("table/part/link")->first, "other/data");

    EXPECT_FALSE(snapshot.getFileBlobKeyAndRemoteInfo("table/part/missing"));
    EXPECT_FALSE(snapshot.getFileBlobKeyAndRemoteInfo("table/missing/data"));
    /// `table` is a virtual directory: it has a subdirectory, but it was not recorded itself.
    EXPECT_FALSE(snapshot.getFileBlobKeyAndRemoteInfo("table/part"));
}
