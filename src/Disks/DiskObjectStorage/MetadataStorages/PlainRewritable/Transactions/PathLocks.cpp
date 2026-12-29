#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Transactions/PathLocks.h>

#include <Common/UniqueLock.h>

#include <algorithm>
#include <string_view>
#include <utility>

namespace DB
{

namespace
{

/// Whether any of the ancestors of the path is among the sorted paths.
bool hasAncestor(const std::vector<std::string> & sorted_paths, std::string_view path)
{
    while (!path.empty())
    {
        const auto slash = path.rfind('/');
        path = path.substr(0, slash == std::string_view::npos ? 0 : slash);
        if (std::binary_search(sorted_paths.begin(), sorted_paths.end(), path))
            return true;
    }

    return false;
}

}

PathLocks::Guard::Guard(PathLocks & locks_, Requests::iterator request_)
    : locks(&locks_)
    , request(request_)
{
}

PathLocks::Guard::Guard(Guard && other) noexcept
    : locks(std::exchange(other.locks, nullptr))
    , request(other.request)
{
}

PathLocks::Guard & PathLocks::Guard::operator=(Guard && other) noexcept
{
    if (this != &other)
    {
        if (locks)
            locks->unlock(request);

        locks = std::exchange(other.locks, nullptr);
        request = other.request;
    }

    return *this;
}

PathLocks::Guard::~Guard()
{
    if (locks)
        locks->unlock(request);
}

bool PathLocks::conflicts(const std::string & lhs, const std::string & rhs)
{
    if (lhs.empty() || rhs.empty() || lhs == rhs)
        return true;

    const auto & shorter = lhs.size() < rhs.size() ? lhs : rhs;
    const auto & longer = lhs.size() < rhs.size() ? rhs : lhs;

    return longer.starts_with(shorter) && longer[shorter.size()] == '/';
}

bool PathLocks::conflicts(const Request & lhs, const Request & rhs)
{
    for (const auto & lhs_path : lhs.paths)
        for (const auto & rhs_path : rhs.paths)
            if (conflicts(lhs_path, rhs_path))
                return true;

    return false;
}

PathLocks::Guard PathLocks::lock(std::vector<std::string> paths)
{
    std::sort(paths.begin(), paths.end());
    paths.erase(std::unique(paths.begin(), paths.end()), paths.end());

    /// Everything that conflicts with a path conflicts with its ancestors as well, so the path adds nothing to them. A transaction
    /// that writes a part requests the directory of the part and every file in it, and all the paths of two requests are compared
    /// with each other under the mutex, so the files are left out here.
    /// The ancestors of a path precede it, so it is enough to look for them among the paths that are left.
    std::vector<std::string> topmost_paths;
    for (auto & path : paths)
        if (!hasAncestor(topmost_paths, path))
            topmost_paths.push_back(std::move(path));

    UniqueLock lock(mutex);

    const auto request = requests.emplace(requests.end(), Request{std::move(topmost_paths)});

    released.wait(lock.getUnderlyingLock(), [&]() TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        for (auto earlier = requests.begin(); earlier != request; ++earlier)
            if (conflicts(*earlier, *request))
                return false;

        return true;
    });

    return Guard(*this, request);
}

PathLocks::Guard PathLocks::lockAll()
{
    return lock({std::string()});
}

std::optional<PathLocks::Guard> PathLocks::tryLockAll()
{
    UniqueLock lock(mutex);

    if (!requests.empty())
        return std::nullopt;

    const auto request = requests.emplace(requests.end(), Request{{std::string()}});
    return Guard(*this, request);
}

void PathLocks::unlock(Requests::iterator request)
{
    {
        std::lock_guard guard(mutex);
        requests.erase(request);
    }

    released.notify_all();
}

}
