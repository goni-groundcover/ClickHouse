#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsDirectoryEntries.h>

namespace DB
{

std::shared_ptr<FsNode> FsDirectoryEntries::findChild(const std::string & name) const
{
    const auto * child = entries.findValue(name);
    return child ? *child : nullptr;
}

void FsDirectoryEntries::putChild(const std::string & name, const std::shared_ptr<FsNode> & child)
{
    entries.insert_or_assign(name, child);
}

void FsDirectoryEntries::removeChild(const std::string & name)
{
    entries.erase(name);
}

bool FsDirectoryEntries::isEmpty() const
{
    return entries.empty();
}

void FsDirectoryEntries::forEachChild(const std::function<void(const std::string & name, const std::shared_ptr<FsNode> & child)> & callback) const
{
    for (const auto & [name, child] : entries)
        callback(name, child);
}

}
