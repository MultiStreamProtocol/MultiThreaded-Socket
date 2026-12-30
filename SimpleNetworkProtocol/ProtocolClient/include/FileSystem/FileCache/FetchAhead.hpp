#pragma once

#include <cstddef>
#include <sys/types.h>
#include <utility>

#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {
class FileTree;
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {
class ITaskScheduler;
} // namespace FastTransport::TaskQueue

namespace FastTransport::FileCache {

// Asks the server for [begin, end) of a block that is InFlight now.
void RequestBlock(FileSystem::Leaf& leaf, std::size_t blockIndex, std::pair<off_t, off_t> range, FileSystem::RemoteFileId remoteFile, TaskQueue::ITaskScheduler& scheduler);

// Asks for the missing blocks up to ReadAhead::GetBlocks after `blockIndex`, where the
// reader of the file is, or up to ReadAhead::Step less until that many can be asked for
// together. On the queue of the file's shard.
void FetchAhead(FileSystem::Leaf& leaf, std::size_t blockIndex, FileSystem::RemoteFileId remoteFile, const FileSystem::FileTree& tree, TaskQueue::ITaskScheduler& scheduler);

} // namespace FastTransport::FileCache
