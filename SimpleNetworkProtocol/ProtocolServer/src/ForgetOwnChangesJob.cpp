#include "ForgetOwnChangesJob.hpp"

#include <cstdint>
#include <stop_token>

#include "FileTree.hpp"
#include "ITaskScheduler.hpp"

namespace FastTransport::TaskQueue {

ForgetOwnChangesJob::ForgetOwnChangesJob(std::uint64_t sequence, FileSystem::FileTree& fileTree)
    : _sequence(sequence)
    , _fileTree(fileTree)
{
}

void ForgetOwnChangesJob::ExecuteMainRead(std::stop_token /*stop*/, ITaskScheduler& /*scheduler*/)
{
    _fileTree.get().GetServerFiles().GetOwnChanges().ForgetUpTo(_sequence);
}

} // namespace FastTransport::TaskQueue
