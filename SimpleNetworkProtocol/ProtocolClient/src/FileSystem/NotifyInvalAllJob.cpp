#include "NotifyInvalAllJob.hpp"

#include <stop_token>
#include <vector>

#include "FileTree.hpp"
#include "FuseNotifier.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "RemoteFileSystem.hpp"
#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message NotifyInvalAllJob::ExecuteResponse(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& fileTree)
{
    LOGGER() << "[NotifyInvalAllJob] " << "the server lost notifications, checking everything again";
    InvalidateAll(fileTree);
    return GetFreeReadPackets();
}

void NotifyInvalAllJob::InvalidateAll(FileTree& fileTree)
{
    fileTree.GetClientSession().InvalidateMetadata();

    // The kernel must ask too: names for the lookup, attributes for the files
    // it holds.
    if (auto* const notifier = RemoteFileSystem::notifier.load(); notifier != nullptr) {
        notifier->InvalidateAllNames();
        std::vector<const Leaf*> leaves { &fileTree.GetRoot() };
        while (!leaves.empty()) {
            const Leaf* leaf = leaves.back();
            leaves.pop_back();
            if (leaf->GetParent() == nullptr || leaf->GetNlookup() > 0) {
                notifier->InvalidateAttributes(leaf->GetParent() == nullptr ? FUSE_ROOT_ID : reinterpret_cast<fuse_ino_t>(leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            }
            for (const auto& [name, child] : leaf->GetChildren()) {
                leaves.push_back(child.get());
            }
        }
    }
}

} // namespace FastTransport::TaskQueue
