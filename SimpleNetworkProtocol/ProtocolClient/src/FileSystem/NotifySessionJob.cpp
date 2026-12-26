#include "NotifySessionJob.hpp"

#include <cerrno>
#include <cstdint>
#include <memory>
#include <set>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "ResponseInFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message NotifySessionJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree)
{
    std::string boot;
    std::uint64_t done = 0;
    std::uint64_t begun = 0;
    FileSystem::ClientSession::ServerIdentity identity {};
    auto& reader = GetReader();
    reader >> boot;
    reader >> done;
    reader >> begun;
    reader >> identity.uid;
    reader >> identity.gid;
    reader >> identity.rootMode;
    reader >> identity.rootLinks;
    reader >> identity.share;
    fileTree.GetClientSession().SetServerIdentity(identity);
    auto& clientScheduler = dynamic_cast<IClientTaskScheduler&>(scheduler);
    if (fileTree.GetClientSession().NoteServerBoot(std::move(boot))) {
        // Before the requests are sent again: their answers would hide the loss.
        ReportLostWrites(fileTree, clientScheduler.GetUnansweredWrites(done));
    }
    clientScheduler.OnServerReady(std::move(stop), done, begun);
    return {};
}

void NotifySessionJob::ReportLostWrites(FileTree& fileTree, std::set<std::shared_ptr<Leaf>> lost)
{
    std::vector<Leaf*> leaves { &fileTree.GetRoot() };
    while (!leaves.empty()) {
        Leaf* const leaf = leaves.back();
        leaves.pop_back();
        if (leaf->Client().HasUnsyncedWrites()) {
            lost.insert(leaf->shared_from_this());
        }
        for (const auto& [name, child] : leaf->GetChildren()) {
            leaves.push_back(child.get());
        }
    }
    for (const auto& leaf : lost) {
        LOGGER() << "[NotifySessionJob] " << "the server's system was started anew, writes may be lost: " << leaf->GetFullPath();
        leaf->Client().NoteWriteFailed(EIO);
        leaf->Client().NoteAllSynced();
    }
}

} // namespace FastTransport::TaskQueue
