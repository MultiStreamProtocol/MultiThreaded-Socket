#include "ResponseHelloJob.hpp"

#include <cstdint>
#include <fstream>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

#include "FileTree.hpp"
#include "Leaf.hpp"
#include "MessageType.hpp"
#include "RequestProgress.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseHelloJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    std::uint64_t client = 0;
    GetReader() >> client;
    std::uint64_t done = 0;
    std::uint64_t begun = 0;
    if (auto* const progress = GetProgress(); progress != nullptr) {
        progress->SetClient(client);
        done = progress->GetDone();
        begun = progress->GetBegun();
    }
    std::string boot;
    std::getline(std::ifstream("/proc/sys/kernel/random/boot_id"), boot);
    struct stat root {};
    (void)stat(fileTree.GetRoot().GetFullPath().c_str(), &root);

    writer << MessageType::NotifySession;
    writer << boot;
    writer << done;
    writer << begun;
    writer << geteuid();
    writer << getegid();
    writer << root.st_mode;
    writer << static_cast<std::uint64_t>(root.st_nlink);
    return {};
}

} // namespace FastTransport::TaskQueue
