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

namespace {
    // The same after a restart of the server or its system, so that a journal is
    // never replayed into another directory or on another computer.
    std::uint64_t GetShareId(const std::filesystem::path& path, ino_t inode)
    {
        std::string machine;
        std::getline(std::ifstream("/etc/machine-id"), machine);
        // FNV-1a
        std::uint64_t hash = 0xCBF29CE484222325ULL;
        for (const char symbol : machine + ':' + path.native() + ':' + std::to_string(inode)) {
            hash = (hash ^ static_cast<unsigned char>(symbol)) * 0x100000001B3ULL;
        }
        return hash | 1U;
    }
} // namespace

ResponseFuseNetworkJob::Message ResponseHelloJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    std::uint64_t client = 0;
    // It is an earlier client, whose journal follows.
    std::uint8_t replay = 0;
    GetReader() >> client;
    GetReader() >> replay;
    if (GetReader().IsBad()) {
        return {};
    }
    bool known = true;
    std::uint64_t done = 0;
    std::uint64_t begun = 0;
    if (auto* const progress = GetProgress(); progress != nullptr) {
        known = replay == 0 || progress->Knows(client);
        if (known) {
            if (progress->SetClient(client)) {
                // What is left of the other one: its journal was replayed.
                fileTree.GetServerFiles().ForgetClient();
            }
            done = progress->GetDone();
            begun = progress->GetBegun();
        }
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
    // Which of its changes were made is not known: making them twice could
    // destroy files (a name that was used again).
    writer << (known ? GetShareId(fileTree.GetRoot().GetFullPath(), root.st_ino) : 0);
    return {};
}

} // namespace FastTransport::TaskQueue
