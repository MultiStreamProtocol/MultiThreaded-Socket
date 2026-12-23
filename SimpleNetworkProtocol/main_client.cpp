#include <chrono>
#include <cstddef>
#include <filesystem>
#include <iostream>
#include <span>
#include <stdexcept>
#include <stop_token>

#include "ConnectionAddr.hpp"
#include "FastTransportProtocol.hpp"
#include "IPacket.hpp"
#include "UDPQueue.hpp"
#include "UnsyncedChanges.hpp"

#include "ClientMessageTypeReadJob.hpp"
#include "ClientSettings.hpp"
#include "ClientTaskScheduler.hpp"
#include "FileCache/FileCache.hpp"
#include "FileSystem/RemoteFileSystem.hpp"
#include "FileTree.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::FileCache::FileCache;
using FastTransport::Protocol::ConnectionAddr;
using FastTransport::Protocol::FastTransportContext;
using FastTransport::Protocol::IConnection;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::ClientMessageTypeReadJob;
using FastTransport::TaskQueue::ClientSettings;
using FastTransport::TaskQueue::ClientTaskScheduler;
using FastTransport::TaskQueue::RemoteFileSystem;

// Returns when the filesystem is unmounted and the server has every change.
void RunFuseClient(std::stop_token stop, const ClientSettings& settings)
{
    FastTransportContext dst(ConnectionAddr(settings.bindAddress, settings.bindPort));

    const IConnection::Ptr dstConnection = dst.Accept(stop);
    if (dstConnection == nullptr) {
        throw std::runtime_error("Accept returned nullptr");
    }

    IPacket::List recvPackets = UDPQueue::CreateBuffers(260000);
    IPacket::List sendPackets = UDPQueue::CreateBuffers(200000);
    dstConnection->AddFreeRecvPackets(std::move(recvPackets));
    dstConnection->AddFreeSendPackets(std::move(sendPackets));

    std::filesystem::path cacheRoot { settings.cacheDir };
    std::filesystem::path cacheFolder { settings.cacheDir };
    if (!std::filesystem::exists(cacheFolder)) {
        std::filesystem::create_directories(cacheFolder);
    }
    FileCache::RemoveLeftovers(cacheFolder);

    FileTree fileTree(std::move(cacheRoot), std::move(cacheFolder));
    settings.Apply(fileTree);
    // Destroyed after the scheduler, whose jobs reply to its requests.
    RemoteFileSystem filesystem(settings.mountPoint, settings.fuseOptions);
    ClientTaskScheduler destinationScheduler(*dstConnection, fileTree);
    destinationScheduler.Schedule(ClientMessageTypeReadJob::Create(fileTree, IPacket::List()));

    RemoteFileSystem::scheduler = &destinationScheduler;
    filesystem.Init();
    RemoteFileSystem::notifier = filesystem.GetNotifier();
    filesystem.Start(stop);

    filesystem.WaitUntilUnmounted();
    constexpr auto Patience = std::chrono::seconds(30);
    const bool synced = fileTree.GetUnsyncedChanges().WaitUntilSynced(Patience);
    RemoteFileSystem::notifier = nullptr;
    if (!synced) {
        throw std::runtime_error("the server does not answer: changes confirmed to applications are lost");
    }
}

} // namespace

int main(int argc, char** argv)
try {
    const auto args = std::span<const char* const>(argv, static_cast<std::size_t>(argc));
    ClientSettings settings;
    try {
        settings = ClientSettings::Parse(args.subspan(1));
    } catch (const std::invalid_argument& e) {
        std::cerr << e.what() << "\nUsage: " << args.front() << ' ' << ClientSettings::Usage;
        return 1;
    }
    RunFuseClient(std::stop_token {}, settings);
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
