#include <chrono>
#include <cstddef>
#include <filesystem>
#include <iostream>
#include <memory>
#include <span>
#include <stdexcept>
#include <stop_token>

#include "ConnectionAddr.hpp"
#include "ConnectionContext.hpp"
#include "FastTransportProtocol.hpp"
#include "IPacket.hpp"
#include "KeyRing.hpp"
#include "PacketPools.hpp"
#include "SealedConnection.hpp"
#include "UnsyncedChanges.hpp"

#include "ChangeJournal.hpp"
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
using FastTransport::Protocol::KeyRing;
using FastTransport::Protocol::PacketPools;
using FastTransport::Protocol::SealedConnection;
using FastTransport::Protocol::Settings;
using FastTransport::TaskQueue::ChangeJournal;
using FastTransport::TaskQueue::ClientMessageTypeReadJob;
using FastTransport::TaskQueue::ClientSettings;
using FastTransport::TaskQueue::ClientTaskScheduler;
using FastTransport::TaskQueue::RemoteFileSystem;

// Returns when the filesystem is unmounted and the server has every change.
void RunFuseClient(std::stop_token stop, const ClientSettings& settings)
{
    PacketPools packets(settings.keyFile.empty() ? settings.GetRecvPackets() : settings.GetSealedRecvPackets(), settings.GetSendPackets(), settings.payloadSize);
    const auto keys = settings.keyFile.empty() ? nullptr : std::make_shared<const KeyRing>(KeyRing::Load(settings.keyFile));
    // Those above carry only encrypted messages then.
    PacketPools plainPackets(keys ? settings.GetOpenedRecvPackets() : 0, keys ? settings.GetSendPackets() : 0, settings.payloadSize);
    FastTransportContext dst(ConnectionAddr(settings.bindAddress, settings.bindPort), settings.payloadSize, keys, settings.networkMemory);

    IConnection::Ptr dstConnection = dst.Accept(stop);
    if (dstConnection == nullptr) {
        throw std::runtime_error("Accept returned nullptr");
    }

    packets.GiveTo(*dstConnection);
    dstConnection->GetContext().SetInt(Settings::LogInterval, static_cast<std::size_t>(settings.logInterval.count()));
    if (keys != nullptr) {
        auto sealed = std::make_shared<SealedConnection>(dstConnection, SealedConnection::Side::Accepting, SealedConnection::SealOn::Workers, settings.compression);
        plainPackets.GiveTo(*sealed);
        if (!sealed->Begin(stop)) {
            throw std::runtime_error("the connection ended before it began");
        }
        dstConnection = std::move(sealed);
    }

    std::filesystem::path cacheRoot { settings.cacheDir };
    std::filesystem::path cacheFolder { settings.cacheDir };
    if (!std::filesystem::exists(cacheFolder)) {
        std::filesystem::create_directories(cacheFolder);
    }
    // Before anything is touched there: it fails if another client uses the folder.
    ChangeJournal journal(cacheFolder / "journal", cacheFolder);
    FileCache::RemoveLeftovers(cacheFolder, journal.GetCacheFiles());

    FileTree fileTree(std::move(cacheRoot), std::move(cacheFolder));
    settings.Apply(fileTree);
    // Destroyed after the scheduler, whose jobs reply to its requests.
    RemoteFileSystem filesystem(settings.mountPoint, settings.fuseOptions);
    ClientTaskScheduler destinationScheduler(*dstConnection, fileTree, &journal);
    destinationScheduler.Schedule(ClientMessageTypeReadJob::Create(fileTree, IPacket::List()));

    RemoteFileSystem::scheduler = &destinationScheduler;
    filesystem.Init();
    RemoteFileSystem::notifier = filesystem.GetNotifier();
    RemoteFileSystem::kernelReadAhead = filesystem.GetKernelReadAhead();
    filesystem.Start(stop);

    filesystem.WaitUntilUnmounted();
    constexpr auto Patience = std::chrono::seconds(30);
    const bool synced = fileTree.GetClientSession().GetUnsyncedChanges().WaitUntilSynced(Patience);
    RemoteFileSystem::notifier = nullptr;
    if (!synced) {
        throw std::runtime_error("the server does not answer: the changes it does not have will be sent when the client is started again");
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
