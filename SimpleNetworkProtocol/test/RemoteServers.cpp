#include "RemoteServers.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/types.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <vector>

#include "ChangeJournal.hpp"
#include "ClientMessageTypeReadJob.hpp"
#include "ClientTaskScheduler.hpp"
#include "ConnectionAddr.hpp"
#include "FastTransportProtocol.hpp"
#include "FileHelpers.hpp"
#include "FileSystem/RemoteFileSystem.hpp"
#include "FileTree.hpp"
#include "FuseNetworkJob.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "MountHelpers.hpp"
#include "SealedConnection.hpp"
#include "TestConnection.hpp"
#include "TestTime.hpp"
#include "UdpProxy.hpp"

namespace FastTransport::Test {

using namespace std::chrono_literals;
using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::ConnectionAddr;
using FastTransport::Protocol::FastTransportContext;
using FastTransport::Protocol::IConnection;
using FastTransport::Protocol::IPacket;
using FastTransport::TaskQueue::ClientMessageTypeReadJob;
using FastTransport::TaskQueue::ClientTaskScheduler;
using FastTransport::TaskQueue::RemoteFileSystem;

namespace {

    // Runs on the main queue, which owns the journal.
    class CrashJob : public FastTransport::TaskQueue::FuseNetworkJob {
    public:
        CrashJob(FastTransport::TaskQueue::ChangeJournal& journal, std::promise<void>& done)
            : _journal(journal)
            , _done(done)
        {
        }
        Message ExecuteMain(std::stop_token /*stop*/, Writer& /*writer*/) override
        {
            _journal.Abandon(false);
            _done.set_value();
            return {};
        }

    private:
        FastTransport::TaskQueue::ChangeJournal& _journal; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
        std::promise<void>& _done; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    };

} // namespace

void RunWithSlowServer(const std::string& name, uint16_t clientPort, const std::function<bool(SlowServer&)>& body)
{
    const std::string mountPoint = "/tmp/mnt_" + name;
    const std::string cacheDir = "/tmp/" + name + "_cache";
    const std::string serverRoot = "/tmp/" + name + "_server";
    std::filesystem::remove_all(serverRoot);
    std::filesystem::create_directories(serverRoot);
    PrepareTestDirectories(mountPoint.c_str(), cacheDir.c_str());

    const auto proxyPort = static_cast<uint16_t>(clientPort - 100);
    const auto serverPort = static_cast<uint16_t>(clientPort - 200);
    UdpProxy link(proxyPort, clientPort, serverPort);
    std::atomic<bool> testResult { false };
    std::stop_source stopSource;
    std::jthread serverThread([&](std::stop_token stop) {
        RunServerWithInotify(stop, serverPort, serverRoot.c_str(), cacheDir.c_str());
    });
    std::this_thread::sleep_for(50ms);
    std::jthread clientThread([&](std::stop_token stop) {
        RunClientWithNotify(stop, clientPort, mountPoint.c_str(), cacheDir.c_str(), serverRoot.c_str(), stopSource, testResult,
            [&](std::stop_token /*stop*/, FileTree& tree, const char* mount) {
                SlowServer setup { .link = link, .tree = tree, .mount = mount, .server = serverRoot };
                const bool result = body(setup);
                link.Release();
                return result;
            });
    });

    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(60s);
    while (!stopSource.stop_requested() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(50ms);
    }
    if (!stopSource.stop_requested()) {
        std::cerr << "[shutdown] " << name << " deadline exceeded\n";
        link.Release();
        stopSource.request_stop();
        LazyUnmountAt(mountPoint.c_str());
    }
    std::this_thread::sleep_for(200ms); // the release and forget replies
    serverThread.request_stop();
    clientThread.request_stop();
    clientThread.join();
    serverThread.join();
    EXPECT_TRUE(testResult);
}

bool WriteBacklog(UdpProxy& link, int file, const std::string& text, const std::filesystem::path& onServer)
{
    // A request waits for the message being sent, so they are small here.
    constexpr std::size_t Part = 65536;
    constexpr std::size_t Known = 8 * Part;
    bool result = true;
    const auto write = [&](std::size_t begin, std::size_t end) {
        for (std::size_t offset = begin; offset < end && result; offset += Part) {
            result = Check(WriteAll(file, text.substr(offset, Part), static_cast<off_t>(offset)), "write");
        }
    };

    // The client finds out how much the link holds, and nothing is left on its way.
    write(0, Known);
    result = result && Check(fsync(file) == 0, "fsync of the beginning");
    if (!result) {
        return false;
    }

    link.Hold();
    write(Known, text.size());
    // Does not throw: the link must be released.
    std::error_code error;
    const auto size = std::filesystem::file_size(onServer, error);
    result = Check(!error && size <= Known, "the server has only the beginning") && result;
    link.Release();
    return result;
}

void RunWithRestartableServer(const std::string& name, uint16_t clientPort, const std::vector<std::function<bool(RestartSetup&)>>& clients, const std::vector<std::string>& journals, const std::filesystem::path& clientCache)
{
    const std::string mountPoint = "/tmp/mnt_" + name;
    const std::string defaultCache = "/tmp/" + name + "_cache";
    const std::filesystem::path cacheDir = clientCache.empty() ? std::filesystem::path(defaultCache) : clientCache;
    const std::string serverRoot = "/tmp/" + name + "_server";
    std::filesystem::remove_all(serverRoot);
    std::filesystem::create_directories(serverRoot);
    const auto proxyPort = static_cast<uint16_t>(clientPort - 100);
    const auto serverPort = static_cast<uint16_t>(clientPort - 200);
    UdpProxy link(proxyPort, clientPort, serverPort);
    RestartableServer remote(serverPort, proxyPort, serverRoot, defaultCache + "_server");

    const std::string journalRoot = "/tmp/" + name + "_journal";
    std::filesystem::remove_all(journalRoot);
    for (std::size_t i = 0; i < clients.size(); ++i) {
        const auto& body = clients[i];
        const std::string journalName = journals.empty() ? "one" : journals.at(i);
        const auto journalDir = clientCache.empty() ? std::filesystem::path(journalRoot) / journalName : clientCache / "journal";
        if (i == 0) {
            PrepareTestDirectories(mountPoint.c_str(), cacheDir.c_str());
        }
        link.DropAnswers(false);
        if (!remote.IsRunning()) {
            remote.Start();
        }
        std::atomic<bool> result { false };
        std::atomic<bool> done { false };
        std::jthread client([&](std::stop_token stop) {
            FastTransportContext context(ConnectionAddr("127.0.0.1", clientPort), FastTransport::Test::PayloadSize(), FastTransport::Test::GetTestKeys());
            const IConnection::Ptr connection = FastTransport::Test::Equip(context.Accept(stop), FastTransport::Protocol::SealedConnection::Side::Accepting, stop);
            if (connection == nullptr) {
                return;
            }
            // As main_client does.
            FastTransport::TaskQueue::ChangeJournal journal(journalDir, cacheDir);
            FastTransport::FileSystem::FileCache::FileCache::RemoveLeftovers(cacheDir, journal.GetCacheFiles());
            FileTree fileTree(std::filesystem::path { serverRoot }, std::filesystem::path { cacheDir });
            auto filesystem = std::make_unique<RemoteFileSystem>(mountPoint.c_str());
            auto scheduler = std::make_unique<ClientTaskScheduler>(*connection, fileTree, &journal);
            scheduler->Schedule(ClientMessageTypeReadJob::Create(fileTree, IPacket::List()));
            RemoteFileSystem::scheduler = scheduler.get();
            filesystem->Init();
            RemoteFileSystem::notifier = filesystem->GetNotifier();
            RemoteFileSystem::kernelReadAhead = filesystem->GetKernelReadAhead();
            filesystem->Start(stop);
            bool hasCrashed = false;
            RestartSetup setup {
                .link = link,
                .remote = remote,
                .mount = mountPoint,
                .server = serverRoot,
                .crash = [&] {
                    // The last changes may be lost with the client: the tests are about those that are not.
                    while (journal.HasUnwritten()) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    }
                    std::promise<void> crashed;
                    scheduler->Schedule(std::make_unique<CrashJob>(journal, crashed));
                    crashed.get_future().wait();
                    hasCrashed = true;
                },
                .journal = journal,
            };
            result = body(setup);
            // The kernel sends the releases of closed files on its own time, and
            // drops them when the filesystem is unmounted.
            std::this_thread::sleep_for(200ms);
            RemoteFileSystem::notifier = nullptr;
            done = true;
            UnmountAt(mountPoint.c_str());
            scheduler->Wait(stop);
            scheduler.reset();
            filesystem.reset();
            RemoteFileSystem::kernelReadAhead = nullptr; // it answered the releases until now
            EXPECT_TRUE(hasCrashed || fileTree.GetClientSession().GetOpenFiles().empty()) << "handles that were closed would be opened again";
        });
        const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(45s);
        while (!done && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(20ms);
        }
        if (!done) {
            ADD_FAILURE() << name << ": deadline exceeded";
            link.DropAnswers(false);
            link.Release();
            AbortAllFuseConnections();
            LazyUnmountAt(mountPoint.c_str());
        }
        std::this_thread::sleep_for(1s); // the answers to releases: nothing waits for them
        client.request_stop();
        client.join();
        EXPECT_TRUE(result);
    }
    if (remote.IsRunning()) {
        remote.Stop();
    }
}

void RunWithRestartableServer(const std::string& name, uint16_t clientPort, const std::vector<std::function<bool(RestartSetup&)>>& clients, const std::vector<std::string>& journals)
{
    RunWithRestartableServer(name, clientPort, clients, journals, {});
}

void RunWithRestartableServer(const std::string& name, uint16_t clientPort, const std::vector<std::function<bool(RestartSetup&)>>& clients)
{
    RunWithRestartableServer(name, clientPort, clients, {});
}

} // namespace FastTransport::Test

#endif // __linux__
