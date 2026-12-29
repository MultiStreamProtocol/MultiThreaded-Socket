#pragma once

#ifdef __linux__

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ChangeJournal.hpp"
#include "ConnectionAddr.hpp"
#include "FastTransportProtocol.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "InotifyWatcherJob.hpp"
#include "ServerMessageTypeReadJob.hpp"
#include "ServerTaskScheduler.hpp"
#include "TestPacketBuffers.hpp"
#include "TestPacketSize.hpp"
#include "UDPQueue.hpp"
#include "UdpProxy.hpp"

namespace FastTransport::Test {

struct SlowServer {
    UdpProxy& link; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    FileSystem::FileTree& tree; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::filesystem::path mount;
    std::filesystem::path server;
} __attribute__((aligned(128)));

// Mounts a new server directory for `body` and expects it to return true.
void RunWithSlowServer(const std::string& name, uint16_t clientPort, const std::function<bool(SlowServer&)>& body);

// Writes `text`, which is longer than 512 KiB, to the empty `file`. The server
// has only the beginning when this returns, however slow the machine is: the link
// is held meanwhile. The caller sets the rate of the link before.
bool WriteBacklog(UdpProxy& link, int file, const std::string& text, const std::filesystem::path& onServer);

// A server that connects to the client, as the real one does, and can be
// stopped and started again. What it knows is gone then, its directory is not.
class RestartableServer {
public:
    RestartableServer(uint16_t port, uint16_t clientPort, std::string root, std::string cacheDir)
        : _port(port)
        , _clientPort(clientPort)
        , _root(std::move(root))
        , _cacheDir(std::move(cacheDir))
    {
        Start();
    }

    void Start()
    {
        _thread = std::jthread([this](std::stop_token stop) {
            Protocol::FastTransportContext context(Protocol::ConnectionAddr("127.0.0.1", _port), FastTransport::Test::PayloadSize());
            const Protocol::IConnection::Ptr connection = context.Connect(Protocol::ConnectionAddr("127.0.0.1", _clientPort));
            connection->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::RecvBufferCount()));
            connection->AddFreeSendPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::SendBufferCount()));
            FileSystem::FileTree fileTree(std::filesystem::path { _root }, std::filesystem::path { _cacheDir });
            TaskQueue::ServerTaskScheduler scheduler(*connection, fileTree);
            scheduler.Schedule(std::make_unique<FastTransport::TaskQueue::InotifyWatcherJob>(_root, fileTree, scheduler));
            scheduler.Schedule(TaskQueue::ServerMessageTypeReadJob::Create(fileTree, Protocol::IPacket::List()));
            scheduler.Wait(stop);
        });
    }

    void Stop()
    {
        _thread.request_stop();
        _thread.join();
    }
    [[nodiscard]] bool IsRunning() const { return _thread.joinable(); }

private:
    uint16_t _port;
    uint16_t _clientPort;
    std::string _root;
    std::string _cacheDir;
    std::jthread _thread;
};

struct RestartSetup {
    UdpProxy& link; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    RestartableServer& remote; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::filesystem::path mount;
    std::filesystem::path server;
    // From here on the client leaves nothing behind, as if it had crashed.
    std::function<void()> crash;
    FastTransport::TaskQueue::ChangeJournal& journal; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
} __attribute__((aligned(128)));

// One client after another, each with its own mount, for one server. They have
// one journal, or that in `journals`.
// `clientCache`, if not empty, is the client's cache directory, used as given. The
// journal is in it then, as in main_client.cpp, and each client starts with an empty one.
void RunWithRestartableServer(const std::string& name, uint16_t clientPort, const std::vector<std::function<bool(RestartSetup&)>>& clients, const std::vector<std::string>& journals, const std::filesystem::path& clientCache);

void RunWithRestartableServer(const std::string& name, uint16_t clientPort, const std::vector<std::function<bool(RestartSetup&)>>& clients, const std::vector<std::string>& journals);

void RunWithRestartableServer(const std::string& name, uint16_t clientPort, const std::vector<std::function<bool(RestartSetup&)>>& clients);

} // namespace FastTransport::Test

#endif // __linux__
