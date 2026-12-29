#include "MountHelpers.hpp"
#include "TestPacketSize.hpp"

#ifdef __linux__

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <dirent.h>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <spawn.h>
#include <stop_token>
#include <string>
#include <string_view>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include "ClientMessageTypeReadJob.hpp"
#include "ClientTaskScheduler.hpp"
#include "ConnectionAddr.hpp"
#include "FastTransportProtocol.hpp"
#include "FileSystem/RemoteFileSystem.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "InotifyWatcherJob.hpp"
#include "ServerMessageTypeReadJob.hpp"
#include "ServerTaskScheduler.hpp"
#include "TestPacketBuffers.hpp"

namespace FastTransport::Test {

using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::ConnectionAddr;
using FastTransport::Protocol::FastTransportContext;
using FastTransport::Protocol::IConnection;
using FastTransport::Protocol::IPacket;
using FastTransport::TaskQueue::ClientMessageTypeReadJob;
using FastTransport::TaskQueue::ClientTaskScheduler;
using FastTransport::TaskQueue::RemoteFileSystem;
using FastTransport::TaskQueue::ServerMessageTypeReadJob;
using FastTransport::TaskQueue::ServerTaskScheduler;

namespace {

    // Runs fusermount3 -u in a child process so unmounting works from a thread/process
    // that did not mount the filesystem. Uses posix_spawn (not fork) — under TSAN
    // a fork() from a non-main thread deadlocks against ScopedErrorReportLock if a
    // data-race report is in flight on another thread. posix_spawn goes through
    // clone3+CLONE_VFORK and skips the at-fork handlers entirely.
    //
    // The process environment must NOT be read here: libfuse (>= 3.17) calls
    // setenv("_FUSE_COMMFD", ...) on the mounting thread, so passing ::environ
    // (or using posix_spawnp, which reads PATH via getenv) from another thread
    // races with that setenv — TSan reports it from the deadline/LazyUnmountAt
    // path. Instead, fusermount3's absolute path and a minimal envp are
    // resolved once during static initialisation, before any thread exists.
    struct FusermountSpawnInfo {
        std::string path;
        std::string pathEnv;
    } __attribute__((aligned(64)));

    FusermountSpawnInfo ResolveFusermount()
    {
        FusermountSpawnInfo info;
        const char* pathVar = std::getenv("PATH"); // NOLINT(concurrency-mt-unsafe) — runs during static init, single-threaded
        const std::string searchPath = pathVar != nullptr ? pathVar : "/usr/local/bin:/usr/bin:/bin";
        info.pathEnv = "PATH=" + searchPath;
        info.path = "fusermount3";
        std::size_t begin = 0;
        while (begin <= searchPath.size()) {
            const std::size_t end = std::min(searchPath.find(':', begin), searchPath.size());
            const std::filesystem::path candidate = std::filesystem::path(searchPath.substr(begin, end - begin)) / "fusermount3";
            if (access(candidate.c_str(), X_OK) == 0) {
                info.path = candidate.string();
                break;
            }
            begin = end + 1;
        }
        return info;
    }

    const FusermountSpawnInfo& Fusermount()
    {
        static const FusermountSpawnInfo Info = ResolveFusermount();
        return Info;
    }

    // Force resolution during static initialisation (single-threaded), so the
    // first Fusermount() call from a test thread never touches the environment.
    // NOLINTNEXTLINE(bugprone-throwing-static-initialization,cert-err58-cpp) — only std::bad_alloc; failing at startup is fine for a test binary.
    [[maybe_unused]] const FusermountSpawnInfo& FusermountAtStartup = Fusermount();

    void RunFusermount(const char* mountPoint, const char* flag)
    {
        const auto& fusermount = Fusermount();
        std::string prog = fusermount.path;
        std::string arg1 = flag;
        std::string arg2 = mountPoint;
        std::array<char*, 4> args = { prog.data(), arg1.data(), arg2.data(), nullptr };
        std::string pathEnv = fusermount.pathEnv;
        std::array<char*, 2> envp = { pathEnv.data(), nullptr };

        pid_t pid = 0;
        const int spawnResult = posix_spawn(&pid, args[0], nullptr, nullptr, args.data(), envp.data());
        if (spawnResult != 0) {
            return;
        }
        waitpid(pid, nullptr, 0);
    }

} // namespace

void UnmountAt(const char* mountPoint)
{
    RunFusermount(mountPoint, "-u");
}

void LazyUnmountAt(const char* mountPoint)
{
    RunFusermount(mountPoint, "-uz");
}

void AbortAllFuseConnections()
{
    DIR* dir = opendir("/sys/fs/fuse/connections");
    if (dir == nullptr) {
        return;
    }
    while (struct dirent* entry = readdir(dir)) { // NOLINT(concurrency-mt-unsafe)
        // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-array-to-pointer-decay,hicpp-no-array-decay)
        const std::string_view name(entry->d_name);
        if (name == "." || name == "..") {
            continue;
        }
        const std::string abortPath = "/sys/fs/fuse/connections/" + std::string(name) + "/abort";
        const int abortFd = open(abortPath.c_str(), O_WRONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
        if (abortFd < 0) {
            continue;
        }
        const char one = '1';
        // Ignore write errors: the connection may have already been torn down by
        // another path in the same teardown.
        [[maybe_unused]] const ssize_t written = write(abortFd, &one, 1);
        close(abortFd);
    }
    closedir(dir);
}

void PrepareTestDirectories(const char* mountPoint, const char* cacheDir)
{
    UnmountAt(mountPoint); // clean up any leftover mount from a previous run
    std::filesystem::create_directories(mountPoint);
    std::filesystem::remove_all(cacheDir);
    std::filesystem::create_directories(cacheDir);
}

void RunServer(std::stop_token stop, uint16_t port, const char* root, const char* cacheDir)
{
    FastTransportContext src(ConnectionAddr("127.0.0.1", port), FastTransport::Test::PayloadSize());
    const IConnection::Ptr srcConnection = src.Accept(stop);
    if (srcConnection == nullptr) {
        return;
    }
    srcConnection->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::RecvBufferCount()));
    srcConnection->AddFreeSendPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::SendBufferCount()));
    FileTree fileTree(root, cacheDir);
    ServerTaskScheduler scheduler(*srcConnection, fileTree);
    scheduler.Schedule(ServerMessageTypeReadJob::Create(fileTree, IPacket::List()));
    scheduler.Wait(stop);
}

void RunServerWithInotify(std::stop_token stop, uint16_t port, const char* root, const char* cacheDir)
{
    FastTransportContext src(ConnectionAddr("127.0.0.1", port), FastTransport::Test::PayloadSize());
    const IConnection::Ptr srcConnection = src.Accept(stop);
    if (srcConnection == nullptr) {
        return;
    }
    srcConnection->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::RecvBufferCount()));
    srcConnection->AddFreeSendPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::SendBufferCount()));
    FileTree fileTree(root, cacheDir);
    ServerTaskScheduler scheduler(*srcConnection, fileTree);
    // First: it gives the tree the watcher the requests need.
    scheduler.Schedule(std::make_unique<FastTransport::TaskQueue::InotifyWatcherJob>(root, fileTree, scheduler));
    scheduler.Schedule(ServerMessageTypeReadJob::Create(fileTree, IPacket::List()));
    scheduler.Wait(stop);
}

void RunClientWithNotify(std::stop_token stop, uint16_t port, const char* mountPoint, const char* cacheDir,
    const char* serverRoot, const std::stop_source& stopSource, std::atomic<bool>& result, const std::function<bool(std::stop_token, FileTree&, const char*)>& body)
{
    FastTransportContext dst(ConnectionAddr("127.0.0.1", port), FastTransport::Test::PayloadSize());
    const IConnection::Ptr dstConnection = dst.Connect(ConnectionAddr("127.0.0.1", static_cast<uint16_t>(port - 100)));
    dstConnection->AddFreeRecvPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::RecvBufferCount()));
    dstConnection->AddFreeSendPackets(FastTransport::Test::CreateBuffers(FastTransport::Test::SendBufferCount()));

    FileTree fileTree(serverRoot, cacheDir);
    auto filesystem = std::make_unique<RemoteFileSystem>(mountPoint);
    auto scheduler = std::make_unique<ClientTaskScheduler>(*dstConnection, fileTree);
    scheduler->Schedule(ClientMessageTypeReadJob::Create(fileTree, IPacket::List()));
    RemoteFileSystem::scheduler = scheduler.get();
    filesystem->Init();
    RemoteFileSystem::notifier = filesystem->GetNotifier();
    filesystem->Start(stop);

    result = body(stop, fileTree, mountPoint);

    RemoteFileSystem::notifier = nullptr;
    stopSource.request_stop();
    UnmountAt(mountPoint);
    scheduler->Wait(stop);
    scheduler.reset();
    filesystem.reset();
}

} // namespace FastTransport::Test

#endif // __linux__
