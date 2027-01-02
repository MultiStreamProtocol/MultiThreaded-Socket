#include "FileSystem.hpp"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_common.h>
#include <fuse3/fuse_lowlevel.h>
#include <fuse3/fuse_opt.h>
#include <memory>
#include <ranges>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <utility>

#include "BlockCache.hpp"
#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[FileSystem] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileSystem {

namespace {
    // The function pointer a handler holds, or nullptr if it is empty.
    template <class Signature>
    Signature* Target(const std::function<Signature>& handler)
    {
        auto* const* const target = handler.template target<Signature*>();
        return target != nullptr ? *target : nullptr;
    }
} // namespace

FileSystem::FileSystem(std::string_view mountpoint)
    : FileSystem(mountpoint, {})
{
}

FileSystem::FileSystem(std::string_view mountpoint, std::string_view mountOptions)
    : _mountpoint(mountpoint)
    , _mountOptions(mountOptions)
{
}

std::atomic<bool> FileSystem::directWritesSafe { false }; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

std::string FileSystem::GetMountOptions(std::string_view options, bool isRoot)
{
    std::string result(options);
    const auto has = [&result](std::string_view name) {
        return std::ranges::any_of(std::views::split(result, ','), [name](const auto& option) { return std::string_view(option) == name; });
    };
    const auto add = [&result](std::string_view name) {
        result.append(result.empty() ? "" : ",").append(name);
    };
    if (isRoot && !has("allow_other") && !has("allow_root")) {
        add("allow_other");
    }
    if ((has("allow_other") || has("allow_root")) && !has("default_permissions")) {
        add("default_permissions");
    }
    return result;
}

void FileSystem::Init()
{
    if (_session != nullptr) {
        return;
    }

    _fuseOperations = {
        .init = FuseInit,
        .lookup = Target(_lookup),
        .forget = Target(_forget),
        .getattr = Target(_getattr),
        .setattr = Target(_setattr),
        .readlink = Target(_readlink),
        .mknod = Target(_mknod),
        .mkdir = Target(_mkdir),
        .unlink = Target(_unlink),
        .rmdir = Target(_rmdir),
        .symlink = Target(_symlink),
        .rename = Target(_rename),
        .link = Target(_link),
        .open = Target(_open),
        .read = Target(_read),
        .flush = Target(_flush),
        .release = Target(_release),
        .fsync = Target(_fsync),
        .opendir = Target(_opendir),
        /* .readdir = Target(_readDir), */
        .releasedir = Target(_releaseDir),
        .fsyncdir = Target(_fsyncDir),
        .setxattr = Target(_setxattr),
        .getxattr = Target(_getxattr),
        .listxattr = Target(_listxattr),
        .removexattr = Target(_removexattr),
        .create = Target(_create),
        .write_buf = Target(_writeBuf),
        .forget_multi = Target(_forgetMulti),
        .readdirplus = Target(_readDirPlus),
        .copy_file_range = Target(_copyFileRange),
    };

    fuse_args args = FUSE_ARGS_INIT(0, nullptr);
    fuse_opt_add_arg(&args, _mountpoint.c_str());
    fuse_opt_add_arg(&args, "-oauto_unmount");
    // A read must fit in two cache blocks (see Leaf::BlockSize).
    fuse_opt_add_arg(&args, ("-omax_read=" + std::to_string(BlockCache::MaxKernelRead)).c_str());
    if (const std::string options = GetMountOptions(_mountOptions, geteuid() == 0); !options.empty()) {
        fuse_opt_add_arg(&args, ("-o" + options).c_str());
    }

    _session = fuse_session_new(&args, &_fuseOperations, sizeof(_fuseOperations), nullptr);
    fuse_opt_free_args(&args);

    if (_session == nullptr) {
        throw std::runtime_error("Failed to fuse_session_new");
    }

    if (fuse_set_signal_handlers(_session) != 0) {
        fuse_session_destroy(_session);
        _session = nullptr;
        throw std::runtime_error("Failed to fuse_set_signal_handlers");
    }

    if (fuse_session_mount(_session, _mountpoint.c_str()) != 0) {
        fuse_remove_signal_handlers(_session);
        fuse_session_destroy(_session);
        _session = nullptr;
        throw std::runtime_error("Failed to fuse_session_mount");
    }

    _notifier = std::make_unique<FuseNotifier>(_session);
    _kernelReadAhead = std::make_unique<KernelReadAhead>(std::filesystem::absolute(_mountpoint));
}

void FileSystem::Start(std::stop_token stop)
{
    Init();

    // FUSE is mounted — start multi-threaded event loop in background thread and return.
    _fuseThread = std::jthread([this, stop = std::move(stop)](std::stop_token threadStop) {
        const std::stop_callback onStop(stop, [this] {
            LOGGER() << "[FileSystem] Stop requested, exiting FUSE session";
            FUSE_DUMP_PENDING();
            fuse_session_exit(_session);
        });
        const std::stop_callback onThreadStop(threadStop, [this] { fuse_session_exit(_session); });

        struct fuse_loop_config* config = fuse_loop_cfg_create();
        fuse_loop_cfg_set_clone_fd(config, 1);
        // A write may wait here for free packets: the other requests need threads
        // meanwhile. They are started when all are busy; libfuse allows 10.
        constexpr unsigned int MaxThreads = 100;
        fuse_loop_cfg_set_max_threads(config, MaxThreads);

        const int ret = fuse_session_loop_mt(_session, config);
        LOGGER() << "[FileSystem] fuse_session_loop_mt exited with return code: " << ret;
        FUSE_DUMP_PENDING();
        if (ret != 0) {
            LOGGER() << "[FileSystem] fuse_session_loop_mt exited with error: " << ret;
        }

        fuse_loop_cfg_destroy(config);
    });
}

FileSystem::~FileSystem()
{
    // The notifier uses _session, so it has to stop before the session is
    // destroyed.
    _notifier.reset();
    if (_kernelReadAhead != nullptr) {
        _kernelReadAhead->RequestStop();
    }
    if (_session != nullptr) {
        // Not when the session ends: a signal must not kill the client while
        // it still sends its last changes.
        fuse_remove_signal_handlers(_session);
        fuse_session_unmount(_session);
        // Its last steps are with the session too.
        RequestStopAndWait();
        // Its threads wait for no answer any more, and nobody asks it.
        _kernelReadAhead.reset();
        fuse_session_destroy(_session);
    }
}

void FileSystem::RequestStopAndWait()
{
    // request_stop() triggers the onThreadStop callback → fuse_session_exit(_session)
    // → fuse_session_loop returns → the fuse thread runs its cleanup and exits.
    _fuseThread.request_stop();
    if (_fuseThread.joinable()) {
        _fuseThread.join();
    }
    // After join(), ~jthread() will see !joinable() and skip the second join/request_stop.
}

void FileSystem::WaitUntilUnmounted()
{
    if (_fuseThread.joinable()) {
        _fuseThread.join();
    }
}

void FileSystem::FuseInit(void* userdata, struct fuse_conn_info* conn)
{
    TRACER() << "[init]"
             << " userdata: " << userdata
             << " conn: " << conn;

    // libfuse turns it on by default, and then open() itself has to truncate for
    // O_TRUNC. Without it the kernel sends a setattr, which updates the cache.
    fuse_unset_feature_flag(conn, FUSE_CAP_ATOMIC_O_TRUNC);

    if ((conn->capable & FUSE_CAP_SPLICE_WRITE) != 0U) {
        conn->want |= FUSE_CAP_SPLICE_WRITE;
    }

    if ((conn->capable & FUSE_CAP_SPLICE_MOVE) != 0U) {
        conn->want |= FUSE_CAP_SPLICE_MOVE;
    }

    if ((conn->capable & FUSE_CAP_SPLICE_MOVE) != 0U) {
        conn->want |= FUSE_CAP_SPLICE_MOVE;
    }

    if ((conn->capable & FUSE_CAP_ASYNC_READ) != 0U) {
        conn->want |= FUSE_CAP_ASYNC_READ;
    }

    // Not FUSE_CAP_WRITEBACK_CACHE: the kernel then ignores the size and times
    // the server reports for a file, and a change made there stays hidden.

    conn->max_readahead = 4 * 1024 * 1024;
    // Must match the max_read mount option (FileSystem::Init).
    conn->max_read = BlockCache::MaxKernelRead;

    // Reads through the page cache count as background requests. The kernel's default is 12
    // at once, so with a delay the 13th reader waited for a round trip of the others too.
    // libfuse derives congestion_threshold from it.
    constexpr unsigned MaxBackground = 256;
    conn->max_background = MaxBackground;

    // Since Linux 6.7 a direct write also drops the pages that a read put into the
    // page cache while the write was going on. 7.40 is the protocol of Linux 6.9.
    constexpr unsigned Major = 7;
    constexpr unsigned Minor = 40;
    directWritesSafe = conn->proto_major > Major || (conn->proto_major == Major && conn->proto_minor >= Minor);

    // libfuse turns FUSE_CAP_SPLICE_READ on. But the kernel copies the data of a direct
    // write into new pages for the pipe, and it is copied once more from there. Without it,
    // the first copy goes to a buffer that is used again and again. A write through the page
    // cache would be a little faster with it, and it cannot be chosen for each file.
    if (directWritesSafe) {
        fuse_unset_feature_flag(conn, FUSE_CAP_SPLICE_READ);
    }
}

} // namespace FastTransport::FileSystem
