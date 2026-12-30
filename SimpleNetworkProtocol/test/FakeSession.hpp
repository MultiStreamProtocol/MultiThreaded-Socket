#pragma once

#ifdef __linux__

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fuse3/fuse_lowlevel.h>
#include <linux/fuse.h>
#include <map>
#include <span>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <utility>

#ifdef __has_feature
#if __has_feature(address_sanitizer)
#define SNP_LEAK_CHECK
#endif
#endif
#if defined(__SANITIZE_ADDRESS__) && !defined(SNP_LEAK_CHECK)
#define SNP_LEAK_CHECK
#endif
#ifdef SNP_LEAK_CHECK
#include <sanitizer/lsan_interface.h>
#endif

namespace FastTransport::Test {

// A libfuse session without a mount: it hands out real requests, and what
// they are replied with goes to a socket the test reads instead of the kernel.
class FakeSession {
public:
    using Init = void (*)(void* userdata, fuse_conn_info* connection);

    FakeSession()
        : FakeSession(nullptr, "fsname=test")
    {
    }
    // `initialize`: what the file system asks the kernel for (LastInit).
    FakeSession(Init initialize, const std::string& mountOptions)
    {
        fuse_args args = FUSE_ARGS_INIT(0, nullptr);
        fuse_opt_add_arg(&args, "metadata_cache_test");
        fuse_opt_add_arg(&args, ("-o" + mountOptions).c_str());
        fuse_lowlevel_ops operations {};
        operations.getattr = [](fuse_req_t request, fuse_ino_t /*inode*/, fuse_file_info* /*fileInfo*/) {
            static_cast<FakeSession*>(fuse_req_userdata(request))->_request = request;
        };
        operations.init = initialize;
        _session = fuse_session_new(&args, &operations, sizeof(operations), this);
        fuse_opt_free_args(&args);
        if (_session == nullptr) {
            throw std::runtime_error("fuse_session_new failed");
        }
        // "/dev/fd/N" makes libfuse use an open descriptor instead of mounting.
        // The session closes its end.
        std::array<int, 2> sockets {};
        if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, sockets.data()) != 0) { // NOLINT(bugprone-signed-bitwise)
            throw std::runtime_error("socketpair failed");
        }
        _kernel = sockets[0];
        if (MountDescriptor(_session, sockets[1]) != 0) {
            throw std::runtime_error("fuse_session_mount failed");
        }
        fuse_init_in init {};
        init.major = FUSE_KERNEL_VERSION;
        init.minor = FUSE_KERNEL_MINOR_VERSION;
        Process(FUSE_INIT, init);
        Replies();
        _replies = 0;
    }
    FakeSession(const FakeSession&) = delete;
    FakeSession(FakeSession&&) = delete;
    FakeSession& operator=(const FakeSession&) = delete;
    FakeSession& operator=(FakeSession&&) = delete;
    ~FakeSession()
    {
        // libfuse does not free the requests nobody replied to.
        Replies();
        for (const auto& [unique, request] : _waiting) {
            fuse_reply_none(request);
        }
        fuse_session_destroy(_session);
        close(_kernel);
    }

    fuse_req_t NewRequest()
    {
        auto* const request = NewRequestWithoutReply();
        _waiting.emplace(_unique, request);
        return request;
    }
    // For a job that frees it with fuse_reply_none.
    fuse_req_t NewRequestWithoutReply()
    {
        Process(FUSE_GETATTR, fuse_getattr_in {});
        return std::exchange(_request, nullptr);
    }
    // From now on a reply waits while more than about `bytes` were not read by Replies().
    void LimitUnreadReplies(int bytes)
    {
        if (setsockopt(fuse_session_fd(_session), SOL_SOCKET, SO_SNDBUF, &bytes, sizeof(bytes)) != 0) {
            throw std::runtime_error("setsockopt failed");
        }
    }
    // Replies sent so far.
    int Replies()
    {
        std::array<std::byte, 65536> reply {};
        ssize_t size = 0;
        // MSG_TRUNC: the whole length, also of a reply longer than the buffer.
        while ((size = recv(_kernel, reply.data(), reply.size(), MSG_DONTWAIT | MSG_TRUNC)) > 0) { // NOLINT(bugprone-signed-bitwise)
            _replies++;
            _lastReply = reply;
            fuse_out_header header {};
            std::memcpy(&header, reply.data(), sizeof(header));
            _waiting.erase(header.unique);
            _lastReplySize = static_cast<std::size_t>(size) - sizeof(fuse_out_header);
        }
        return _replies;
    }
    // Bytes in the last reply Replies() saw, without the header.
    [[nodiscard]] std::size_t LastReplySize() const { return _lastReplySize; }
    // They, as far as they fit into 4 KB with the header.
    [[nodiscard]] std::string LastReplyText() const
    {
        std::string text(std::min(_lastReplySize, _lastReply.size() - sizeof(fuse_out_header)), '\0');
        std::memcpy(text.data(), std::span(_lastReply).subspan(sizeof(fuse_out_header)).data(), text.size());
        return text;
    }
    // 0 or a negative errno.
    [[nodiscard]] int LastError() const
    {
        fuse_out_header header {};
        std::memcpy(&header, _lastReply.data(), sizeof(header));
        return header.error;
    }
    // The reply to the kernel's first request, before any other.
    [[nodiscard]] fuse_init_out LastInit() const
    {
        fuse_init_out init {};
        std::memcpy(&init, std::span(_lastReply).subspan(sizeof(fuse_out_header)).data(), sizeof(init));
        return init;
    }
    // The last reply, to a getattr.
    [[nodiscard]] fuse_attr_out LastAttributes() const
    {
        fuse_attr_out attributes {};
        std::memcpy(&attributes, std::span(_lastReply).subspan(sizeof(fuse_out_header)).data(), sizeof(attributes));
        return attributes;
    }
    // The last reply, to an open.
    [[nodiscard]] fuse_open_out LastOpen() const
    {
        fuse_open_out opened {};
        std::memcpy(&opened, std::span(_lastReply).subspan(sizeof(fuse_out_header)).data(), sizeof(opened));
        return opened;
    }
    // The last reply, to a create.
    [[nodiscard]] fuse_open_out LastCreated() const
    {
        fuse_open_out opened {};
        std::memcpy(&opened, std::span(_lastReply).subspan(sizeof(fuse_out_header) + sizeof(fuse_entry_out)).data(), sizeof(opened));
        return opened;
    }
    // The last reply, to a lookup.
    [[nodiscard]] fuse_entry_out LastEntry() const
    {
        fuse_entry_out entry {};
        std::memcpy(&entry, std::span(_lastReply).subspan(sizeof(fuse_out_header)).data(), sizeof(entry));
        return entry;
    }

private:
    static int MountDescriptor(fuse_session* session, int descriptor)
    {
#ifdef SNP_LEAK_CHECK
        // libfuse 3.18 copies the name of the mount point and forgets the copy
        // if it is a descriptor.
        const __lsan::ScopedDisabler disabler;
#endif
        return fuse_session_mount(session, ("/dev/fd/" + std::to_string(descriptor)).c_str());
    }

    template <class Body>
    void Process(std::uint32_t opcode, const Body& body)
    {
        struct { // NOLINT(altera-struct-pack-align): the kernel's layout
            fuse_in_header header;
            Body body;
        } message {};
        message.header.len = sizeof(message);
        message.header.opcode = opcode;
        message.header.unique = ++_unique;
        message.header.nodeid = FUSE_ROOT_ID;
        message.body = body;
        fuse_buf buffer {}; // NOLINT(bugprone-invalid-enum-default-initialization)
        buffer.size = sizeof(message);
        buffer.mem = &message;
        fuse_session_process_buf(_session, &buffer);
    }

    fuse_session* _session = nullptr;
    fuse_req_t _request = nullptr;
    std::uint64_t _unique = 0;
    std::map<std::uint64_t, fuse_req_t> _waiting; // without a reply yet
    int _kernel = -1;
    int _replies = 0;
    std::size_t _lastReplySize = 0;
    std::array<std::byte, 65536> _lastReply {};
};

} // namespace FastTransport::Test

#endif // __linux__
