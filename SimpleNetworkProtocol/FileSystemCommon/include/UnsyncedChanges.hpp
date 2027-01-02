#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <sys/types.h>

namespace FastTransport::FileSystem {

class Leaf;

// Client: changes on their way to the server that the application was told are
// done. They keep the common order of requests, so the server applies them
// before anything the client asks of the same files later (RequestOrder), and
// answers them in the order they were sent, save for those an fsync hurries: they
// keep the order of their file. Main queue only, unless said otherwise.
class UnsyncedChanges {
public:
    // Ends the application's write: 0 or an errno.
    using Reply = std::move_only_function<void(int error)>;

    struct Write {
        std::uint64_t id;
        // Held until the answer: the kernel may forget the file before.
        std::shared_ptr<Leaf> leaf;
        off_t offset;
        std::size_t length;
        // Set if the application still waits for this write.
        Reply reply;
        // Whatever the limit.
        bool mustWait = false;
    } __attribute__((aligned(128)));

    static constexpr std::uint64_t DefaultLimit = 512ULL * 1024 * 1024;
    // Further than that only as far as the way to the server needs: an fsync has to wait for
    // all of it, and it takes memory.
    static constexpr std::uint64_t MaxNear = 256ULL * 1024 * 1024;
    // So many times what the way holds. A lost packet holds back all after it for one or two
    // round trips, as the server answers in order, and the writer must not stop meanwhile.
    static constexpr std::uint64_t LinkTimes = 4;
    // Bytes of confirmed writes. Past it a write is confirmed only when the
    // server has caught up; with 0 every write waits for its answer. Set before use.
    void SetLimit(std::uint64_t bytes) noexcept { _limit = bytes; }
    // What the way to the server holds, 0 if that is not known.
    void SetLinkBytes(std::uint64_t bytes) noexcept { _linkBytes = bytes; }
    // What is allowed now.
    [[nodiscard]] std::uint64_t GetLimit() const noexcept;

    // False while the journal cannot take changes (ChangeJournal::IsReady): they
    // wait for the server then.
    void SetDurable(bool durable) noexcept { _durable = durable; }

    // A write is being sent. Returns its ID. `reply` is taken if the
    // application has to wait; otherwise the caller confirms the write.
    std::uint64_t AddWrite(std::shared_ptr<Leaf> leaf, off_t offset, std::size_t length, Reply& reply);
    // The server answered the write; nullopt if it is not known.
    [[nodiscard]] std::optional<Write> TakeWrite(std::uint64_t writeId);
    // After TakeWrite: the next write that need not wait any more. Its reply is set.
    [[nodiscard]] std::optional<Write> TakeConfirmed();

    // A copy the server makes. The application waits for it, so it is no
    // unsynced data: the limit does not count it.
    struct Copy {
        // 0 or an errno, and the bytes that were copied.
        using Reply = std::move_only_function<void(int error, std::size_t copied)>;

        std::uint64_t id = 0;
        // The file that is written.
        std::shared_ptr<Leaf> leaf;
        off_t offset = 0;
        std::size_t length = 0;
        Reply reply;
    } __attribute__((aligned(128)));
    // Returns its ID; that of `copy` is ignored.
    std::uint64_t AddCopy(Copy&& copy);
    // The server answered it; nullopt if it is not known.
    [[nodiscard]] std::optional<Copy> TakeCopy(std::uint64_t copyId);

    // No answer will come: the applications that wait get an error. While the FUSE session
    // is there.
    void DropReplies();

    // Other changes made without waiting (create, mkdir, unlink, rename, setattr).
    // Past the limit they wait for the server: each takes a packet on its way.
    static constexpr std::uint64_t MaxOthers = 4096;
    [[nodiscard]] bool CanAddOther() const noexcept { return _durable && _limit > 0 && _others < MaxOthers; }
    void AddOther();
    void OtherAnswered();

    // Any thread. Waits until the server has answered everything; gives up
    // when no answer came for `patience`. Returns whether nothing is left.
    bool WaitUntilSynced(std::chrono::steady_clock::duration patience);

private:
    void NoteChange();
    void NoteAnswer();

    bool _durable = true;
    std::uint64_t _limit = DefaultLimit;
    std::uint64_t _linkBytes = 0;
    std::uint64_t _lastId = 0;
    std::uint64_t _bytes = 0;
    std::uint64_t _others = 0;
    std::deque<Write> _writes;
    // Those of _writes whose application waits; only id, leaf and reply are set.
    std::deque<Write> _waiting;
    std::deque<Copy> _copies;

    std::mutex _mutex;
    std::condition_variable _answered;
    std::uint64_t _answers = 0;
    std::uint64_t _pending = 0;
};

} // namespace FastTransport::FileSystem
