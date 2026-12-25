#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <tuple>
#include <unordered_set>

#include "ChangeJournal.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"

namespace FastTransport::TaskQueue {

// Client: sends the changes an earlier client left in its journal, under that
// client's ID, so that the server can tell which it has done already.
class JournalReplay {
public:
    // Sends a message of at most `bytes` with this ID (0: not a request).
    using Send = std::function<void(std::uint64_t messageId, std::size_t bytes, const std::function<void(Protocol::MessageWriter&)>& write)>;

    explicit JournalReplay(const ChangeJournal::Unfinished& unfinished);

    [[nodiscard]] std::uint64_t GetClientId() const noexcept { return _client; }
    // The server told that it has done every request up to `done`, and maybe
    // those up to `begun`. Returns
    // whether that is all; if not, sends the next ones, and the server has to
    // be asked again after them.
    bool Continue(std::uint64_t done, std::uint64_t begun, const Send& send);
    // The server was started anew: it has to be told of the files again.
    void NoteServerRestarted();
    // The server's answer to one of them. The application is gone: a refused
    // change can only be logged.
    void NoteAnswer(std::uint64_t request, Protocol::MessageReader& reader) const;

    // Sent before the server is asked: the answers have to fit into the
    // packets of the client, which takes none meanwhile.
    static constexpr std::size_t MaxRecords = 1000;
    static constexpr std::size_t MaxBytes = 16UL * 1024 * 1024;

private:
    void SendContext(const JournalContext& context, const Send& send);
    static void SendReclaimedRename(const ChangeJournal::Record& rename, const Send& send);

    std::uint64_t _client;
    std::map<std::uint64_t, ChangeJournal::Record> _records;
    // Renames the server has done or may have done, while the places in later
    // records still have the old name.
    std::map<std::uint64_t, ChangeJournal::Record> _renames;
    // What this run of the server has been told of.
    // A place more than once if it has several names, or got another.
    std::set<std::tuple<std::uint64_t, std::uint64_t, std::string>> _places;
    // Made by the changes themselves.
    std::unordered_set<std::uint64_t> _created;
    // Links by the inode of the file: the name in a record may be gone since,
    // and only the new one there.
    std::multimap<std::uint64_t, JournalContext> _links;
    std::unordered_set<FileSystem::RemoteFileId> _files;
};

} // namespace FastTransport::TaskQueue
