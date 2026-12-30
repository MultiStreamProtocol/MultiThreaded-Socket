#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <sys/types.h>
#include <unordered_map>

namespace FastTransport::FileSystem {

class Leaf;

// What the client knows of the names in a directory: whether the children of its Leaf
// are all of them, which names are missing, and when it asked the server. Main queue only.
class ClientDirectory {
public:
    explicit ClientDirectory(const Leaf& leaf);
    ClientDirectory(const ClientDirectory& that) = delete;
    ClientDirectory(ClientDirectory&& that) = delete;
    ClientDirectory& operator=(const ClientDirectory& that) = delete;
    ClientDirectory& operator=(ClientDirectory&& that) = delete;
    ~ClientDirectory();

    // The children are every entry the directory has. It was listed or created by
    // this client, which keeps them current with its own changes and the
    // server's notifications of the others, so a name that is not among them is
    // missing without asking the server. Holds for FileTree::GetMetadataLifetime:
    // a notification may be lost.
    void SetChildrenKnown(bool known) noexcept;
    [[nodiscard]] bool ChildrenKnown() const noexcept;
    // Whether to ask the server for everything in the directory now: the client does not
    // know it, and has not asked since the metadata became older than its lifetime.
    [[nodiscard]] bool TakeListingTurn() noexcept;
    // The application asks for a name the client does not know. Which part of the directory
    // to ask the server for: the names after this one; nothing if a part is on its way. In
    // that case the next one is taken when it is here.
    [[nodiscard]] std::optional<std::string> TakeNextPart();
    // The same for a listing, which needs all of them: `count` parts at once, the first with
    // the names after `after`. Each time twice as many.
    struct Parts {
        std::string after;
        std::size_t count = 0;
    } __attribute__((aligned(64)));
    [[nodiscard]] Parts TakePartsForListing();
    // A listing may have the names up to this one, and wait for others; nothing if the server
    // has to list the directory.
    [[nodiscard]] std::optional<std::string> ListableUpTo() const;
    [[nodiscard]] bool ArePartsComing() const noexcept { return _partsOnTheirWay > 0; }
    // The names are known, but not the attributes: the parts are asked for again.
    void ListAgain();
    // An answer came: the names after `after`, up to `next` if there are `more`. `all`: none
    // was left out. With the last part the children are known.
    struct Part {
        std::string after;
        std::string next;
        bool more = false;
        bool all = false;
    } __attribute__((aligned(128)));
    // `outdated`: it is not to be trusted. Returns whether the application asked for another
    // name meanwhile.
    bool NotePart(Part part, bool outdated);
    // While parts are to come: the client knows all names up to this one, of the others some.
    [[nodiscard]] std::optional<std::string> KnownUpTo() const;
    // The same for the attributes of what is in it: not again within the time those of a
    // directory are good for (ClientMetadata::GetListedStat).
    [[nodiscard]] bool TakeRefreshTurn() noexcept;
    // The server said there is no `name`, or the client removed it. Holds as
    // long as attributes do, or until something gets the name (NoteAdded).
    void NoteMissing(const std::string& name);
    void NoteAdded(const std::string& name) { _missing.erase(name); }
    // Whether a lookup of `name` fails, without asking the server.
    [[nodiscard]] bool IsKnownMissing(const std::string& name) const;
    // A page of a listing came: it began at `offset`, ends before `next`, and was
    // asked for at `changes` (ClientSession::SentRequest). At the end of a whole
    // listing the children are known.
    void NoteListed(off_t offset, off_t next, std::uint64_t changes);

private:
    static constexpr std::size_t MaxMissing = 10000;
    static constexpr std::size_t MinPartsForListing = 2;
    static constexpr std::size_t MaxPartsForListing = 8;

    const Leaf& _leaf; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::unordered_map<std::string, std::chrono::steady_clock::time_point> _missing;
    // The listing so far: when it began, and where it goes on.
    std::uint64_t _listedSince = 0;
    off_t _listedUpTo = -1;
    // The parts so far (NotePart).
    std::optional<std::string> _knownUpTo;
    bool _allNames = true;
    std::size_t _partsOnTheirWay = 0;
    std::size_t _partsForListing = MinPartsForListing;
    bool _partWanted = false;
    bool _childrenKnown = false;
    std::chrono::steady_clock::time_point _childrenKnownSince;
    std::chrono::steady_clock::time_point _listingAsked;
};

} // namespace FastTransport::FileSystem
