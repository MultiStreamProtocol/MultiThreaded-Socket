#pragma once

#include <cstddef>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "IPendingJob.hpp"

namespace FastTransport::FileSystem {

class Leaf;

// The blocks of a file that are on their way from the server, and the reads that wait
// for a block. Belongs to the file's BlockCache.
//
// A block that is dropped during its fetch stays InFlight until the answer comes,
// so a block has one fetch at a time and the answer is known to be that one's.
class BlockFetches {
public:
    using Reads = std::vector<std::unique_ptr<IPendingJob>>;

    // What the end of a fetch leaves to do: each of the reads has to go on.
    struct Finished {
        // Hold it while the Leaf is used: the file may be deleted and forgotten.
        std::shared_ptr<Leaf> leaf;
        // The block was dropped meanwhile, and the answer may predate the change:
        // it must not stay in the cache.
        bool stale = false;
        // The next block lost bytes meanwhile: see MarkNextChanged.
        bool nextChanged = false;
        // Of a stale one: the reads that came before the change. They may
        // still have that data.
        Reads readsBefore;
        // The other ones.
        Reads reads;
    } __attribute__((aligned(128)));

    // The block is asked for. `leaf` stays alive until the last answer, which
    // names it by its address.
    void Begin(const std::shared_ptr<Leaf>& leaf);
    [[nodiscard]] bool Any() const noexcept { return _count > 0; }
    // The answer for the block came, whatever it is. No leaf if there was no
    // Begin or after DropPin.
    [[nodiscard]] Finished Finish(std::size_t index);

    // Both kinds, for an answer that is of no use to either.
    [[nodiscard]] static Reads TakeAllReads(Finished& finished);

    // The block was dropped. The first `readsBefore` of the waiting reads came
    // before that. Of two changes the first one counts: the reads after it need
    // a new fetch.
    void MarkStale(std::size_t index, std::size_t readsBefore) { _stale.try_emplace(index, readsBefore); }

    // The block after this one was dropped or cut. The answer may go on into it,
    // with bytes older than that (BlockCache::KeepTail).
    void MarkNextChanged(std::size_t index) { _nextChanged.insert(index); }

    // The read goes on when the block is here: fetched, or stored in the cache file.
    void AddRead(std::size_t index, std::unique_ptr<IPendingJob> read) { _reads[index].push_back(std::move(read)); }
    [[nodiscard]] std::size_t CountReads(std::size_t index) const;
    // The first read that waits for the block; nullptr: none.
    [[nodiscard]] const IPendingJob* GetRead(std::size_t index) const;
    [[nodiscard]] Reads TakeReads(std::size_t index);
    // The waiting reads get EIO.
    void CancelReads();
    // At shutdown: no answer will come.
    void DropPin() noexcept { _leaf.reset(); }

private:
    // By block index.
    std::unordered_map<std::size_t, Reads> _reads;
    std::unordered_map<std::size_t, std::size_t> _stale;
    std::unordered_set<std::size_t> _nextChanged;
    int _count = 0;
    std::shared_ptr<Leaf> _leaf;
};

} // namespace FastTransport::FileSystem
