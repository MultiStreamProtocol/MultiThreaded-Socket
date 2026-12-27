#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <sys/types.h>
#include <utility>
#include <vector>

namespace FastTransport::FileSystem {

// The space a file's blocks take in its cache file, and who uses it now: which
// blocks may be freed. Whether the bytes there are good is not known here
// (BlockCache::IsOnDisk). Belongs to the file's BlockCache; only the pins are
// released on other threads.
class DiskBlocks {
public:
    // Returns whether the block is new there.
    bool Add(std::size_t index) { return _blocks.insert(index).second; }
    void Remove(std::size_t index) { _blocks.erase(index); }
    [[nodiscard]] std::size_t Count() const noexcept { return _blocks.size(); }
    [[nodiscard]] std::optional<std::size_t> GetFirst() const;

    // Another thread writes the block there until FinishStore: nothing else
    // may, since the older bytes could land on top.
    void BeginStore(std::size_t index) { _storing.insert(index); }
    void FinishStore(std::size_t index) { _storing.erase(index); }
    [[nodiscard]] bool IsStoring(std::size_t index) const { return _storing.contains(index); }
    [[nodiscard]] const std::set<std::size_t>& GetStoring() const noexcept { return _storing; }

    // A reply is about to read [offset, offset + size): these blocks are not
    // freed while the returned pin lives.
    [[nodiscard]] std::shared_ptr<const void> Pin(off_t offset, std::size_t size);
    // The first one that is neither read nor written, nor `isNeeded`.
    [[nodiscard]] std::optional<std::size_t> GetFirstFreeable(const std::function<bool(std::size_t)>& isNeeded) const;
    // The part of the file to free with the block: offset and size. Goes up to
    // whole pages where the block's neighbours are free.
    [[nodiscard]] std::pair<off_t, off_t> GetHole(std::size_t index) const;

private:
    // Also those that were dropped since.
    std::set<std::size_t> _blocks;
    std::set<std::size_t> _storing;
    // First and last block of a reply's read.
    using Read = std::pair<std::size_t, std::size_t>;
    std::vector<std::weak_ptr<const Read>> _reads;
};

} // namespace FastTransport::FileSystem
