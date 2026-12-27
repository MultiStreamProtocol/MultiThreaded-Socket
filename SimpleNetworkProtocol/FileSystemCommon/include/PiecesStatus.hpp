#pragma once

#include <cstddef>
#include <map>
#include <vector>

#include "PieceStatus.hpp"

namespace FastTransport::FileSystem {

// The status of each block of a file, kept as runs of blocks with the same status.
// The memory goes by the runs, not by the blocks: anyone who may write a file can
// make it 8 EiB long, and that must not cost the client anything per block.
class PiecesStatus {
public:
    explicit PiecesStatus(size_t size);

    void SetStatus(size_t index, PieceStatus status);
    // The blocks first..last.
    void SetRange(size_t first, size_t last, PieceStatus status);
    [[nodiscard]] PieceStatus GetStatus(size_t index) const;
    // The blocks InFlight of first..last. There is no such list for the other
    // statuses: a run of Zero blocks can be trillions long.
    [[nodiscard]] std::vector<size_t> GetInFlight(size_t first, size_t last) const;
    [[nodiscard]] size_t Size() const noexcept { return _size; }
    // Grows to `size` pieces (the new ones NotFound); never shrinks.
    void Grow(size_t size);
    [[nodiscard]] size_t CountRuns() const noexcept { return _runs.size(); }

private:
    struct Run {
        size_t end; // the block after the last one
        PieceStatus status;
    } __attribute__((aligned(16)));

    // No run goes over the start of block `index` after this.
    void Split(size_t index);

    // First block -> its run. Blocks in no run are NotFound. Runs that touch have
    // different statuses.
    std::map<size_t, Run> _runs;
    size_t _size;
};
} // namespace FastTransport::FileSystem
