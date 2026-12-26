#include "BlockFetches.hpp"
#include <gtest/gtest.h>

#include <cstddef>
#include <filesystem>
#include <memory>
#include <string>
#include <utility>

#include "IPendingJob.hpp"
#include "Leaf.hpp"

namespace {

using FastTransport::FileSystem::BlockFetches;
using FastTransport::FileSystem::Leaf;

class NamedRead : public FastTransport::FileSystem::IPendingJob {
public:
    NamedRead(std::string& log, char name)
        : _log(log)
        , _name(name)
    {
    }
    void Execute() override { _log += _name; }
    void Cancel() override { _log += std::string("-") + _name; }

private:
    std::string& _log; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    char _name;
};

std::string Names(std::string& log, const BlockFetches::Reads& reads)
{
    log.clear();
    for (const auto& read : reads) {
        read->Execute();
    }
    return log;
}

} // namespace

TEST(BlockFetchesTest, EndOfAFetchHandsOverItsReads)
{
    std::string log;
    BlockFetches fetches;
    fetches.AddRead(1, std::make_unique<NamedRead>(log, 'a'));
    fetches.AddRead(2, std::make_unique<NamedRead>(log, 'x'));
    fetches.AddRead(1, std::make_unique<NamedRead>(log, 'b'));
    EXPECT_EQ(fetches.CountReads(1), 2U);

    const auto finished = fetches.Finish(1);
    EXPECT_FALSE(finished.stale);
    EXPECT_TRUE(finished.readsBefore.empty());
    EXPECT_EQ(Names(log, finished.reads), "ab");
    EXPECT_EQ(fetches.CountReads(1), 0U);
    EXPECT_EQ(fetches.CountReads(2), 1U);
}

// The reads that came before the block was dropped may take the old data; of two
// drops the first one counts.
TEST(BlockFetchesTest, StaleFetchTellsTheReadsBeforeTheChange)
{
    std::string log;
    BlockFetches fetches;
    const auto fetchDroppedAfterA = [&] {
        fetches.AddRead(0, std::make_unique<NamedRead>(log, 'a'));
        fetches.MarkStale(0, fetches.CountReads(0));
        fetches.AddRead(0, std::make_unique<NamedRead>(log, 'b'));
        fetches.MarkStale(0, fetches.CountReads(0));
        fetches.AddRead(0, std::make_unique<NamedRead>(log, 'c'));
        return fetches.Finish(0);
    };
    const auto finished = fetchDroppedAfterA();
    EXPECT_TRUE(finished.stale);
    EXPECT_EQ(Names(log, finished.readsBefore), "a");
    EXPECT_EQ(Names(log, finished.reads), "bc");
    EXPECT_FALSE(fetches.Finish(0).stale) << "that was the old fetch";

    auto all = fetchDroppedAfterA();
    EXPECT_EQ(Names(log, BlockFetches::TakeAllReads(all)), "abc");
    EXPECT_TRUE(BlockFetches::TakeAllReads(all).empty());

    fetches.MarkStale(0, 5);
    fetches.AddRead(0, std::make_unique<NamedRead>(log, 'a'));
    EXPECT_EQ(Names(log, fetches.Finish(0).readsBefore), "a") << "no more than there are";
}

TEST(BlockFetchesTest, LeafLivesUntilTheLastAnswer)
{
    auto leaf = std::make_shared<Leaf>("file", std::filesystem::file_type::regular, 10, nullptr);
    const std::weak_ptr<Leaf> alive = leaf;
    BlockFetches fetches;
    fetches.Begin(leaf);
    fetches.Begin(leaf);
    leaf.reset();
    EXPECT_FALSE(alive.expired());
    (void)fetches.Finish(0);
    EXPECT_FALSE(alive.expired());
    {
        const auto last = fetches.Finish(1);
        EXPECT_EQ(last.leaf, alive.lock());
        EXPECT_FALSE(fetches.Any());
    }
    EXPECT_TRUE(alive.expired());
}

TEST(BlockFetchesTest, CancelledReadsAreGone)
{
    std::string log;
    BlockFetches fetches;
    fetches.AddRead(0, std::make_unique<NamedRead>(log, 'a'));
    fetches.CancelReads();
    EXPECT_EQ(log, "-a");
    EXPECT_EQ(fetches.CountReads(0), 0U);
}
