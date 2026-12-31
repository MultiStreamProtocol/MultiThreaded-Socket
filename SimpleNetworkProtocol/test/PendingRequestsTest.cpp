#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>

#include "FakeSession.hpp"
#include "PendingRequests.hpp"

using FastTransport::FileSystem::PendingRequests;
using FastTransport::Test::FakeSession;

TEST(PendingRequestsTest, EachRequestIsTakenOnce)
{
    FakeSession session;
    PendingRequests pending;
    auto* const first = session.NewRequest();
    auto* const second = session.NewRequest();
    pending.Add(1, first);
    pending.Add(2, second);

    EXPECT_EQ(pending.Take(3), nullptr) << "never sent";
    EXPECT_EQ(pending.Take(2).Take(), second);
    EXPECT_EQ(pending.Take(2), nullptr) << "a second answer";
    EXPECT_EQ(pending.Take(1).Take(), first);
}

// The client ends: the applications that still wait must not hang.
TEST(PendingRequestsTest, AllThatWaitGetTheError)
{
    FakeSession session;
    PendingRequests pending;
    pending.Add(1, session.NewRequest());
    pending.FailAll(EIO);
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), -EIO);

    pending.Add(2, session.NewRequest());
    pending.Add(3, session.NewRequest());
    pending.FailAll(EIO);
    EXPECT_EQ(session.Replies(), 3);
    EXPECT_EQ(session.LastError(), -EIO);

    EXPECT_EQ(pending.Take(2), nullptr);
    pending.FailAll(EIO);
    EXPECT_EQ(session.Replies(), 3) << "each has one reply";
}

#endif // __linux__
