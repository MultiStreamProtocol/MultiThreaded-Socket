#include "RequestOrder.hpp"
#include <gtest/gtest.h>

using FastTransport::FileSystem::RequestOrder;

TEST(RequestOrderTest, NothingOvertakesTheHello)
{
    RequestOrder order;
    EXPECT_FALSE(order.IsDone(0));
    order.NoteDone(3);
    EXPECT_TRUE(order.IsDone(0));
    EXPECT_TRUE(order.IsDone(3));
    EXPECT_FALSE(order.IsDone(4));
    order.NoteDone(2);
    EXPECT_TRUE(order.IsDone(3)) << "answers of disk threads come late";
}

TEST(RequestOrderTest, BarrierHoldsEverything)
{
    RequestOrder order;
    order.NoteDone(3);
    order.NoteBarrier(5);
    EXPECT_FALSE(order.IsDone(1));
    order.NoteDone(4);
    EXPECT_FALSE(order.IsDone(1));
    order.NoteDone(5);
    EXPECT_TRUE(order.IsDone(1));
}

TEST(RequestOrderTest, NewSessionIsToldOfTheFilesFirst)
{
    RequestOrder order;
    order.NoteDone(10);
    order.BeginSession();
    EXPECT_FALSE(order.IsDone(1));
    order.ResumeAfter(12);
    order.NoteDone(12);
    EXPECT_FALSE(order.IsDone(1));
    order.NoteDone(13);
    EXPECT_TRUE(order.IsDone(1));
}
