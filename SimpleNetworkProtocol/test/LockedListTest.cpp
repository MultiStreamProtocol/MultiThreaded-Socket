#include "LockedList.hpp"
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <deque>
#include <iterator>
#include <memory>
#include <random>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#include "MultiList.hpp"

using FastTransport::Containers::LockedList;
using FastTransport::Containers::MultiList;

TEST(LockedListTest, Wait)
{
    LockedList<int> list;
    const std::stop_token token;

    list.LockedPushBack(1);

    EXPECT_TRUE(list.Wait(token));
}

// To wake all of them for one packet cost more than to send it.
TEST(LockedListTest, NotifyWakesOnlyAsManyAsAsked)
{
    constexpr int Threads = 4;
    constexpr int Times = 200;
    LockedList<int> list;
    std::atomic<int> looks = 0;
    {
        std::vector<std::jthread> waiting;
        waiting.reserve(Threads);
        for (int i = 0; i < Threads; i++) {
            // Each looks once before it sleeps, under the lock, and once when it is woken.
            waiting.emplace_back([&](const std::stop_token& stop) { list.Wait(stop, [&looks] { looks++; return false; }); });
        }
        while (looks < Threads) {
            std::this_thread::yield();
        }
        for (int i = 0; i < Times; i++) {
            const int before = looks;
            list.Notify(1);
            while (looks == before) {
                std::this_thread::yield();
            }
        }
        // A few more: a thread may wake without a reason. NotifyAll wakes many more.
        EXPECT_LT(looks, Threads + Times + 20);
    }
}

TEST(LockedListTest, NotifiedThreadsTakeEverything)
{
    constexpr std::size_t Most = 128;
    constexpr int Batches = 2000;
    LockedList<int> list;
    std::atomic<std::size_t> taken = 0;
    std::size_t added = 0;

    std::vector<std::jthread> threads;
    threads.reserve(4);
    for (int i = 0; i < 4; i++) {
        threads.emplace_back([&](const std::stop_token& stop) {
            while (list.Wait(stop)) {
                taken += list.LockedTryGenerate(Most).size();
            }
        });
    }

    std::mt19937 random(1); // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed)
    for (int i = 0; i < Batches; i++) {
        const std::size_t size = (random() % (3 * Most)) + 1;
        MultiList<int> batch;
        for (std::size_t element = 0; element < size; element++) {
            batch.push_back(1);
        }
        added += size;
        list.LockedSplice(std::move(batch));
        list.Notify((size + Most - 1) / Most);
        // Sometimes all of them sleep before the next.
        while (i % 4 == 0 && taken < added) {
            std::this_thread::yield();
        }
    }
    while (taken < added) {
        std::this_thread::yield();
    }
    EXPECT_EQ(taken, added);
}

TEST(LockedListTest, WaitWithPredicate)
{
    LockedList<int> list;
    const std::stop_token token;

    list.LockedPushBack(1);

    const bool result = list.Wait(token, [] { return false; });

    EXPECT_TRUE(result);
}

TEST(LockedListTest, WaitForTrue)
{
    LockedList<int> list;
    const std::stop_token token;

    list.LockedPushBack(1);

    EXPECT_TRUE(list.WaitFor(token));
}

TEST(LockedListTest, WaitForFalse)
{
    LockedList<int> list;
    const std::stop_token token;

    EXPECT_FALSE(list.WaitFor(token));
}

TEST(LockedListTest, WaitForWithPredicate)
{
    LockedList<int> list;
    const std::stop_token token;

    list.LockedPushBack(1);

    const bool result = list.WaitFor(token, [] { return false; });

    EXPECT_FALSE(result);
}

TEST(LockedListTest, NotifyAll)
{
    LockedList<int> list;
    const std::stop_token token;

    list.NotifyAll();

    EXPECT_TRUE(list.LockedTryGenerate(4).empty());
}

TEST(LockedListTest, LockedSplice)
{
    LockedList<int> list1;
    MultiList<int> list2;

    list1.LockedPushBack(1);
    list1.LockedPushBack(2);

    list2.push_back(3);
    list2.push_back(4);

    list1.LockedSplice(std::move(list2));

    MultiList<int> result1 = list1.LockedTryGenerate(4);

    EXPECT_EQ(result1.size(), 4);
    EXPECT_EQ(result1.front(), 1);
    EXPECT_EQ(result1.back(), 4);
}

TEST(LockedListTest, LockedSpliceFront)
{
    LockedList<int> list;
    list.LockedPushBack(3);
    list.LockedPushBack(4);
    MultiList<int> first;
    first.push_back(1);
    first.push_back(2);

    list.LockedSpliceFront(std::move(first));
    list.LockedSpliceFront({});

    int expected = 1;
    for (const int value : list.LockedTryGenerate(10)) {
        EXPECT_EQ(value, expected++);
    }
    EXPECT_EQ(expected, 5);
    EXPECT_TRUE(list.LockedEmpty());
}

TEST(LockedListTest, LockedSwap)
{
    LockedList<int> list1;
    MultiList<int> list2;

    list1.LockedPushBack(1);
    list1.LockedPushBack(2);

    list2.push_back(3);
    list2.push_back(4);

    list1.LockedSwap(list2);

    MultiList<int> result1 = list1.LockedTryGenerate(4);

    EXPECT_EQ(result1.size(), 2);
    EXPECT_EQ(result1.front(), 3);
    EXPECT_EQ(result1.back(), 4);

    EXPECT_EQ(list2.size(), 2);
    EXPECT_EQ(list2.front(), 1);
    EXPECT_EQ(list2.back(), 2);
}

TEST(LockedListTest, LockedTryGenerate)
{
    LockedList<int> list;

    list.LockedPushBack(1);
    list.LockedPushBack(2);

    auto result = list.LockedTryGenerate(2);

    EXPECT_EQ(result.size(), 2);
    EXPECT_EQ(result.front(), 1);
    EXPECT_EQ(result.back(), 2);
}

TEST(LockedListTest, LockedPushBack)
{
    LockedList<int> list;

    list.LockedPushBack(1);

    MultiList<int> result = list.LockedTryGenerate(2);

    EXPECT_EQ(result.front(), 1);
    EXPECT_EQ(result.back(), 1);
}

TEST(LockedListTest, LockedGetBack)
{
    LockedList<int> list;

    list.LockedPushBack(1);

    const int result = list.LockedGetBack();

    const MultiList<int> resultList = list.LockedTryGenerate(2);

    EXPECT_EQ(result, 1);
    EXPECT_TRUE(resultList.empty());
}

TEST(MultiListTest, Splice)
{
    MultiList<int> list;
    for (int i = 0; i < 100; i++) {
        int value = i;
        list.push_back(std::move(value));
    }

    MultiList<int> freePackets;
    auto _packet = list.begin();
    _packet++;
    if (_packet != list.begin()) {
        auto begin = _packet;
        begin++;
        freePackets.splice(list, begin, list.end());
    }

    MultiList<int> packets;
    for (int i = 0; i < 64; i++) {
        int value = i;
        packets.push_back(std::move(value));
    }

    _packet = packets.end();
    _packet--;
    list.splice(std::move(packets));
    list.splice(std::move(freePackets));

    _packet++;
    assert(_packet != list.end());
}

TEST(MultiListTest, Splice2)
{
    const int size = 64;
    MultiList<int> list;
    for (int i = 0; i < 100; i++) {
        int value = i;
        list.push_back(std::move(value));
    }

    MultiList<int> freePackets;
    const auto begin = list.begin();
    freePackets.splice(list, begin, list.end());
    EXPECT_EQ(list.size(), 0);
    EXPECT_EQ(freePackets.size(), 100);

    const MultiList<int> result = freePackets.TryGenerate(size);

    list.splice(std::move(freePackets));
}

// A reader takes packets out of the middle and goes on with the one before them, the
// socket with the one after them.
TEST(MultiListTest, NeighboursOfWhatIsTakenAreKnown)
{
    static constexpr int Count = 100;
    for (int from = 1; from < Count; ++from) {
        for (int end = from; end <= Count; ++end) {
            MultiList<int> list;
            for (int i = 0; i < Count; ++i) {
                list.push_back(auto(i));
            }
            auto before = std::next(list.begin(), from - 1);
            MultiList<int> taken;
            const auto after = taken.splice(list, std::next(before), std::next(list.begin(), end));
            ASSERT_EQ(taken.size(), static_cast<std::size_t>(end - from));
            ASSERT_EQ(*before, from - 1);
            ASSERT_TRUE(++before == after);
            ASSERT_TRUE(end == Count ? after == list.end() : *after == end);
        }
    }
}

// A writer takes the free packets behind its current one and goes on with that one.
TEST(MultiListTest, ElementBeforeWhatIsTakenStaysValid)
{
    for (int place = 0; place < 99; ++place) {
        MultiList<int> list;
        for (int i = 0; i < 100; ++i) {
            list.push_back(auto(i));
        }
        auto current = std::next(list.begin(), place);
        MultiList<int> rest;
        rest.splice(list, std::next(current), list.end());
        ASSERT_EQ(*current, place);
        ASSERT_EQ(list.size(), static_cast<std::size_t>(place) + 1);
        ASSERT_EQ(rest.front(), place + 1);
        list.splice(std::move(rest));
        ASSERT_EQ(*current, place);
        ++current;
        ASSERT_EQ(*current, place + 1);
    }
}

// A writer erases the packet it has sent and goes on with the next one.
TEST(MultiListTest, ElementAfterAnErasedOneStaysValid)
{
    MultiList<int> list;
    for (int i = 0; i < 100; ++i) {
        list.push_back(auto(i));
    }
    for (int i = 0; i < 99; ++i) {
        const auto erased = list.begin();
        const auto next = std::next(erased);
        ASSERT_TRUE(list.erase(erased) == next);
        ASSERT_EQ(*next, i + 1);
    }
    EXPECT_EQ(list.size(), 1U);
}

// Everything at random, against a plain container.
TEST(MultiListTest, DoesWhatADequeDoes)
{
    using Element = std::unique_ptr<int>;
    std::mt19937 random(7); // NOLINT(cert-msc32-c, cert-msc51-cpp, bugprone-random-generator-seed): the same each time
    const auto upTo = [&random](std::size_t most) { return std::uniform_int_distribution<std::size_t>(0, most)(random); };
    MultiList<Element> list;
    MultiList<Element> other;
    std::deque<int> expected;
    std::deque<int> expectedOther;
    int next = 0;
    const auto check = [](const MultiList<Element>& real, const std::deque<int>& wanted) {
        ASSERT_EQ(real.size(), wanted.size());
        ASSERT_EQ(real.empty(), wanted.empty());
        ASSERT_TRUE(std::ranges::equal(real, wanted, {}, [](const Element& element) { return *element; }));
    };
    for (int step = 0; step < 20000; ++step) {
        switch (upTo(7)) {
        case 0:
        case 1:
            for (std::size_t count = upTo(70); count > 0; --count) {
                list.push_back(std::make_unique<int>(next));
                expected.push_back(next++);
            }
            break;
        case 2: {
            const auto count = upTo(expected.size() + 3);
            auto taken = list.TryGenerate(count);
            const auto end = expected.begin() + static_cast<std::ptrdiff_t>(std::min(count, expected.size()));
            other.splice(std::move(taken));
            expectedOther.insert(expectedOther.end(), expected.begin(), end);
            expected.erase(expected.begin(), end);
            break;
        }
        case 3: {
            const auto from = static_cast<std::ptrdiff_t>(upTo(expected.size()));
            const auto end = from + static_cast<std::ptrdiff_t>(upTo(expected.size() - static_cast<std::size_t>(from)));
            other.splice(list, std::next(list.begin(), from), std::next(list.begin(), end));
            expectedOther.insert(expectedOther.end(), expected.begin() + from, expected.begin() + end);
            expected.erase(expected.begin() + from, expected.begin() + end);
            break;
        }
        case 4:
            if (!expected.empty()) {
                const auto place = static_cast<std::ptrdiff_t>(upTo(expected.size() - 1));
                const auto after = list.erase(std::next(list.begin(), place));
                expected.erase(expected.begin() + place);
                ASSERT_EQ(std::distance(list.begin(), after), place);
                ASSERT_TRUE(after == list.end() || **after == expected.at(static_cast<std::size_t>(place)));
            }
            break;
        case 5:
            if (!expected.empty()) {
                ASSERT_EQ(*list.front(), expected.front());
                ASSERT_EQ(*list.back(), expected.back());
                ASSERT_EQ(**std::prev(list.end()), expected.back());
                list.pop_back();
                expected.pop_back();
            }
            break;
        case 6:
            list.swap(other);
            expected.swap(expectedOther);
            break;
        default:
            if (expectedOther.size() > 1000) {
                other = {};
                expectedOther.clear();
            }
            break;
        }
        ASSERT_NO_FATAL_FAILURE(check(list, expected));
        ASSERT_NO_FATAL_FAILURE(check(other, expectedOther));
    }
}
