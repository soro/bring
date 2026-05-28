#pragma once

#include <atomic>
#include <barrier>
#include <gtest/gtest.h>
#include <numeric>
#include <thread>
#include <vector>

template <typename QueueType> class BroadcastQueueTest : public ::testing::Test
{
};

TYPED_TEST_SUITE_P(BroadcastQueueTest);

TYPED_TEST_P(BroadcastQueueTest, BasicPublishSubscribe)
{
    TypeParam queue;
    auto subscriber = queue.subscribe();

    {
        auto guard = queue.allocate();
        ASSERT_TRUE(guard.has_value());
        guard->emplace(42);
    }

    auto *result = subscriber.poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(*result, 42);

    result = subscriber.poll();
    EXPECT_EQ(result, nullptr);
}

TYPED_TEST_P(BroadcastQueueTest, WrapAround)
{
    TypeParam queue;
    auto subscriber = queue.subscribe();
    const int count = 100;

    for (int i = 0; i < count; ++i)
    {
        {
            auto guard = queue.allocate();
            ASSERT_TRUE(guard.has_value()) << "Failed to allocate at index " << i;
            guard->emplace(i);
        }

        auto *result = subscriber.poll();
        ASSERT_NE(result, nullptr) << "Failed to poll at index " << i;
        EXPECT_EQ(*result, i);
    }
}

TYPED_TEST_P(BroadcastQueueTest, BlockingAllocation)
{
    // This test assumes QueueSize and NumSegments allow filling the queue.
    // We assume the queue can hold roughly QueueSize items.
    // However, the segments complicate it. A segment cannot be written to if a reader is in it.

    TypeParam queue;
    auto subscriber = queue.subscribe();

    // Fill the queue.
    // We expect to be able to write until we hit the segment the reader is in.
    // Since the reader is at the start (subscribed at current writer pos),
    // and the writer moves forward.
    // If we don't read, the writer should eventually hit the reader's segment and fail.

    int written_count = 0;
    while (true)
    {
        auto guard = queue.allocate();
        if (!guard.has_value())
        {
            break;
        }
        guard->emplace(written_count++);
    }

    ASSERT_GT(written_count, 0);
    // We shouldn't be able to write infinite items
    ASSERT_LT(written_count, 1000000);

    // Now consume some items to free up space
    for (int i = 0; i < written_count; ++i)
    {
        auto *result = subscriber.poll();
        ASSERT_NE(result, nullptr);
        EXPECT_EQ(*result, i);
    }

    // Now we should be able to write again
    auto guard = queue.allocate();
    ASSERT_TRUE(guard.has_value());
    guard->emplace(999);
}

TYPED_TEST_P(BroadcastQueueTest, MultiReaderRace)
{
    TypeParam queue;
    const int num_readers = 4;
    const int num_messages = 10000;

    std::vector<std::thread> readers;
    std::atomic<int> ready_readers{0};

    for (int i = 0; i < num_readers; ++i)
    {
        readers.emplace_back(
            [&queue, &ready_readers]()
            {
                auto subscriber = queue.subscribe();
                ready_readers.fetch_add(1);

                for (int j = 0; j < num_messages; ++j)
                {
                    int *val = nullptr;
                    while ((val = subscriber.poll()) == nullptr)
                    {
                        std::this_thread::yield();
                    }
                    ASSERT_EQ(*val, j);
                }
            });
    }

    while (ready_readers < num_readers)
    {
        std::this_thread::yield();
    }

    for (int i = 0; i < num_messages; ++i)
    {
        while (true)
        {
            bool success = false;
            {
                auto guard = queue.allocate();
                if (guard.has_value())
                {
                    guard->emplace(i);
                    success = true;
                }
            }
            if (success)
                break;
            std::this_thread::yield();
        }
    }

    for (auto &t : readers)
    {
        t.join();
    }
}

REGISTER_TYPED_TEST_SUITE_P(BroadcastQueueTest, BasicPublishSubscribe, WrapAround, BlockingAllocation, MultiReaderRace);
