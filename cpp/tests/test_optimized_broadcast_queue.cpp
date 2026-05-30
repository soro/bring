#include "bring/optimized_broadcast_queue.hpp"

#include <atomic>
#include <cstdint>
#include <gtest/gtest.h>
#include <thread>
#include <type_traits>
#include <vector>

using TestQueue = BroadcastQueue<int, 32, 4>;

static_assert(!std::is_default_constructible_v<TestQueue>);
static_assert(!std::is_copy_constructible_v<TestQueue>);
static_assert(!std::is_move_constructible_v<TestQueue>);

TEST(OptimizedBroadcastQueue, BasicPublishSubscribe)
{
    auto instance = TestQueue::create();

    auto subscriber = instance.queue->subscribe();

    ASSERT_TRUE(instance.writer->try_emplace(42));

    auto *result = subscriber.poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(*result, 42);
    EXPECT_EQ(subscriber.poll(), nullptr);
}

TEST(OptimizedBroadcastQueue, PollReturnsNullUntilWrite)
{
    auto instance = TestQueue::create();

    auto subscriber = instance.queue->subscribe();

    EXPECT_EQ(subscriber.poll(), nullptr);
    ASSERT_TRUE(instance.writer->try_emplace(42));

    auto *result = subscriber.poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(*result, 42);
}

TEST(OptimizedBroadcastQueue, WrapAround)
{
    auto instance = TestQueue::create();

    auto subscriber = instance.queue->subscribe();
    const int count = 100;

    for (int i = 0; i < count; ++i)
    {
        ASSERT_TRUE(instance.writer->try_emplace(i)) << "Failed to write at index " << i;

        auto *result = subscriber.poll();
        ASSERT_NE(result, nullptr) << "Failed to poll at index " << i;
        EXPECT_EQ(*result, i);
    }
}

TEST(OptimizedBroadcastQueue, BlockingAllocation)
{
    auto instance = TestQueue::create();

    auto subscriber = instance.queue->subscribe();

    int written_count = 0;
    while (true)
    {
        if (!instance.writer->try_emplace(written_count))
        {
            break;
        }
        ++written_count;
    }

    ASSERT_GT(written_count, 0);
    ASSERT_LT(written_count, 1000000);

    for (int i = 0; i < written_count; ++i)
    {
        auto *result = subscriber.poll();
        ASSERT_NE(result, nullptr);
        EXPECT_EQ(*result, i);
    }

    ASSERT_TRUE(instance.writer->try_emplace(999));
}

TEST(OptimizedBroadcastQueue, MultiReaderRace)
{
    auto instance = TestQueue::create();
    auto queue = instance.queue;

    const int num_readers = 4;
    const int num_messages = 10000;

    std::vector<std::thread> readers;
    std::atomic<int> ready_readers{0};

    for (int i = 0; i < num_readers; ++i)
    {
        readers.emplace_back(
            [queue, &ready_readers]()
            {
                auto subscriber = queue->subscribe();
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
            if (instance.writer->try_emplace(i))
            {
                break;
            }
            std::this_thread::yield();
        }
    }

    for (auto &t : readers)
    {
        t.join();
    }
}

struct TrivialPayload
{
    std::uint64_t sequence;
    std::uint64_t checksum;
};

static_assert(std::is_trivially_copyable_v<TrivialPayload>);

TEST(OptimizedBroadcastQueue, WriteCopiesTriviallyCopyablePayload)
{
    using PayloadQueue = BroadcastQueue<TrivialPayload, 32, 4>;
    auto instance = PayloadQueue::create();

    auto subscriber = instance.queue->subscribe();

    ASSERT_TRUE(instance.writer->try_write({.sequence = 42, .checksum = 99}));

    auto *result = subscriber.poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->sequence, 42);
    EXPECT_EQ(result->checksum, 99);
    EXPECT_EQ(subscriber.poll(), nullptr);
}

TEST(OptimizedBroadcastQueue, HandlesKeepQueueAlive)
{
    auto instance = TestQueue::create();
    auto writer = std::move(instance.writer);
    auto subscriber = instance.queue->subscribe();
    instance.queue.reset();

    ASSERT_TRUE(writer->try_emplace(7));

    auto *result = subscriber.poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(*result, 7);
}
