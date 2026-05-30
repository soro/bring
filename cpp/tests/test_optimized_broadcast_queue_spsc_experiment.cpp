#include "bring/optimized_broadcast_queue_spsc_experiment.hpp"

#include <atomic>
#include <cstdint>
#include <gtest/gtest.h>
#include <thread>
#include <type_traits>

using TestQueue = BroadcastQueueSpscExperiment<int, 32, 4>;

static_assert(!std::is_default_constructible_v<TestQueue>);
static_assert(!std::is_copy_constructible_v<TestQueue>);
static_assert(!std::is_move_constructible_v<TestQueue>);

TEST(OptimizedBroadcastQueueSpscExperiment, SafeFactoryPublishSubscribe)
{
    auto endpoints = TestQueue::create_endpoints();

    ASSERT_TRUE(endpoints.writer->try_emplace(42));

    auto *result = endpoints.reader->poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(*result, 42);
    EXPECT_EQ(endpoints.reader->poll(), nullptr);
}

TEST(OptimizedBroadcastQueueSpscExperiment, PollReturnsNullUntilWrite)
{
    auto endpoints = TestQueue::create_endpoints();

    EXPECT_EQ(endpoints.reader->poll(), nullptr);
    ASSERT_TRUE(endpoints.writer->try_emplace(42));

    auto *result = endpoints.reader->poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(*result, 42);
}

TEST(OptimizedBroadcastQueueSpscExperiment, UnsafeReaderSeesWritesBeforeCreation)
{
    auto instance = TestQueue::create();

    ASSERT_TRUE(instance.writer->try_emplace(1));
    ASSERT_TRUE(instance.writer->try_emplace(2));
    ASSERT_TRUE(instance.writer->try_emplace(3));

    auto reader = instance.queue->get_reader();

    for (int expected = 1; expected <= 3; ++expected)
    {
        auto *result = reader->poll();
        ASSERT_NE(result, nullptr);
        EXPECT_EQ(*result, expected);
    }
    EXPECT_EQ(reader->poll(), nullptr);
}

TEST(OptimizedBroadcastQueueSpscExperiment, UnsafeEndpointAccessorsPublishSubscribe)
{
    auto queue = TestQueue::create_queue();
    auto writer = queue->get_writer();
    auto reader = queue->get_reader();

    ASSERT_TRUE(writer->try_emplace(11));

    auto *result = reader->poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(*result, 11);
    EXPECT_EQ(reader->poll(), nullptr);
}

TEST(OptimizedBroadcastQueueSpscExperiment, BlocksAtCapacityBeforeReaderCreation)
{
    auto instance = TestQueue::create();

    for (int i = 0; i < 32; ++i)
    {
        ASSERT_TRUE(instance.writer->try_emplace(i)) << "Failed to write at index " << i;
    }
    EXPECT_FALSE(instance.writer->try_emplace(32));

    auto reader = instance.queue->get_reader();
    for (int i = 0; i < 32; ++i)
    {
        auto *result = reader->poll();
        ASSERT_NE(result, nullptr) << "Failed to poll at index " << i;
        EXPECT_EQ(*result, i);
    }

    ASSERT_TRUE(instance.writer->try_emplace(32));
}

TEST(OptimizedBroadcastQueueSpscExperiment, WrapAround)
{
    auto endpoints = TestQueue::create_endpoints();

    constexpr int count = 100;
    for (int i = 0; i < count; ++i)
    {
        ASSERT_TRUE(endpoints.writer->try_emplace(i)) << "Failed to write at index " << i;

        auto *result = endpoints.reader->poll();
        ASSERT_NE(result, nullptr) << "Failed to poll at index " << i;
        EXPECT_EQ(*result, i);
    }
}

TEST(OptimizedBroadcastQueueSpscExperiment, BlocksWhenReaderHoldsReusableSegment)
{
    auto endpoints = TestQueue::create_endpoints();

    int written_count = 0;
    while (true)
    {
        if (!endpoints.writer->try_emplace(written_count))
        {
            break;
        }
        ++written_count;
    }

    EXPECT_EQ(written_count, 32);

    for (int i = 0; i < written_count; ++i)
    {
        auto *result = endpoints.reader->poll();
        ASSERT_NE(result, nullptr);
        EXPECT_EQ(*result, i);
    }

    ASSERT_TRUE(endpoints.writer->try_emplace(999));
}

TEST(OptimizedBroadcastQueueSpscExperiment, ThreadedSpscRace)
{
    auto endpoints = TestQueue::create_endpoints();

    constexpr int num_messages = 10000;
    std::atomic<bool> reader_ready{false};

    std::thread reader(
        [&]()
        {
            reader_ready.store(true, std::memory_order_release);

            for (int expected = 0; expected < num_messages; ++expected)
            {
                int *value = nullptr;
                while ((value = endpoints.reader->poll()) == nullptr)
                {
                    std::this_thread::yield();
                }
                ASSERT_EQ(*value, expected);
            }
        });

    while (!reader_ready.load(std::memory_order_acquire))
    {
        std::this_thread::yield();
    }

    for (int i = 0; i < num_messages; ++i)
    {
        while (!endpoints.writer->try_emplace(i))
        {
            std::this_thread::yield();
        }
    }

    reader.join();
}

struct TrivialPayload
{
    std::uint64_t sequence;
    std::uint64_t checksum;
};

static_assert(std::is_trivially_copyable_v<TrivialPayload>);

TEST(OptimizedBroadcastQueueSpscExperiment, WriteCopiesTriviallyCopyablePayload)
{
    using PayloadQueue = BroadcastQueueSpscExperiment<TrivialPayload, 32, 4>;
    auto endpoints = PayloadQueue::create_endpoints();

    ASSERT_TRUE(endpoints.writer->try_write({.sequence = 42, .checksum = 99}));

    auto *result = endpoints.reader->poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->sequence, 42);
    EXPECT_EQ(result->checksum, 99);
    EXPECT_EQ(endpoints.reader->poll(), nullptr);
}

TEST(OptimizedBroadcastQueueSpscExperiment, HandlesKeepQueueAlive)
{
    auto endpoints = TestQueue::create_endpoints();
    auto writer = std::move(endpoints.writer);
    auto reader = std::move(endpoints.reader);
    endpoints.queue.reset();

    ASSERT_TRUE(writer->try_emplace(7));

    auto *result = reader->poll();
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(*result, 7);
}
