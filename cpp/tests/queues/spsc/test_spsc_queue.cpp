#include "bring/queues/spsc/banked_spsc_queue.hpp"
#include "bring/queues/spsc/two_tier_spsc_queue.hpp"

#include "../typed_copy_out.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <gtest/gtest.h>
#include <span>
#include <thread>
#include <type_traits>

namespace
{
template <std::size_t Banks = 8, typename Counter = std::size_t>
using Queue = bring::detail::BasicSpscQueue<std::uint64_t, 16, bring::QueueOptions{.reclamation_segments = 4, .publication_block = 2}, Banks, Counter>;

template <std::size_t Block, typename Counter = std::size_t>
using DualQueue = bring::detail::BasicDualCursorSpscQueue<std::uint64_t, 16, bring::QueueOptions{.reclamation_segments = 4, .publication_block = Block}, Counter>;

constexpr bring::QueueOptions geometry{.reclamation_segments = 4, .publication_block = 2};
using Banked = bring::BankedSpscQueue<std::uint64_t, 16, geometry>;
using TwoTier = bring::TwoTierSpscQueue<std::uint64_t, 16, geometry>;
static_assert(Banked::publication_metadata_bytes == 8 * geometry.cache_line_size);
static_assert(TwoTier::publication_metadata_bytes == 2 * geometry.cache_line_size);

using Configurations = ::testing::Types<Queue<1>, Queue<2>, Banked, Queue<1, std::uint8_t>, Queue<2, std::uint8_t>, Queue<8, std::uint8_t>, DualQueue<1>, TwoTier, DualQueue<4>,
                                        DualQueue<1, std::uint8_t>, DualQueue<2, std::uint8_t>, DualQueue<4, std::uint8_t>>;

template <typename T> class SpscQueueTest : public ::testing::Test
{
};
TYPED_TEST_SUITE(SpscQueueTest, Configurations);

TYPED_TEST(SpscQueueTest, EmptyCapacityAndCoarseReclamation)
{
    auto [writer, reader] = TypeParam::create();
    std::uint64_t value = 99;
    EXPECT_FALSE(reader.try_read(value));
    EXPECT_EQ(value, 99);
    for (std::uint64_t i = 0; i < 16; ++i)
        ASSERT_TRUE(writer.try_write(i));
    EXPECT_FALSE(writer.try_write(16));
    for (std::uint64_t i = 0; i < 3; ++i)
    {
        ASSERT_TRUE(reader.try_read(value));
        EXPECT_EQ(value, i);
    }
    reader.release();
    EXPECT_FALSE(writer.try_write(16));
    ASSERT_TRUE(reader.try_read(value));
    EXPECT_EQ(value, 3);
    EXPECT_FALSE(writer.try_write(16));
    reader.release();
    for (std::uint64_t i = 16; i < 20; ++i)
        ASSERT_TRUE(writer.try_write(i));
    EXPECT_FALSE(writer.try_write(20));
    for (std::uint64_t i = 4; i < 20; ++i)
    {
        ASSERT_TRUE(reader.try_read(value));
        EXPECT_EQ(value, i);
    }
    // An empty read releases a completed segment too.
    EXPECT_FALSE(reader.try_read(value));
    ASSERT_TRUE(writer.try_write(20));
}

TYPED_TEST(SpscQueueTest, PartialBlocksAreVisibleImmediately)
{
    auto [writer, reader] = TypeParam::create();
    for (std::uint64_t i = 0; i < 2000; ++i)
    {
        ASSERT_TRUE(writer.try_emplace(i));
        ASSERT_TRUE(reader.try_consume([&](const auto &value) noexcept { EXPECT_EQ(value, i); }));
        EXPECT_FALSE(reader.try_consume([](const auto &) noexcept {}));
    }
}

TYPED_TEST(SpscQueueTest, FullRingAndCounterRollover)
{
    auto [writer, reader] = TypeParam::create();
    for (std::uint64_t base = 0; base < 4096; base += 16)
    {
        for (std::uint64_t i = base; i < base + 16; ++i)
            ASSERT_TRUE(writer.try_write(i));
        EXPECT_FALSE(writer.try_write(0));
        for (std::uint64_t i = base; i < base + 16; ++i)
        {
            std::uint64_t value;
            ASSERT_TRUE(reader.try_read(value));
            ASSERT_EQ(value, i);
        }
        EXPECT_FALSE(reader.try_consume([](const auto &) noexcept {}));
    }
}

TYPED_TEST(SpscQueueTest, MixedBatchesCrossPhysicalAndCounterBoundaries)
{
    auto [writer, reader] = TypeParam::create();
    std::uint64_t produced = 0;
    std::uint64_t consumed = 0;
    std::array<std::uint64_t, 7> input;
    while (consumed < 4000)
    {
        if (produced < 4000)
        {
            const auto requested = std::min<std::uint64_t>(4000 - produced, input.size());
            for (std::size_t i = 0; i < requested; ++i)
                input[i] = produced + i;
            const auto n = writer.write_batch(std::span{input}.first(requested));
            EXPECT_LE(n, requested);
            produced += n;
        }
        const auto n = reader.consume_batch(5,
                                            [&](auto values) noexcept
                                            {
                                                for (const auto value : values)
                                                    EXPECT_EQ(value, consumed++);
                                            });
        ASSERT_NE(n, 0);
        EXPECT_LE(n, 5);
    }
    EXPECT_EQ(produced, consumed);
    EXPECT_EQ(writer.write_batch({}), 0);
    EXPECT_EQ(writer.produce_batch(0, [](auto) noexcept { ADD_FAILURE(); }), 0);
    EXPECT_EQ(reader.consume_batch(0, [](auto) noexcept { ADD_FAILURE(); }), 0);
}

TYPED_TEST(SpscQueueTest, BatchesStopAtRingWrapInsteadOfPublicationBlocks)
{
    auto [writer, reader] = TypeParam::create();
    std::array<std::uint64_t, 16> input;
    std::uint64_t expected = 0;
    // Start in the middle of both a publication block and a reader segment.
    for (std::uint64_t i = 0; i < 3; ++i)
    {
        ASSERT_TRUE(writer.try_write(i));
        ASSERT_TRUE(reader.try_consume([&](auto value) noexcept { EXPECT_EQ(value, expected++); }));
    }
    for (std::size_t i = 0; i < input.size(); ++i)
        input[i] = 3 + i;
    ASSERT_EQ(writer.write_batch(input), 13);
    ASSERT_EQ(reader.consume_batch(16,
                                   [&](auto values) noexcept
                                   {
                                       EXPECT_EQ(values.size(), 13);
                                       EXPECT_FALSE(writer.try_write(16));
                                       for (auto value : values)
                                           EXPECT_EQ(value, expected++);
                                   }),
              13);

    // Each full-ring batch crosses every segment and may reuse publication banks.
    // The next write must succeed without an intervening empty read or release.
    for (std::size_t cycle = 0; cycle < 64; ++cycle)
    {
        ASSERT_EQ(writer.produce_batch(32,
                                       [&](auto values) noexcept
                                       {
                                           EXPECT_EQ(values.size(), 16);
                                           for (std::size_t i = 0; i < values.size(); ++i)
                                               values[i] = expected + i;
                                       }),
                  16);
        ASSERT_EQ(reader.consume_batch(32,
                                       [&](auto values) noexcept
                                       {
                                           EXPECT_EQ(values.size(), 16);
                                           for (auto value : values)
                                               EXPECT_EQ(value, expected++);
                                       }),
                  16);
        EXPECT_FALSE(reader.try_consume([](auto) noexcept {}));
    }
}

TYPED_TEST(SpscQueueTest, BatchReleasesOnlyCompletedSegmentsAndPreservesSingleItemLimit)
{
    auto [writer, reader] = TypeParam::create();
    ASSERT_EQ(writer.produce_batch(16,
                                   [](auto values) noexcept
                                   {
                                       for (std::size_t i = 0; i < values.size(); ++i)
                                           values[i] = i;
                                   }),
              16);
    std::uint64_t expected = 0;
    ASSERT_EQ(reader.consume_batch(10,
                                   [&](auto values) noexcept
                                   {
                                       EXPECT_FALSE(writer.try_write(16));
                                       for (auto value : values)
                                           EXPECT_EQ(value, expected++);
                                   }),
              10);
    ASSERT_EQ(writer.produce_batch(16,
                                   [](auto values) noexcept
                                   {
                                       for (std::size_t i = 0; i < values.size(); ++i)
                                           values[i] = 16 + i;
                                   }),
              8);
    EXPECT_FALSE(writer.try_write(24));
    for (; expected < 24; ++expected)
    {
        std::uint64_t value;
        ASSERT_TRUE(reader.try_read(value));
        ASSERT_EQ(value, expected);
    }
    EXPECT_FALSE(reader.try_consume([](auto) noexcept {}));
}

TYPED_TEST(SpscQueueTest, EmptyAfterUnalignedBatchesAcrossCounterRollover)
{
    auto [writer, reader] = TypeParam::create();
    std::uint64_t produced = 0;
    std::uint64_t consumed = 0;
    for (std::size_t cycle = 0; cycle < 512; ++cycle)
    {
        const auto count = writer.produce_batch(7,
                                                [&](auto values) noexcept
                                                {
                                                    for (auto &value : values)
                                                        value = produced++;
                                                });
        ASSERT_NE(count, 0);
        // A warm cursor can certify only the complete-block prefix, so more than
        // one read may be needed to pick up the trailing partial block.
        while (consumed < produced)
            ASSERT_NE(reader.consume_batch(16,
                                           [&](auto values) noexcept
                                           {
                                               for (auto value : values)
                                                   EXPECT_EQ(value, consumed++);
                                           }),
                      0);
        EXPECT_FALSE(reader.try_consume([](auto) noexcept {}));
    }
}

TYPED_TEST(SpscQueueTest, CallbackLifetimeAndPublication)
{
    auto [writer, reader] = TypeParam::create();
    std::uint64_t value = 0;
    EXPECT_EQ(writer.produce_batch(2,
                                   [&](std::span<std::uint64_t> values) noexcept
                                   {
                                       EXPECT_FALSE(reader.try_read(value));
                                       values[0] = 40;
                                       values[1] = 41;
                                       EXPECT_FALSE(reader.try_read(value));
                                   }),
              2);
    EXPECT_EQ(reader.consume_batch(2,
                                   [&](auto values) noexcept
                                   {
                                       EXPECT_EQ(values[0], 40);
                                       EXPECT_EQ(values[1], 41);
                                   }),
              2);
    for (std::uint64_t i = 2; i < 16; ++i)
        ASSERT_TRUE(writer.try_write(i));
    ASSERT_TRUE(reader.try_read(value));
    ASSERT_TRUE(reader.try_consume(
        [&](const auto &last_in_segment) noexcept
        {
            EXPECT_EQ(last_in_segment, 3);
            EXPECT_FALSE(writer.try_write(16));
            EXPECT_EQ(last_in_segment, 3);
        }));
    reader.release();
    ASSERT_TRUE(writer.try_write(16));
}

TYPED_TEST(SpscQueueTest, ShortFillsPublishOnlyTheReportedPrefixAcrossWraps)
{
    auto [writer, reader] = TypeParam::create();
    auto unexpected_fill = [](auto) noexcept
    {
        ADD_FAILURE() << "called without writable slots";
        return 0;
    };
    EXPECT_EQ(writer.produce_up_to(0, unexpected_fill), 0);
    EXPECT_EQ(writer.produce_up_to(16,
                                   [](auto slots) noexcept
                                   {
                                       slots[0] = 99;
                                       return 0;
                                   }),
              0);
    EXPECT_EQ(writer.produce_up_to(16, [](auto slots) noexcept { return slots.size() + 1; }), 0);
    EXPECT_EQ(writer.produce_up_to(16, [](auto) noexcept { return -1; }), 0);
    std::uint64_t value;
    EXPECT_FALSE(reader.try_read(value));

    for (std::uint64_t next = 0; next < 512;)
    {
        const auto count = writer.produce_up_to(16,
                                                [&](auto slots) noexcept
                                                {
                                                    EXPECT_LE(slots.size(), TypeParam::capacity - next % TypeParam::capacity);
                                                    const auto filled = std::min(slots.size(), 5uz);
                                                    for (std::size_t i = 0; i < filled; ++i)
                                                        slots[i] = next + i;
                                                    EXPECT_FALSE(reader.try_read(value));
                                                    return filled;
                                                });
        ASSERT_GT(count, 0);
        for (std::size_t i = 0; i < count; ++i)
        {
            ASSERT_TRUE(reader.try_read(value));
            EXPECT_EQ(value, next++);
        }
        EXPECT_FALSE(reader.try_read(value));
    }

    for (std::size_t i = 0; i < TypeParam::capacity; ++i)
        ASSERT_TRUE(writer.try_write(i));
    EXPECT_EQ(writer.produce_up_to(16, unexpected_fill), 0);
}

TYPED_TEST(SpscQueueTest, MoveEndpointsWithBacklog)
{
    auto first = TypeParam::create();
    ASSERT_TRUE(first.writer.try_write(17));
    auto writer = std::move(first.writer);
    auto reader = std::move(first.reader);
    auto second = TypeParam::create();
    second.writer = std::move(writer);
    second.reader = std::move(reader);
    ASSERT_TRUE(second.writer.try_write(18));
    std::uint64_t value;
    ASSERT_TRUE(second.reader.try_read(value));
    EXPECT_EQ(value, 17);
    ASSERT_TRUE(second.reader.try_read(value));
    EXPECT_EQ(value, 18);
}

TYPED_TEST(SpscQueueTest, ThreadedTransferAcrossManyWraps)
{
    auto endpoints = TypeParam::create();
    constexpr std::uint64_t count = 30000;
    std::atomic<bool> failed{false};
    std::thread consumer(
        [reader = std::move(endpoints.reader), &failed]() mutable
        {
            std::uint64_t expected = 0;
            while (expected < count)
            {
                (void)reader.consume_batch(11,
                                           [&](auto values) noexcept
                                           {
                                               for (const auto value : values)
                                               {
                                                   if (value != expected)
                                                       failed.store(true, std::memory_order_relaxed);
                                                   ++expected;
                                               }
                                           });
            }
        });
    std::uint64_t next = 0;
    while (next < count)
    {
        const auto n = endpoints.writer.produce_batch(std::min<std::uint64_t>(13, count - next),
                                                      [&](auto values) noexcept
                                                      {
                                                          for (auto &value : values)
                                                              value = next++;
                                                      });
        (void)n;
    }
    consumer.join();
    EXPECT_FALSE(failed.load());
}

struct Payload64
{
    std::uint64_t words[8];
};
struct alignas(256) Overaligned
{
    std::uint64_t value;
};
struct OddSize
{
    unsigned char bytes[3];
};

template <typename T, std::size_t Line> void check_layout()
{
    constexpr bring::QueueOptions options{.reclamation_segments = 4, .publication_block = 4, .cache_line_size = Line};
    using Q = bring::detail::BasicSpscQueue<T, 32, options, 4>;
    static_assert(alignof(typename Q::Writer) == Line);
    static_assert(alignof(typename Q::Reader) == Line);
    static_assert(sizeof(typename Q::Writer) % Line == 0);
    static_assert(sizeof(typename Q::Reader) % Line == 0);
    static_assert(Q::payload_storage_bytes == 32 * sizeof(T));
    constexpr bring::QueueOptions single_item_blocks{.reclamation_segments = 4, .publication_block = 1, .cache_line_size = Line};
    static_assert(Q::payload_storage_bytes == bring::detail::BasicSpscQueue<T, 32, single_item_blocks, 4>::payload_storage_bytes);
    auto endpoints = Q::create();
    EXPECT_EQ(reinterpret_cast<std::uintptr_t>(&endpoints.writer) % Line, 0);
    EXPECT_EQ(reinterpret_cast<std::uintptr_t>(&endpoints.reader) % Line, 0);
    std::uintptr_t base = 0;
    ASSERT_EQ(endpoints.writer.produce_batch(32,
                                             [&](auto values) noexcept
                                             {
                                                 base = reinterpret_cast<std::uintptr_t>(values.data());
                                                 EXPECT_EQ(base % std::max(Line, alignof(T)), 0);
                                                 for (std::size_t i = 0; i < values.size(); ++i)
                                                 {
                                                     EXPECT_EQ(reinterpret_cast<std::uintptr_t>(&values[i]), base + i * sizeof(T));
                                                     values[i] = T{};
                                                 }
                                             }),
              32);
    ASSERT_EQ(endpoints.reader.consume_batch(32,
                                             [&](auto values) noexcept
                                             {
                                                 EXPECT_EQ(reinterpret_cast<std::uintptr_t>(values.data()), base);
                                                 for (std::size_t i = 0; i < values.size(); ++i)
                                                     EXPECT_EQ(reinterpret_cast<std::uintptr_t>(&values[i]), base + i * sizeof(T));
                                             }),
              32);
}

TEST(SpscQueueLayout, AlignsEndpointsAndContiguousPayloadArray)
{
    check_layout<Payload64, 64>();
    check_layout<Payload64, 128>();
    check_layout<Overaligned, 64>();
    check_layout<OddSize, 64>();
}

// This type is trivially copyable but cannot have its lifetime started by memcpy.
struct AssignmentOnly
{
    int value;
    explicit AssignmentOnly(int n) noexcept : value(n) {}
    AssignmentOnly(const AssignmentOnly &) = delete;
    AssignmentOnly &operator=(const AssignmentOnly &) = default;
};
static_assert(std::is_trivially_copyable_v<AssignmentOnly>);
static_assert(!std::is_implicit_lifetime_v<AssignmentOnly>);
template <typename W, typename T>
concept CanWrite = requires(W &w, const T &v) { w.try_write(v); };
using ConstructedQueue = bring::BankedSpscQueue<AssignmentOnly, 8>;
static_assert(!CanWrite<ConstructedQueue::Writer, AssignmentOnly>);
static_assert(!std::is_default_constructible_v<ConstructedQueue::Writer>);
static_assert(!std::is_default_constructible_v<ConstructedQueue::Reader>);
static_assert(!std::is_copy_constructible_v<ConstructedQueue::Writer>);
static_assert(!std::is_copy_constructible_v<ConstructedQueue::Reader>);

TEST(SpscQueueLifetime, ExplicitConstructionSupportsNonImplicitLifetimeTypes)
{
    auto [writer, reader] = ConstructedQueue::create();
    for (int i = 0; i < 100; ++i)
    {
        ASSERT_TRUE(writer.try_emplace(i));
        ASSERT_TRUE(reader.try_consume([&](const AssignmentOnly &value) noexcept { EXPECT_EQ(value.value, i); }));
    }
}

TEST(SpscQueueCopyIn, CopiesBaseSubobject)
{
    using Payload = typed_copy_out::PaddedPayload;
    typed_copy_out::Destination source;
    source.sequence = 42u;
    source.flag = 'A';
    const Payload &base = source;

    const auto check = [&](auto endpoints)
    {
        ASSERT_TRUE(endpoints.writer.try_write(base));
        ASSERT_TRUE(endpoints.reader.try_consume(
            [](const Payload &value) noexcept
            {
                EXPECT_EQ(value.sequence, 42u);
                EXPECT_EQ(value.flag, 'A');
            }));
    };
    check(bring::BankedSpscQueue<Payload, 8>::create());
    check(bring::TwoTierSpscQueue<Payload, 8>::create());
}

struct NontrivialCopyAssignment
{
    int value;

    explicit NontrivialCopyAssignment(int n) noexcept : value(n) {}
    NontrivialCopyAssignment(const NontrivialCopyAssignment &) = default;
    NontrivialCopyAssignment &operator=(const NontrivialCopyAssignment &other) noexcept
    {
        value = other.value;
        return *this;
    }
};
static_assert(std::is_trivially_copy_constructible_v<NontrivialCopyAssignment>);
static_assert(!std::is_trivially_copyable_v<NontrivialCopyAssignment>);

template <typename Writer, typename T>
concept CanWriteBatch = requires(Writer &writer, std::span<const T> values) { writer.write_batch(values); };

TEST(SpscQueueCopyIn, ScalarCopyAllowsNontrivialCopyAssignment)
{
    using Payload = NontrivialCopyAssignment;
    const Payload source{42};
    const auto check = [&](auto endpoints)
    {
        static_assert(!CanWriteBatch<decltype(endpoints.writer), Payload>);
        ASSERT_TRUE(endpoints.writer.try_write(source));
        ASSERT_TRUE(endpoints.reader.try_consume([](const Payload &value) noexcept { EXPECT_EQ(value.value, 42); }));
    };
    check(bring::BankedSpscQueue<Payload, 8>::create());
    check(bring::TwoTierSpscQueue<Payload, 8>::create());
}

TEST(SpscQueueCopyOut, BankedPreservesAdjacentMember)
{
    auto [writer, reader] = bring::BankedSpscQueue<typed_copy_out::PaddedPayload, 8>::create();
    typed_copy_out::preserves_adjacent_member(writer, reader, true);
}

TEST(SpscQueueCopyOut, TwoTierPreservesAdjacentMember)
{
    auto [writer, reader] = bring::TwoTierSpscQueue<typed_copy_out::PaddedPayload, 8>::create();
    typed_copy_out::preserves_adjacent_member(writer, reader, true);
}

TEST(SpscQueueCopyOut, BorrowsNonassignablePayload)
{
    auto banked = bring::BankedSpscQueue<typed_copy_out::NonAssignable, 8>::create();
    auto two_tier = bring::TwoTierSpscQueue<typed_copy_out::NonAssignable, 8>::create();
    typed_copy_out::borrows_nonassignable_payload(banked.writer, banked.reader, true);
    typed_copy_out::borrows_nonassignable_payload(two_tier.writer, two_tier.reader, true);
}
} // namespace
