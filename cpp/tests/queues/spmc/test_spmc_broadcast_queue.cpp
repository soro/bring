#include "bring/queues/spmc/banked_coarse_spmc_broadcast_queue.hpp"
#include "bring/queues/spmc/banked_spmc_broadcast_queue.hpp"
#include "bring/queues/spmc/spmc_broadcast_queue.hpp"

#include "../typed_copy_in.hpp"
#include "../typed_copy_out.hpp"

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <gtest/gtest.h>
#include <latch>
#include <thread>
#include <vector>

namespace
{
constexpr bring::QueueOptions test_geometry{.reclamation_segments = 4, .publication_block = 2};
using Queue = bring::SpmcBroadcastQueue<std::uint64_t, 16, test_geometry>;

template <typename T, std::size_t Capacity, bring::QueueOptions Options>
using WrapQueue = bring::detail::BasicSpmcBroadcastQueue<T, Capacity, Options, std::uint8_t>;

template <std::size_t Segments, std::size_t Block>
using WrapGeometry = WrapQueue<std::uint64_t, 16, bring::QueueOptions{.reclamation_segments = Segments, .publication_block = Block}>;

using bring::detail::SpmcPublication;
template <typename T, SpmcPublication Publication, bring::SpmcPublicationBanks Banks = {.bank_width = 4, .bank_count = 4}>
using BankedWrapQueue = bring::detail::BasicSpmcBroadcastQueue<T, 64, bring::QueueOptions{.reclamation_segments = 2, .publication_block = 2}, std::uint8_t, Publication, Banks>;
using CoarseWrap = BankedWrapQueue<std::uint64_t, SpmcPublication::banked_coarse>;
using PairedWrap = BankedWrapQueue<std::uint64_t, SpmcPublication::banked_pairs>;
static_assert(CoarseWrap::control_storage_bytes == (2 + 1 + 4 + 1) * 64);
static_assert(PairedWrap::control_storage_bytes == (2 + 1 + 4 + 4) * 64);

using Geometries = ::testing::Types<Queue, WrapGeometry<4, 2>, WrapGeometry<2, 1>, WrapGeometry<8, 2>, WrapGeometry<16, 1>, CoarseWrap, PairedWrap>;
template <typename T> class Spmc : public ::testing::Test
{
};
TYPED_TEST_SUITE(Spmc, Geometries);

static_assert(!std::is_copy_constructible_v<Queue::Writer> && std::is_move_constructible_v<Queue::Writer>);
static_assert(!std::is_copy_constructible_v<Queue::Reader> && std::is_move_constructible_v<Queue::Reader>);
static_assert(std::is_copy_constructible_v<Queue::Subscriptions>);

TYPED_TEST(Spmc, EverySubscriberReceivesEveryItem)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto first = subscriptions.try_subscribe();
    auto second = subscriptions.try_subscribe();
    ASSERT_TRUE(first && second);
    std::uint64_t value = 99;
    EXPECT_FALSE(first->try_read(value));
    EXPECT_EQ(value, 99);
    for (std::uint64_t i = 0; i < 4096; ++i)
    {
        ASSERT_TRUE(writer.try_write(i));
        ASSERT_TRUE(first->try_read(value));
        ASSERT_EQ(value, i);
        ASSERT_TRUE(second->try_read(value));
        ASSERT_EQ(value, i);
    }
}

TYPED_TEST(Spmc, SlowestReaderPinsStorageAndResetUnblocks)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto slow = subscriptions.try_subscribe();
    auto fast = subscriptions.try_subscribe();
    ASSERT_TRUE(slow && fast);
    std::uint64_t value;
    for (std::uint64_t i = 0; i < TypeParam::capacity; ++i)
    {
        ASSERT_TRUE(writer.try_write(i));
        ASSERT_TRUE(fast->try_read(value));
        ASSERT_EQ(value, i);
    }
    EXPECT_FALSE(writer.try_write(100));
    ASSERT_TRUE(slow->try_read(value));
    EXPECT_EQ(value, 0);
    // Even a fully consumed segment stays pinned until the reader can enter
    // the next published segment, or unregisters.
    EXPECT_FALSE(writer.try_write(100));
    slow->reset();
    ASSERT_TRUE(writer.try_write(100));
    ASSERT_TRUE(fast->try_read(value));
    EXPECT_EQ(value, 100);
}

TYPED_TEST(Spmc, SubscribeAtEveryOffsetAfterManyCounterWraps)
{
    auto [writer, subscriptions] = TypeParam::create();
    for (std::uint64_t i = 0; i < 2048; ++i)
        ASSERT_TRUE(writer.try_write(i));
    for (std::uint64_t i = 2048; i < 2080; ++i)
    {
        auto reader = subscriptions.try_subscribe();
        ASSERT_TRUE(reader);
        std::uint64_t value;
        EXPECT_FALSE(reader->try_read(value));
        ASSERT_TRUE(writer.try_write(i)) << "tail offset " << i % TypeParam::capacity;
        ASSERT_TRUE(reader->try_read(value));
        EXPECT_EQ(value, i);
    }
}

TYPED_TEST(Spmc, LateSubscriberSkipsBacklogWithoutAffectingExistingReader)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto old = subscriptions.try_subscribe();
    ASSERT_TRUE(old);
    for (std::uint64_t i = 0; i < TypeParam::capacity; ++i)
        ASSERT_TRUE(writer.try_write(i));
    auto late = subscriptions.try_subscribe();
    ASSERT_TRUE(late);
    std::uint64_t value;
    EXPECT_FALSE(late->try_read(value));
    for (std::uint64_t i = 0; i < TypeParam::capacity; ++i)
    {
        ASSERT_TRUE(old->try_read(value));
        EXPECT_EQ(value, i);
    }
    ASSERT_TRUE(writer.try_write(200));
    ASSERT_TRUE(late->try_read(value));
    EXPECT_EQ(value, 200);
    ASSERT_TRUE(old->try_read(value));
    EXPECT_EQ(value, 200);
}

TYPED_TEST(Spmc, BatchesAreContiguousAndSurviveCounterWrap)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto first = subscriptions.try_subscribe();
    auto second = subscriptions.try_subscribe();
    ASSERT_TRUE(first && second);
    bool called = false;
    EXPECT_EQ(writer.produce_batch(0, [&](std::span<std::uint64_t>) noexcept { called = true; }), 0);
    EXPECT_EQ(first->consume_batch(0, [&](std::span<const std::uint64_t>) noexcept { called = true; }), 0);
    EXPECT_FALSE(called);
    std::uint64_t next = 0;
    while (next < 4096)
    {
        const auto start = next;
        const auto written = writer.produce_batch(7,
                                                  [&](std::span<std::uint64_t> values) noexcept
                                                  {
                                                      for (auto &value : values)
                                                          value = next++;
                                                  });
        ASSERT_GT(written, 0);
        ASSERT_LE(written, TypeParam::reader_segment_size);
        for (auto *reader : {&*first, &*second})
        {
            auto expected = start;
            while (expected != next)
            {
                const auto read = reader->consume_batch(3,
                                                        [&](std::span<const std::uint64_t> values) noexcept
                                                        {
                                                            for (const auto &value : values)
                                                                EXPECT_EQ(value, expected++);
                                                        });
                ASSERT_GT(read, 0);
            }
        }
    }
}

TYPED_TEST(Spmc, CopyBatchAndMovesReleaseExactlyOnePin)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto a = subscriptions.try_subscribe();
    auto b = subscriptions.try_subscribe();
    ASSERT_TRUE(a && b);
    typename TypeParam::Reader reader = std::move(*a);
    reader = std::move(*b); // Drops its old registration, adopts the other.
    a.reset();
    b.reset();
    const std::array<std::uint64_t, 5> input{0, 1, 2, 3, 4};
    std::size_t offset = 0;
    while (offset < input.size())
    {
        const auto n = writer.write_batch(std::span(input).subspan(offset));
        ASSERT_GT(n, 0);
        for (std::size_t i = 0; i < n; ++i)
        {
            std::uint64_t value;
            ASSERT_TRUE(reader.try_read(value));
            EXPECT_EQ(value, input[offset + i]);
        }
        offset += n;
    }
    reader.reset();
    reader.reset();
    for (std::uint64_t i = 0; i < 1024; ++i)
        ASSERT_TRUE(writer.try_write(i));
}

template <typename T> class SpmcBanked : public ::testing::Test
{
};
constexpr bring::SpmcPublicationBanks full_lap{.bank_width = 32, .bank_count = 2};
using BankedGeometries =
    ::testing::Types<CoarseWrap, PairedWrap, BankedWrapQueue<std::uint64_t, SpmcPublication::banked_coarse, full_lap>, BankedWrapQueue<std::uint64_t, SpmcPublication::banked_pairs, full_lap>>;
TYPED_TEST_SUITE(SpmcBanked, BankedGeometries);

TYPED_TEST(SpmcBanked, ParkedReadersDrainPastWrapAndFinalPartialBank)
{
    // Readers join at different offsets around a uint8_t wrap. The writer
    // stops at an odd position, so only the exact tier can grant its last item.
    constexpr std::array<std::uint64_t, 4> positions{1018, 1020, 1024, 1041};
    std::vector<typename TypeParam::Reader> readers;
    {
        auto [writer, subscriptions] = TypeParam::create();
        for (std::uint64_t pos = 0; pos < positions.front(); ++pos)
            ASSERT_TRUE(writer.try_write(pos));
        for (std::size_t i = 0; i < positions.size(); ++i)
        {
            auto reader = subscriptions.try_subscribe();
            ASSERT_TRUE(reader);
            readers.push_back(std::move(*reader));
            if (i + 1 < positions.size())
            {
                auto next = positions[i];
                const auto count = positions[i + 1] - next;
                ASSERT_EQ(writer.produce_batch(count,
                                               [&](auto slots) noexcept
                                               {
                                                   for (auto &slot : slots)
                                                       slot = next++;
                                               }),
                          count);
            }
        }
    }
    for (std::size_t i = 0; i < readers.size(); ++i)
    {
        std::uint64_t value;
        for (auto pos = positions[i]; pos < positions.back(); ++pos)
        {
            ASSERT_TRUE(readers[i].try_read(value));
            ASSERT_EQ(value, pos);
        }
        EXPECT_FALSE(readers[i].try_read(value));
    }
}

TYPED_TEST(SpmcBanked, TailSubscriptionRacingBatchSelectsAWholeCommit)
{
    // Some commits revisit a bank in a single write, others stop inside a
    // coarse block. All fit within one 32-record reclamation segment.
    constexpr std::array<std::size_t, 7> sizes{32, 29, 3, 3, 29, 17, 15};
    constexpr std::size_t rounds = 16 * sizes.size(); // Eight full uint8_t wraps.
    auto [writer, subscriptions] = TypeParam::create();
    auto previous = subscriptions.try_subscribe();
    ASSERT_TRUE(previous);
    std::barrier phase{2};
    std::thread producer(
        [&]
        {
            std::uint64_t begin = 0;
            for (std::size_t i = 0; i < rounds; ++i)
            {
                const auto count = sizes[i % sizes.size()];
                std::array<std::uint64_t, 32> input;
                for (std::size_t j = 0; j < count; ++j)
                    input[j] = begin + j;
                phase.arrive_and_wait();
                EXPECT_EQ(writer.write_batch(std::span(input).first(count)), count);
                phase.arrive_and_wait();
                begin += count;
            }
        });

    auto check_remainder = [](auto &reader, std::uint64_t next, std::uint64_t end)
    {
        std::uint64_t value;
        for (; next != end; ++next)
        {
            ASSERT_TRUE(reader.try_read(value));
            ASSERT_EQ(value, next);
        }
        EXPECT_FALSE(reader.try_read(value));
    };
    std::size_t joined = 0;
    std::uint64_t begin = 0;
    for (std::size_t i = 0; i < rounds; ++i)
    {
        const auto end = begin + sizes[i % sizes.size()];
        phase.arrive_and_wait();
        auto racing = subscriptions.try_subscribe();
        phase.arrive_and_wait();
        if (racing)
        {
            ++joined;
            // Registration may select either endpoint of this commit. A
            // partial prefix in one fine bank must never become a join point.
            std::uint64_t value;
            if (racing->try_read(value))
            {
                EXPECT_EQ(value, begin);
                check_remainder(*racing, begin + 1, end);
            }
        }
        if (previous)
            check_remainder(*previous, begin, end);
        previous = subscriptions.try_subscribe();
        EXPECT_TRUE(previous);
        if (previous)
            check_remainder(*previous, end, end);
        begin = end;
    }
    producer.join();
    EXPECT_GT(joined, 0u);
}

TEST(SpmcBatch, SubscribersSeeOnlyCommittedPrefixAtSegmentTransition)
{
    auto [writer, subscriptions] = Queue::create();
    auto first = subscriptions.try_subscribe();
    ASSERT_TRUE(first);
    ASSERT_EQ(writer.produce_up_to(16,
                                   [](auto slots) noexcept
                                   {
                                       EXPECT_EQ(slots.size(), 4);
                                       slots[0] = 10;
                                       slots[1] = 11;
                                       return 2;
                                   }),
              2);

    auto second = subscriptions.try_subscribe();
    ASSERT_TRUE(second);
    std::uint64_t value;
    for (const auto expected : {10u, 11u})
    {
        ASSERT_TRUE(first->try_read(value));
        EXPECT_EQ(value, expected);
    }
    ASSERT_FALSE(second->try_read(value));
    ASSERT_FALSE(first->try_read(value));
    ASSERT_EQ(writer.produce_up_to(16,
                                   [](auto slots) noexcept
                                   {
                                       EXPECT_EQ(slots.size(), 2);
                                       std::ranges::fill(slots, 12);
                                       return slots.size();
                                   }),
              2);

    // Preparation can open the next segment even when the callback returns zero.
    EXPECT_EQ(writer.produce_up_to(16,
                                   [](auto slots) noexcept
                                   {
                                       slots[0] = 99;
                                       return 0;
                                   }),
              0);
    EXPECT_EQ(writer.produce_up_to(16, [](auto slots) noexcept { return slots.size() + 1; }), 0);
    auto late = subscriptions.try_subscribe();
    ASSERT_TRUE(late);
    ASSERT_FALSE(late->try_read(value));
    for (auto *reader : {&*first, &*second})
    {
        for (int i = 0; i < 2; ++i)
        {
            ASSERT_TRUE(reader->try_read(value));
            EXPECT_EQ(value, 12);
        }
        EXPECT_FALSE(reader->try_read(value));
    }
    ASSERT_TRUE(writer.try_write(13));
    for (auto *reader : {&*first, &*second, &*late})
    {
        ASSERT_TRUE(reader->try_read(value));
        EXPECT_EQ(value, 13);
    }
}

TEST(SpmcLifetime, ReaderOutlivesWriterAndRegistrationHandle)
{
    auto reader = []
    {
        auto [writer, subscriptions] = Queue::create();
        auto reader = subscriptions.try_subscribe();
        EXPECT_TRUE(reader);
        EXPECT_TRUE(writer.try_write(42));
        return reader;
    }();
    std::uint64_t value;
    ASSERT_TRUE(reader->try_read(value));
    EXPECT_EQ(value, 42);
    EXPECT_FALSE(reader->try_read(value));
}

struct alignas(128) Constructed
{
    const std::uint64_t value;
    explicit Constructed(std::uint64_t input) noexcept : value(input) {}
    Constructed(const Constructed &) = delete;
};
TEST(SpmcLifetime, NonDefaultNonCopyableOveralignedPayload)
{
    auto [writer, subscriptions] = bring::SpmcBroadcastQueue<Constructed, 16>::create();
    auto reader = subscriptions.try_subscribe();
    ASSERT_TRUE(reader);
    for (std::uint64_t i = 0; i < 512; ++i)
    {
        ASSERT_TRUE(writer.try_emplace(i));
        ASSERT_TRUE(reader->try_consume(
            [&](const Constructed &value) noexcept
            {
                EXPECT_EQ(value.value, i);
                EXPECT_EQ(reinterpret_cast<std::uintptr_t>(&value) % alignof(Constructed), 0);
            }));
    }
}

TEST(SpmcSafety, BorrowKeepsOldSegmentPinnedThroughoutCallback)
{
    auto [writer, subscriptions] = Queue::create();
    auto reader = subscriptions.try_subscribe();
    ASSERT_TRUE(reader);
    ASSERT_TRUE(writer.try_write(0));
    ASSERT_TRUE(reader->try_consume(
        [&](const std::uint64_t &value) noexcept
        {
            for (std::uint64_t i = 1; i < Queue::capacity; ++i)
                EXPECT_TRUE(writer.try_write(i));
            EXPECT_FALSE(writer.try_write(99));
            EXPECT_EQ(value, 0);
        }));
}

TEST(SpmcLifetime, FlatPayloadStartsAtCacheLineBoundary)
{
    auto [writer, subscriptions] = Queue::create();
    auto reader = subscriptions.try_subscribe();
    ASSERT_TRUE(reader);
    EXPECT_EQ(writer.produce_batch(Queue::reader_segment_size,
                                   [](std::span<std::uint64_t> values) noexcept
                                   {
                                       EXPECT_EQ(reinterpret_cast<std::uintptr_t>(values.data()) % 64, 0);
                                       for (std::size_t i = 0; i < values.size(); ++i)
                                           values[i] = i;
                                   }),
              Queue::reader_segment_size);
    EXPECT_EQ(reader->consume_batch(Queue::reader_segment_size,
                                    [](std::span<const std::uint64_t> values) noexcept
                                    {
                                        EXPECT_EQ(reinterpret_cast<std::uintptr_t>(values.data()) % 64, 0);
                                        for (std::size_t i = 0; i < values.size(); ++i)
                                            EXPECT_EQ(values[i], i);
                                    }),
              Queue::reader_segment_size);
}

struct CountedConstruction
{
    explicit CountedConstruction(unsigned &count) noexcept
    {
        ++count;
    }
};
TEST(SpmcSafety, FailedWriteDoesNotConstructOrCallFill)
{
    using Q = bring::SpmcBroadcastQueue<CountedConstruction, 16>;
    auto [writer, subscriptions] = Q::create();
    auto reader = subscriptions.try_subscribe();
    ASSERT_TRUE(reader);
    unsigned constructed = 0;
    for (std::size_t i = 0; i < Q::capacity; ++i)
        ASSERT_TRUE(writer.try_emplace(constructed));
    EXPECT_FALSE(writer.try_emplace(constructed));
    EXPECT_EQ(constructed, Q::capacity);

    auto [copy_writer, copy_subscriptions] = Queue::create();
    auto copy_reader = copy_subscriptions.try_subscribe();
    ASSERT_TRUE(copy_reader);
    for (std::uint64_t i = 0; i < Queue::capacity; ++i)
        ASSERT_TRUE(copy_writer.try_write(i));
    bool called = false;
    EXPECT_EQ(copy_writer.produce_batch(1, [&](auto) noexcept { called = true; }), 0);
    EXPECT_FALSE(called);
}

// A constructor lets us hold the producer after opening a segment but before
// its first publication, without test hooks in the queue implementation.
struct PausedConstruction
{
    std::uint64_t value;
    PausedConstruction(std::uint64_t v, std::latch *entered, std::latch *resume) noexcept : value(v)
    {
        if (entered)
        {
            entered->count_down();
            resume->wait();
        }
    }
};
TEST(SpmcSafety, RegistrationInOpenedButUnpublishedSegment)
{
    using Q = bring::SpmcBroadcastQueue<PausedConstruction, 16, test_geometry>;
    auto [writer, subscriptions] = Q::create();
    for (std::size_t i = 0; i < Q::reader_segment_size; ++i)
        ASSERT_TRUE(writer.try_emplace(i, nullptr, nullptr));
    std::latch entered{1}, resume{1};
    std::thread producer([&] { EXPECT_TRUE(writer.try_emplace(42, &entered, &resume)); });
    entered.wait();
    auto reader = subscriptions.try_subscribe();
    EXPECT_TRUE(reader);
    if (reader)
    {
        EXPECT_FALSE(reader->try_consume([](const auto &) noexcept {}));
    }
    resume.count_down();
    producer.join();
    ASSERT_TRUE(reader);
    EXPECT_TRUE(reader->try_consume([](const auto &value) noexcept { EXPECT_EQ(value.value, 42); }));
}

struct Payload
{
    std::uint64_t sequence;
    std::array<std::uint64_t, 7> words;
    explicit Payload(std::uint64_t n) noexcept : sequence(n)
    {
        for (std::size_t i = 0; i < words.size(); ++i)
            words[i] = n ^ (0x123456789abcdef0ULL + i);
    }
    bool valid() const noexcept
    {
        for (std::size_t i = 0; i < words.size(); ++i)
            if (words[i] != (sequence ^ (0x123456789abcdef0ULL + i)))
                return false;
        return true;
    }
};

// Only correctness runs use this deadline. No throughput is measured.
class RetryBudget
{
    std::chrono::steady_clock::time_point deadline_ = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    unsigned retries_ = 0;

  public:
    bool retry(std::atomic<bool> &failed)
    {
        if ((++retries_ & 1023) == 0)
        {
            if (std::chrono::steady_clock::now() >= deadline_)
                failed.store(true, std::memory_order_relaxed);
            std::this_thread::yield();
        }
        return !failed.load(std::memory_order_relaxed);
    }
};

template <typename Q> void concurrent_broadcast()
{
    auto [writer, subscriptions] = Q::create();
    constexpr std::uint64_t items = 12000;
    std::atomic<bool> failed{false};
    std::vector<std::thread> readers;
    for (unsigned id = 0; id < 4; ++id)
    {
        auto reader = subscriptions.try_subscribe();
        ASSERT_TRUE(reader);
        readers.emplace_back(
            [reader = std::move(*reader), &failed, id]() mutable
            {
                RetryBudget budget;
                std::uint64_t expected = 0;
                while (expected != items && budget.retry(failed))
                {
                    if ((id & 1) == 0)
                    {
                        (void)reader.try_consume(
                            [&](const Payload &value) noexcept
                            {
                                if (!value.valid() || value.sequence != expected++)
                                    failed.store(true, std::memory_order_relaxed);
                            });
                    }
                    else
                    {
                        (void)reader.consume_batch(5,
                                                   [&](std::span<const Payload> values) noexcept
                                                   {
                                                       for (const auto &value : values)
                                                           if (!value.valid() || value.sequence != expected++)
                                                               failed.store(true, std::memory_order_relaxed);
                                                   });
                    }
                }
            });
    }
    RetryBudget budget;
    for (std::uint64_t i = 0; i < items && !failed.load(std::memory_order_relaxed); ++i)
        while (!writer.try_emplace(i) && budget.retry(failed))
        {
        }
    for (auto &reader : readers)
        reader.join();
    EXPECT_FALSE(failed.load());
}

TEST(SpmcConcurrent, BroadcastAcrossCounterWrap)
{
    concurrent_broadcast<WrapQueue<Payload, 16, test_geometry>>();
}
TEST(SpmcConcurrent, BankedBroadcastAcrossCounterWrap)
{
    concurrent_broadcast<BankedWrapQueue<Payload, SpmcPublication::banked_coarse>>();
    concurrent_broadcast<BankedWrapQueue<Payload, SpmcPublication::banked_pairs>>();
}
TEST(SpmcConcurrent, TwoSingleItemSegments)
{
    concurrent_broadcast<WrapQueue<Payload, 2, bring::QueueOptions{.reclamation_segments = 2, .publication_block = 1}>>();
}
TEST(SpmcConcurrent, LargerSegments)
{
    concurrent_broadcast<bring::SpmcBroadcastQueue<Payload, 1024>>();
}

using ChurnGeometries = ::testing::Types<WrapQueue<Payload, 16, test_geometry>, BankedWrapQueue<Payload, SpmcPublication::banked_coarse>, BankedWrapQueue<Payload, SpmcPublication::banked_pairs>>;
template <typename T> class SpmcChurn : public ::testing::Test
{
};
TYPED_TEST_SUITE(SpmcChurn, ChurnGeometries);

TYPED_TEST(SpmcChurn, RegistrationChurnWithNoPermanentReader)
{
    auto [writer, subscriptions] = TypeParam::create();
    std::atomic<bool> failed{false}, done{false};
    std::atomic<unsigned> registered{0};
    std::thread producer(
        [&]
        {
            RetryBudget budget;
            std::uint64_t sequence = 0;
            while (!done.load(std::memory_order_relaxed) && budget.retry(failed))
                if (writer.try_emplace(sequence))
                    ++sequence;
        });
    std::vector<std::thread> threads;
    for (unsigned id = 0; id < 4; ++id)
        threads.emplace_back(
            [&, subscriptions]
            {
                RetryBudget budget;
                for (unsigned round = 0; round < 250 && budget.retry(failed); ++round)
                {
                    auto reader = subscriptions.try_subscribe();
                    while (!reader && budget.retry(failed))
                        reader = subscriptions.try_subscribe();
                    if (!reader)
                        return;
                    registered.fetch_add(1, std::memory_order_relaxed);
                    std::optional<std::uint64_t> expected;
                    unsigned received = 0;
                    while (received < 25 && budget.retry(failed))
                        (void)reader->try_consume(
                            [&](const Payload &value) noexcept
                            {
                                if (!value.valid() || (expected && *expected != value.sequence))
                                    failed.store(true, std::memory_order_relaxed);
                                expected = value.sequence + 1;
                                ++received;
                            });
                }
            });
    for (auto &thread : threads)
        thread.join();
    done.store(true, std::memory_order_relaxed);
    producer.join();
    EXPECT_FALSE(failed.load());
    EXPECT_EQ(registered.load(), 1000);
}

TEST(SpmcCopyIn, ScalarCopyAllowsNontrivialCopyAssignment)
{
    auto [writer, subscriptions] = bring::SpmcBroadcastQueue<typed_copy_in::NontrivialCopyAssignment, 8>::create();
    auto reader = subscriptions.try_subscribe();
    ASSERT_TRUE(reader);
    typed_copy_in::check_scalar_copy(writer, *reader);
}

TEST(SpmcCopyOut, PreservesAdjacentMember)
{
    auto [writer, subscriptions] = bring::SpmcBroadcastQueue<typed_copy_out::PaddedPayload, 8>::create();
    auto reader = subscriptions.try_subscribe();
    ASSERT_TRUE(reader);
    typed_copy_out::preserves_adjacent_member(writer, *reader, true);
}

TEST(SpmcCopyOut, BorrowsNonassignablePayload)
{
    auto [writer, subscriptions] = bring::SpmcBroadcastQueue<typed_copy_out::NonAssignable, 8>::create();
    auto reader = subscriptions.try_subscribe();
    ASSERT_TRUE(reader);
    typed_copy_out::borrows_nonassignable_payload(writer, *reader, true);
}
} // namespace
