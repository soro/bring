#include "bring/experimental/inline_header_spmc_byte_ring.hpp"
#include "bring/experimental/spmc_byte_publication.hpp"
#include "bring/spmc_byte_ring.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <gtest/gtest.h>
#include <span>
#include <thread>
#include <utility>

namespace
{
// Two segments allow the writer to catch a slow reader in one rotation.
// Short publication groups also exercise reuse of every bank within a segment.
using Rings = ::testing::Types<bring::TwoTierSpmcByteRing<256, 2, 2>, bring::RecordBankedSpmcByteRing<256, 2, 2, 4>,
                               bring::experimental::SealedBankSpmcByteRing<256, 2, 2, 4>,
                               bring::experimental::FoldedOffsetSpmcByteRing<256, 2>,
                               bring::experimental::SizeWeightedSpmcByteRing<256, 2>,
                               bring::experimental::InlineHeaderSpmcByteRing<256, 2>>;
template <typename Ring> class SpmcByteRing : public ::testing::Test
{
};
TYPED_TEST_SUITE(SpmcByteRing, Rings);

constexpr std::size_t largest_record = 128 - sizeof(std::uint32_t);

std::byte pattern(std::uint32_t sequence, std::size_t offset)
{
    return static_cast<std::byte>((sequence * 73u + offset * 31u) & 255u);
}

void fill(std::span<std::byte> bytes, std::uint32_t sequence)
{
    if (!bytes.empty())
        std::memcpy(bytes.data(), &sequence, std::min(bytes.size(), sizeof(sequence)));
    for (std::size_t i = sizeof(sequence); i < bytes.size(); ++i)
        bytes[i] = pattern(sequence, i);
}

bool matches(std::span<const std::byte> bytes, std::size_t size, std::uint32_t sequence)
{
    if (bytes.size() != size)
        return false;
    if (!bytes.empty() && std::memcmp(bytes.data(), &sequence, std::min(size, sizeof(sequence))) != 0)
        return false;
    for (std::size_t i = sizeof(sequence); i < size; ++i)
        if (bytes[i] != pattern(sequence, i))
            return false;
    return true;
}

bool write(auto &writer, std::size_t size, std::uint32_t sequence)
{
    return writer.try_write(size, [=](std::span<std::byte> bytes) noexcept { fill(bytes, sequence); });
}

bool consume(auto &reader, std::size_t size, std::uint32_t sequence)
{
    return reader.try_consume([=](std::span<const std::byte> bytes) noexcept { EXPECT_TRUE(matches(bytes, size, sequence)); });
}

bool empty(auto &reader)
{
    return !reader.try_consume([](std::span<const std::byte>) noexcept { ADD_FAILURE() << "Unexpected record"; });
}

TYPED_TEST(SpmcByteRing, LateReaderStartsAtTheNextRecordAcrossBankReuseAndSegmentRotations)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto steady = subscriptions.try_subscribe();
    ASSERT_TRUE(steady);
    constexpr std::array<std::size_t, 7> sizes{1, 0, 3, 4, 2, 1, 0};
    for (std::uint32_t i = 0; i < 512; ++i)
    {
        auto late = subscriptions.try_subscribe();
        ASSERT_TRUE(late);
        ASSERT_TRUE(empty(*late)) << i;
        const auto size = sizes[i % sizes.size()];
        ASSERT_TRUE(write(writer, size, i));
        ASSERT_TRUE(consume(*late, size, i));
        ASSERT_TRUE(consume(*steady, size, i));
        ASSERT_TRUE(empty(*late));
    }
}

TYPED_TEST(SpmcByteRing, SlowestReaderProtectsItsBorrowEvenWhenTheOtherReaderHasCaughtUp)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto slow = subscriptions.try_subscribe();
    auto fast = subscriptions.try_subscribe();
    ASSERT_TRUE(slow && fast);
    ASSERT_TRUE(write(writer, largest_record, 0));
    ASSERT_TRUE(write(writer, largest_record, 1));
    ASSERT_TRUE(consume(*fast, largest_record, 0));
    ASSERT_TRUE(consume(*fast, largest_record, 1));
    auto on_full = subscriptions.try_subscribe();
    ASSERT_TRUE(on_full);
    ASSERT_TRUE(empty(*on_full));

    auto unexpected_fill = [](std::span<std::byte>) noexcept { ADD_FAILURE() << "Unexpected reservation"; };
    EXPECT_FALSE(writer.try_write(largest_record + 1, unexpected_fill));
    ASSERT_TRUE(slow->try_consume(
        [&](std::span<const std::byte> bytes) noexcept
        {
            EXPECT_TRUE(matches(bytes, largest_record, 0));
            EXPECT_FALSE(writer.try_write(largest_record, unexpected_fill));
            EXPECT_TRUE(matches(bytes, largest_record, 0));
        }));
    ASSERT_TRUE(consume(*slow, largest_record, 1));
    ASSERT_TRUE(write(writer, largest_record, 2));
    for (auto *reader : {&*slow, &*fast, &*on_full})
    {
        ASSERT_TRUE(consume(*reader, largest_record, 2));
        EXPECT_TRUE(empty(*reader));
    }
}

TYPED_TEST(SpmcByteRing, RegisterDuringFillAfterReusingAPhysicalSegment)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto steady = subscriptions.try_subscribe();
    ASSERT_TRUE(steady);
    for (std::uint32_t i = 0; i < 16; ++i)
    {
        ASSERT_TRUE(write(writer, largest_record, i));
        ASSERT_TRUE(consume(*steady, largest_record, i));
    }
    decltype(steady) late;
    ASSERT_TRUE(writer.try_write(13,
                                 [&](std::span<std::byte> bytes) noexcept
                                 {
                                     fill(bytes, 16);
                                     late = subscriptions.try_subscribe();
                                     EXPECT_TRUE(late);
                                     if (late)
                                     {
                                         EXPECT_TRUE(empty(*late));
                                     }
                                     EXPECT_TRUE(empty(*steady));
                                 }));
    ASSERT_TRUE(late);
    EXPECT_TRUE(consume(*late, 13, 16));
    EXPECT_TRUE(consume(*steady, 13, 16));
}

TYPED_TEST(SpmcByteRing, MoveAssignmentReleasesTheOldSegmentAndAdoptsTheNewRegistration)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto early = subscriptions.try_subscribe();
    ASSERT_TRUE(early);
    ASSERT_TRUE(write(writer, largest_record, 0));
    ASSERT_TRUE(write(writer, largest_record, 1));
    auto late = subscriptions.try_subscribe();
    ASSERT_TRUE(late);
    typename TypeParam::Reader reader(std::move(*early));
    reader = std::move(*late);
    early.reset();
    late.reset();
    ASSERT_TRUE(write(writer, largest_record, 2));
    ASSERT_TRUE(consume(reader, largest_record, 2));
    ASSERT_TRUE(write(writer, largest_record, 3));
    EXPECT_FALSE(write(writer, largest_record, 4));
    reader.reset();
    reader.reset();
    for (std::uint32_t i = 4; i < 32; ++i)
        ASSERT_TRUE(write(writer, largest_record, i));
}

TYPED_TEST(SpmcByteRing, ReaderCanDrainAfterWriterAndSubscriptionsAreDestroyed)
{
    auto reader = []
    {
        auto [writer, subscriptions] = TypeParam::create();
        auto reader = subscriptions.try_subscribe();
        EXPECT_TRUE(write(writer, 1, 22));
        EXPECT_TRUE(write(writer, largest_record, 23));
        return reader;
    }();
    ASSERT_TRUE(reader);
    EXPECT_TRUE(consume(*reader, 1, 22));
    EXPECT_TRUE(consume(*reader, largest_record, 23));
    EXPECT_TRUE(empty(*reader));
}

template <typename Ring> void drain_sealed_successors()
{
    auto [writer, subscriptions] = Ring::create();
    auto reader = subscriptions.try_subscribe();
    ASSERT_TRUE(reader);
    for (std::uint32_t i = 0; i < 4; ++i)
        ASSERT_TRUE(write(writer, Ring::max_record_size, i));
    EXPECT_FALSE(write(writer, Ring::max_record_size, 4));
    // The three oldest segments are already closed to registration. A reader
    // can enter the closed successor and its new pin must prevent reuse.
    ASSERT_TRUE(consume(*reader, Ring::max_record_size, 0));
    ASSERT_TRUE(consume(*reader, Ring::max_record_size, 1));
    ASSERT_TRUE(write(writer, Ring::max_record_size, 4));
    EXPECT_FALSE(write(writer, Ring::max_record_size, 5));
    for (std::uint32_t i = 2; i < 5; ++i)
        ASSERT_TRUE(consume(*reader, Ring::max_record_size, i));
    ASSERT_TRUE(write(writer, 0, 5));
    EXPECT_TRUE(consume(*reader, 0, 5));
    EXPECT_TRUE(empty(*reader));
}

TEST(SpmcByteRingGeometry, LaggingReaderProtectsSealedSuccessors)
{
    drain_sealed_successors<bring::TwoTierSpmcByteRing<512, 4, 1>>();
    drain_sealed_successors<bring::RecordBankedSpmcByteRing<512, 4, 1, 1>>();
    drain_sealed_successors<bring::experimental::SealedBankSpmcByteRing<512, 4, 1, 1>>();
    drain_sealed_successors<bring::experimental::InlineHeaderSpmcByteRing<512, 4>>();
}

TEST(SpmcBytePublication, ReadersAtDifferentOffsetsCanShareTheTerminalBank)
{
    using Ring = bring::experimental::SealedBankSpmcByteRing<256, 2, 2, 4>;
    // Two records per bank and four banks. The first unread record of the
    // lagging subscriber and the first unwritten record share a bank.
    for (const std::uint32_t before_rollover : {8u, 9u, 10u})
    {
        SCOPED_TRACE(before_rollover);
        auto [writer, subscriptions] = Ring::create();
        const auto first_unread = before_rollover - 8;
        for (std::uint32_t i = 0; i < first_unread; ++i)
            ASSERT_TRUE(write(writer, 4, i));
        auto lagging = subscriptions.try_subscribe();
        ASSERT_TRUE(lagging);
        for (auto i = first_unread; i < before_rollover; ++i)
            ASSERT_TRUE(write(writer, 4, i));
        auto at_tail = subscriptions.try_subscribe();
        ASSERT_TRUE(at_tail);
        ASSERT_TRUE(write(writer, Ring::max_record_size, before_rollover));

        ASSERT_TRUE(consume(*at_tail, Ring::max_record_size, before_rollover));
        for (auto i = first_unread; i < before_rollover; ++i)
            ASSERT_TRUE(consume(*lagging, 4, i));
        ASSERT_TRUE(consume(*lagging, Ring::max_record_size, before_rollover));
        EXPECT_TRUE(empty(*lagging));
        EXPECT_TRUE(empty(*at_tail));
    }
}

TEST(SpmcBytePublication, FoldedOffsetUsesTheFrameStartAcrossPitchesAndSegmentReuse)
{
    using Ring = bring::experimental::FoldedOffsetSpmcByteRing<65536, 2>;
    // The 512-byte pitch changes banks every pair of records. The 8 KiB
    // pitch always selects one bank from offset zero in a fresh segment.
    constexpr std::array<std::size_t, 12> pitches{8192, 8192, 8192, 8192, 512, 512, 512, 511, 513, 8191, 8193, 4};
    auto [writer, subscriptions] = Ring::create();
    auto steady = subscriptions.try_subscribe();
    ASSERT_TRUE(steady);
    std::uint32_t seq = 0;
    for (unsigned lap = 0; lap < 8; ++lap)
    {
        for (auto pitch : pitches)
        {
            SCOPED_TRACE(seq);
            auto late = subscriptions.try_subscribe();
            ASSERT_TRUE(late);
            ASSERT_TRUE(empty(*late));
            const auto payload = pitch - sizeof(std::uint32_t);
            ASSERT_TRUE(write(writer, payload, seq));
            ASSERT_TRUE(consume(*steady, payload, seq));
            ASSERT_TRUE(consume(*late, payload, seq));
            EXPECT_TRUE(empty(*steady));
            ++seq;
        }
    }
}

TEST(SpmcBytePublication, SizeWeightedJoinRecoversThePhaseAfterLargeRecords)
{
    using Ring = bring::experimental::SizeWeightedSpmcByteRing<4096, 2>;
    auto [writer, subscriptions] = Ring::create();
    // Two 128-byte encoded frames advance the phase to eight: the first
    // small record after the join is published on bank one.
    ASSERT_TRUE(write(writer, 124, 0));
    ASSERT_TRUE(write(writer, 124, 1));
    auto late = subscriptions.try_subscribe();
    ASSERT_TRUE(late);
    EXPECT_TRUE(empty(*late));
    ASSERT_TRUE(write(writer, 4, 2));
    EXPECT_TRUE(consume(*late, 4, 2));
}

TEST(SpmcBytePublication, InlineHeadersInvalidateOldPayloadBeforeReadersCanReachIt)
{
    using Ring = bring::experimental::InlineHeaderSpmcByteRing<128, 2>;
    auto [writer, subscriptions] = Ring::create();
    auto reader = subscriptions.try_subscribe();
    ASSERT_TRUE(reader);
    for (unsigned segment = 0; segment < 2; ++segment)
    {
        ASSERT_TRUE(writer.try_write(Ring::max_record_size, [](std::span<std::byte> bytes) noexcept {
            std::fill(bytes.begin(), bytes.end(), std::byte{0xfe});
        }));
        ASSERT_TRUE(reader->try_consume([](auto) noexcept {}));
    }

    // The writer returns to the first segment. The next few record headers
    // now occupy words that previously held 0xfefefefe.
    std::uint32_t seq = 0;
    for (const auto size : {1u, 0u, 5u, 3u})
    {
        ASSERT_TRUE(write(writer, size, seq));
        ASSERT_TRUE(consume(*reader, size, seq));
        ASSERT_TRUE(empty(*reader));
        auto late = subscriptions.try_subscribe();
        ASSERT_TRUE(late);
        EXPECT_TRUE(empty(*late));
        ++seq;
    }
}

TEST(SpmcBytePublication, InlineHeaderHandoffHandlesOddSegmentSizesAndExactFit)
{
    using Ring = bring::experimental::InlineHeaderSpmcByteRing<66, 2>;
    static_assert(Ring::segment_size == 33 && Ring::max_record_size == 29);
    auto [writer, subscriptions] = Ring::create();
    auto steady = subscriptions.try_subscribe();
    ASSERT_TRUE(steady);
    EXPECT_FALSE(writer.try_write(30, [](auto) noexcept { ADD_FAILURE() << "Oversize fill"; }));

    // Once each payload is rounded up, the remaining logical bytes cannot
    // hold a complete waiting header. The last two records fit exactly.
    std::uint32_t seq = 0;
    for (const auto size : {25u, 26u, 27u, 28u, 29u, 29u})
    {
        auto late = subscriptions.try_subscribe();
        ASSERT_TRUE(late);
        ASSERT_TRUE(write(writer, size, seq));
        ASSERT_TRUE(consume(*late, size, seq));
        ASSERT_TRUE(consume(*steady, size, seq));
        EXPECT_TRUE(empty(*steady));
        ++seq;
    }
}

std::size_t concurrent_size(std::uint32_t sequence)
{
    return sizeof(sequence) + (sequence * 7u % 39u);
}

TYPED_TEST(SpmcByteRing, ConcurrentReadersAndRegistrationChurnReceiveIntactContiguousRecords)
{
    auto [writer, subscriptions] = TypeParam::create();
    auto a = subscriptions.try_subscribe();
    auto b = subscriptions.try_subscribe();
    ASSERT_TRUE(a && b);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    std::atomic<bool> failed{false}, done{false};
    std::atomic<std::uint32_t> committed{0};
    auto retry = [&]
    {
        if (std::chrono::steady_clock::now() >= deadline)
            failed.store(true, std::memory_order_relaxed);
        std::this_thread::yield();
        return !failed.load(std::memory_order_relaxed);
    };
    auto read_records = [&](auto &reader, unsigned count, std::uint32_t earliest, std::uint32_t latest)
    {
        for (unsigned i = 0; i < count; ++i)
        {
            auto verify = [&](std::span<const std::byte> bytes) noexcept
            {
                std::uint32_t sequence = 0;
                if (bytes.size() >= sizeof(sequence))
                    std::memcpy(&sequence, bytes.data(), sizeof(sequence));
                if (sequence < earliest || sequence > latest || !matches(bytes, concurrent_size(sequence), sequence))
                    failed.store(true, std::memory_order_relaxed);
                earliest = latest = sequence + 1;
            };
            while (!reader.try_consume(verify))
                if (!retry())
                    return;
            if (failed.load(std::memory_order_relaxed))
                return;
        }
    };
    std::jthread producer(
        [&]
        {
            std::uint32_t sequence = 0;
            while (!done.load(std::memory_order_relaxed) && !failed.load(std::memory_order_relaxed))
            {
                if (write(writer, concurrent_size(sequence), sequence))
                    committed.store(++sequence, std::memory_order_release);
                else if (!retry())
                    break;
            }
        });
    auto steady = [&](auto reader) { read_records(reader, 5000, 0, 0); };
    std::jthread first(steady, std::move(*a)), second(steady, std::move(*b));
    for (unsigned i = 0; i < 128 && !failed.load(std::memory_order_relaxed); ++i)
    {
        const auto earliest = committed.load(std::memory_order_acquire);
        auto late = subscriptions.try_subscribe();
        while (!late && retry())
            late = subscriptions.try_subscribe();
        if (late)
        {
            // One write can have published its record but not yet updated committed.
            const auto latest = committed.load(std::memory_order_acquire) + 1;
            read_records(*late, 13, earliest, latest);
        }
    }
    first.join();
    second.join();
    done.store(true, std::memory_order_relaxed);
    producer.join();
    EXPECT_FALSE(failed.load());
}
} // namespace
