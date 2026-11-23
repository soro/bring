#include "bring/buffers/spsc/record_banked_spsc_byte_ring.hpp"

#include <array>
#include <chrono>
#include <cstddef>
#include <gtest/gtest.h>
#include <limits>
#include <span>
#include <thread>
#include <type_traits>
#include <utility>

namespace
{
constexpr bring::RecordBanking banking{.records_per_bank = 2, .bank_count = 4};
using RecordBanked = bring::RecordBankedSpscByteRing<128, 2, banking>;
using CachedRecordBanked = bring::CachedRecordBankedSpscByteRing<128, 2, banking>;
using SingleBank = bring::RecordBankedSpscByteRing<128, 2, bring::RecordBanking{.records_per_bank = 1, .bank_count = 1}>;
using Policies = ::testing::Types<RecordBanked, CachedRecordBanked, SingleBank>;

template <class Queue> class SpscByteRingTest : public ::testing::Test
{
};
TYPED_TEST_SUITE(SpscByteRingTest, Policies);

constexpr std::array<std::size_t, 17> sizes{0, 1, 7, 8, 9, 15, 28, 3, 56, 4, 0, 1, 1, 1, 1, 1, 60};

std::byte payload_byte(std::size_t sequence, std::size_t offset)
{
    return static_cast<std::byte>((sequence ^ (sequence >> 8) ^ (offset * 31)) & 0xff);
}

bool write_record(auto &writer, std::size_t size, std::size_t sequence)
{
    return writer.try_write(size, [&](std::span<std::byte> bytes) noexcept
    {
        EXPECT_EQ(bytes.size(), size);
        for (std::size_t i = 0; i < bytes.size(); ++i)
            bytes[i] = payload_byte(sequence, i);
    });
}

void check_record(std::span<const std::byte> bytes, std::size_t size, std::size_t sequence)
{
    ASSERT_EQ(bytes.size(), size) << "record " << sequence;
    for (std::size_t i = 0; i < bytes.size(); ++i)
        ASSERT_EQ(bytes[i], payload_byte(sequence, i)) << "record " << sequence << " byte " << i;
}

TYPED_TEST(SpscByteRingTest, PublishesOnlyAfterFillAndBeforeWriterReturns)
{
    auto [writer, reader] = TypeParam::create();
    const auto unexpected = [](auto) noexcept { ADD_FAILURE() << "unexpected callback"; };
    EXPECT_FALSE(reader.try_consume(unexpected));
    ASSERT_TRUE(writer.try_write(3, [&](std::span<std::byte> bytes) noexcept
    {
        bytes.front() = std::byte{17};
        EXPECT_FALSE(reader.try_consume(unexpected));
        bytes[1] = std::byte{23};
        bytes.back() = std::byte{29};
    }));
    ASSERT_TRUE(reader.try_consume([](std::span<const std::byte> bytes) noexcept
    {
        ASSERT_EQ(bytes.size(), 3u);
        EXPECT_EQ(bytes.front(), std::byte{17});
        EXPECT_EQ(bytes[1], std::byte{23});
        EXPECT_EQ(bytes.back(), std::byte{29});
    }));
    EXPECT_FALSE(reader.try_consume(unexpected));
}

TYPED_TEST(SpscByteRingTest, RejectsOversizePreservingPendingAndAcceptsEmptyAndExactFit)
{
    static_assert(TypeParam::max_record_size == 60);
    auto [writer, reader] = TypeParam::create();
    ASSERT_TRUE(writer.try_write({}));
    const auto unexpected = [](auto) noexcept { ADD_FAILURE() << "oversize record accepted"; };
    EXPECT_FALSE(writer.try_write(61, unexpected));
    EXPECT_FALSE(writer.try_write(std::numeric_limits<std::size_t>::max(), unexpected));
    std::array<std::byte, 61> source{};
    EXPECT_FALSE(writer.try_write(source));
    // A 4-byte empty frame, followed by a 60-byte encoded frame, fills this segment exactly.
    ASSERT_TRUE(write_record(writer, 56, 1));
    auto record = std::span{source}.first<60>();
    for (std::size_t i = 0; i < record.size(); ++i)
        record[i] = payload_byte(2, i);
    ASSERT_TRUE(writer.try_write(record));
    source.fill(std::byte{0});
    EXPECT_FALSE(writer.try_write(record));
    for (std::size_t i = 0; i != 3; ++i)
    {
        constexpr std::array<std::size_t, 3> expected{0, 56, 60};
        ASSERT_TRUE(reader.try_consume([&](auto bytes) noexcept { check_record(bytes, expected[i], i); }));
    }
    EXPECT_FALSE(reader.try_consume([](auto) noexcept { ADD_FAILURE(); }));
}

TYPED_TEST(SpscByteRingTest, CannotReuseBorrowedSegmentDuringCallback)
{
    auto [writer, reader] = TypeParam::create();
    ASSERT_TRUE(write_record(writer, 60, 0));
    ASSERT_TRUE(write_record(writer, 60, 1));
    ASSERT_TRUE(reader.try_consume([&](auto bytes) noexcept
    {
        EXPECT_FALSE(writer.try_write(60, [](auto) noexcept { ADD_FAILURE() << "reused a borrowed segment"; }));
        check_record(bytes, 60, 0);
    }));
    ASSERT_TRUE(reader.try_consume([](auto bytes) noexcept { check_record(bytes, 60, 1); }));
    ASSERT_TRUE(write_record(writer, 60, 2));
    ASSERT_TRUE(reader.try_consume([](auto bytes) noexcept { check_record(bytes, 60, 2); }));
}

TYPED_TEST(SpscByteRingTest, BurstsSurviveChangingFrameBoundariesAndRepeatedPhysicalReuse)
{
    auto [writer, reader] = TypeParam::create();
    std::size_t written = 0;
    std::size_t read = 0;
    constexpr std::size_t count = 8192;
    // Fill to backpressure, then drain a varying prefix so both cached and freshly
    // acquired ends are exercised across bank cycles, short tails, and physical wraps.
    for (std::size_t burst = 0; read < count; ++burst)
    {
        ASSERT_LT(burst, count * 2);
        while (written < count && write_record(writer, sizes[written % sizes.size()], written))
            ++written;
        for (std::size_t i = 0; i < 1 + burst % 13 && read < written; ++i)
        {
            ASSERT_TRUE(reader.try_consume([&](auto bytes) noexcept { check_record(bytes, sizes[read % sizes.size()], read); }));
            ++read;
        }
    }
    EXPECT_EQ(written, count);
    EXPECT_FALSE(reader.try_consume([](auto) noexcept { ADD_FAILURE(); }));
}

TYPED_TEST(SpscByteRingTest, BankReuseCannotExposeAnUncommittedFrame)
{
    auto [writer, reader] = TypeParam::create();
    // Twelve 5-byte frames fit in each 64-byte segment. At two records per
    // bank, publication revisits the first bank before changing segments.
    for (std::size_t lap = 0; lap < 8; ++lap)
    {
        for (std::size_t i = 0; i < 12; ++i)
            ASSERT_TRUE(write_record(writer, 1, lap * 12 + i));
        for (std::size_t i = 0; i < 12; ++i)
            ASSERT_TRUE(reader.try_consume([&](auto bytes) noexcept { check_record(bytes, 1, lap * 12 + i); }));

        // Seal and reuse regions with different record boundaries. The reader
        // may move to the successor but may not deliver an older incarnation.
        ASSERT_TRUE(writer.try_write(60, [&](auto bytes) noexcept
        {
            EXPECT_FALSE(reader.try_consume([](auto) noexcept { ADD_FAILURE() << "accepted stale publication"; }));
            for (std::size_t i = 0; i < bytes.size(); ++i)
                bytes[i] = payload_byte(lap, i);
        }));
        ASSERT_TRUE(reader.try_consume([&](auto bytes) noexcept { check_record(bytes, 60, lap); }));
    }
}

TEST(SpscByteRing, CachedBasesFollowMovedEndpointsInAnActiveSegment)
{
    auto source = CachedRecordBanked::create();
    ASSERT_TRUE(write_record(source.writer, 60, 0));
    ASSERT_TRUE(write_record(source.writer, 7, 1));
    ASSERT_TRUE(write_record(source.writer, 9, 2));
    ASSERT_TRUE(source.reader.try_consume([](auto bytes) noexcept { check_record(bytes, 60, 0); }));
    ASSERT_TRUE(source.reader.try_consume([](auto bytes) noexcept { check_record(bytes, 7, 1); }));

    // Both endpoints address the second physical segment. Transfer them to
    // objects that initially owned a different ring, with a record pending.
    auto destination = CachedRecordBanked::create();
    destination.writer = std::move(source.writer);
    destination.reader = std::move(source.reader);
    auto [writer, reader] = std::move(destination);
    ASSERT_TRUE(write_record(writer, 3, 3));
    ASSERT_TRUE(write_record(writer, 60, 4)); // Wrap back to the first physical segment.
    ASSERT_TRUE(reader.try_consume([](auto bytes) noexcept { check_record(bytes, 9, 2); }));
    ASSERT_TRUE(reader.try_consume([](auto bytes) noexcept { check_record(bytes, 3, 3); }));
    ASSERT_TRUE(reader.try_consume([](auto bytes) noexcept { check_record(bytes, 60, 4); }));
}

TEST(SpscByteRing, CachedBasesRespectOddSegmentLengthAcrossWrap)
{
    using Queue = bring::CachedRecordBankedSpscByteRing<260, 4>;
    static_assert(Queue::segment_size == 65);
    auto [writer, reader] = Queue::create();
    for (std::size_t i = 0; i < 16; ++i)
    {
        ASSERT_TRUE(write_record(writer, Queue::max_record_size, i));
        ASSERT_TRUE(reader.try_consume([i](auto bytes) noexcept { check_record(bytes, Queue::max_record_size, i); }));
    }
}

template <class Queue> void exercise_endpoint_transfer()
{
    auto endpoints = Queue::create();
    static_assert(!std::is_copy_constructible_v<decltype(endpoints.writer)>);
    static_assert(!std::is_copy_constructible_v<decltype(endpoints.reader)>);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    constexpr std::size_t count = 32768;
    std::jthread producer([writer = std::move(endpoints.writer), deadline]() mutable
    {
        for (std::size_t n = 0; n < count; ++n)
        {
            while (!write_record(writer, sizes[n % sizes.size()], n))
            {
                ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "writer stalled at record " << n;
                std::this_thread::yield();
            }
        }
    });
    auto reader = std::move(endpoints.reader);
    for (std::size_t n = 0; n < count; ++n)
    {
        while (!reader.try_consume([&](auto bytes) noexcept { check_record(bytes, sizes[n % sizes.size()], n); }))
        {
            ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "reader stalled at record " << n;
            std::this_thread::yield();
        }
    }
    producer.join();
    EXPECT_FALSE(reader.try_consume([](auto) noexcept { ADD_FAILURE(); }));
}

TEST(SpscByteRing, TransferredEndpointsDeliverMixedFramesAcrossThreads)
{
    exercise_endpoint_transfer<bring::RecordBankedSpscByteRing<4096, 4>>();
}

TEST(SpscByteRing, TransferredCachedEndpointsDeliverMixedFramesAcrossThreads)
{
    exercise_endpoint_transfer<bring::CachedRecordBankedSpscByteRing<4096, 4>>();
}
} // namespace
