#include "bring/queues/mpmc/detail/masked_mpmc_storage.hpp"
#include "bring/queues/mpmc/masked_mpmc_queue.hpp"
#include "bring/queues/mpmc/rotating_masked_mpmc_queue.hpp"

#include "../typed_copy_out.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <gtest/gtest.h>
#include <limits>
#include <thread>
#include <utility>
#include <vector>

namespace
{
using bring::MaskedMpmcQueue;
using bring::RotatingMaskedMpmcQueue;

// The hook runs inside the payload constructor, after the writer owns a ticket.
// Using a second endpoint in the hook reproduces a stalled operation exactly.
struct Item
{
    int value = 0;

    explicit Item(int v = 0) noexcept : value(v) {}

    template <typename F> Item(int v, F &&after_claim) noexcept : value(v)
    {
        after_claim();
    }
};

using Queue = MaskedMpmcQueue<Item, 8, 2, 2, 4>;
using Result = Queue::Result;

TEST(MaskedMpmc, CopyOutPreservesAdjacentMemberAndBorrowSupportsNonassignablePayload)
{
    using CopyQueue = MaskedMpmcQueue<typed_copy_out::PaddedPayload, 8, 1, 1>;
    auto copy = CopyQueue::create();
    typed_copy_out::preserves_adjacent_member(copy.writers[0], copy.readers[0], CopyQueue::Result::success);

    using BorrowQueue = MaskedMpmcQueue<typed_copy_out::NonAssignable, 8, 1, 1>;
    auto borrow = BorrowQueue::create();
    typed_copy_out::borrows_nonassignable_payload(borrow.writers[0], borrow.readers[0], BorrowQueue::Result::success);
}

TEST(RotatingMaskedMpmc, CopyOutPreservesAdjacentMemberAndBorrowSupportsNonassignablePayload)
{
    using CopyQueue = RotatingMaskedMpmcQueue<typed_copy_out::PaddedPayload, 8, 1, 1>;
    auto copy = CopyQueue::create();
    typed_copy_out::preserves_adjacent_member(copy.writers[0], copy.readers[0], CopyQueue::Result::success);

    using BorrowQueue = RotatingMaskedMpmcQueue<typed_copy_out::NonAssignable, 8, 1, 1>;
    auto borrow = BorrowQueue::create();
    typed_copy_out::borrows_nonassignable_payload(borrow.writers[0], borrow.readers[0], BorrowQueue::Result::success);
}

TEST(MaskedMpmc, EarlierReadyPrefixIsReadableButAReservationHoleCannotBeSkipped)
{
    auto endpoints = Queue::create();
    auto &first = endpoints.writers[0];
    auto &second = endpoints.writers[1];
    auto &reader = endpoints.readers[0];

    ASSERT_EQ(first.try_emplace(10), Result::success);
    ASSERT_EQ(first.try_emplace(11,
                                [&]() noexcept
                                {
                                    EXPECT_EQ(second.try_emplace(12), Result::success);
                                    Item out;
                                    EXPECT_EQ(reader.try_read(out), Result::success);
                                    EXPECT_EQ(out.value, 10);
                                    EXPECT_EQ(reader.try_read(out), Result::unavailable);
                                    EXPECT_EQ(out.value, 10);
                                }),
              Result::success);

    for (const auto expected : {11, 12})
    {
        Item out;
        ASSERT_EQ(reader.try_read(out), Result::success);
        EXPECT_EQ(out.value, expected);
    }
}

TEST(MaskedMpmc, SlowConsumerKeepsItsSlotThroughTheEndOfItsCallback)
{
    auto endpoints = Queue::create();
    auto &writer = endpoints.writers[0];
    auto &slow = endpoints.readers[0];
    auto &fast = endpoints.readers[1];

    for (int i = 0; i < 8; ++i)
        ASSERT_EQ(writer.try_emplace(i), Result::success);

    ASSERT_EQ(slow.try_consume(
                  [&](const Item &held) noexcept
                  {
                      for (int i = 1; i < 8; ++i)
                      {
                          Item out;
                          EXPECT_EQ(fast.try_read(out), Result::success);
                          EXPECT_EQ(out.value, i);
                      }
                      EXPECT_EQ(writer.try_emplace(8), Result::unavailable);
                      EXPECT_EQ(held.value, 0);
                  }),
              Result::success);

    ASSERT_EQ(writer.try_emplace(8), Result::success);
    Item out;
    ASSERT_EQ(fast.try_read(out), Result::success);
    EXPECT_EQ(out.value, 8);
}

TEST(MaskedMpmc, ReusingOneSlotPreservesThePreviousLapsUnreadSuffix)
{
    auto endpoints = Queue::create();
    auto &producer = endpoints.writers[0];
    for (int i = 0; i < 8; ++i)
        ASSERT_EQ(producer.try_emplace(i), Result::success);

    Item out;
    ASSERT_EQ(endpoints.readers[0].try_read(out), Result::success);
    ASSERT_EQ(out.value, 0);
    ASSERT_EQ(producer.try_emplace(8), Result::success);

    // The new reader has no cached permission for the previous lap.
    for (int i = 1; i <= 8; ++i)
    {
        ASSERT_EQ(endpoints.readers[1].try_read(out), Result::success);
        ASSERT_EQ(out.value, i);
    }
}

TEST(MaskedMpmc, ReleasingOneReusedSlotPreservesThePreviousLapsFreeSuffix)
{
    auto endpoints = Queue::create();
    auto &producer = endpoints.writers[0];
    auto &consumer = endpoints.readers[0];
    Item out;
    for (int i = 0; i < 8; ++i)
        ASSERT_EQ(producer.try_emplace(i), Result::success);
    for (int i = 0; i < 8; ++i)
    {
        ASSERT_EQ(consumer.try_read(out), Result::success);
        ASSERT_EQ(out.value, i);
    }
    ASSERT_EQ(producer.try_emplace(8), Result::success);
    ASSERT_EQ(consumer.try_read(out), Result::success);
    ASSERT_EQ(out.value, 8);

    // The new writer still needs proof that positions 1..3 were released.
    for (int i = 9; i < 12; ++i)
        ASSERT_EQ(endpoints.writers[1].try_emplace(i), Result::success);
}

TEST(MaskedMpmc, DormantEndpointsCannotUsePermissionsFromAnEarlierLap)
{
    auto endpoints = Queue::create();
    auto &idle_writer = endpoints.writers[0];
    auto &idle_reader = endpoints.readers[0];
    auto &writer = endpoints.writers[1];
    auto &reader = endpoints.readers[1];

    ASSERT_EQ(idle_writer.try_emplace(0), Result::success);
    for (int i = 1; i < 4; ++i)
        ASSERT_EQ(writer.try_emplace(i), Result::success);
    Item out;
    ASSERT_EQ(idle_reader.try_read(out), Result::success);
    ASSERT_EQ(out.value, 0);

    for (int i = 1; i < 4; ++i)
    {
        ASSERT_EQ(reader.try_read(out), Result::success);
        ASSERT_EQ(out.value, i);
    }
    constexpr int stop = 8 * 1024 + 1;
    for (int i = 4; i < stop; ++i)
    {
        ASSERT_EQ(writer.try_emplace(i), Result::success);
        ASSERT_EQ(reader.try_read(out), Result::success);
        ASSERT_EQ(out.value, i);
    }

    EXPECT_EQ(idle_reader.try_read(out), Result::unavailable);
    for (int i = stop; i < stop + 8; ++i)
        ASSERT_EQ(writer.try_emplace(i), Result::success);
    EXPECT_EQ(idle_writer.try_emplace(-1), Result::unavailable);
    for (int i = stop; i < stop + 8; ++i)
    {
        ASSERT_EQ(idle_reader.try_read(out), Result::success);
        EXPECT_EQ(out.value, i);
    }
    ASSERT_EQ(idle_writer.try_emplace(42), Result::success);
    ASSERT_EQ(reader.try_read(out), Result::success);
    EXPECT_EQ(out.value, 42);
}

TEST(MaskedMpmc, QuiescentResetPreservesUnreadItemsAndClearsDormantEndpoints)
{
    auto q = Queue::create();
    Item value;
    // Populate both lap banks, leave some cached permissions in dormant endpoints,
    // and stop partway through a logical block.
    for (int i = 0; i < 19; ++i)
    {
        ASSERT_EQ(q.writers[i % 2].try_emplace(i), Result::success);
        if (i < 17)
        {
            ASSERT_EQ(q.readers[i % 2].try_read(value), Result::success);
            ASSERT_EQ(value.value, i);
        }
    }
    EXPECT_FALSE(q.try_reset_quiescent());
    for (int i : {17, 18})
    {
        ASSERT_EQ(q.readers[1].try_read(value), Result::success);
        ASSERT_EQ(value.value, i);
    }
    ASSERT_TRUE(q.try_reset_quiescent());
    EXPECT_TRUE(q.try_reset_quiescent());
    for (auto &reader : q.readers)
        EXPECT_EQ(reader.try_read(value), Result::unavailable);

    for (int i = 0; i < 8; ++i)
        ASSERT_EQ(q.writers[i % 2].try_emplace(100 + i), Result::success);
    for (auto &writer : q.writers)
        EXPECT_EQ(writer.try_emplace(-1), Result::unavailable);
    for (int i = 0; i < 8; ++i)
    {
        ASSERT_EQ(q.readers[i % 2].try_read(value), Result::success);
        ASSERT_EQ(value.value, 100 + i);
    }
}

TEST(MaskedMpmc, QuiescentResetRequiresAllEndpointsOfTheSameQueue)
{
    auto a = Queue::create();
    auto b = Queue::create();
    auto reader = std::move(a.readers[1]);
    EXPECT_FALSE(a.try_reset_quiescent());
    a.readers[1] = std::move(reader);

    std::swap(a.writers[1], b.writers[0]);
    EXPECT_FALSE(a.try_reset_quiescent());
    EXPECT_FALSE(b.try_reset_quiescent());
    std::swap(a.writers[1], b.writers[0]);
    ASSERT_TRUE(a.try_reset_quiescent());
    ASSERT_TRUE(b.try_reset_quiescent());
}

TEST(MaskedMpmc, LastTicketCanBePublishedAndDrainedAfterWriterExhaustion)
{
    constexpr std::size_t capacity = 4, block_size = 2;
    using Storage = bring::detail::MaskedMpmcStorage<int, capacity, 2, 2, block_size>;
    using Claim = bring::detail::MaskedMpmcResult;
    constexpr auto end = Storage::ticket_limit;
    constexpr auto begin = end - capacity;
    static_assert(end == std::numeric_limits<Storage::Ticket>::max() - 3);

    // Start at the real final lap with an empty queue and the preceding lap
    // fully retired. All remaining claims and publications use production logic.
    Storage storage;
    Storage::CursorPair cursors;
    cursors.write.next.store(begin);
    cursors.read.next.store(begin);
    for (auto ticket = begin - capacity; ticket < begin; ticket += block_size)
        storage.released_rows[0].words[Storage::word_index(ticket)].store(((ticket / capacity) << block_size) | Storage::full_block_mask);

    Storage::LocalProgress writer, reader, peer;
    Storage::Ticket written, read;
    for (auto ticket = begin; ticket < end; ++ticket)
    {
        ASSERT_EQ(writer.claim<true>(storage, cursors, storage.ready_rows[0], written), Claim::success);
        ASSERT_EQ(written, ticket);
        if (ticket == end - 1)
        {
            Storage::Ticket candidate;
            EXPECT_EQ(peer.claim<true>(storage, cursors, storage.ready_rows[1], candidate), Claim::exhausted);
            EXPECT_EQ(reader.claim<false>(storage, cursors, storage.released_rows[0], candidate), Claim::unavailable);
        }
        writer.mark_complete(written);
        ASSERT_EQ(reader.claim<false>(storage, cursors, storage.released_rows[0], read), Claim::success);
        ASSERT_EQ(read, ticket);
        EXPECT_FALSE(storage.final_lap_retired(end));
        reader.mark_complete(read);
    }
    EXPECT_TRUE(storage.final_lap_retired(end));
    EXPECT_EQ(writer.claim<true>(storage, cursors, storage.ready_rows[0], written), Claim::exhausted);
    EXPECT_EQ(reader.claim<false>(storage, cursors, storage.released_rows[0], read), Claim::exhausted);
}

template <typename Q> void check_midblock_handoff()
{
    auto q = Q::create();
    using R = typename Q::Result;
    ASSERT_EQ(q.writers[0].try_emplace(0), R::success);
    ASSERT_EQ(q.writers[1].try_emplace(1), R::success);
    // The moved writer adds bit 2 to its existing bit 0. A consumer that has
    // never scanned the block must still be able to claim the entire prefix.
    std::thread([writer = std::move(q.writers[0])]() mutable { EXPECT_EQ(writer.try_emplace(2), R::success); }).join();
    for (int i = 3; i < 8; ++i)
        ASSERT_EQ(q.writers[1].try_emplace(i), R::success);
    Item value;
    ASSERT_EQ(q.readers[0].try_read(value), R::success);
    ASSERT_EQ(value.value, 0);
    ASSERT_EQ(q.readers[1].try_read(value), R::success);
    ASSERT_EQ(value.value, 1);
    std::thread(
        [reader = std::move(q.readers[0])]() mutable
        {
            Item out;
            EXPECT_EQ(reader.try_read(out), R::success);
            EXPECT_EQ(out.value, 2);
        })
        .join();
    for (int i = 3; i < 8; ++i)
    {
        ASSERT_EQ(q.readers[1].try_read(value), R::success);
        ASSERT_EQ(value.value, i);
    }
    // Reuse needs the release evidence from both sides of the reader handoff.
    for (int i = 8; i < 16; ++i)
        ASSERT_EQ(q.writers[1].try_emplace(i), R::success);
}

TEST(MaskedMpmc, MovingEndpointsMidblockPreservesCompletionEvidence)
{
    check_midblock_handoff<Queue>();
}

TEST(RotatingMaskedMpmc, MovingEndpointsMidblockPreservesCompletionEvidence)
{
    check_midblock_handoff<RotatingMaskedMpmcQueue<Item, 8, 2, 2, 4, 2>>();
}

// One attempt may rebind an old endpoint or perform the cutover. Keep these
// single-threaded scenarios bounded so a failure to make progress fails the test.
bool succeeds_on_retry(auto &&operation)
{
    for (int attempt = 0; attempt < 8; ++attempt)
        if (operation() == decltype(operation())::success)
            return true;
    return false;
}

using Rotating = RotatingMaskedMpmcQueue<Item, 4, 2, 2, 2, 2>;
using RotatingResult = Rotating::Result;
static_assert(Rotating::epoch_ticket_limit == 8);

TEST(RotatingMaskedMpmc, FinalWriterMustPublishAndFinalLapReadersMustRelease)
{
    auto q = Rotating::create();
    Item value;
    for (int i = 0; i < 6; ++i)
    {
        ASSERT_EQ(q.writers[0].try_emplace(i), RotatingResult::success);
        ASSERT_EQ(q.readers[0].try_read(value), RotatingResult::success);
        ASSERT_EQ(value.value, i);
    }
    ASSERT_EQ(q.writers[0].try_emplace(6), RotatingResult::success);

    // Hold the penultimate borrow while another reader completes the final
    // ticket. At that point both claim cursors are terminal, but the ring is live.
    auto while_final_writer_is_claimed = [&]() noexcept
    {
        EXPECT_EQ(q.writers[1].try_emplace(8), RotatingResult::unavailable);
        EXPECT_EQ(q.readers[1].try_read(value), RotatingResult::unavailable);
    };
    auto while_penultimate_item_is_held = [&](const Item &held) noexcept
    {
        EXPECT_EQ(held.value, 6);
        EXPECT_EQ(q.writers[0].try_emplace(7, while_final_writer_is_claimed), RotatingResult::success);
        EXPECT_EQ(q.readers[1].try_read(value), RotatingResult::success);
        EXPECT_EQ(value.value, 7);
        EXPECT_FALSE(succeeds_on_retry([&] { return q.writers[1].try_emplace(8); }));
        EXPECT_EQ(held.value, 6);
    };
    ASSERT_EQ(q.readers[0].try_consume(while_penultimate_item_is_held), RotatingResult::success);

    ASSERT_TRUE(succeeds_on_retry([&] { return q.writers[1].try_emplace(8); }));
    ASSERT_TRUE(succeeds_on_retry([&] { return q.readers[1].try_read(value); }));
    EXPECT_EQ(value.value, 8);
    EXPECT_EQ(q.readers[1].try_read(value), RotatingResult::unavailable);
}

TEST(RotatingMaskedMpmc, DormantMovedEndpointsCanSkipManyRotations)
{
    auto q = Rotating::create();
    Item value;
    ASSERT_EQ(q.writers[0].try_emplace(0), RotatingResult::success);
    ASSERT_EQ(q.writers[1].try_emplace(1), RotatingResult::success);
    ASSERT_EQ(q.readers[0].try_read(value), RotatingResult::success);
    ASSERT_EQ(value.value, 0);
    auto dormant_writer = std::move(q.writers[0]);
    auto dormant_reader = std::move(q.readers[0]);

    ASSERT_EQ(q.readers[1].try_read(value), RotatingResult::success);
    ASSERT_EQ(value.value, 1);
    constexpr int end = 8 * 32 + 1;
    for (int i = 2; i < end; ++i)
    {
        ASSERT_TRUE(succeeds_on_retry([&] { return q.writers[1].try_emplace(i); }));
        ASSERT_TRUE(succeeds_on_retry([&] { return q.readers[1].try_read(value); }));
        ASSERT_EQ(value.value, i);
    }
    EXPECT_FALSE(succeeds_on_retry([&] { return dormant_reader.try_read(value); }));
    for (int i = end; i < end + 4; ++i)
        ASSERT_TRUE(succeeds_on_retry([&] { return q.writers[1].try_emplace(i); }));
    EXPECT_FALSE(succeeds_on_retry([&] { return dormant_writer.try_emplace(-1); }));
    for (int i = end; i < end + 4; ++i)
    {
        ASSERT_TRUE(succeeds_on_retry([&] { return dormant_reader.try_read(value); }));
        ASSERT_EQ(value.value, i);
    }
    ASSERT_TRUE(succeeds_on_retry([&] { return dormant_writer.try_emplace(42); }));
    ASSERT_TRUE(succeeds_on_retry([&] { return dormant_reader.try_read(value); }));
    EXPECT_EQ(value.value, 42);
}

TEST(RotatingMaskedMpmc, ReadersFromDifferentEpochsCannotReuseCachedGrants)
{
    using Q = RotatingMaskedMpmcQueue<int, 2, 1, 3, 2, 1>;
    auto q = Q::create();
    auto &writer = q.writers[0];
    auto &drain = q.readers[2];
    int value = -1;
    for (int epoch = 0; epoch < 5; ++epoch)
    {
        const int first = 2 * epoch;
        ASSERT_TRUE(succeeds_on_retry([&] { return writer.try_emplace(first); }));
        ASSERT_EQ(writer.try_emplace(first + 1), Q::Result::success);
        // Each of the first two readers sees both tickets ready, claims only
        // the first, and then stays bound to that epoch's pair.
        auto &reader = epoch < 2 ? q.readers[epoch] : drain;
        ASSERT_TRUE(succeeds_on_retry([&] { return reader.try_read(value); }));
        ASSERT_EQ(value, first);
        ASSERT_TRUE(succeeds_on_retry([&] { return drain.try_read(value); }));
        ASSERT_EQ(value, first + 1);
    }

    // The last reader rotates into an empty epoch. Neither cached grant can
    // authorize a read, either before or after its endpoint adopts the new pair.
    ASSERT_EQ(drain.try_read(value), Q::Result::unavailable);
    for (int i = 0; i < 2; ++i)
        ASSERT_FALSE(succeeds_on_retry([&] { return q.readers[i].try_read(value); }));
    for (int i = 0; i < 2; ++i)
    {
        ASSERT_TRUE(succeeds_on_retry([&] { return writer.try_emplace(10 + i); }));
        ASSERT_EQ(q.readers[i].try_read(value), Q::Result::success);
        EXPECT_EQ(value, 10 + i);
    }
}

struct Message
{
    std::uint32_t id;
    std::uint32_t check;
};

constexpr std::size_t producers = 3, consumers = 2;

template <typename Q> void check_concurrent_delivery()
{
    constexpr std::uint32_t per_producer = 4096;
    constexpr std::size_t total = producers * per_producer;
    auto endpoints = Q::create();
    std::array<std::vector<Message>, consumers> received;
    std::array<bool, producers> completed{};
    std::vector<std::thread> threads;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);

    for (std::size_t c = 0; c < consumers; ++c)
    {
        threads.emplace_back(
            [&, c]
            {
                auto &messages = received[c];
                messages.reserve(total / consumers);
                while (messages.size() < total / consumers)
                {
                    Message message;
                    const auto result = endpoints.readers[c].try_read(message);
                    if (result == Q::Result::success)
                        messages.push_back(message);
                    else if (result != Q::Result::unavailable || std::chrono::steady_clock::now() >= deadline)
                        return;
                    else
                        std::this_thread::yield();
                }
            });
    }
    for (std::size_t p = 0; p < producers; ++p)
    {
        threads.emplace_back(
            [&, p]
            {
                for (std::uint32_t n = 0; n < per_producer; ++n)
                {
                    const auto id = static_cast<std::uint32_t>(p * per_producer + n);
                    const Message message{id, ~id};
                    for (;;)
                    {
                        const auto result = endpoints.writers[p].try_write(message);
                        if (result == Q::Result::success)
                            break;
                        if (result != Q::Result::unavailable || std::chrono::steady_clock::now() >= deadline)
                            return;
                        std::this_thread::yield();
                    }
                }
                completed[p] = true;
            });
    }

    for (auto &thread : threads)
        thread.join();
    ASSERT_TRUE(std::ranges::all_of(completed, [](bool done) { return done; }));
    std::vector<bool> seen(total);
    for (const auto &messages : received)
    {
        ASSERT_EQ(messages.size(), total / consumers);
        std::array<std::uint32_t, producers> next{};
        for (const auto &message : messages)
        {
            ASSERT_LT(message.id, total);
            ASSERT_EQ(message.check, ~message.id);
            ASSERT_FALSE(seen[message.id]);
            seen[message.id] = true;
            const auto p = message.id / per_producer, sequence = message.id % per_producer;
            ASSERT_GE(sequence, next[p]);
            next[p] = sequence + 1;
        }
    }
}
TEST(MaskedMpmc, ConcurrentDeliveryIsExactlyOnce)
{
    check_concurrent_delivery<MaskedMpmcQueue<Message, 64, producers, consumers, 8>>();
}

TEST(RotatingMaskedMpmc, ConcurrentDeliveryIsExactlyOnceAcrossRotations)
{
    check_concurrent_delivery<RotatingMaskedMpmcQueue<Message, 64, producers, consumers, 8, 1>>();
}
} // namespace
