#include "bring/buffers/spmc/size_weighted_spmc_byte_ring.hpp"
#include "bring/manual_reset_mpmc_queue.hpp"
#include "bring/mpmc_queue.hpp"
#include "bring/queues/spmc/spmc_broadcast_queue.hpp"
#include "bring/spmc_broadcast_byte_ring.hpp"
#include "bring/spsc_byte_ring.hpp"
#include "bring/spsc_queue.hpp"

#include <cstddef>
#include <cstdlib>
#include <span>
#include <type_traits>

static void require(bool condition)
{
    if (!condition)
        std::abort();
}

struct Payload
{
    int value;
    Payload *operator&() = delete;
    const Payload *operator&() const = delete;
};

constexpr bring::QueueOptions geometry{.reclamation_segments = 2, .publication_block = 2};
constexpr bring::QueueOptions unit_block{.reclamation_segments = 2, .publication_block = 1};
static_assert(bring::SpscQueue<Payload, 8, unit_block>::publication_metadata_bytes == unit_block.cache_line_size);
static_assert(bring::SpmcBroadcastQueue<Payload, 8, unit_block>::control_storage_bytes + unit_block.cache_line_size ==
              bring::SpmcBroadcastQueue<Payload, 8, geometry>::control_storage_bytes);
static_assert(std::is_same_v<bring::SpscQueue<Payload, 8>, bring::TwoTierSpscQueue<Payload, 8>>);
static_assert(std::is_same_v<bring::SpscQueue<Payload, 8, geometry>, bring::TwoTierSpscQueue<Payload, 8, geometry>>);
static_assert(std::is_same_v<bring::MpmcQueue<Payload, 8, 2, 2>, bring::RotatingMaskedMpmcQueue<Payload, 8, 2, 2>>);
static_assert(std::is_same_v<bring::MpmcQueue<Payload, 8, 2, 2, 4, 2>, bring::RotatingMaskedMpmcQueue<Payload, 8, 2, 2, 4, 2>>);
static_assert(std::is_same_v<bring::ManualResetMpmcQueue<Payload, 8, 2, 2>, bring::MaskedMpmcQueue<Payload, 8, 2, 2>>);
static_assert(std::is_same_v<bring::ManualResetMpmcQueue<Payload, 8, 2, 2, 4>, bring::MaskedMpmcQueue<Payload, 8, 2, 2, 4>>);

constexpr bring::RecordBanking banking{.records_per_bank = 4, .bank_count = 2};
static_assert(std::is_same_v<bring::SpscByteRing<1024, 4>, bring::CachedRecordBankedSpscByteRing<1024, 4>>);
static_assert(std::is_same_v<bring::SpscByteRing<4096, 8, banking>, bring::CachedRecordBankedSpscByteRing<4096, 8, banking>>);
static_assert(std::is_same_v<bring::SpmcBroadcastByteRing<1024, 4>, bring::InlineHeaderSpmcByteRing<1024, 4>>);

template <typename Writer, typename Result>
concept CanProduceBatch = requires(Writer &writer, Result (*fill)(std::span<Payload>) noexcept) { writer.produce_batch(1, fill); };

template <typename Writer, typename Result>
concept CanProduceUpTo = requires(Writer &writer, Result (*fill)(std::span<Payload>) noexcept) { writer.produce_up_to(1, fill); };

template <typename Reader, typename Result, bool Nonthrowing = true>
concept CanConsumeBatch = requires(Reader &reader, Result (*consume)(std::span<const Payload>) noexcept(Nonthrowing)) { reader.consume_batch(1, consume); };

template <typename Writer, typename Reader>
static void check_two_slot_queue(Writer &writer, Reader &reader)
{
    static_assert(CanProduceBatch<Writer, void> && !CanProduceBatch<Writer, std::size_t> && !CanProduceBatch<Writer, bool>);
    static_assert(CanProduceUpTo<Writer, int> && CanProduceUpTo<Writer, std::size_t> && !CanProduceUpTo<Writer, void> && !CanProduceUpTo<Writer, bool>);
    static_assert(CanConsumeBatch<Reader, void> && !CanConsumeBatch<Reader, void, false>);
    static_assert(!CanConsumeBatch<Reader, bool> && !CanConsumeBatch<Reader, std::size_t>);

    for (int i = 0; i < 4; ++i)
    {
        require(writer.try_write(Payload{i}));
        Payload out{};
        require(reader.try_read(out) && out.value == i);
    }

    require(writer.try_write(Payload{42}));
    require(reader.try_consume([](auto &&value) noexcept
    {
        static_assert(std::is_same_v<decltype(value), const Payload &>);
        require(value.value == 42);
    }));
}

template <typename Queue> static void check_work_queue()
{
    auto endpoints = Queue::create();
    require(endpoints.writers[0].try_emplace(42) == Queue::Result::success);
    Payload out{};
    require(endpoints.readers[1].try_read(out) == Queue::Result::success);
    require(out.value == 42);
}

template <typename Writer, typename Result, bool Nonthrowing = true>
concept CanFillRecord = requires(Writer &writer, Result (*fill)(std::span<std::byte>) noexcept(Nonthrowing)) { writer.try_write(1, fill); };

template <typename Writer, typename Reader> static void check_byte_record(Writer &writer, Reader &reader)
{
    static_assert(CanFillRecord<Writer, void> && !CanFillRecord<Writer, void, false>);
    static_assert(!CanFillRecord<Writer, bool> && !CanFillRecord<Writer, std::size_t>);

    require(writer.try_write(1, [](std::span<std::byte> bytes) noexcept { bytes.front() = std::byte{42}; }));
    require(reader.try_consume([](std::span<const std::byte> bytes) noexcept
    {
        require(bytes.size() == 1 && bytes.front() == std::byte{42});
    }));
}

template <typename Buffer> static void check_broadcast_buffer()
{
    auto [writer, subscriptions] = Buffer::create();
    auto reader = subscriptions.try_subscribe();
    require(reader.has_value());
    check_byte_record(writer, *reader);
}

template <typename Buffer> static void check_spsc_buffer()
{
    auto [writer, reader] = Buffer::create();
    check_byte_record(writer, reader);
}

int main()
{
    check_broadcast_buffer<bring::SizeWeightedSpmcByteRing<1024, 4>>();
    check_broadcast_buffer<bring::SpmcBroadcastByteRing<1024, 4>>();
    check_spsc_buffer<bring::RecordBankedSpscByteRing<1024, 4>>();
    check_spsc_buffer<bring::SpscByteRing<1024, 4>>();
    check_work_queue<bring::ManualResetMpmcQueue<Payload, 4, 2, 2>>();
    check_work_queue<bring::MpmcQueue<Payload, 4, 2, 2>>();
    {
        auto [writer, subscriptions] = bring::SpmcBroadcastQueue<Payload, 2>::create();
        auto reader = subscriptions.try_subscribe();
        require(reader.has_value());
        check_two_slot_queue(writer, *reader);
    }
    {
        auto [writer, reader] = bring::BankedSpscQueue<Payload, 2>::create();
        check_two_slot_queue(writer, reader);
    }
    {
        auto [writer, reader] = bring::SpscQueue<Payload, 2>::create();
        check_two_slot_queue(writer, reader);
    }

    return 0;
}
