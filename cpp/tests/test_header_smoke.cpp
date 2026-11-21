#include "bring/masked_mpmc_queue.hpp"
#include "bring/optimized_broadcast_buffer.hpp"
#include "bring/rotating_masked_mpmc_queue.hpp"
#include "bring/spmc_queue.hpp"
#include "bring/spsc_queue.hpp"

#include <cstdlib>
#include <cstring>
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

template <typename Writer, typename Reader>
static void check_two_slot_queue(Writer &writer, Reader &reader)
{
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

int main()
{
    check_work_queue<bring::MaskedMpmcQueue<Payload, 4, 2, 2>>();
    check_work_queue<bring::RotatingMaskedMpmcQueue<Payload, 4, 2, 2>>();
    {
        auto [writer, subscriptions] = bring::SpmcQueue<Payload, 2>::create();
        auto reader = subscriptions.try_subscribe();
        require(reader.has_value());
        check_two_slot_queue(writer, *reader);
    }
    {
        using Banked = bring::BankedSpscQueue<Payload, 2>;
        static_assert(std::is_same_v<Banked, bring::SpscQueue<Payload, 2>>);
        auto [writer, reader] = Banked::create();
        check_two_slot_queue(writer, reader);
    }
    {
        using TwoTier = bring::TwoTierSpscQueue<Payload, 2>;
        auto [writer, reader] = TwoTier::create();
        check_two_slot_queue(writer, reader);
    }
    {
        BroadcastRingBuffer<4096, 4> buffer;
        auto subscriber = buffer.subscribe();
        const char message[] = "bring";

        {
            auto guard = buffer.allocate(sizeof(message));
            require(guard.has_value());
            std::memcpy(guard->data(), message, sizeof(message));
        }

        auto value = subscriber.poll();
        require(value.has_value());
        require(value->size() == sizeof(message));
        require(std::memcmp(value->data(), message, sizeof(message)) == 0);
    }

    return 0;
}
