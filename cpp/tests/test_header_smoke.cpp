#include "bring/optimized_broadcast_buffer.hpp"
#include "bring/optimized_broadcast_queue.hpp"
#include "bring/optimized_broadcast_queue_spsc_experiment.hpp"
#include "bring/spmc_queue.hpp"
#include "bring/spsc_queue.hpp"

#include <cstdlib>
#include <cstring>

static void require(bool condition)
{
    if (!condition)
        std::abort();
}

int main()
{
    {
        auto [writer, subscriptions] = bring::SpmcQueue<int, 32>::create();
        auto reader = subscriptions.try_subscribe();
        require(reader.has_value());
        require(writer.try_write(42));
        int value = 0;
        require(reader->try_read(value) && value == 42);
    }
    {
        auto [writer, reader] = bring::SpscQueue<int, 32>::create();
        if (!writer.try_write(42))
            return 1;
        int value = 0;
        if (!reader.try_read(value) || value != 42)
            return 1;
    }
    {
        auto instance = BroadcastQueue<int, 32, 4>::create();

        auto subscriber = instance.queue->subscribe();

        require(instance.writer->try_emplace(42));

        int *value = subscriber.poll();
        require(value != nullptr);
        require(*value == 42);
        require(subscriber.poll() == nullptr);
    }

    {
        auto endpoints = BroadcastQueueSpscExperiment<int, 32, 4>::create_endpoints();

        require(endpoints.writer->try_emplace(42));

        int *value = endpoints.reader->poll();
        require(value != nullptr);
        require(*value == 42);
        require(endpoints.reader->poll() == nullptr);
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
