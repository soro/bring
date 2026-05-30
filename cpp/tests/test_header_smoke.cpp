#include "bring/optimized_broadcast_buffer.hpp"
#include "bring/optimized_broadcast_queue.hpp"
#include "bring/optimized_broadcast_queue_spsc_experiment.hpp"

#include <cassert>
#include <cstring>

int main()
{
    {
        auto instance = BroadcastQueue<int, 32, 4>::create();

        auto subscriber = instance.queue->subscribe();

        assert(instance.writer->try_emplace(42));

        int *value = subscriber.poll();
        assert(value != nullptr);
        assert(*value == 42);
        assert(subscriber.poll() == nullptr);
    }

    {
        auto endpoints = BroadcastQueueSpscExperiment<int, 32, 4>::create_endpoints();

        assert(endpoints.writer->try_emplace(42));

        int *value = endpoints.reader->poll();
        assert(value != nullptr);
        assert(*value == 42);
        assert(endpoints.reader->poll() == nullptr);
    }

    {
        BroadcastRingBuffer<4096, 4> buffer;
        auto subscriber = buffer.subscribe();
        const char message[] = "bring";

        {
            auto guard = buffer.allocate(sizeof(message));
            assert(guard.has_value());
            std::memcpy(guard->data(), message, sizeof(message));
        }

        auto value = subscriber.poll();
        assert(value.has_value());
        assert(value->size() == sizeof(message));
        assert(std::memcmp(value->data(), message, sizeof(message)) == 0);
    }

    return 0;
}
