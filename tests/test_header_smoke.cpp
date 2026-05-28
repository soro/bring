#include "bring/optimized_broadcast_buffer.hpp"
#include "bring/optimized_broadcast_queue_2.hpp"

#include <cassert>
#include <cstring>

int main()
{
    {
        BroadcastQueue<int, 32, 4> queue;
        auto subscriber = queue.subscribe();

        {
            auto guard = queue.allocate();
            assert(guard.has_value());
            guard->emplace(42);
        }

        int *value = subscriber.poll();
        assert(value != nullptr);
        assert(*value == 42);
        assert(subscriber.poll() == nullptr);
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
