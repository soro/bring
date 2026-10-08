#include "bring/spsc_queue.hpp"

#include <cstdint>

struct Payload
{
    std::uint64_t words[8];
};

using Queue = bring::SpscQueue<Payload, 16384, 4, 4>;

extern "C"
{
    bool spsc_write(Queue::Writer &writer, const Payload &value) noexcept
    {
        return writer.try_write(value);
    }
    bool spsc_read(Queue::Reader &reader, std::uint64_t &checksum) noexcept
    {
        return reader.try_consume(
            [&](const Payload &value) noexcept
            {
                for (const auto word : value.words)
                    checksum += word;
            });
    }
}
