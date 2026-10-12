#pragma once

#include "broadcast_harness.hpp"

#include <memory>
#include <utility>

namespace broadcast_bench
{
// Historical pointer readers protect the returned item until their next poll.
template <typename Subscriber> struct PollReader
{
    Subscriber subscriber;
    template <typename Consume> bool try_consume(Consume &&consume)
    {
        if (const auto *value = subscriber.poll())
        {
            consume(*value);
            return true;
        }
        return false;
    }
};

template <typename Queue> class FactoryQueueAdapter
{
    typename Queue::Instance instance_ = Queue::create();

  public:
    explicit FactoryQueueAdapter(std::size_t) {}
    auto subscribe(std::size_t)
    {
        return PollReader{instance_.queue->subscribe()};
    }
    bool try_write(const Payload &value)
    {
        return instance_.writer->try_write(value);
    }
};

template <typename Queue> class GuardQueueAdapter
{
    std::unique_ptr<Queue> queue_ = std::make_unique<Queue>();

  public:
    explicit GuardQueueAdapter(std::size_t) {}
    auto subscribe(std::size_t)
    {
        return PollReader{queue_->subscribe()};
    }
    bool try_write(const Payload &value)
    {
        if (auto guard = queue_->allocate())
        {
            guard->emplace(value);
            return true; // Guard commits before the call returns.
        }
        return false;
    }
};

template <typename Queue> class SpmcAdapter
{
    typename Queue::Endpoints instance_ = Queue::create();

  public:
    explicit SpmcAdapter(std::size_t) {}
    auto subscribe(std::size_t)
    {
        auto reader = instance_.subscriptions.try_subscribe();
        if (!reader)
            throw std::runtime_error("reader registration failed before publication");
        return std::move(*reader);
    }
    bool try_write(const Payload &value)
    {
        return instance_.writer.try_write(value);
    }
};
} // namespace broadcast_bench
