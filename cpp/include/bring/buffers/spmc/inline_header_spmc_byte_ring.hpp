#pragma once

#include "bring/detail/batch_fill.hpp"

#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

namespace bring
{
/// Lossless broadcast of variable-length records through aligned four-byte headers.
/// Each header is empty, contains the payload length plus one, or seals its segment.
/// Readers pin their segment until they advance or unsubscribe.
///
/// A reader starts at a committed tail observed during registration and receives every
/// subsequent record in order while subscribed. A slow reader can prevent segment reuse.
/// Move each endpoint to one worker and synchronize handoff while idle. Wait until a
/// callback returns before operating on, moving, resetting or destroying its endpoint.
///
/// @tparam CapacityBytes Logical frame storage in bytes, divided equally among the segments.
/// @tparam SegmentCount Number of segments. Use a power of two of at least two. Each segment
/// must hold a four-byte header and be smaller than UINT32_MAX bytes.
template <std::size_t CapacityBytes, std::size_t SegmentCount> class InlineHeaderSpmcByteRing
{
    using Word = std::uint32_t;
    static constexpr std::size_t line_size = 64;
    static constexpr Word empty = 0;
    static constexpr Word sealed = std::numeric_limits<Word>::max();
    static constexpr std::size_t closed_bit = std::size_t{1} << (std::numeric_limits<std::size_t>::digits - 1);

    static_assert(SegmentCount >= 2 && std::has_single_bit(SegmentCount));
    static_assert(CapacityBytes % SegmentCount == 0);
    static_assert(std::atomic_ref<Word>::is_always_lock_free && std::atomic<std::size_t>::is_always_lock_free);
    static_assert(std::atomic_ref<Word>::required_alignment <= alignof(Word));

  public:
    /// Logical capacity in bytes, including frame headers.
    static constexpr std::size_t capacity = CapacityBytes;
    /// Logical capacity of one segment in bytes.
    static constexpr std::size_t segment_size = CapacityBytes / SegmentCount;
    static_assert(segment_size >= sizeof(Word) && segment_size < sealed);
    /// Largest payload in bytes that fits in a single segment after the four-byte header.
    static constexpr std::size_t max_record_size = segment_size - sizeof(Word);
    InlineHeaderSpmcByteRing() = delete;

  private:
    static constexpr std::size_t words_for(std::size_t bytes) noexcept
    {
        return (bytes + sizeof(Word) - 1) / sizeof(Word);
    }

    struct alignas(line_size) FrameStorage
    {
        // A permanently live word may contain either a header or payload in a
        // particular incarnation. Frames never share a word. The extra word
        // holds the next empty/sealed header even when the last frame fits exactly.
        std::array<Word, words_for(segment_size) + 1> words;

        std::atomic_ref<Word> header(std::size_t index) noexcept { return std::atomic_ref<Word>(words[index]); }

        std::span<std::byte> writable_payload(std::size_t index, std::size_t size) noexcept
        {
            return std::as_writable_bytes(std::span{words}).subspan((index + 1) * sizeof(Word), size);
        }

        std::span<const std::byte> payload(std::size_t index, std::size_t size) const noexcept
        {
            return std::as_bytes(std::span{words}).subspan((index + 1) * sizeof(Word), size);
        }
    };

    struct alignas(line_size) SegmentPins
    {
        std::atomic<std::size_t> count{closed_bit};
    };

    struct State
    {
        std::array<SegmentPins, SegmentCount> pins;
        alignas(line_size) std::atomic<std::size_t> registrations{0};
        std::array<FrameStorage, SegmentCount> storage;

        State() noexcept
        {
            storage[0].header(0).store(empty, std::memory_order_relaxed);
            pins[0].count.store(0, std::memory_order_relaxed);
        }
    };

    struct Position
    {
        std::size_t segment = 0;
        std::size_t word = 0;
    };

    static constexpr std::size_t successor(std::size_t segment) noexcept
    {
        return (segment + 1) & (SegmentCount - 1);
    }

  public:
    /// Frame storage per segment in bytes, including alignment and the extra header word.
    static constexpr std::size_t physical_segment_bytes = sizeof(FrameStorage);

    /// The sole writer. Each successful write publishes one complete record.
    class alignas(line_size) Writer
    {
        friend class InlineHeaderSpmcByteRing;
        std::shared_ptr<State> state_;
        Position pos_;

        explicit Writer(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

        bool advance_segment() noexcept
        {
            const auto next = successor(pos_.segment);
            if (state_->pins[next].count.load(std::memory_order_acquire) != closed_bit)
                return false;

            state_->pins[pos_.segment].count.fetch_or(closed_bit, std::memory_order_acq_rel);
            state_->storage[next].header(0).store(empty, std::memory_order_relaxed);
            state_->pins[next].count.store(0, std::memory_order_release);
            // Both admission at the successor and following this seal publish
            // its initialized first header. A predecessor pin protects the handoff.
            state_->storage[pos_.segment].header(pos_.word).store(sealed, std::memory_order_release);
            pos_ = {next, 0};
            return true;
        }

      public:
        Writer(Writer &&) noexcept = default;
        Writer &operator=(Writer &&) noexcept = default;

        /// Lend size bytes to a nonthrowing callback that fills the entire payload and returns void.
        /// Its borrow ends on return. If the record is too large or space is unavailable,
        /// return false without calling fill. A zero-length record is valid.
        template <detail::FullBatchCallback<std::byte> F>
        [[nodiscard]] bool try_write(std::size_t size, F &&fill) noexcept
        {
            assert(state_);
            if (size > max_record_size)
                return false;
            // Compare the header start with the last possible start. A
            // partially occupied last word can place pos_ past the logical end.
            if (pos_.word * sizeof(Word) > max_record_size - size && !advance_segment())
                return false;

            auto &frames = state_->storage[pos_.segment];
            const auto next_word = pos_.word + 1 + words_for(size);
            std::invoke(std::forward<F>(fill), frames.writable_payload(pos_.word, size));
            // No reader can reach the next header until it has acquired this
            // publication. Clear stale contents left by the previous incarnation.
            frames.header(next_word).store(empty, std::memory_order_relaxed);
            frames.header(pos_.word).store(static_cast<Word>(size + 1), std::memory_order_release);
            pos_.word = next_word;
            return true;
        }

        /// Copy one complete record. Source bytes must stay readable and stable
        /// through the call and must be disjoint from the destination payload.
        /// Returns false if the record is too large or space is unavailable.
        [[nodiscard]] bool try_write(std::span<const std::byte> bytes) noexcept
        {
            return try_write(bytes.size(), [bytes](std::span<std::byte> out) noexcept
            {
                if (!bytes.empty())
                    std::memcpy(out.data(), bytes.data(), bytes.size());
            });
        }
    };

    class Subscriptions;
    /// One move-only subscription. Destruction or reset releases its segment pin.
    class alignas(line_size) Reader
    {
        friend class Subscriptions;
        std::shared_ptr<State> state_;
        Position pos_;

        Reader(const std::shared_ptr<State> &state, Position pos) noexcept : state_(state), pos_(pos) {}

        void unpin() noexcept
        {
            if (state_)
            {
                state_->pins[pos_.segment].count.fetch_sub(1, std::memory_order_release);
                state_->registrations.fetch_sub(1, std::memory_order_relaxed);
            }
        }

      public:
        Reader() = default;
        Reader(Reader &&) noexcept = default;
        Reader &operator=(Reader &&other) noexcept
        {
            if (this != &other)
            {
                unpin();
                state_ = std::move(other.state_);
                pos_ = other.pos_;
            }
            return *this;
        }
        ~Reader()
        {
            unpin();
        }
        /// Unsubscribe and release the current segment. Assign a new reader before consuming again.
        void reset() noexcept
        {
            unpin();
            state_.reset();
        }

        /// Lend the next payload to consume for the duration of the callback.
        /// Returns false without calling consume when no record is available.
        template <typename F>
            requires std::is_nothrow_invocable_v<F, std::span<const std::byte>>
        [[nodiscard]] bool try_consume(F &&consume) noexcept
        {
            assert(state_);
            auto value = state_->storage[pos_.segment].header(pos_.word).load(std::memory_order_acquire);
            if (value == sealed) [[unlikely]]
            {
                const auto next = successor(pos_.segment);
                state_->pins[next].count.fetch_add(1, std::memory_order_relaxed);
                state_->pins[pos_.segment].count.fetch_sub(1, std::memory_order_release);
                pos_ = {next, 0};
                value = state_->storage[next].header(0).load(std::memory_order_acquire);
            }
            if (value == empty)
                return false;
            assert(value != sealed); // The writer writes a frame before it can seal the successor.
            const auto length = value - 1;
            assert(pos_.word * sizeof(Word) + sizeof(Word) + length <= segment_size);
            std::invoke(std::forward<F>(consume), state_->storage[pos_.segment].payload(pos_.word, length));
            pos_.word += 1 + words_for(length);
            return true;
        }
    };

    /// Copyable registration handle. Several threads may subscribe concurrently.
    class Subscriptions
    {
        friend class InlineHeaderSpmcByteRing;
        std::shared_ptr<State> state_;
        explicit Subscriptions(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

      public:
        /// Join at the committed tail observed during this call. An empty optional means
        /// registration failed, for example during segment handoff or another registration.
        [[nodiscard]] std::optional<Reader> try_subscribe() const noexcept
        {
            assert(state_);
            auto &state = *state_;
            auto registered = state.registrations.load(std::memory_order_relaxed);
            if (registered == closed_bit - 1 ||
                !state.registrations.compare_exchange_strong(registered, registered + 1, std::memory_order_relaxed))
                return std::nullopt;

            for (std::size_t segment = 0; segment < SegmentCount; ++segment)
            {
                auto &count = state.pins[segment].count;
                auto pins = count.load(std::memory_order_relaxed);
                if ((pins & closed_bit) || !count.compare_exchange_strong(pins, pins + 1,
                        std::memory_order_acquire, std::memory_order_relaxed))
                    continue;

                // The acquired pin fixes this incarnation. Only follow a header
                // after acquiring its predecessor, including during writer fill.
                std::size_t word = 0;
                for (;;)
                {
                    const auto value = state.storage[segment].header(word).load(std::memory_order_acquire);
                    if (value == empty || value == sealed)
                        return Reader{state_, {segment, word}};
                    word += 1 + words_for(value - 1);
                }
            }
            state.registrations.fetch_sub(1, std::memory_order_relaxed);
            return std::nullopt;
        }
    };

    /// The writer and its copyable registration handle.
    struct Endpoints
    {
        Writer writer; ///< The sole producer.
        Subscriptions subscriptions; ///< Admits new readers at the current tail.
    };

    /// Allocate an empty byte ring and return its writer and subscription handle.
    [[nodiscard]] static Endpoints create()
    {
        auto state = std::make_shared_for_overwrite<State>();
        return {Writer{state}, Subscriptions{std::move(state)}};
    }
};
} // namespace bring
