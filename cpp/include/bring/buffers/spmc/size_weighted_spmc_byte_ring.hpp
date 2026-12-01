#pragma once

#include "bring/detail/batch_fill.hpp"

#include <algorithm>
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
/// Lossless broadcast of packed variable-length records. The writer publishes the end
/// of each frame to a cache-line bank selected by the sizes of the preceding frames.
///
/// A reader starts at a committed tail observed during registration and receives every
/// subsequent record in order while subscribed. A slow reader can prevent segment reuse.
/// Move each endpoint to one worker and synchronize handoff while idle. Wait until a
/// callback returns before operating on, moving, resetting or destroying its endpoint.
///
/// @tparam CapacityBytes Logical frame storage in bytes, divided equally among the segments.
/// @tparam SegmentCount Number of segments. Use a power of two of at least two. Each segment
/// must hold a four-byte header and be smaller than UINT32_MAX bytes.
template <std::size_t CapacityBytes, std::size_t SegmentCount> class SizeWeightedSpmcByteRing
{
    using Offset = std::uint32_t;
    static constexpr std::size_t line_size = 64;
    static constexpr std::size_t closed_bit = std::size_t{1} << (std::numeric_limits<std::size_t>::digits - 1);
    static_assert(SegmentCount >= 2 && std::has_single_bit(SegmentCount));
    static_assert(CapacityBytes % SegmentCount == 0);
    static_assert(std::atomic<Offset>::is_always_lock_free && std::atomic<std::size_t>::is_always_lock_free);

  public:
    /// Logical capacity in bytes, including frame headers.
    static constexpr std::size_t capacity = CapacityBytes;
    /// Logical capacity of one segment in bytes.
    static constexpr std::size_t segment_size = CapacityBytes / SegmentCount;
    static_assert(segment_size >= sizeof(Offset) && segment_size < std::numeric_limits<Offset>::max());
    /// Largest payload in bytes that fits in a single segment after the four-byte header.
    static constexpr std::size_t max_record_size = segment_size - sizeof(Offset);
    SizeWeightedSpmcByteRing() = delete;

  private:
    struct Snapshot
    {
        Offset end;
        bool sealed;
    };

    struct Publication
    {
        static constexpr Offset bank_count = 8;
        static constexpr Offset weight_per_bank = 8;
        static constexpr Offset open_segment = std::numeric_limits<Offset>::max();

        struct alignas(line_size) Bank
        {
            std::atomic<Offset> end{0};
        };
        std::array<Bank, bank_count> banks;
        alignas(line_size) std::atomic<Offset> sealed_end{open_segment};

        static constexpr std::size_t bank_for(Offset bank_position) noexcept
        {
            return (bank_position / weight_per_bank) & (bank_count - 1);
        }

        void reset() noexcept
        {
            for (auto &bank : banks)
                bank.end.store(0, std::memory_order_relaxed);
            sealed_end.store(open_segment, std::memory_order_relaxed);
        }

        void publish(Offset bank_position, Offset end) noexcept
        {
            banks[bank_for(bank_position)].end.store(end, std::memory_order_release);
        }
        void seal(Offset end) noexcept
        {
            sealed_end.store(end, std::memory_order_release);
        }

        // Registration pins the incarnation first. Each observed end certifies the
        // entire prefix through that byte, even if younger banks change during the scan.
        Offset tail() const noexcept
        {
            Offset end = 0;
            for (const auto &bank : banks)
                end = std::max(end, bank.end.load(std::memory_order_acquire));
            return end;
        }

        Snapshot read(Offset offset, Offset bank_position) const noexcept
        {
            const auto end = banks[bank_for(bank_position)].end.load(std::memory_order_acquire);
            if (end > offset)
                return {end, false};
            const auto sealed = sealed_end.load(std::memory_order_acquire);
            return sealed == open_segment ? Snapshot{offset, false} : Snapshot{sealed, true};
        }
    };

    struct Segment
    {
        // High bit closes admission. Existing readers may still enter from a
        // pinned predecessor after they acquire the predecessor's seal.
        alignas(line_size) std::atomic<std::size_t> pins{closed_bit};
        Publication publication;
    };
    struct State
    {
        std::array<Segment, SegmentCount> segments;
        // Includes pending joins. This cold bound keeps pin counts below closed_bit
        // even when all active readers converge on the same segment.
        alignas(line_size) std::atomic<std::size_t> registrations{0};
        alignas(line_size) std::array<std::byte, CapacityBytes> bytes;

        State() noexcept
        {
            segments[0].pins.store(0, std::memory_order_relaxed);
        }

        std::byte *segment_base(std::size_t segment) noexcept
        {
            return bytes.data() + segment * segment_size;
        }
    };

    static constexpr std::size_t successor(std::size_t segment) noexcept
    {
        return (segment + 1) & (SegmentCount - 1);
    }

    static Offset frame_length(const std::byte *header) noexcept
    {
        Offset length;
        std::memcpy(&length, header, sizeof(length));
        return length;
    }

    struct Position
    {
        std::size_t segment = 0;
        Offset offset = 0;
        Offset bank_position = 0;
    };

    // A frame of at least 128 encoded bytes advances the bank position by
    // four. Smaller frames advance it by one. Even an empty frame consumes
    // four bytes, so the position cannot wrap within a segment.
    static constexpr Offset frame_weight(Offset payload_size) noexcept
    {
        return payload_size >= 128 - sizeof(Offset) ? 4 : 1;
    }

  public:
    /// The sole writer. Each successful write publishes one complete record.
    class alignas(line_size) Writer
    {
        friend class SizeWeightedSpmcByteRing;
        std::shared_ptr<State> state_;
        Position pos_;

        explicit Writer(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

        bool advance_segment() noexcept
        {
            const auto next = successor(pos_.segment);
            auto &current = state_->segments[pos_.segment];
            auto &dest = state_->segments[next];
            if (dest.pins.load(std::memory_order_acquire) != closed_bit)
                return false;

            current.pins.fetch_or(closed_bit, std::memory_order_acq_rel);
            dest.publication.reset();
            dest.pins.store(0, std::memory_order_release);
            // The successor must be open before a reader can transfer a pin.
            // Publishing the seal also ends the old segment's unused suffix.
            current.publication.seal(pos_.offset);
            pos_ = {next, 0, 0};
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
            const auto length = static_cast<Offset>(size);
            const auto footprint = static_cast<Offset>(sizeof(Offset) + size);
            if (footprint > segment_size - pos_.offset && !advance_segment())
                return false;

            auto *header = state_->segment_base(pos_.segment) + pos_.offset;
            std::memcpy(header, &length, sizeof(length));
            std::invoke(std::forward<F>(fill), std::span<std::byte>{header + sizeof(length), size});
            pos_.offset += footprint;
            state_->segments[pos_.segment].publication.publish(pos_.bank_position, pos_.offset);
            pos_.bank_position += frame_weight(length);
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
        Offset readable_end_ = 0;

        Reader(const std::shared_ptr<State> &state, Position tail) noexcept : state_(state), pos_(tail), readable_end_(tail.offset) {}

        void unpin() noexcept
        {
            if (state_)
            {
                state_->segments[pos_.segment].pins.fetch_sub(1, std::memory_order_release);
                state_->registrations.fetch_sub(1, std::memory_order_relaxed);
            }
        }

        bool refresh() noexcept
        {
            auto &current = state_->segments[pos_.segment];
            const auto observed = current.publication.read(pos_.offset, pos_.bank_position);
            if (observed.end > pos_.offset)
            {
                readable_end_ = observed.end;
                return true;
            }
            if (!observed.sealed)
                return false;

            assert(observed.end == pos_.offset);
            const auto next = successor(pos_.segment);
            auto &dest = state_->segments[next];
            // Holding the predecessor prevents a lap through the successor.
            // Acquire the new pin before releasing the old pin and its borrows.
            dest.pins.fetch_add(1, std::memory_order_relaxed);
            current.pins.fetch_sub(1, std::memory_order_release);
            pos_ = {next, 0, 0};
            readable_end_ = dest.publication.read(0, 0).end;
            return readable_end_ != 0;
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
                readable_end_ = other.readable_end_;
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
        /// Returns false without calling consume if no record is available.
        template <typename F>
            requires std::is_nothrow_invocable_v<F, std::span<const std::byte>>
        [[nodiscard]] bool try_consume(F &&consume) noexcept
        {
            assert(state_);
            if (pos_.offset == readable_end_ && !refresh())
                return false;
            const auto *header = state_->segment_base(pos_.segment) + pos_.offset;
            const auto length = frame_length(header);
            assert(sizeof(length) + static_cast<std::size_t>(length) <= readable_end_ - pos_.offset);
            std::invoke(std::forward<F>(consume), std::span<const std::byte>{header + sizeof(length), length});
            pos_.offset += static_cast<Offset>(sizeof(length) + length);
            pos_.bank_position += frame_weight(length);
            return true;
        }
    };

    /// Copyable registration handle. Several threads may subscribe concurrently.
    class Subscriptions
    {
        friend class SizeWeightedSpmcByteRing;
        std::shared_ptr<State> state_;

        explicit Subscriptions(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

      public:
        /// Join at the committed tail observed during this call. An empty optional means
        /// registration failed, for example during segment handoff or another registration.
        [[nodiscard]] std::optional<Reader> try_subscribe() const noexcept
        {
            assert(state_);
            auto &state = *state_;
            auto count = state.registrations.load(std::memory_order_relaxed);
            if (count == closed_bit - 1 || !state.registrations.compare_exchange_strong(count, count + 1, std::memory_order_relaxed))
                return std::nullopt;

            // A CAS can land in a later incarnation after a lap. All metadata
            // and frame headers are sampled after the successful acquire.
            for (std::size_t i = 0; i < SegmentCount; ++i)
            {
                auto &segment = state.segments[i];
                auto pins = segment.pins.load(std::memory_order_relaxed);
                if ((pins & closed_bit) != 0 || !segment.pins.compare_exchange_strong(pins, pins + 1, std::memory_order_acquire, std::memory_order_relaxed))
                    continue;

                Position pos{i, segment.publication.tail(), 0};
                // Variable frame sizes prevent deriving the bank phase from a
                // byte offset. Decode the acquired prefix only when joining.
                const auto *base = state.segment_base(i);
                for (Offset at = 0; at < pos.offset;)
                {
                    const auto length = frame_length(base + at);
                    assert(sizeof(length) + static_cast<std::size_t>(length) <= pos.offset - at);
                    at += static_cast<Offset>(sizeof(length) + length);
                    pos.bank_position += frame_weight(length);
                }
                return Reader{state_, pos};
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
