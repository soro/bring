#pragma once

#include "bring/detail/endpoint_access.hpp"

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

namespace bring::detail
{
using ByteRingOffset = std::uint32_t;
inline constexpr std::size_t byte_ring_cache_line_size = 64;

struct ByteRingSnapshot
{
    ByteRingOffset end;
    bool sealed;
};

// Both fields publish complete frame ends within one physical segment. Marking
// the fine end sealed lets a caught-up reader discover a handoff on its usual load.
template <std::size_t RecordsPerGroup> struct TwoTierBytePublication
{
    static_assert(std::has_single_bit(RecordsPerGroup));
    static_assert(std::atomic<std::uint64_t>::is_always_lock_free);
    static constexpr bool writer_tracks_ordinal = RecordsPerGroup > 1;
    static constexpr bool reader_tracks_ordinal = false;
    static constexpr std::uint64_t sealed_bit = std::uint64_t{1} << 32;

    alignas(byte_ring_cache_line_size) std::atomic<std::uint64_t> fine_end{0};
    alignas(byte_ring_cache_line_size) std::atomic<ByteRingOffset> group_end{0};

    void reset() noexcept
    {
        fine_end.store(0, std::memory_order_relaxed);
        if constexpr (RecordsPerGroup > 1)
            group_end.store(0, std::memory_order_relaxed);
    }

    void publish(ByteRingOffset ordinal, ByteRingOffset /*start*/, ByteRingOffset end) noexcept
    {
        fine_end.store(end, std::memory_order_release);
        if constexpr (RecordsPerGroup > 1)
        {
            if (((ordinal + 1) & (RecordsPerGroup - 1)) == 0)
                group_end.store(end, std::memory_order_release);
        }
    }

    void seal(ByteRingOffset end, ByteRingOffset /*next_ordinal*/) noexcept
    {
        fine_end.store(sealed_bit | end, std::memory_order_release);
    }

    ByteRingOffset tail() const noexcept
    {
        return static_cast<ByteRingOffset>(fine_end.load(std::memory_order_acquire));
    }

    ByteRingSnapshot read(ByteRingOffset offset, ByteRingOffset) const noexcept
    {
        if constexpr (RecordsPerGroup > 1)
        {
            const auto coarse = group_end.load(std::memory_order_acquire);
            if (coarse > offset)
                return {coarse, false};
        }
        const auto fine = fine_end.load(std::memory_order_acquire);
        return {static_cast<ByteRingOffset>(fine), (fine & sealed_bit) != 0};
    }
};

template <std::size_t RecordsPerGroup, std::size_t BankCount> struct RecordBankedBytePublication
{
    static_assert(std::has_single_bit(RecordsPerGroup) && std::has_single_bit(BankCount));
    static constexpr bool writer_tracks_ordinal = BankCount > 1;
    static constexpr bool reader_tracks_ordinal = BankCount > 1;
    static constexpr ByteRingOffset open_segment = std::numeric_limits<ByteRingOffset>::max();

    struct alignas(byte_ring_cache_line_size) Bank
    {
        std::atomic<ByteRingOffset> end{0};
    };
    std::array<Bank, BankCount> banks;
    alignas(byte_ring_cache_line_size) std::atomic<ByteRingOffset> sealed_end{open_segment};

    static constexpr std::size_t bank_for(ByteRingOffset ordinal) noexcept
    {
        return (ordinal / RecordsPerGroup) & (BankCount - 1);
    }

    void reset() noexcept
    {
        for (auto &bank : banks)
            bank.end.store(0, std::memory_order_relaxed);
        sealed_end.store(open_segment, std::memory_order_relaxed);
    }

    void publish(ByteRingOffset ordinal, ByteRingOffset /*start*/, ByteRingOffset end) noexcept
    {
        banks[bank_for(ordinal)].end.store(end, std::memory_order_release);
    }
    void seal(ByteRingOffset end, ByteRingOffset /*next_ordinal*/) noexcept
    {
        sealed_end.store(end, std::memory_order_release);
    }

    // Registration pins the incarnation first. Each observed end certifies the
    // entire prefix through that byte, even if younger banks change during the scan.
    ByteRingOffset tail() const noexcept
    {
        ByteRingOffset end = 0;
        for (const auto &bank : banks)
            end = std::max(end, bank.end.load(std::memory_order_acquire));
        return end;
    }

    ByteRingSnapshot read(ByteRingOffset offset, ByteRingOffset ordinal) const noexcept
    {
        const auto end = banks[bank_for(ordinal)].end.load(std::memory_order_acquire);
        if (end > offset)
            return {end, false};
        const auto sealed = sealed_end.load(std::memory_order_acquire);
        return sealed == open_segment ? ByteRingSnapshot{offset, false} : ByteRingSnapshot{sealed, true};
    }
};

template <std::size_t CapacityBytes, std::size_t SegmentCount, typename Publication> class BasicSpmcByteRing
{
    using Offset = ByteRingOffset;
    static constexpr std::size_t closed_bit = std::size_t{1} << (std::numeric_limits<std::size_t>::digits - 1);
    static_assert(SegmentCount >= 2 && std::has_single_bit(SegmentCount));
    static_assert(CapacityBytes % SegmentCount == 0);
    static_assert(std::atomic<Offset>::is_always_lock_free && std::atomic<std::size_t>::is_always_lock_free);

  public:
    static constexpr std::size_t capacity = CapacityBytes;
    static constexpr std::size_t segment_size = CapacityBytes / SegmentCount;
    static_assert(segment_size >= sizeof(Offset) && segment_size < std::numeric_limits<Offset>::max());
    static constexpr std::size_t max_record_size = segment_size - sizeof(Offset);
    BasicSpmcByteRing() = delete;

  private:
    struct Segment
    {
        // High bit closes admission. Existing readers may still enter from a
        // pinned predecessor after they acquire the predecessor's seal.
        alignas(byte_ring_cache_line_size) std::atomic<std::size_t> pins{closed_bit};
        Publication publication;
    };
    struct State
    {
        std::array<Segment, SegmentCount> segments;
        // Includes pending joins. This cold bound keeps pin counts below closed_bit
        // even when all active readers converge on the same segment.
        alignas(byte_ring_cache_line_size) std::atomic<std::size_t> registrations{0};
        alignas(byte_ring_cache_line_size) std::array<std::byte, CapacityBytes> bytes;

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

    // An ordinal is segment-local. Even a zero-length message takes four bytes,
    // so neither the ordinal nor the offset can wrap within a segment.
    struct Position
    {
        std::size_t segment = 0;
        Offset offset = 0;
        Offset ordinal = 0;
    };

    static constexpr Offset ordinal_step(Offset length) noexcept
    {
        if constexpr (requires { Publication::ordinal_step(length); })
            return Publication::ordinal_step(length);
        else
            return 1;
    }

  public:
    class alignas(byte_ring_cache_line_size) Writer
    {
        friend class BasicSpmcByteRing;
        [[no_unique_address]] EndpointAccess access_;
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
            current.publication.seal(pos_.offset, pos_.ordinal);
            pos_ = {next, 0, 0};
            return true;
        }

      public:
        Writer(Writer &&) noexcept = default;
        Writer &operator=(Writer &&) noexcept = default;

        // fill must initialize the entire payload before returning.
        template <typename F>
            requires std::is_nothrow_invocable_v<F, std::span<std::byte>>
        [[nodiscard]] bool try_write(std::size_t size, F &&fill) noexcept
        {
            assert(state_);
            EndpointAccess::Guard guard(access_);
            if (size > max_record_size)
                return false;
            const auto length = static_cast<Offset>(size);
            const auto footprint = static_cast<Offset>(sizeof(Offset) + size);
            if (footprint > segment_size - pos_.offset && !advance_segment())
                return false;

            const auto start = pos_.offset;
            auto *header = state_->segment_base(pos_.segment) + start;
            std::memcpy(header, &length, sizeof(length));
            std::invoke(std::forward<F>(fill), std::span<std::byte>{header + sizeof(length), size});
            pos_.offset += footprint;
            state_->segments[pos_.segment].publication.publish(pos_.ordinal, start, pos_.offset);
            if constexpr (Publication::writer_tracks_ordinal)
                pos_.ordinal += ordinal_step(length);
            return true;
        }
    };

    class Subscriptions;
    class alignas(byte_ring_cache_line_size) Reader
    {
        friend class Subscriptions;
        [[no_unique_address]] EndpointAccess access_;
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
            const auto observed = current.publication.read(pos_.offset, pos_.ordinal);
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
            access_ = std::move(other.access_);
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
            access_.assert_idle();
            unpin();
        }
        void reset() noexcept
        {
            access_.assert_idle();
            unpin();
            state_.reset();
        }

        template <typename F>
            requires std::is_nothrow_invocable_v<F, std::span<const std::byte>>
        [[nodiscard]] bool try_consume(F &&consume) noexcept
        {
            assert(state_);
            EndpointAccess::Guard guard(access_);
            if (pos_.offset == readable_end_ && !refresh())
                return false;
            const auto *header = state_->segment_base(pos_.segment) + pos_.offset;
            const auto length = frame_length(header);
            assert(sizeof(length) + static_cast<std::size_t>(length) <= readable_end_ - pos_.offset);
            std::invoke(std::forward<F>(consume), std::span<const std::byte>{header + sizeof(length), length});
            pos_.offset += static_cast<Offset>(sizeof(length) + length);
            if constexpr (Publication::reader_tracks_ordinal)
                pos_.ordinal += ordinal_step(length);
            return true;
        }
    };

    class Subscriptions
    {
        friend class BasicSpmcByteRing;
        std::shared_ptr<State> state_;

        explicit Subscriptions(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}

      public:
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
                if constexpr (Publication::reader_tracks_ordinal)
                {
                    // Variable frame sizes prevent deriving the bank phase from a
                    // byte offset. Decode the acquired prefix only when joining.
                    const auto *base = state.segment_base(i);
                    for (Offset at = 0; at < pos.offset;)
                    {
                        const auto length = frame_length(base + at);
                        assert(sizeof(length) + static_cast<std::size_t>(length) <= pos.offset - at);
                        at += static_cast<Offset>(sizeof(length) + length);
                        pos.ordinal += ordinal_step(length);
                    }
                }
                return Reader{state_, pos};
            }

            state.registrations.fetch_sub(1, std::memory_order_relaxed);
            return std::nullopt;
        }
    };

    struct Endpoints
    {
        Writer writer;
        Subscriptions subscriptions;
    };

    [[nodiscard]] static Endpoints create()
    {
        auto state = std::make_shared_for_overwrite<State>();
        return {Writer{state}, Subscriptions{std::move(state)}};
    }
};
} // namespace bring::detail

namespace bring
{
// One writer and one thread per reader. Copyable Subscriptions handles may be
// used concurrently. Each successful subscription starts at a committed tail
// observed during registration and receives every subsequent record in order.
// A slow reader can prevent reuse. Retry failed operations with caller-chosen
// waiting. Callback spans expire on return. Do not reenter, move, reset or
// destroy an endpoint from its callback.
template <std::size_t CapacityBytes, std::size_t SegmentCount, std::size_t RecordsPerGroup = 8>
using TwoTierSpmcByteRing = detail::BasicSpmcByteRing<CapacityBytes, SegmentCount, detail::TwoTierBytePublication<RecordsPerGroup>>;

template <std::size_t CapacityBytes, std::size_t SegmentCount, std::size_t RecordsPerGroup = 8, std::size_t BankCount = 8>
using RecordBankedSpmcByteRing = detail::BasicSpmcByteRing<CapacityBytes, SegmentCount, detail::RecordBankedBytePublication<RecordsPerGroup, BankCount>>;
} // namespace bring
