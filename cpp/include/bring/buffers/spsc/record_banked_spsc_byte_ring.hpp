#pragma once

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
#include <span>
#include <type_traits>
#include <utility>

namespace bring::detail
{
// All positions stored in a bank are complete frame ends within its segment.
template <std::size_t CapacityBytes, std::size_t SegmentCount, std::size_t RecordsPerBank, std::size_t BankCount, bool CacheSegmentBases>
class BasicSpscByteRing
{
    using Offset = std::uint32_t;
    static constexpr Offset open_segment = std::numeric_limits<Offset>::max();
    static constexpr std::size_t cache_line_size = 64;
    static_assert(SegmentCount >= 2 && std::has_single_bit(SegmentCount));
    static_assert(CapacityBytes % SegmentCount == 0);
    static_assert(std::has_single_bit(RecordsPerBank) && std::has_single_bit(BankCount));
    static_assert(std::atomic<Offset>::is_always_lock_free && std::atomic<std::size_t>::is_always_lock_free);

  public:
    static constexpr std::size_t segment_size = CapacityBytes / SegmentCount;
    static_assert(segment_size >= sizeof(Offset) && segment_size < open_segment);
    static constexpr std::size_t max_record_size = segment_size - sizeof(Offset);

  private:
    struct alignas(cache_line_size) Bank
    {
        std::atomic<Offset> end{0};
    };
    struct Segment
    {
        std::array<Bank, BankCount> banks;
        alignas(cache_line_size) std::atomic<Offset> sealed_end{open_segment};
    };
    struct State
    {
        std::array<Segment, SegmentCount> segments;
        alignas(cache_line_size) std::atomic<std::size_t> reader_segment{0};
        alignas(cache_line_size) std::array<std::byte, CapacityBytes> bytes;
    };

    // Each endpoint selects its own segment. Both bases remain valid for the
    // lifetime of the shared state, including after an endpoint changes hands.
    class SegmentAddress
    {
        struct Bases
        {
            std::byte *bytes;
            Segment *metadata;
        };
        struct Uncached {};
        [[no_unique_address]] std::conditional_t<CacheSegmentBases, Bases, Uncached> bases_;

      public:
        void select(State &state, std::size_t physical) noexcept
        {
            if constexpr (CacheSegmentBases)
                bases_ = {state.bytes.data() + physical * segment_size, &state.segments[physical]};
        }

        std::byte *bytes(State &state, std::size_t physical) const noexcept
        {
            if constexpr (CacheSegmentBases)
                return bases_.bytes;
            else
                return state.bytes.data() + physical * segment_size;
        }

        Segment &metadata(State &state, std::size_t physical) const noexcept
        {
            if constexpr (CacheSegmentBases)
                return *bases_.metadata;
            else
                return state.segments[physical];
        }
    };

    static constexpr std::size_t slot(std::size_t sequence) noexcept
    {
        return sequence & (SegmentCount - 1);
    }

    static constexpr std::size_t bank_index(Offset ordinal) noexcept
    {
        return (ordinal / RecordsPerBank) & (BankCount - 1);
    }

  public:
    class alignas(cache_line_size) Writer
    {
        friend class BasicSpscByteRing;
        std::shared_ptr<State> state_;
        std::size_t segment_ = 0;
        std::size_t segment_limit_ = SegmentCount; // Exclusive. Includes cached reader releases.
        Offset offset_ = 0;
        Offset ordinal_ = 0;
        [[no_unique_address]] SegmentAddress address_;

        explicit Writer(const std::shared_ptr<State> &state) noexcept : state_(state) { address_.select(*state_, 0); }

        bool advance_segment() noexcept
        {
            const auto next = segment_ + 1;
            if (next == segment_limit_)
            {
                segment_limit_ = state_->reader_segment.load(std::memory_order_acquire) + SegmentCount;
                if (next == segment_limit_)
                    return false;
            }
            // The credit covers all old reads of this physical segment. Clear all
            // banks, including ones the last visit had too few records to use.
            auto &successor = state_->segments[slot(next)];
            for (auto &bank : successor.banks)
                bank.end.store(0, std::memory_order_relaxed);
            successor.sealed_end.store(open_segment, std::memory_order_relaxed);
            // A reader crosses only after observing this seal. All successor
            // metadata is initialized even if the writer pauses in its fill.
            state_->segments[slot(segment_)].sealed_end.store(offset_, std::memory_order_release);
            segment_ = next;
            address_.select(*state_, slot(next));
            offset_ = 0;
            ordinal_ = 0;
            return true;
        }

      public:
        Writer(Writer &&) noexcept = default;
        Writer &operator=(Writer &&) noexcept = default;

        // fill initializes the entire span. Its borrow ends on return.
        template <typename F>
            requires std::is_nothrow_invocable_v<F, std::span<std::byte>>
        [[nodiscard]] bool try_write(std::size_t size, F &&fill) noexcept
        {
            assert(state_);
            if (size > max_record_size)
                return false;
            const auto length = static_cast<Offset>(size);
            const auto footprint = static_cast<Offset>(sizeof(Offset) + size);
            if (footprint > segment_size - offset_ && !advance_segment())
                return false;

            const auto physical = slot(segment_);
            auto *header = address_.bytes(*state_, physical) + offset_;
            const auto bank = bank_index(ordinal_);
            std::memcpy(header, &length, sizeof(length));
            std::invoke(std::forward<F>(fill), std::span<std::byte>{header + sizeof(length), size});
            offset_ += footprint;
            if constexpr (BankCount > 1)
                ++ordinal_;
            address_.metadata(*state_, physical).banks[bank].end.store(offset_, std::memory_order_release);
            return true;
        }

        // Copy one complete record. Source bytes must stay readable and stable
        // through the call and must not overlap the destination payload.
        [[nodiscard]] bool try_write(std::span<const std::byte> bytes) noexcept
        {
            return try_write(bytes.size(), [bytes](std::span<std::byte> out) noexcept
            {
                if (!bytes.empty())
                    std::memcpy(out.data(), bytes.data(), bytes.size());
            });
        }
    };

    class alignas(cache_line_size) Reader
    {
        friend class BasicSpscByteRing;
        std::shared_ptr<State> state_;
        std::size_t segment_ = 0;
        Offset offset_ = 0;
        Offset ordinal_ = 0;
        Offset readable_end_ = 0;
        [[no_unique_address]] SegmentAddress address_;

        explicit Reader(const std::shared_ptr<State> &state) noexcept : state_(state) { address_.select(*state_, 0); }

        bool refresh() noexcept
        {
            auto &current = address_.metadata(*state_, slot(segment_));
            const auto end = current.banks[bank_index(ordinal_)].end.load(std::memory_order_acquire);
            if (end > offset_)
            {
                readable_end_ = end;
                return true;
            }
            const auto sealed = current.sealed_end.load(std::memory_order_acquire);
            if (sealed == open_segment)
                return false;
            if (offset_ < sealed)
            {
                readable_end_ = sealed;
                return true;
            }

            // Every borrow in the old segment has ended. Relinquish it before
            // checking the successor; a sealed successor grants its whole prefix.
            ++segment_;
            state_->reader_segment.store(segment_, std::memory_order_release);
            offset_ = 0;
            ordinal_ = 0;
            auto &next = state_->segments[slot(segment_)];
            address_.select(*state_, slot(segment_));
            const auto next_seal = next.sealed_end.load(std::memory_order_acquire);
            readable_end_ = next_seal == open_segment ? next.banks[0].end.load(std::memory_order_acquire) : next_seal;
            return readable_end_ != 0;
        }

      public:
        Reader(Reader &&) noexcept = default;
        Reader &operator=(Reader &&) noexcept = default;

        template <typename F>
            requires std::is_nothrow_invocable_v<F, std::span<const std::byte>>
        [[nodiscard]] bool try_consume(F &&consume) noexcept
        {
            assert(state_);
            if (offset_ == readable_end_ && !refresh())
                return false;
            const auto *header = address_.bytes(*state_, slot(segment_)) + offset_;
            Offset length;
            std::memcpy(&length, header, sizeof(length));
            assert(sizeof(length) + static_cast<std::size_t>(length) <= readable_end_ - offset_);
            std::invoke(std::forward<F>(consume), std::span<const std::byte>{header + sizeof(length), length});
            offset_ += static_cast<Offset>(sizeof(length) + length);
            if constexpr (BankCount > 1)
                ++ordinal_;
            return true;
        }
    };

    struct Endpoints
    {
        Writer writer;
        Reader reader;
    };

    [[nodiscard]] static Endpoints create()
    {
        auto state = std::make_shared_for_overwrite<State>();
        return {Writer{state}, Reader{state}};
    }

    BasicSpscByteRing() = delete;
};
} // namespace bring::detail

namespace bring
{
// Each segment rotates through bank_count publication banks, advancing every
// records_per_bank records. Both settings must be powers of two.
struct RecordBanking
{
    std::size_t records_per_bank = 8;
    std::size_t bank_count = 8;
};

// Move-only endpoints, one thread per endpoint. Synchronize an idle handoff.
// Keep spans inside their callbacks. Wait until the callback finishes before
// using, moving, or destroying its endpoint.
template <std::size_t CapacityBytes, std::size_t SegmentCount, RecordBanking Banking = {}>
using RecordBankedSpscByteRing = detail::BasicSpscByteRing<CapacityBytes, SegmentCount, Banking.records_per_bank, Banking.bank_count, false>;

template <std::size_t CapacityBytes, std::size_t SegmentCount, RecordBanking Banking = {}>
using CachedRecordBankedSpscByteRing = detail::BasicSpscByteRing<CapacityBytes, SegmentCount, Banking.records_per_bank, Banking.bank_count, true>;
} // namespace bring
