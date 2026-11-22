#pragma once

#include "bring/spmc_byte_ring.hpp"

namespace bring::experimental
{
namespace detail
{
using bring::detail::ByteRingOffset;
using bring::detail::ByteRingSnapshot;
using bring::detail::byte_ring_cache_line_size;

template <std::size_t RecordsPerGroup, std::size_t BankCount> struct SealedBankPublication
{
    static_assert(std::has_single_bit(RecordsPerGroup) && std::has_single_bit(BankCount));
    static_assert(std::atomic<std::uint64_t>::is_always_lock_free);
    static constexpr bool writer_tracks_ordinal = BankCount > 1;
    static constexpr bool reader_tracks_ordinal = BankCount > 1;
    static constexpr std::uint64_t sealed_bit = std::uint64_t{1} << 32;

    struct alignas(byte_ring_cache_line_size) Bank
    {
        std::atomic<std::uint64_t> value{0};
    };
    std::array<Bank, BankCount> banks;

    static constexpr std::size_t bank_for(ByteRingOffset ordinal) noexcept
    {
        return (ordinal / RecordsPerGroup) & (BankCount - 1);
    }

    void reset() noexcept
    {
        for (auto &bank : banks)
            bank.value.store(0, std::memory_order_relaxed);
    }

    void publish(ByteRingOffset ordinal, ByteRingOffset /*start*/, ByteRingOffset end) noexcept
    {
        banks[bank_for(ordinal)].value.store(end, std::memory_order_release);
    }

    void seal(ByteRingOffset end, ByteRingOffset next_ordinal) noexcept
    {
        // A reader at the final byte already polls the bank of the first
        // unwritten record. An earlier reader on this bank can drain to end.
        banks[bank_for(next_ordinal)].value.store(sealed_bit | end, std::memory_order_release);
    }

    ByteRingOffset tail() const noexcept
    {
        ByteRingOffset end = 0;
        for (const auto &bank : banks)
            end = std::max(end, static_cast<ByteRingOffset>(bank.value.load(std::memory_order_acquire)));
        return end;
    }

    ByteRingSnapshot read(ByteRingOffset /*offset*/, ByteRingOffset ordinal) const noexcept
    {
        const auto value = banks[bank_for(ordinal)].value.load(std::memory_order_acquire);
        return {static_cast<ByteRingOffset>(value), (value & sealed_bit) != 0};
    }
};

// The next record's starting byte offset is known before its header is read.
// Retain the control's separate segment seal to isolate the choice of bank.
struct FoldedOffsetPublication : bring::detail::RecordBankedBytePublication<1, 8>
{
    using Base = bring::detail::RecordBankedBytePublication<1, 8>;
    static constexpr bool writer_tracks_ordinal = false;
    static constexpr bool reader_tracks_ordinal = false;

    static constexpr std::size_t bank_for_offset(ByteRingOffset start) noexcept
    {
        return ((start >> 6) ^ (start >> 10)) & 7u;
    }

    void publish(ByteRingOffset /*ordinal*/, ByteRingOffset start, ByteRingOffset end) noexcept
    {
        banks[bank_for_offset(start)].end.store(end, std::memory_order_release);
    }

    ByteRingSnapshot read(ByteRingOffset offset, ByteRingOffset /*ordinal*/) const noexcept
    {
        return Base::read(offset, static_cast<ByteRingOffset>(bank_for_offset(offset)));
    }
};

// Existing size-sensitive reference. Both endpoints advance by one for small
// frames and four for encoded frames of at least 128 bytes. Joins replay it.
struct SizeWeightedPublication : bring::detail::RecordBankedBytePublication<8, 8>
{
    static constexpr ByteRingOffset ordinal_step(ByteRingOffset length) noexcept
    {
        return length >= 128 - sizeof(ByteRingOffset) ? 4 : 1;
    }
};
} // namespace detail

template <std::size_t CapacityBytes, std::size_t SegmentCount, std::size_t RecordsPerGroup = 8, std::size_t BankCount = 8>
using SealedBankSpmcByteRing = bring::detail::BasicSpmcByteRing<CapacityBytes, SegmentCount,
    detail::SealedBankPublication<RecordsPerGroup, BankCount>>;

template <std::size_t CapacityBytes, std::size_t SegmentCount>
using FoldedOffsetSpmcByteRing = bring::detail::BasicSpmcByteRing<CapacityBytes, SegmentCount, detail::FoldedOffsetPublication>;

template <std::size_t CapacityBytes, std::size_t SegmentCount>
using SizeWeightedSpmcByteRing = bring::detail::BasicSpmcByteRing<CapacityBytes, SegmentCount, detail::SizeWeightedPublication>;
} // namespace bring::experimental
