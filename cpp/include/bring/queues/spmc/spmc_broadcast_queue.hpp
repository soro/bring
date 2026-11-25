#pragma once

#include "bring/detail/batch_fill.hpp"
#include "bring/queues/queue_options.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <concepts>
#include <cstddef>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

namespace bring::detail
{

/// Factory and endpoint types exposed by bring::SpmcBroadcastQueue.
template <typename T, std::size_t Capacity, QueueOptions Geometry, std::unsigned_integral Counter = std::size_t>
class BasicSpmcBroadcastQueue
{
    static constexpr std::size_t reclamation_segments = Geometry.reclamation_segments;
    static constexpr std::size_t publication_block = Geometry.publication_block;
    static constexpr std::size_t cache_line_size = Geometry.cache_line_size;

    static_assert(std::is_object_v<T> && !std::is_array_v<T> && std::same_as<T, std::remove_cv_t<T>>);
    static_assert(std::is_trivially_destructible_v<T>, "Payload destruction is not tracked");
    static_assert(cache_line_size >= alignof(std::atomic<Counter>) && cache_line_size >= alignof(std::atomic<std::size_t>));
    static_assert(!std::same_as<Counter, bool> && std::atomic<Counter>::is_always_lock_free && std::atomic<std::size_t>::is_always_lock_free);
    static_assert(Capacity <= std::numeric_limits<Counter>::max() / 2);
    static_assert(Capacity <= std::numeric_limits<std::size_t>::max() / sizeof(T));

    static constexpr std::size_t segment_size = Capacity / reclamation_segments;
    static constexpr std::size_t closed_bit = std::size_t{1} << (std::numeric_limits<std::size_t>::digits - 1);

    struct alignas(cache_line_size) Cursor
    {
        std::atomic<Counter> value{0};
    };
    struct alignas(cache_line_size) Segment
    {
        // High bit closes new registration; low bits count existing pins.
        std::atomic<std::size_t> pins{closed_bit};
        Counter begin = 0; // Written while closed and empty, read only while pinned.
    };
    static_assert(sizeof(Cursor) == cache_line_size && sizeof(Segment) == cache_line_size);

    struct State
    {
        using PayloadArray = T[Capacity];
        static constexpr auto payload_alignment = std::align_val_t{std::max(cache_line_size, alignof(T))};
        Cursor published_tail;
        Cursor published_block_end;
        std::array<Segment, reclamation_segments> segments;
        // Cold count bounds all registrations, including ones still in progress.
        // The immutable allocation pointer shares this cold line. Endpoints
        // cache it, so ordinary data access never reads this line.
        alignas(cache_line_size) std::atomic<std::size_t> registrations{0};
        // operator new implicitly creates the array object and returns a pointer
        // to it ([intro.object]). Elements are constructed before publication.
        // Decay this typed array pointer, rather than recasting byte storage on
        // each access. Neither array construction nor reuse needs std::launder.
        PayloadArray *const payload = static_cast<PayloadArray *>(::operator new(sizeof(PayloadArray), payload_alignment));

        State()
        {
            segments[0].pins.store(0, std::memory_order_relaxed);
        }
        ~State()
        {
            ::operator delete(payload, payload_alignment);
        }
        State(const State &) = delete;
        State &operator=(const State &) = delete;

        void publish(Counter begin, std::size_t count) noexcept
        {
            const auto end = static_cast<Counter>(begin + count);
            published_tail.value.store(end, std::memory_order_release);
            if ((end & (publication_block - 1)) < count)
                published_block_end.value.store(static_cast<Counter>(end & ~(publication_block - 1)), std::memory_order_release);
        }

        bool refresh_publication(Counter pos, Counter &published) const noexcept
        {
            const auto boundary = published_block_end.value.load(std::memory_order_acquire);
            if (has_published_items(boundary, pos))
            {
                published = boundary;
                return true;
            }
            const auto tail = published_tail.value.load(std::memory_order_acquire);
            if (!has_published_items(tail, pos))
                return false;
            published = tail;
            return true;
        }

        void transfer_pin(std::size_t from, std::size_t to) noexcept
        {
            // The old pin protects the new segment until this handoff completes.
            segments[to].pins.fetch_add(1, std::memory_order_relaxed);
            segments[from].pins.fetch_sub(1, std::memory_order_release);
        }
    };
    static_assert(sizeof(State) == (reclamation_segments + 3) * cache_line_size);

    static constexpr std::size_t forward_distance(Counter end, Counter begin) noexcept
    {
        return static_cast<Counter>(end - begin);
    }
    static constexpr bool has_published_items(Counter end, Counter begin) noexcept
    {
        const auto count = forward_distance(end, begin);
        return count != 0 && count <= Capacity;
    }
    static constexpr std::size_t segment_index(Counter pos) noexcept
    {
        return (pos / segment_size) & (reclamation_segments - 1);
    }
    static constexpr bool byte_copyable = std::is_trivially_copyable_v<T> && std::is_trivially_copy_constructible_v<T>;

  public:
    /// Maximum number of payload slots.
    static constexpr std::size_t capacity = Capacity;
    /// Items per reader reclamation segment.
    static constexpr std::size_t reader_segment_size = segment_size;
    /// Items per publication block.
    static constexpr std::size_t publication_block_size = publication_block;
    /// Bytes reserved for shared control metadata.
    static constexpr std::size_t control_storage_bytes = (reclamation_segments + 3) * cache_line_size;
    BasicSpmcBroadcastQueue() = delete;

    /// Move-only producer.
    class alignas(cache_line_size) Writer
    {
        friend class BasicSpmcBroadcastQueue;
        std::shared_ptr<State> owner_;
        T *payload_;
        Counter pos_ = 0;
        Counter segment_end_ = static_cast<Counter>(segment_size);

        explicit Writer(std::shared_ptr<State> owner) noexcept : owner_(std::move(owner)), payload_(*owner_->payload) {}

        T *slot(Counter pos) const noexcept
        {
            return payload_ + (pos & (Capacity - 1));
        }

        bool prepare_write() noexcept
        {
            if (pos_ != segment_end_) [[likely]]
                return true;
            auto &state = *owner_;
            const auto next = segment_index(pos_);
            if (state.segments[next].pins.load(std::memory_order_acquire) != closed_bit)
                return false;

            // Closing admission is an RMW: a successful registration cannot be
            // missed by the next reuse. Existing readers may still enter closed
            // segments, but only with a protecting predecessor pin + publication.
            const auto previous = (next - 1) & (reclamation_segments - 1);
            state.segments[previous].pins.fetch_or(closed_bit, std::memory_order_acq_rel);
            state.segments[next].begin = pos_;
            state.segments[next].pins.store(0, std::memory_order_release);
            segment_end_ = static_cast<Counter>(segment_end_ + segment_size);
            return true;
        }

        void commit(State &state, Counter begin, std::size_t count) noexcept
        {
            pos_ = static_cast<Counter>(begin + count);
            state.publish(begin, count);
        }

        std::size_t writable_batch(std::size_t requested) noexcept
        {
            if (requested == 0 || !prepare_write())
                return 0;
            return std::min(requested, forward_distance(segment_end_, pos_));
        }

      public:
        Writer(const Writer &) = delete;
        Writer &operator=(const Writer &) = delete;
        Writer(Writer &&) noexcept = default;
        Writer &operator=(Writer &&) noexcept = default;

        /// Construct one item directly in an available slot. On failure no constructor runs.
        template <typename... Args>
            requires std::is_nothrow_constructible_v<T, Args...>
        [[nodiscard]] bool try_emplace(Args &&...args) noexcept
        {
            assert(owner_);
            if (!prepare_write())
                return false;
            const auto begin = pos_;
            auto &state = *owner_;
            std::construct_at(slot(begin), std::forward<Args>(args)...);
            commit(state, begin, 1);
            return true;
        }

        /// Publish a copy of one item. Requires trivial, nonthrowing copy construction.
        [[nodiscard]] bool try_write(const T &value) noexcept
            requires(std::is_trivially_copy_constructible_v<T> && std::is_nothrow_copy_constructible_v<T>)
        {
            return try_emplace(value);
        }

        /// Copy and publish a prefix within the current reclamation segment. Return the count copied.
        /// Requires trivial copyability and trivial copy construction.
        /// Supply live, initialized T objects with stable bytes and storage disjoint
        /// from the ring. Base subobjects and `[[no_unique_address]]` members are excluded.
        [[nodiscard]] std::size_t write_batch(std::span<const T> values) noexcept
            requires(byte_copyable)
        {
            assert(owner_);
            const auto count = writable_batch(values.size());
            if (count != 0)
            {
                const auto begin = pos_;
                auto &state = *owner_;
                std::memcpy(this->slot(begin), values.data(), count * sizeof(T));
                commit(state, begin, count);
            }
            return count;
        }

        /// Lend contiguous slots to fill in place. Initialize every offered element.
        /// Return the number published, or zero if no slots were offered.
        template <typename F>
            requires(std::is_trivially_default_constructible_v<T> && std::is_nothrow_invocable_v<F, std::span<T>>)
        [[nodiscard]] std::size_t produce_batch(std::size_t requested, F &&fill) noexcept
        {
            return produce_up_to(requested,
                                 [&](std::span<T> slots) noexcept
                                 {
                                     std::invoke(std::forward<F>(fill), std::span{slots});
                                     return slots.size();
                                 });
        }

        /// The callback borrows contiguous writable slots and returns the initialized
        /// prefix length. Zero or an out-of-range count publishes nothing.
        template <CountedBatchFill<T> F>
            requires std::is_trivially_default_constructible_v<T>
        [[nodiscard]] std::size_t produce_up_to(std::size_t requested, F &&fill) noexcept
        {
            assert(owner_);
            const auto offered = writable_batch(requested);
            if (offered == 0)
                return 0;

            const auto begin = pos_;
            auto &state = *owner_;
            auto *values = slot(begin);
            for (std::size_t i = 0; i < offered; ++i)
                ::new (static_cast<void *>(values + i)) T;
            const auto written = fill_prefix(std::span<T>{values, offered}, std::forward<F>(fill));
            if (written != 0)
                commit(state, begin, written);
            return written;
        }
    };

    class Subscriptions;
    /// Move-only subscriber. Destroying it releases its pin.
    class alignas(cache_line_size) Reader
    {
        friend class Subscriptions;
        std::shared_ptr<State> owner_;
        const T *payload_ = nullptr;
        Counter pos_ = 0;
        Counter published_ = 0; // Acquired publication end; may span multiple segments.
        Counter limit_ = 0;     // Readable end within the currently pinned segment.
        Counter segment_end_ = 0;

        Reader(std::shared_ptr<State> owner, Counter pos, Counter segment_end) noexcept
            : owner_(std::move(owner)), payload_(*owner_->payload), pos_(pos), published_(pos), limit_(pos), segment_end_(segment_end)
        {
        }

        const T *slot(Counter pos) const noexcept
        {
            return payload_ + (pos & (Capacity - 1));
        }

        std::size_t pinned_segment() const noexcept
        {
            return segment_index(static_cast<Counter>(segment_end_ - 1));
        }

        void unpin() noexcept
        {
            if (owner_)
            {
                owner_->segments[pinned_segment()].pins.fetch_sub(1, std::memory_order_release);
                owner_->registrations.fetch_sub(1, std::memory_order_relaxed);
            }
        }

        bool prepare_read() noexcept
        {
            if (pos_ != limit_) [[likely]]
                return true;
            if (pos_ == published_ && !owner_->refresh_publication(pos_, published_))
                return false;
            // Never pin an unwritten next segment: doing so could prevent the
            // producer from entering it. Keep the old pin while caught up.
            if (pos_ == segment_end_)
            {
                owner_->transfer_pin(pinned_segment(), segment_index(pos_));
                segment_end_ = static_cast<Counter>(segment_end_ + segment_size);
            }
            limit_ = static_cast<Counter>(pos_ + std::min(forward_distance(published_, pos_), forward_distance(segment_end_, pos_)));
            return true;
        }

      public:
        Reader() = default;
        Reader(const Reader &) = delete;
        Reader &operator=(const Reader &) = delete;
        Reader(Reader &&) noexcept = default;
        Reader &operator=(Reader &&other) noexcept
        {
            if (this != &other)
            {
                unpin();
                owner_ = std::move(other.owner_);
                payload_ = other.payload_;
                pos_ = other.pos_;
                published_ = other.published_;
                limit_ = other.limit_;
                segment_end_ = other.segment_end_;
            }
            return *this;
        }
        ~Reader()
        {
            unpin();
        }
        /// Unsubscribe and release the segment pin. The reader becomes inactive.
        void reset() noexcept
        {
            unpin();
            owner_.reset();
        }

        /// Borrow the next item for this callback. Return false when no item is available.
        template <typename F>
            requires std::is_nothrow_invocable_v<F, const T &>
        [[nodiscard]] bool try_consume(F &&consume) noexcept
        {
            assert(owner_);
            if (!prepare_read())
                return false;
            std::invoke(std::forward<F>(consume), *slot(pos_));
            pos_ = static_cast<Counter>(pos_ + 1);
            return true;
        }

        /// Assign the next item to an existing destination. Requires trivial, nonthrowing copy assignment.
        [[nodiscard]] bool try_read(T &value) noexcept
            requires(std::is_trivially_copy_assignable_v<T> && std::is_nothrow_copy_assignable_v<T>)
        {
            return try_consume([&value](const T &source) noexcept { value = source; });
        }

        /// Borrow up to the requested number of contiguous items and return the number consumed.
        /// An empty result skips the callback.
        template <typename F>
            requires std::is_nothrow_invocable_v<F, std::span<const T>>
        [[nodiscard]] std::size_t consume_batch(std::size_t requested, F &&consume) noexcept
        {
            assert(owner_);
            if (requested == 0 || !prepare_read())
                return 0;
            const auto count = std::min(requested, forward_distance(limit_, pos_));
            std::invoke(std::forward<F>(consume), std::span<const T>{slot(pos_), count});
            pos_ = static_cast<Counter>(pos_ + count);
            return count;
        }
    };

    /// Copyable registration handle. It can outlive the writer, and readers can
    /// outlive both. It never owns a reader pin itself.
    class Subscriptions
    {
        friend class BasicSpmcBroadcastQueue;
        std::shared_ptr<State> owner_;
        explicit Subscriptions(std::shared_ptr<State> owner) noexcept : owner_(std::move(owner)) {}

      public:
        /// Join at the committed tail observed during registration. An empty result permits retry.
        [[nodiscard]] std::optional<Reader> try_subscribe() const noexcept
        {
            assert(owner_);
            auto &state = *owner_;
            auto readers = state.registrations.load(std::memory_order_relaxed);
            if (readers == closed_bit - 1 || !state.registrations.compare_exchange_strong(readers, readers + 1, std::memory_order_relaxed))
                return std::nullopt;

            // One bounded scan, with one CAS attempt per segment. A stale CAS
            // may succeed in a newer incarnation, which is safe: begin and the
            // publication snapshot are obtained only AFTER acquiring the pin.
            for (std::size_t i = 0; i < reclamation_segments; ++i)
            {
                auto &segment = state.segments[i];
                auto pins = segment.pins.load(std::memory_order_relaxed);
                if ((pins & closed_bit) != 0 || !segment.pins.compare_exchange_strong(pins, pins + 1, std::memory_order_acquire, std::memory_order_relaxed))
                    continue;

                const auto begin = segment.begin;
                const auto tail = state.published_tail.value.load(std::memory_order_acquire);
                assert(forward_distance(tail, begin) <= Capacity);
                auto end = static_cast<Counter>(begin + segment_size);
                if (tail != begin)
                {
                    const auto last = static_cast<Counter>(tail - 1);
                    const auto target = segment_index(last);
                    if (target != i)
                        state.transfer_pin(i, target);
                    end = static_cast<Counter>((last & ~(segment_size - 1)) + segment_size);
                }
                // At a boundary protect the last PUBLISHED segment, not the
                // as-yet unwritten one. An opened but empty segment is already safe.
                return Reader{owner_, tail, end};
            }
            state.registrations.fetch_sub(1, std::memory_order_relaxed);
            return std::nullopt;
        }
    };

    /// Participants returned together by create().
    struct Endpoints
    {
        Writer writer; ///< Sole producer.
        Subscriptions subscriptions; ///< Copy this handle to admit more readers.
    };
    /// Allocate the backing ring and return its writer and a copyable subscription handle.
    [[nodiscard]] static Endpoints create()
    {
        auto state = std::make_shared<State>();
        return {Writer{state}, Subscriptions{std::move(state)}};
    }
};

} // namespace bring::detail

namespace bring
{

/// Single-producer broadcast queue. Each subscriber reads its entire suffix in order.
///
/// Keep each move-only endpoint on one thread at a time. Borrow references and
/// spans only inside their callbacks. Wait for a callback or constructor to
/// return before using, moving, resetting, or destroying its endpoint.
/// Subscription handles can register readers concurrently. A stalled reader can prevent reuse.
///
/// @tparam T Unqualified, non-array payload object type with a trivial destructor.
/// @tparam Capacity Number of slots, a power of two of at least two.
/// @tparam Options Publication, reclamation and cache-line settings from QueueOptions.
/// @see detail::BasicSpmcBroadcastQueue::create(), detail::BasicSpmcBroadcastQueue::Writer,
/// detail::BasicSpmcBroadcastQueue::Reader, detail::BasicSpmcBroadcastQueue::Subscriptions
template <typename T, std::size_t Capacity, QueueOptions Options = {}>
using SpmcBroadcastQueue = detail::BasicSpmcBroadcastQueue<T, Capacity, detail::resolve_queue_options<Capacity, Options, 8>()>;

} // namespace bring
