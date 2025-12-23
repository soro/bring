#ifndef BROADCAST_QUEUE_H
#define BROADCAST_QUEUE_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <stdalign.h>
#include <assert.h>

/* =========================================================================
 * Platform & Compiler Configuration
 * ========================================================================= */

// Default cache line size (Standard for x86_64 and ARM64)
#ifndef SBQ_CACHE_LINE
#define SBQ_CACHE_LINE 64
#endif

// Compiler hints for Branch Prediction and Code Layout
#if defined(__GNUC__) || defined(__clang__)
    #define SBQ_LIKELY(x)     __builtin_expect(!!(x), 1)
    #define SBQ_UNLIKELY(x)   __builtin_expect(!!(x), 0)
    #define SBQ_FORCE_INLINE  static inline __attribute__((always_inline))
    #define SBQ_NOINLINE      __attribute__((noinline))
    #define SBQ_COLD          __attribute__((cold))
#else
    #define SBQ_LIKELY(x)     (x)
    #define SBQ_UNLIKELY(x)   (x)
    #define SBQ_FORCE_INLINE  static inline
    #define SBQ_NOINLINE
    #define SBQ_COLD
#endif

/* =========================================================================
 * The Queue Generator Macro
 *
 * Usage:
 *   SBQ_DEFINE(MyQ, struct MyData, 1024, 4)
 *
 * Parameters:
 *   NAME      : Prefix for generated types/functions (e.g., MarketQ)
 *   TYPE      : The payload data type (e.g., MarketTick)
 *   SIZE      : Total slots (Must be Power of 2)
 *   SEGMENTS  : Number of segments (Must be Power of 2)
 * ========================================================================= */

#define SBQ_DEFINE(NAME, TYPE, SIZE, SEGMENTS) \
    \
    _Static_assert(((SIZE) & ((SIZE) - 1)) == 0, "Queue Size must be power of 2"); \
    _Static_assert(((SEGMENTS) & ((SEGMENTS) - 1)) == 0, "Segments must be power of 2"); \
    _Static_assert((SIZE) >= (SEGMENTS), "Size must be >= Segments"); \
    \
    /* --- Constants --- */ \
    enum { \
        NAME##_SZ = (SIZE), \
        NAME##_SEG_CNT = (SEGMENTS), \
        NAME##_SEG_SZ = (SIZE) / (SEGMENTS), \
        NAME##_SEG_MASK = (SEGMENTS) - 1 \
    }; \
    \
    /* --- Data Structures --- */ \
    \
    /* Entry: Holds data + generation flag (Aligned to prevent false sharing between slots) */ \
    typedef struct { \
        atomic_uchar generation; \
        TYPE value; \
    } _Alignas(SBQ_CACHE_LINE) NAME##_Entry; \
    \
    /* Segment Meta: Tracks active readers in a segment */ \
    typedef struct { \
        atomic_uint_fast64_t reader_count; \
    } _Alignas(SBQ_CACHE_LINE) NAME##_SegMeta; \
    \
    /* Main Queue Structure */ \
    typedef struct { \
        /* Shared State (Read-Mostly / R-W by Readers) */ \
        _Alignas(SBQ_CACHE_LINE) NAME##_SegMeta segments[NAME##_SEG_CNT]; \
        _Alignas(SBQ_CACHE_LINE) NAME##_Entry values[NAME##_SZ]; \
        \
        /* Writer Local State (Isolated on its own cache line) */ \
        _Alignas(SBQ_CACHE_LINE) \
        uint32_t w_pos; \
        uint32_t w_next_boundary; \
        uint8_t w_gen; \
        uint8_t w_seg; \
        char _pad[SBQ_CACHE_LINE - sizeof(uint32_t)*2 - sizeof(uint8_t)*2]; \
        \
        /* Join Metadata (Written by Writer, Read by Subscribers) */ \
        /* Layout: [Gen(1) | Seg(15)] */ \
        _Alignas(SBQ_CACHE_LINE) atomic_uint_least16_t join_metadata; \
    } _Alignas(SBQ_CACHE_LINE) NAME##_t; \
    \
    /* Subscriber Handle */ \
    typedef struct { \
        NAME##_t* queue; \
        uint32_t r_pos; \
        uint32_t r_next_boundary; \
        uint8_t r_gen; \
        uint8_t r_seg; \
    } NAME##_Subscriber; \
    \
    /* Write Ticket (Transactional Handle) */ \
    typedef struct { \
        TYPE* ptr;             /* Pointer to write data into */ \
        NAME##_Entry* _entry;  /* Private: Entry pointer */ \
        uint8_t _gen;          /* Private: Gen to commit */ \
        bool success;          /* Check this before writing! */ \
    } NAME##_Ticket; \
    \
    /* --- Helper Utils --- */ \
    \
    SBQ_FORCE_INLINE uint16_t NAME##_pack(uint8_t gen, uint8_t seg) { \
        return (uint16_t)((gen << 8) | seg); \
    } \
    SBQ_FORCE_INLINE uint8_t NAME##_unpack_seg(uint16_t val) { return (uint8_t)(val & 0xFF); } \
    SBQ_FORCE_INLINE uint8_t NAME##_unpack_gen(uint16_t val) { return (uint8_t)((val >> 8) & 1); } \
    \
    /* --- Lifecycle --- */ \
    \
    /* Aligned Allocation */ \
    static NAME##_t* NAME##_alloc(void) { \
        /* Ensure size is multiple of alignment for C11 aligned_alloc */ \
        size_t size = sizeof(NAME##_t); \
        if (size % SBQ_CACHE_LINE != 0) size += (SBQ_CACHE_LINE - (size % SBQ_CACHE_LINE)); \
        NAME##_t* q = (NAME##_t*)aligned_alloc(SBQ_CACHE_LINE, size); \
        if (!q) return NULL; \
        \
        memset(q, 0, size); \
        for (int i = 0; i < NAME##_SEG_CNT; ++i) atomic_init(&q->segments[i].reader_count, 0); \
        /* Init entries to Gen 1 (Writer starts at 0) */ \
        for (int i = 0; i < NAME##_SZ; ++i) atomic_init(&q->values[i].generation, 1); \
        atomic_init(&q->join_metadata, NAME##_pack(0, 0)); \
        q->w_next_boundary = NAME##_SEG_SZ; \
        return q; \
    } \
    \
    static void NAME##_free(NAME##_t* q) { \
        free(q); \
    } \
    \
    /* --- Writer Implementation --- */ \
    \
    /* Cold Path: Segment Transition */ \
    SBQ_NOINLINE SBQ_COLD \
    static bool NAME##_writer_transition(NAME##_t* q) { \
        const uint8_t next_seg = (q->w_seg + 1) & NAME##_SEG_MASK; \
        \
        /* Check if next segment is free (Acquire matches Reader Release) */ \
        if (atomic_load_explicit(&q->segments[next_seg].reader_count, memory_order_acquire) != 0) { \
            return false; \
        } \
        \
        q->w_seg = next_seg; \
        q->w_next_boundary = (uint32_t)((next_seg + 1) * NAME##_SEG_SZ); \
        if (next_seg == NAME##_SEG_CNT - 1) q->w_next_boundary = NAME##_SZ; \
        \
        /* Branchless Wrap-Around */ \
        bool wrapped = (next_seg == 0); \
        q->w_gen ^= (uint8_t)wrapped; \
        /* if wrapped (1): mask = 0x00...00, pos becomes 0. if not (0): mask = 0xFF...FF */ \
        q->w_pos &= ~((uint32_t)-((int32_t)wrapped)); \
        \
        /* Publish State */ \
        atomic_store_explicit(&q->join_metadata, NAME##_pack(q->w_gen, q->w_seg), memory_order_release); \
        return true; \
    } \
    \
    /* Hot Path: Allocate Slot */ \
    SBQ_FORCE_INLINE NAME##_Ticket NAME##_alloc(NAME##_t* q) { \
        NAME##_Ticket t = {0}; \
        if (SBQ_UNLIKELY(q->w_pos == q->w_next_boundary)) { \
            if (!NAME##_writer_transition(q)) return t; \
        } \
        NAME##_Entry* e = &q->values[q->w_pos++]; \
        t.ptr = &e->value; \
        t._entry = e; \
        t._gen = q->w_gen; \
        t.success = true; \
        return t; \
    } \
    \
    /* Hot Path: Commit Slot */ \
    SBQ_FORCE_INLINE void NAME##_commit(NAME##_Ticket t) { \
        if (SBQ_LIKELY(t.success)) { \
            atomic_store_explicit(&t._entry->generation, t._gen, memory_order_release); \
        } \
    } \
    \
    /* --- Reader Implementation --- */ \
    \
    static NAME##_Subscriber NAME##_subscribe(NAME##_t* q) { \
        uint16_t snap_a, snap_b; \
        uint8_t seg; \
        /* Optimistic Concurrency Loop */ \
        while (true) { \
            snap_a = atomic_load_explicit(&q->join_metadata, memory_order_acquire); \
            seg = NAME##_unpack_seg(snap_a); \
            \
            /* SeqCst ensures this Store is visible before we Load JoinMeta again */ \
            atomic_fetch_add_explicit(&q->segments[seg].reader_count, 1, memory_order_seq_cst); \
            \
            snap_b = atomic_load_explicit(&q->join_metadata, memory_order_acquire); \
            if (SBQ_LIKELY(snap_a == snap_b)) break; \
            \
            /* Retry */ \
            atomic_fetch_sub_explicit(&q->segments[seg].reader_count, 1, memory_order_release); \
        } \
        NAME##_Subscriber sub; \
        sub.queue = q; \
        sub.r_gen = NAME##_unpack_gen(snap_a); \
        sub.r_seg = seg; \
        sub.r_pos = (uint32_t)seg * NAME##_SEG_SZ; \
        sub.r_next_boundary = (uint32_t)(seg + 1) * NAME##_SEG_SZ; \
        if (seg == NAME##_SEG_CNT - 1) sub.r_next_boundary = NAME##_SZ; \
        return sub; \
    } \
    \
    static void NAME##_unsubscribe(NAME##_Subscriber* sub) { \
        if (sub->queue) { \
            atomic_fetch_sub_explicit(&sub->queue->segments[sub->r_seg].reader_count, 1, memory_order_release); \
            sub->queue = NULL; \
        } \
    } \
    \
    /* Cold Path: Reader Segment Transition */ \
    SBQ_NOINLINE SBQ_COLD \
    static void NAME##_reader_transition(NAME##_Subscriber* sub) { \
        /* Branchless Wrap */ \
        bool wrapped = (sub->r_pos == NAME##_SZ); \
        sub->r_gen ^= (uint8_t)wrapped; \
        sub->r_pos &= ~((uint32_t)-((int32_t)wrapped)); \
        \
        uint8_t prev = sub->r_seg; \
        uint8_t next = (prev + 1) & NAME##_SEG_MASK; \
        \
        /* Hand-Over-Hand Locking */ \
        atomic_fetch_add_explicit(&sub->queue->segments[next].reader_count, 1, memory_order_relaxed); \
        atomic_fetch_sub_explicit(&sub->queue->segments[prev].reader_count, 1, memory_order_acq_rel); \
        \
        sub->r_seg = next; \
        sub->r_next_boundary = (uint32_t)(next + 1) * NAME##_SEG_SZ; \
        if (next == NAME##_SEG_CNT - 1) sub->r_next_boundary = NAME##_SZ; \
    } \
    \

    SBQ_FORCE_INLINE TYPE* NAME##_poll(NAME##_Subscriber* sub) {
        // 1. Structural Check: USE A BRANCH
        // Reason: The stride is perfectly predictable.
        // A branch allows the CPU to speculatively prefetch the NEXT slot
        // while this check is still executing. Branchless would block that prefetch.
        if (SBQ_UNLIKELY(sub->r_pos == sub->r_next_boundary)) {
            NAME##_reader_transition(sub); // Outlined cold path
        }

        NAME##_Entry* e = &sub->queue->values[sub->r_pos];
        uint8_t gen = atomic_load_explicit(&e->generation, memory_order_acquire);

        // 2. Data Readiness: USE BRANCHLESS
        // Reason: When waiting for data, the branch predictor will aggressively
        // predict "Not Ready". When data arrives, it will mispredict and flush
        // the pipeline (~20 cycles). Branchless avoids this "Wake-Up" latency spike.

        bool ready = (gen == sub->r_gen);
        // Create mask: 0xFF...FF if ready, 0x00...00 if not
        uintptr_t mask = -((intptr_t)ready);
        // Conditionally advance position (ALU dependency is acceptable here to avoid flush)
        sub->r_pos += (1 & (uint32_t)mask);

        // Conditionally return valid pointer or NULL
        return (TYPE*)((uintptr_t)&e->value & mask);
    }

#endif // BROADCAST_QUEUE_H
