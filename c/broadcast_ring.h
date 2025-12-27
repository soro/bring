#ifndef BROADCAST_RING_H
#define BROADCAST_RING_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <stdalign.h>
#include <assert.h>

/* =========================================================================
 * Platform Configuration
 * ========================================================================= */

#ifndef SBRB_CACHE_LINE
#define SBRB_CACHE_LINE 64
#endif

#if defined(__GNUC__) || defined(__clang__)
    #define SBRB_LIKELY(x)     __builtin_expect(!!(x), 1)
    #define SBRB_UNLIKELY(x)   __builtin_expect(!!(x), 0)
    #define SBRB_INLINE        static inline __attribute__((always_inline))
    #define SBRB_NOINLINE      __attribute__((noinline))
#else
    #define SBRB_LIKELY(x)     (x)
    #define SBRB_UNLIKELY(x)   (x)
    #define SBRB_INLINE        static inline
    #define SBRB_NOINLINE
#endif

// Protocol Sentinels (Headers are implicit offsets)
#define SBRB_HDR_WAIT 0ULL  // Reader: Stop, wait for writer
#define SBRB_HDR_PAD  1ULL  // Reader: Skip to start of next segment
#define SBRB_ALIGN    8ULL  // Alignment for uint64_t headers

/* =========================================================================
 * Generator Macro
 * 
 * Usage: SBRB_DEFINE(LogRing, 1024*1024, 16)
 * 
 * Creates: LogRing_t, LogRing_alloc, LogRing_poll, etc.
 * ========================================================================= */

#define SBRB_DEFINE(NAME, SIZE, SEGMENTS) \
    \
    _Static_assert(((SIZE) & ((SIZE) - 1)) == 0, "Size must be power of 2"); \
    _Static_assert(((SEGMENTS) & ((SEGMENTS) - 1)) == 0, "Segments must be power of 2"); \
    _Static_assert(((SIZE) % (SEGMENTS)) == 0, "Size must divide by Segments"); \
    \
    enum { \
        NAME##_SZ = (uint64_t)(SIZE), \
        NAME##_SEG_CNT = (uint32_t)(SEGMENTS), \
        NAME##_SEG_SZ = (uint64_t)((SIZE) / (SEGMENTS)), \
        NAME##_SEG_MASK = (uint32_t)((SEGMENTS) - 1) \
    }; \
    \
    /* --- Data Structures --- */ \
    \
    typedef struct { \
        atomic_uint_fast64_t reader_count; \
    } _Alignas(SBRB_CACHE_LINE) NAME##_Seg; \
    \
    typedef struct { \
        /* Shared State (Readers R/W, Writer R) */ \
        _Alignas(SBRB_CACHE_LINE) NAME##_Seg segments[NAME##_SEG_CNT]; \
        \
        /* Raw Buffer (Pointer allocated separately for strict alignment) */ \
        _Alignas(SBRB_CACHE_LINE) uint8_t* buffer; \
        \
        /* Writer State (Isolated) */ \
        _Alignas(SBRB_CACHE_LINE) struct { \
            uint64_t pos;           /* Current byte offset */ \
            uint64_t limit;         /* End of current segment */ \
            uint32_t seg_idx;       /* Current segment index */ \
            uint32_t generation;    /* Monotonic counter */ \
        } w; \
        \
        /* Join Metadata: [ Gen(32) | Seg(32) ] */ \
        _Alignas(SBRB_CACHE_LINE) atomic_uint_fast64_t join_meta; \
        \
    } _Alignas(SBRB_CACHE_LINE) NAME##_t; \
    \
    /* Handle returned to Writer */ \
    typedef struct { \
        void* ptr;              /* Pointer to write payload into */ \
        uint64_t _header_off;   /* Internal: offset to header */ \
        uint64_t _next_off;     /* Internal: value to write to header */ \
        bool success; \
    } NAME##_Ticket; \
    \
    /* Handle returned to Reader */ \
    typedef struct { \
        NAME##_t* ring; \
        uint64_t pos; \
        uint32_t active_seg; \
    } NAME##_Sub; \
    \
    /* Data View returned to Reader */ \
    typedef struct { \
        void* ptr; \
        size_t len; \
    } NAME##_Span; \
    \
    /* --- Helper Functions --- */ \
    \
    SBRB_INLINE uint64_t NAME##_align_up(uint64_t s) { \
        return (s + (SBRB_ALIGN - 1)) & ~(SBRB_ALIGN - 1); \
    } \
    \
    SBRB_INLINE void NAME##_store_u64(uint8_t* ptr, uint64_t val, memory_order ord) { \
        atomic_store_explicit((_Atomic uint64_t*)ptr, val, ord); \
    } \
    \
    SBRB_INLINE uint64_t NAME##_load_u64(const uint8_t* ptr, memory_order ord) { \
        return atomic_load_explicit((_Atomic uint64_t*)ptr, ord); \
    } \
    \
    /* --- Lifecycle --- */ \
    \
    static NAME##_t* NAME##_alloc(void) { \
        /* 1. Allocate Struct (Aligned) */ \
    #if defined(_MSC_VER) \
        NAME##_t* r = (NAME##_t*)_aligned_malloc(sizeof(NAME##_t), SBRB_CACHE_LINE); \
    #else \
        NAME##_t* r = (NAME##_t*)aligned_alloc(SBRB_CACHE_LINE, sizeof(NAME##_t)); \
    #endif \
        if (!r) return NULL; \
        memset(r, 0, sizeof(NAME##_t)); \
        \
        /* 2. Allocate Buffer (Aligned) */ \
    #if defined(_MSC_VER) \
        r->buffer = (uint8_t*)_aligned_malloc(NAME##_SZ, SBRB_CACHE_LINE); \
    #else \
        r->buffer = (uint8_t*)aligned_alloc(SBRB_CACHE_LINE, NAME##_SZ); \
    #endif \
        if (!r->buffer) { NAME##_free(r); return NULL; } \
        memset(r->buffer, 0, NAME##_SZ); \
        \
        /* 3. Initialize Atomics */ \
        for(int i=0; i<NAME##_SEG_CNT; ++i) atomic_init(&r->segments[i].reader_count, 0); \
        atomic_init(&r->join_meta, 0); \
        \
        /* 4. Init Writer (Owns Seg 0) */ \
        r->w.limit = NAME##_SEG_SZ; \
        return r; \
    } \
    \
    static void NAME##_free(NAME##_t* r) { \
        if (r) { \
    #if defined(_MSC_VER) \
            _aligned_free(r->buffer); \
            _aligned_free(r); \
    #else \
            free(r->buffer); \
            free(r); \
    #endif \
        } \
    } \
    \
    /* --- Writer Implementation --- */ \
    \
    SBRB_INLINE NAME##_Ticket NAME##_alloc_msg(NAME##_t* r, size_t size) { \
        NAME##_Ticket t = {0}; \
        uint64_t needed = sizeof(uint64_t) + NAME##_align_up(size); \
        \
        /* Use a retry loop (goto) to avoid recursion overhead on transition */ \
    retry_alloc:; \
        \
        /* 1. Check Capacity: Strict >= ensures we transition if we hit the limit exactly */ \
        if (SBRB_UNLIKELY(r->w.pos + needed >= r->w.limit)) { \
            \
            /* --- Cold Path: Segment Transition --- */ \
            uint32_t next_seg = (r->w.seg_idx + 1) & NAME##_SEG_MASK; \
            \
            /* Check Availability (Acquire) - Only check the NEW segment */ \
            if (atomic_load_explicit(&r->segments[next_seg].reader_count, memory_order_acquire) != 0) { \
                return t; /* Blocked / Full */ \
            } \
            \
            /* Commit PAD Header to current segment (if not exactly at boundary) */ \
            /* This tells readers to skip to the next segment */ \
            if (r->w.pos < r->w.limit) { \
                NAME##_store_u64(r->buffer + r->w.pos, SBRB_HDR_PAD, memory_order_release); \
            } \
            \
            /* Update Writer State */ \
            r->w.seg_idx = next_seg; \
            r->w.pos = (uint64_t)next_seg * NAME##_SEG_SZ; \
            r->w.limit = r->w.pos + NAME##_SEG_SZ; \
            \
            /* Handle Ring Wrap: Increment Generation if we wrapped to Seg 0 */ \
            if (next_seg == 0) { \
                r->w.pos = 0; \
                r->w.limit = NAME##_SEG_SZ; \
                r->w.generation++; \
            } \
            \
            /* LOOK-AHEAD BARRIER: Zero the first header of the new segment */ \
            /* Essential so readers don't see garbage from the previous lap */ \
            NAME##_store_u64(r->buffer + r->w.pos, SBRB_HDR_WAIT, memory_order_relaxed); \
            \
            /* Update Join Metadata (Release) - New readers join here */ \
            uint64_t new_meta = ((uint64_t)r->w.generation << 32) | r->w.seg_idx; \
            atomic_store_explicit(&r->join_meta, new_meta, memory_order_release); \
            \
            /* Retry allocation in the new segment */ \
            goto retry_alloc; \
        } \
        \
        /* --- Hot Path: Normal Allocation --- */ \
        uint64_t next_pos = r->w.pos + needed; \
        \
        /* LOOK-AHEAD BARRIER: Zero the *next* header before we point to it */ \
        /* Readers hitting next_pos will see 0 (WAIT) and stop */ \
        NAME##_store_u64(r->buffer + next_pos, SBRB_HDR_WAIT, memory_order_relaxed); \
        \
        t.ptr = (void*)(r->buffer + r->w.pos + sizeof(uint64_t)); \
        t._header_off = r->w.pos; \
        t._next_off = next_pos; \
        t.success = true; \
        \
        r->w.pos = next_pos; \
        return t; \
    } \
    \
    SBRB_INLINE void NAME##_commit(NAME##_t* r, NAME##_Ticket t) { \
        if (SBRB_LIKELY(t.success)) { \
            /* Release: Ensures payload is visible before the link is established */ \
            NAME##_store_u64(r->buffer + t._header_off, t._next_off, memory_order_release); \
        } \
    } \
    \
    /* --- Reader Implementation --- */ \
    \
    static NAME##_Sub NAME##_subscribe(NAME##_t* r) { \
        uint64_t snap_a, snap_b; \
        uint32_t seg; \
        \
        /* OCC Loop: Prevents joining a segment while it is being recycled */ \
        while (1) { \
            snap_a = atomic_load_explicit(&r->join_meta, memory_order_acquire); \
            seg = (uint32_t)(snap_a & 0xFFFFFFFF); \
            \
            /* Tentative Lock (SeqCst for StoreLoad barrier) */ \
            atomic_fetch_add_explicit(&r->segments[seg].reader_count, 1, memory_order_seq_cst); \
            \
            snap_b = atomic_load_explicit(&r->join_meta, memory_order_acquire); \
            \
            if (SBRB_LIKELY(snap_a == snap_b)) break; \
            \
            /* Undo and Retry */ \
            atomic_fetch_sub_explicit(&r->segments[seg].reader_count, 1, memory_order_release); \
        } \
        \
        NAME##_Sub sub = { \
            .ring = r, \
            .active_seg = seg, \
            .pos = (uint64_t)seg * NAME##_SEG_SZ \
        }; \
        return sub; \
    } \
    \
    static void NAME##_unsubscribe(NAME##_Sub* sub) { \
        if (sub->ring) { \
            atomic_fetch_sub_explicit(&sub->ring->segments[sub->active_seg].reader_count, 1, memory_order_release); \
            sub->ring = NULL; \
        } \
    } \
    \
    SBRB_NOINLINE static void NAME##_reader_transition(NAME##_Sub* sub, uint32_t next_seg) { \
        /* Hand-over-Hand Locking: Enter New -> Leave Old */ \
        atomic_fetch_add_explicit(&sub->ring->segments[next_seg].reader_count, 1, memory_order_relaxed); \
        atomic_fetch_sub_explicit(&sub->ring->segments[sub->active_seg].reader_count, 1, memory_order_acq_rel); \
        sub->active_seg = next_seg; \
    } \
    \
    /* Polls for data. Returns ptr and len. ptr==NULL if empty. */ \
    SBRB_INLINE NAME##_Span NAME##_poll(NAME##_Sub* sub) { \
        NAME##_Span ret = {0}; \
        if (!sub->ring) return ret; \
        \
    retry_poll:; \
        /* 1. Read Header (Implicit Next Pointer) */ \
        /* Acquire ensures payload visibility if header is valid */ \
        uint64_t next_off = NAME##_load_u64(sub->ring->buffer + sub->pos, memory_order_acquire); \
        \
        /* Case: WAIT (0) - End of Stream */ \
        if (next_off == SBRB_HDR_WAIT) return ret; \
        \
        /* Case: PAD (1) - Skip to Next Segment */ \
        if (SBRB_UNLIKELY(next_off == SBRB_HDR_PAD)) { \
            uint32_t next_seg = (sub->active_seg + 1) & NAME##_SEG_MASK; \
            NAME##_reader_transition(sub, next_seg); \
            \
            /* Reset Position to start of next segment */ \
            sub->pos = (uint64_t)next_seg * NAME##_SEG_SZ; \
            if (sub->pos == NAME##_SZ) sub->pos = 0; \
            \
            goto retry_poll; \
        } \
        \
        /* Case: Valid Data */ \
        ret.ptr = (void*)(sub->ring->buffer + sub->pos + sizeof(uint64_t)); \
        ret.len = (size_t)(next_off - sub->pos - sizeof(uint64_t)); \
        \
        /* Update position for next poll, but KEEP lock on current segment */ \
        /* The lock protects the data we just returned in 'ret' */ \
        sub->pos = next_off; \
        \
        return ret; \
    }

#endif // BROADCAST_RING_H
