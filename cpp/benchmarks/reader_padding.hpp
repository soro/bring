#pragma once

#if (defined(__GNUC__) || defined(__clang__)) && (defined(__i386__) || defined(__x86_64__) || defined(__aarch64__))
inline constexpr bool reader_padding_supported = true;
#else
inline constexpr bool reader_padding_supported = false;
#endif

// Client-side work after a successful read. Neither variant touches shared data.
template <unsigned Count> inline void reader_padding() noexcept
{
    static_assert(Count == 0 || Count == 16);
#if (defined(__GNUC__) || defined(__clang__)) && (defined(__i386__) || defined(__x86_64__) || defined(__aarch64__))
    if constexpr (Count == 16)
        asm volatile(".rept 16\n\tnop\n\t.endr");
#endif
}
