#pragma once

#include <cstdint>
#include <cstring>
#include <gtest/gtest.h>
#include <type_traits>

namespace typed_copy_out
{
struct PaddedPayload
{
    std::uint32_t sequence = 0;
    char flag = 0;

    PaddedPayload() noexcept {}

    PaddedPayload(std::uint32_t value, char stamp) noexcept
    {
        // This constructor runs in a complete queue slot. Give its padding a
        // known value so an accidental byte copy reliably changes the guard.
        std::memset(static_cast<void *>(this), stamp, sizeof(*this));
        sequence = value;
    }
};
static_assert(std::is_trivially_copy_assignable_v<PaddedPayload>);

struct Destination : PaddedPayload
{
    char guard = 'Z';
};

struct NonAssignable
{
    const int value;
};
static_assert(std::is_trivially_copyable_v<NonAssignable>);
static_assert(!std::is_copy_assignable_v<NonAssignable>);

template <typename Reader, typename T>
concept CanRead = requires(Reader &reader, T &value) { reader.try_read(value); };

template <typename Writer, typename Reader, typename Result> void preserves_adjacent_member(Writer &writer, Reader &reader, Result success)
{
    // ABIs that reuse base tail padding can place guard within sizeof(PaddedPayload).
    Destination destination;
    PaddedPayload &base = destination;
    ASSERT_EQ(writer.try_emplace(42u, 'A'), success);
    ASSERT_EQ(reader.try_read(base), success);
    EXPECT_EQ(base.sequence, 42u);
    EXPECT_EQ(base.flag, 'A');
    EXPECT_EQ(destination.guard, 'Z');
}

template <typename Writer, typename Reader, typename Result> void borrows_nonassignable_payload(Writer &writer, Reader &reader, Result success)
{
    static_assert(!CanRead<Reader, NonAssignable>);
    ASSERT_EQ(writer.try_emplace(42), success);
    int observed = 0;
    ASSERT_EQ(reader.try_consume([&](const NonAssignable &value) noexcept { observed = value.value; }), success);
    EXPECT_EQ(observed, 42);
}
} // namespace typed_copy_out
