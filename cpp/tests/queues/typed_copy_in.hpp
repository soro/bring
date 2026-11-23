#pragma once

#include <gtest/gtest.h>
#include <span>
#include <type_traits>

namespace typed_copy_in
{
struct NontrivialCopyAssignment
{
    int value;

    explicit NontrivialCopyAssignment(int n) noexcept : value(n) {}
    NontrivialCopyAssignment(const NontrivialCopyAssignment &) = default;
    NontrivialCopyAssignment &operator=(const NontrivialCopyAssignment &other) noexcept
    {
        value = other.value;
        return *this;
    }
};
static_assert(std::is_trivially_copy_constructible_v<NontrivialCopyAssignment>);
static_assert(!std::is_trivially_copyable_v<NontrivialCopyAssignment>);

template <typename Writer, typename T>
concept CanWriteBatch = requires(Writer &writer, std::span<const T> values) { writer.write_batch(values); };

template <typename Writer, typename Reader> void check_scalar_copy(Writer &writer, Reader &reader)
{
    using Payload = NontrivialCopyAssignment;
    static_assert(!CanWriteBatch<Writer, Payload>);
    const Payload source{42};
    ASSERT_TRUE(writer.try_write(source));
    ASSERT_TRUE(reader.try_consume([](const Payload &value) noexcept { EXPECT_EQ(value.value, 42); }));
}
} // namespace typed_copy_in
