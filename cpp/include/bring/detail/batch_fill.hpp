#pragma once

#include <concepts>
#include <cstddef>
#include <functional>
#include <span>
#include <type_traits>
#include <utility>

namespace bring::detail
{
template <typename F, typename T>
concept FullBatchCallback = std::is_nothrow_invocable_v<F, std::span<T>> && std::is_void_v<std::invoke_result_t<F, std::span<T>>>;

template <typename F, typename T>
concept CountedBatchFill = std::is_nothrow_invocable_v<F, std::span<T>> && std::integral<std::invoke_result_t<F, std::span<T>>> &&
                          !std::same_as<std::remove_cv_t<std::invoke_result_t<F, std::span<T>>>, bool>;

template <typename T, CountedBatchFill<T> F> std::size_t fill_prefix(std::span<T> slots, F &&fill) noexcept
{
    // Check in a width that can represent the callback's count before narrowing.
    using Count = std::make_unsigned_t<std::common_type_t<std::invoke_result_t<F, std::span<T>>, std::size_t>>;
    const auto filled = static_cast<Count>(std::invoke(std::forward<F>(fill), std::span{slots}));
    return filled <= slots.size() ? static_cast<std::size_t>(filled) : 0;
}
} // namespace bring::detail
