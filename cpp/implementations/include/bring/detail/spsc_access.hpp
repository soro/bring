#pragma once

#include <cassert>

namespace bring::detail
{
// Callback borrows must not overlap another operation on the same endpoint.
// These checks, including their state, disappear in release builds.
class SpscAccess
{
#ifndef NDEBUG
    bool active_ = false;
#endif

  public:
    SpscAccess() = default;
    SpscAccess(const SpscAccess &) = delete;
    SpscAccess &operator=(const SpscAccess &) = delete;

    SpscAccess(SpscAccess &&other) noexcept
    {
        (void)other;
        assert(!other.active_);
    }
    SpscAccess &operator=(SpscAccess &&other) noexcept
    {
        (void)other;
        assert(!active_ && !other.active_);
        return *this;
    }
    ~SpscAccess()
    {
        assert(!active_);
    }

    class Guard
    {
#ifndef NDEBUG
        SpscAccess &access_;
#endif
      public:
        explicit Guard(SpscAccess &access) noexcept
#ifndef NDEBUG
            : access_(access)
#endif
        {
            (void)access;
            assert(!access.active_);
#ifndef NDEBUG
            access.active_ = true;
#endif
        }
        Guard(const Guard &) = delete;
        Guard &operator=(const Guard &) = delete;
        ~Guard()
        {
#ifndef NDEBUG
            access_.active_ = false;
#endif
        }
    };
};
} // namespace bring::detail
