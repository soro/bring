#pragma once

#include <cassert>

namespace bring::detail
{
// Callback borrows must not overlap another operation on the same endpoint.
// These checks, including their state, disappear in release builds.
class EndpointAccess
{
#ifndef NDEBUG
    bool active_ = false;
#endif

  public:
    void assert_idle() const noexcept
    {
        assert(!active_);
    }

    EndpointAccess() = default;
    EndpointAccess(const EndpointAccess &) = delete;
    EndpointAccess &operator=(const EndpointAccess &) = delete;

    EndpointAccess(EndpointAccess &&other) noexcept
    {
        other.assert_idle();
    }
    EndpointAccess &operator=(EndpointAccess &&other) noexcept
    {
        assert_idle();
        other.assert_idle();
        return *this;
    }
    ~EndpointAccess()
    {
        assert_idle();
    }

    class Guard
    {
#ifndef NDEBUG
        EndpointAccess &access_;
#endif
      public:
        explicit Guard(EndpointAccess &access) noexcept
#ifndef NDEBUG
            : access_(access)
#endif
        {
            access.assert_idle();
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
