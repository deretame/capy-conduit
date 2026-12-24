#pragma once

#include <boost/capy/cond.hpp>
#include <boost/capy/error.hpp>

#include <string>
#include <system_error>
#include <type_traits>

namespace capy_conduit {

// Channel-specific error codes returned in boost::capy::results<...>.
// Cancellation uses boost::capy::error::canceled (matches boost::capy::cond::canceled).
enum class error {
    // Channel closed and drained (compares equal to boost::capy::cond::eof).
    closed = 1,
    // Broadcast receiver fell behind the ring buffer; cursor advanced to oldest retained item.
    lagged = 2,
};

namespace detail {

class error_category_impl final : public std::error_category {
  public:
    const char *name() const noexcept override { return "capy_conduit"; }

    std::string message(int ev) const override {
        switch (static_cast<error>(ev)) {
        case error::closed:
            return "channel closed";
        case error::lagged:
            return "broadcast receiver lagged";
        default:
            return "unknown capy_conduit error";
        }
    }

    bool equivalent(int ev, std::error_condition const &cond) const noexcept override {
        if (static_cast<error>(ev) == error::closed && cond == boost::capy::cond::eof) {
            return true;
        }
        return default_error_condition(ev) == cond;
    }
};

inline std::error_category const &error_category() noexcept {
    static const error_category_impl instance{};
    return instance;
}

} // namespace detail

inline std::error_code make_error_code(error ev) noexcept {
    return std::error_code{static_cast<std::underlying_type_t<error>>(ev),
                           detail::error_category()};
}

} // namespace capy_conduit

namespace std {
template <> struct is_error_code_enum<::capy_conduit::error> : std::true_type {};
} // namespace std
