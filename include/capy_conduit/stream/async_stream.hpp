#pragma once

#include <capy_conduit/channel_concepts.hpp>
#include <capy_conduit/channels/oneshot.hpp>
#include <capy_conduit/error.hpp>

#include <boost/capy/concept/context_awaitable.hpp>
#include <boost/capy/concept/executor.hpp>
#include <boost/capy/cond.hpp>
#include <boost/capy/error.hpp>
#include <boost/capy/ex/await_context.hpp>
#include <boost/capy/ex/run_async.hpp>
#include <boost/capy/ex/this_coro.hpp>
#include <boost/capy/results.hpp>
#include <boost/capy/task.hpp>
#include <boost/capy/when_all.hpp>
#include <boost/capy/when_any.hpp>

#include <concepts>
#include <coroutine>
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

// Coroutine-native composable async streams for Boost.Capy.
//
// An `async_stream` is any movable object with a `value_type` alias and a
// `next()` member returning a `boost::capy::ContextAwaitable` that resolves to
// `boost::capy::results<std::optional<value_type>>`:
//   !ec, val engaged            - next item in the stream
//   ec == capy_conduit::error::closed (== boost::capy::cond::eof) - end of stream
//   ec == boost::capy::error::canceled (== boost::capy::cond::canceled) - pull canceled
//   other ec                    - stream-specific error (e.g. broadcast error::lagged)
//
// All capy-conduit channel receivers (`mpsc::Receiver`, `mpsc::LockfreeReceiver`,
// `broadcast::Receiver`, `watch::Receiver`) satisfy `async_stream` directly.
//
// Pipelines compose left-to-right with `operator|`:
//
//   auto [ec, total] = co_await (
//       capy_conduit::from_vector(std::vector<int>{1, 2, 3, 4, 5, 6})
//       | capy_conduit::async_map([](int v) { return v * 2; })
//       | capy_conduit::async_filter([](int v) { return v > 4; })
//       | capy_conduit::async_take(3)
//       | capy_conduit::async_fold(0, std::plus<>{}));

namespace capy_conduit {

template <class S> using stream_value_t = typename std::remove_cvref_t<S>::value_type;

namespace detail {

struct NextFn {
    template <class S>
    constexpr auto operator()(S &stream) const noexcept(noexcept(stream.next()))
        -> decltype(stream.next()) {
        return stream.next();
    }
};

} // namespace detail

inline constexpr detail::NextFn next{};

template <class S>
concept async_stream =
    channel_value<stream_value_t<S>> && std::movable<std::remove_cvref_t<S>> &&
    requires(std::remove_cvref_t<S> &stream) {
        { next(stream) } -> boost::capy::ContextAwaitable;
        requires std::same_as<
            std::remove_cvref_t<boost::capy::awaitable_result_t<decltype(next(stream))>>,
            boost::capy::results<std::optional<stream_value_t<S>>>>;
    };

template <class A>
concept stream_adaptor = requires { typename std::remove_cvref_t<A>::stream_adaptor_tag; };

template <async_stream S, stream_adaptor A> auto operator|(S &&stream, A &&adaptor) {
    return std::forward<A>(adaptor)(std::forward<S>(stream));
}

namespace detail {

// Zero-allocation immediate ContextAwaitable that honors stop_token cancellation.
template <channel_value T> class ReadyStreamAwaiter {
  public:
    ReadyStreamAwaiter(std::error_code ec, std::optional<T> value) noexcept
        : ec_(ec), value_(std::move(value)) {}

    ReadyStreamAwaiter(const ReadyStreamAwaiter &) = delete;
    ReadyStreamAwaiter &operator=(const ReadyStreamAwaiter &) = delete;
    ReadyStreamAwaiter(ReadyStreamAwaiter &&) noexcept = default;
    ReadyStreamAwaiter &operator=(ReadyStreamAwaiter &&) = delete;

    bool await_ready() const noexcept { return false; }

    bool await_suspend(std::coroutine_handle<>,
                       boost::capy::await_context const *env) noexcept {
        if (env->stop_token.stop_requested()) {
            ec_ = boost::capy::make_error_code(boost::capy::error::canceled);
            value_.reset();
        }
        return false;
    }

    [[nodiscard]] boost::capy::results<std::optional<T>> await_resume() noexcept {
        return {ec_, std::move(value_)};
    }

  private:
    std::error_code ec_;
    std::optional<T> value_;
};

template <class R> struct invoke_unwrapped_result {
    using type = std::remove_cvref_t<R>;
};

template <boost::capy::ContextAwaitable R> struct invoke_unwrapped_result<R> {
    using type = std::remove_cvref_t<boost::capy::awaitable_result_t<R>>;
};

template <class R> using invoke_unwrapped_result_t = typename invoke_unwrapped_result<R>::type;

template <class Fn, class... Args> struct StreamClosure {
    using stream_adaptor_tag = void;
    std::tuple<Args...> args;

    template <async_stream S> auto operator()(S &&stream) && {
        return std::apply(
            [&](Args &...a) { return Fn{}(std::forward<S>(stream), std::move(a)...); }, args);
    }

    template <async_stream S> auto operator()(S &&stream) const & {
        return std::apply(
            [&](const Args &...a) { return Fn{}(std::forward<S>(stream), a...); }, args);
    }
};

} // namespace detail

// ---------------------------------------------------------------------------
// Sources: empty, once, from_vector, from_oneshot
// ---------------------------------------------------------------------------

template <channel_value T> class EmptyStream {
  public:
    using value_type = T;

    detail::ReadyStreamAwaiter<T> next() noexcept {
        return {make_error_code(error::closed), std::nullopt};
    }
};

template <channel_value T> EmptyStream<T> empty() noexcept { return {}; }

template <channel_value T> class OnceStream {
  public:
    using value_type = T;

    class Awaiter {
      public:
        explicit Awaiter(OnceStream *owner) noexcept : owner_(owner) {}
        Awaiter(const Awaiter &) = delete;
        Awaiter &operator=(const Awaiter &) = delete;
        Awaiter(Awaiter &&) noexcept = default;
        Awaiter &operator=(Awaiter &&) = delete;

        bool await_ready() const noexcept { return false; }

        bool await_suspend(std::coroutine_handle<>,
                           boost::capy::await_context const *env) noexcept {
            if (env->stop_token.stop_requested()) {
                ec_ = boost::capy::make_error_code(boost::capy::error::canceled);
                return false;
            }
            if (owner_ != nullptr && owner_->value_.has_value()) {
                value_.emplace(std::move(*owner_->value_));
                owner_->value_.reset();
                return false;
            }
            ec_ = make_error_code(error::closed);
            return false;
        }

        [[nodiscard]] boost::capy::results<std::optional<T>> await_resume() noexcept {
            return {ec_, std::move(value_)};
        }

      private:
        OnceStream *owner_;
        std::error_code ec_;
        std::optional<T> value_;
    };

    explicit OnceStream(T value) : value_(std::move(value)) {}

    Awaiter next() noexcept { return Awaiter{this}; }

  private:
    std::optional<T> value_;
};

template <channel_value T> OnceStream<T> once(T value) { return OnceStream<T>(std::move(value)); }

template <channel_value T> class FromVectorStream {
  public:
    using value_type = T;

    class Awaiter {
      public:
        explicit Awaiter(FromVectorStream *owner) noexcept : owner_(owner) {}
        Awaiter(const Awaiter &) = delete;
        Awaiter &operator=(const Awaiter &) = delete;
        Awaiter(Awaiter &&) noexcept = default;
        Awaiter &operator=(Awaiter &&) = delete;

        bool await_ready() const noexcept { return false; }

        bool await_suspend(std::coroutine_handle<>,
                           boost::capy::await_context const *env) noexcept {
            if (env->stop_token.stop_requested()) {
                ec_ = boost::capy::make_error_code(boost::capy::error::canceled);
                return false;
            }
            if (owner_ != nullptr && owner_->index_ < owner_->values_.size()) {
                value_.emplace(std::move(owner_->values_[owner_->index_++]));
                return false;
            }
            ec_ = make_error_code(error::closed);
            return false;
        }

        [[nodiscard]] boost::capy::results<std::optional<T>> await_resume() noexcept {
            return {ec_, std::move(value_)};
        }

      private:
        FromVectorStream *owner_;
        std::error_code ec_;
        std::optional<T> value_;
    };

    explicit FromVectorStream(std::vector<T> values) : values_(std::move(values)) {}

    Awaiter next() noexcept { return Awaiter{this}; }

  private:
    std::vector<T> values_;
    std::size_t index_{0};
};

template <channel_value T> FromVectorStream<T> from_vector(std::vector<T> values) {
    return FromVectorStream<T>(std::move(values));
}

template <channel_value T> class OneshotStream {
  public:
    using value_type = T;

    explicit OneshotStream(oneshot::Receiver<T> rx) noexcept : rx_(std::move(rx)) {}

    boost::capy::task<boost::capy::results<std::optional<T>>> next() {
        if (done_) {
            co_return {make_error_code(error::closed), std::nullopt};
        }
        done_ = true;
        co_return co_await std::move(rx_);
    }

  private:
    oneshot::Receiver<T> rx_;
    bool done_{false};
};

template <channel_value T> OneshotStream<T> from_oneshot(oneshot::Receiver<T> rx) noexcept {
    return OneshotStream<T>(std::move(rx));
}

// ---------------------------------------------------------------------------
// Adaptors: async_map, async_filter, async_take, async_take_while,
//           async_skip, async_skip_while, async_scan, async_flat_map,
//           async_zip, merge, async_merge
// ---------------------------------------------------------------------------

template <async_stream S, class F> class MapStream {
    using In = stream_value_t<S>;
    using RawOut = std::invoke_result_t<F &, In &&>;

  public:
    using value_type = detail::invoke_unwrapped_result_t<RawOut>;

    MapStream(S upstream, F func) : upstream_(std::move(upstream)), func_(std::move(func)) {}

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        auto [ec, val] = co_await upstream_.next();
        if (ec || !val.has_value()) {
            co_return {ec, std::nullopt};
        }
        if constexpr (boost::capy::ContextAwaitable<RawOut>) {
            value_type mapped = co_await func_(std::move(*val));
            co_return {std::error_code{}, std::optional<value_type>(std::move(mapped))};
        } else {
            co_return {std::error_code{},
                       std::optional<value_type>(func_(std::move(*val)))};
        }
    }

  private:
    S upstream_;
    F func_;
};

struct AsyncMapFn {
    template <async_stream S, class F> auto operator()(S stream, F func) const {
        return MapStream<std::decay_t<S>, std::decay_t<F>>(std::move(stream), std::move(func));
    }

    template <class F> auto operator()(F func) const {
        return detail::StreamClosure<AsyncMapFn, std::decay_t<F>>{
            std::tuple<std::decay_t<F>>(std::move(func))};
    }
};

inline constexpr AsyncMapFn async_map{};

template <async_stream S, class Pred> class FilterStream {
  public:
    using value_type = stream_value_t<S>;

    FilterStream(S upstream, Pred pred)
        : upstream_(std::move(upstream)), pred_(std::move(pred)) {}

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        for (;;) {
            auto [ec, val] = co_await upstream_.next();
            if (ec || !val.has_value()) {
                co_return {ec, std::nullopt};
            }
            using PredRes = std::invoke_result_t<Pred &, const value_type &>;
            bool keep = false;
            if constexpr (boost::capy::ContextAwaitable<PredRes>) {
                keep = static_cast<bool>(co_await pred_(std::as_const(*val)));
            } else {
                keep = static_cast<bool>(pred_(std::as_const(*val)));
            }
            if (keep) {
                co_return {std::error_code{}, std::move(val)};
            }
        }
    }

  private:
    S upstream_;
    Pred pred_;
};

struct AsyncFilterFn {
    template <async_stream S, class Pred> auto operator()(S stream, Pred pred) const {
        return FilterStream<std::decay_t<S>, std::decay_t<Pred>>(std::move(stream),
                                                                 std::move(pred));
    }

    template <class Pred> auto operator()(Pred pred) const {
        return detail::StreamClosure<AsyncFilterFn, std::decay_t<Pred>>{
            std::tuple<std::decay_t<Pred>>(std::move(pred))};
    }
};

inline constexpr AsyncFilterFn async_filter{};

template <async_stream S> class TakeStream {
  public:
    using value_type = stream_value_t<S>;

    TakeStream(S upstream, std::size_t remaining)
        : upstream_(std::move(upstream)), remaining_(remaining) {}

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        if (remaining_ == 0) {
            co_return {make_error_code(error::closed), std::nullopt};
        }
        auto [ec, val] = co_await upstream_.next();
        if (ec || !val.has_value()) {
            co_return {ec, std::nullopt};
        }
        --remaining_;
        co_return {std::error_code{}, std::move(val)};
    }

  private:
    S upstream_;
    std::size_t remaining_;
};

struct AsyncTakeFn {
    template <async_stream S> auto operator()(S stream, std::size_t n) const {
        return TakeStream<std::decay_t<S>>(std::move(stream), n);
    }

    auto operator()(std::size_t n) const {
        return detail::StreamClosure<AsyncTakeFn, std::size_t>{std::tuple<std::size_t>(n)};
    }
};

inline constexpr AsyncTakeFn async_take{};

template <async_stream S, class Pred> class TakeWhileStream {
  public:
    using value_type = stream_value_t<S>;

    TakeWhileStream(S upstream, Pred pred)
        : upstream_(std::move(upstream)), pred_(std::move(pred)) {}

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        if (done_) {
            co_return {make_error_code(error::closed), std::nullopt};
        }
        auto [ec, val] = co_await upstream_.next();
        if (ec || !val.has_value()) {
            if (ec == error::closed) {
                done_ = true;
            }
            co_return {ec, std::nullopt};
        }
        using PredRes = std::invoke_result_t<Pred &, const value_type &>;
        bool keep = false;
        if constexpr (boost::capy::ContextAwaitable<PredRes>) {
            keep = static_cast<bool>(co_await pred_(std::as_const(*val)));
        } else {
            keep = static_cast<bool>(pred_(std::as_const(*val)));
        }
        if (!keep) {
            done_ = true;
            co_return {make_error_code(error::closed), std::nullopt};
        }
        co_return {std::error_code{}, std::move(val)};
    }

  private:
    S upstream_;
    Pred pred_;
    bool done_{false};
};

struct AsyncTakeWhileFn {
    template <async_stream S, class Pred> auto operator()(S stream, Pred pred) const {
        return TakeWhileStream<std::decay_t<S>, std::decay_t<Pred>>(std::move(stream),
                                                                    std::move(pred));
    }

    template <class Pred> auto operator()(Pred pred) const {
        return detail::StreamClosure<AsyncTakeWhileFn, std::decay_t<Pred>>{
            std::tuple<std::decay_t<Pred>>(std::move(pred))};
    }
};

inline constexpr AsyncTakeWhileFn async_take_while{};

template <async_stream S> class SkipStream {
  public:
    using value_type = stream_value_t<S>;

    SkipStream(S upstream, std::size_t to_skip)
        : upstream_(std::move(upstream)), to_skip_(to_skip) {}

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        while (to_skip_ > 0) {
            auto [ec, val] = co_await upstream_.next();
            if (ec || !val.has_value()) {
                co_return {ec, std::nullopt};
            }
            --to_skip_;
        }
        co_return co_await upstream_.next();
    }

  private:
    S upstream_;
    std::size_t to_skip_;
};

struct AsyncSkipFn {
    template <async_stream S> auto operator()(S stream, std::size_t n) const {
        return SkipStream<std::decay_t<S>>(std::move(stream), n);
    }

    auto operator()(std::size_t n) const {
        return detail::StreamClosure<AsyncSkipFn, std::size_t>{std::tuple<std::size_t>(n)};
    }
};

inline constexpr AsyncSkipFn async_skip{};

template <async_stream S, class Pred> class SkipWhileStream {
  public:
    using value_type = stream_value_t<S>;

    SkipWhileStream(S upstream, Pred pred)
        : upstream_(std::move(upstream)), pred_(std::move(pred)) {}

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        while (skipping_) {
            auto [ec, val] = co_await upstream_.next();
            if (ec || !val.has_value()) {
                co_return {ec, std::nullopt};
            }
            using PredRes = std::invoke_result_t<Pred &, const value_type &>;
            bool skip = false;
            if constexpr (boost::capy::ContextAwaitable<PredRes>) {
                skip = static_cast<bool>(co_await pred_(std::as_const(*val)));
            } else {
                skip = static_cast<bool>(pred_(std::as_const(*val)));
            }
            if (!skip) {
                skipping_ = false;
                co_return {std::error_code{}, std::move(val)};
            }
        }
        co_return co_await upstream_.next();
    }

  private:
    S upstream_;
    Pred pred_;
    bool skipping_{true};
};

struct AsyncSkipWhileFn {
    template <async_stream S, class Pred> auto operator()(S stream, Pred pred) const {
        return SkipWhileStream<std::decay_t<S>, std::decay_t<Pred>>(std::move(stream),
                                                                    std::move(pred));
    }

    template <class Pred> auto operator()(Pred pred) const {
        return detail::StreamClosure<AsyncSkipWhileFn, std::decay_t<Pred>>{
            std::tuple<std::decay_t<Pred>>(std::move(pred))};
    }
};

inline constexpr AsyncSkipWhileFn async_skip_while{};

template <async_stream S, class Acc, class F> class ScanStream {
  public:
    using value_type = Acc;

    ScanStream(S upstream, Acc init, F func)
        : upstream_(std::move(upstream)), acc_(std::move(init)), func_(std::move(func)) {}

    boost::capy::task<boost::capy::results<std::optional<Acc>>> next() {
        auto [ec, val] = co_await upstream_.next();
        if (ec || !val.has_value()) {
            co_return {ec, std::nullopt};
        }
        using StepRes = std::invoke_result_t<F &, Acc &&, stream_value_t<S> &&>;
        if constexpr (boost::capy::ContextAwaitable<StepRes>) {
            acc_ = co_await func_(std::move(acc_), std::move(*val));
        } else {
            acc_ = func_(std::move(acc_), std::move(*val));
        }
        co_return {std::error_code{}, std::optional<Acc>(acc_)};
    }

  private:
    S upstream_;
    Acc acc_;
    F func_;
};

struct AsyncScanFn {
    template <async_stream S, class Acc, class F>
    auto operator()(S stream, Acc init, F func) const {
        return ScanStream<std::decay_t<S>, std::decay_t<Acc>, std::decay_t<F>>(
            std::move(stream), std::move(init), std::move(func));
    }

    template <class Acc, class F> auto operator()(Acc init, F func) const {
        return detail::StreamClosure<AsyncScanFn, std::decay_t<Acc>, std::decay_t<F>>{
            std::tuple<std::decay_t<Acc>, std::decay_t<F>>(std::move(init), std::move(func))};
    }
};

inline constexpr AsyncScanFn async_scan{};

template <async_stream S, class F> class FlatMapStream {
    using In = stream_value_t<S>;
    using RawInner = std::invoke_result_t<F &, In &&>;
    using InnerStream = detail::invoke_unwrapped_result_t<RawInner>;
    static_assert(async_stream<InnerStream>,
                  "async_flat_map callable must return an async_stream (or awaitable yielding one)");

  public:
    using value_type = stream_value_t<InnerStream>;

    FlatMapStream(S upstream, F func)
        : upstream_(std::move(upstream)), func_(std::move(func)) {}

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        for (;;) {
            if (current_.has_value()) {
                auto [ec, val] = co_await current_->next();
                if (!ec && val.has_value()) {
                    co_return {std::error_code{}, std::move(val)};
                }
                if (ec == error::closed) {
                    current_.reset();
                    continue;
                }
                co_return {ec, std::nullopt};
            }

            auto [ec, val] = co_await upstream_.next();
            if (ec || !val.has_value()) {
                co_return {ec, std::nullopt};
            }
            if constexpr (boost::capy::ContextAwaitable<RawInner>) {
                current_.emplace(co_await func_(std::move(*val)));
            } else {
                current_.emplace(func_(std::move(*val)));
            }
        }
    }

  private:
    S upstream_;
    F func_;
    std::optional<InnerStream> current_;
};

struct AsyncFlatMapFn {
    template <async_stream S, class F> auto operator()(S stream, F func) const {
        return FlatMapStream<std::decay_t<S>, std::decay_t<F>>(std::move(stream), std::move(func));
    }

    template <class F> auto operator()(F func) const {
        return detail::StreamClosure<AsyncFlatMapFn, std::decay_t<F>>{
            std::tuple<std::decay_t<F>>(std::move(func))};
    }
};

inline constexpr AsyncFlatMapFn async_flat_map{};

template <async_stream S1, async_stream S2> class ZipStream {
    using T1 = stream_value_t<S1>;
    using T2 = stream_value_t<S2>;

  public:
    using value_type = std::pair<T1, T2>;

    ZipStream(S1 s1, S2 s2) : s1_(std::move(s1)), s2_(std::move(s2)) {}

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        if (done_) {
            co_return {make_error_code(error::closed), std::nullopt};
        }
        auto [ec, v1, v2] = co_await boost::capy::when_all(s1_.next(), s2_.next());
        if (ec || !v1.has_value() || !v2.has_value()) {
            if (ec == error::closed) {
                done_ = true;
            }
            co_return {ec ? ec : make_error_code(error::closed), std::nullopt};
        }
        co_return {std::error_code{},
                   std::optional<value_type>(std::in_place, std::move(*v1), std::move(*v2))};
    }

  private:
    S1 s1_;
    S2 s2_;
    bool done_{false};
};

struct AsyncZipFn {
    template <async_stream S1, async_stream S2> auto operator()(S1 s1, S2 s2) const {
        return ZipStream<std::decay_t<S1>, std::decay_t<S2>>(std::move(s1), std::move(s2));
    }
};

inline constexpr AsyncZipFn async_zip{};

// Deterministic fair round-robin merge of two streams of the same value_type.
template <async_stream S1, async_stream S2>
    requires std::same_as<stream_value_t<S1>, stream_value_t<S2>>
class MergeStream {
  public:
    using value_type = stream_value_t<S1>;

    MergeStream(S1 s1, S2 s2) : s1_(std::move(s1)), s2_(std::move(s2)) {}

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        for (;;) {
            if (done1_ && done2_) {
                co_return {make_error_code(error::closed), std::nullopt};
            }
            bool pick_first = !done1_ && (done2_ || turn_ == 0);
            turn_ = 1 - turn_;
            if (pick_first) {
                auto [ec, val] = co_await s1_.next();
                if (ec == error::closed) {
                    done1_ = true;
                    continue;
                }
                co_return {ec, std::move(val)};
            } else {
                auto [ec, val] = co_await s2_.next();
                if (ec == error::closed) {
                    done2_ = true;
                    continue;
                }
                co_return {ec, std::move(val)};
            }
        }
    }

  private:
    S1 s1_;
    S2 s2_;
    bool done1_{false};
    bool done2_{false};
    int turn_{0};
};

struct MergeFn {
    template <async_stream S1, async_stream S2>
        requires std::same_as<stream_value_t<S1>, stream_value_t<S2>>
    auto operator()(S1 s1, S2 s2) const {
        return MergeStream<std::decay_t<S1>, std::decay_t<S2>>(std::move(s1), std::move(s2));
    }
};

inline constexpr MergeFn merge{};

// True concurrent lossless fan-in over N homogeneous streams using boost::capy::when_any.
// Any non-winning stream that already dequeued an item before cancellation stores it
// in its per-slot pending buffer so zero items are ever dropped.
template <async_stream S> class AsyncMergeStream {
  public:
    using value_type = stream_value_t<S>;

    explicit AsyncMergeStream(std::vector<S> sources) {
        slots_.reserve(sources.size());
        for (auto &src : sources) {
            slots_.push_back(Slot{std::move(src)});
        }
    }

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        for (;;) {
            const std::size_t n = slots_.size();
            if (n == 0) {
                co_return {make_error_code(error::closed), std::nullopt};
            }

            // Fast path: drain any already-buffered item or error in round-robin order.
            std::size_t active_count = 0;
            for (std::size_t offset = 0; offset < n; ++offset) {
                const std::size_t idx = (cursor_ + offset) % n;
                auto &slot = slots_[idx];
                if (slot.pending.has_value()) {
                    cursor_ = (idx + 1) % n;
                    std::optional<value_type> out(std::move(*slot.pending));
                    slot.pending.reset();
                    co_return {std::error_code{}, std::move(out)};
                }
                if (slot.pending_error) {
                    cursor_ = (idx + 1) % n;
                    auto err = std::exchange(slot.pending_error, std::error_code{});
                    co_return {err, std::nullopt};
                }
                if (!slot.closed) {
                    ++active_count;
                }
            }

            if (active_count == 0) {
                co_return {make_error_code(error::closed), std::nullopt};
            }

            std::vector<std::size_t> active_indices;
            active_indices.reserve(active_count);
            std::vector<boost::capy::task<boost::capy::results<>>> tasks;
            tasks.reserve(active_count);

            for (std::size_t offset = 0; offset < n; ++offset) {
                const std::size_t idx = (cursor_ + offset) % n;
                if (!slots_[idx].closed) {
                    active_indices.push_back(idx);
                    tasks.push_back(pull_slot(slots_[idx]));
                }
            }

            auto race = co_await boost::capy::when_any(std::move(tasks));
            if (race.index() == 0) {
                auto ec = std::get<0>(race);
                if ((co_await boost::capy::this_coro::stop_token).stop_requested()) {
                    co_return {boost::capy::make_error_code(boost::capy::error::canceled),
                               std::nullopt};
                }
                bool any_open = false;
                for (auto &slot : slots_) {
                    if (slot.pending.has_value() || slot.pending_error || !slot.closed) {
                        any_open = true;
                        break;
                    }
                }
                if (!any_open) {
                    co_return {make_error_code(error::closed), std::nullopt};
                }
                co_return {ec, std::nullopt};
            }

            const std::size_t win_slot = active_indices[std::get<1>(race)];
            cursor_ = (win_slot + 1) % n;
            auto &winner = slots_[win_slot];
            if (winner.pending.has_value()) {
                std::optional<value_type> out(std::move(*winner.pending));
                winner.pending.reset();
                co_return {std::error_code{}, std::move(out)};
            }
            if (winner.pending_error) {
                auto err = std::exchange(winner.pending_error, std::error_code{});
                co_return {err, std::nullopt};
            }
        }
    }

  private:
    struct Slot {
        S stream;
        std::optional<value_type> pending;
        std::error_code pending_error;
        bool closed{false};
    };

    static boost::capy::task<boost::capy::results<>> pull_slot(Slot &slot) {
        auto [ec, val] = co_await slot.stream.next();
        if (!ec && val.has_value()) {
            slot.pending.emplace(std::move(*val));
            co_return {std::error_code{}};
        }
        if (ec == error::closed) {
            slot.closed = true;
            co_return {ec};
        }
        if (ec == boost::capy::cond::canceled) {
            co_return {ec};
        }
        // Surface non-closed, non-canceled errors (e.g. broadcast::lagged) immediately.
        slot.pending_error = ec;
        co_return {std::error_code{}};
    }

    std::vector<Slot> slots_;
    std::size_t cursor_{0};
};

struct AsyncMergeFn {
    template <async_stream S> auto operator()(std::vector<S> sources) const {
        return AsyncMergeStream<std::decay_t<S>>(std::move(sources));
    }
};

inline constexpr AsyncMergeFn async_merge{};

// ---------------------------------------------------------------------------
// Consumers: async_for_each, async_fold, collect, count, first
// All support both direct calls and `stream | consumer(...)` piping.
// ---------------------------------------------------------------------------

struct AsyncForEachFn {
    template <async_stream S, class F>
    boost::capy::task<boost::capy::results<>> operator()(S stream, F func) const {
        for (;;) {
            auto [ec, val] = co_await stream.next();
            if (ec == error::closed) {
                co_return {std::error_code{}};
            }
            if (ec || !val.has_value()) {
                co_return {ec};
            }
            using Res = std::invoke_result_t<F &, stream_value_t<S> &&>;
            if constexpr (boost::capy::ContextAwaitable<Res>) {
                co_await func(std::move(*val));
            } else {
                func(std::move(*val));
            }
        }
    }

    template <class F> auto operator()(F func) const {
        return detail::StreamClosure<AsyncForEachFn, std::decay_t<F>>{
            std::tuple<std::decay_t<F>>(std::move(func))};
    }
};

inline constexpr AsyncForEachFn async_for_each{};

struct AsyncFoldFn {
    template <async_stream S, class Acc, class F>
    boost::capy::task<boost::capy::results<Acc>> operator()(S stream, Acc init, F func) const {
        Acc acc = std::move(init);
        for (;;) {
            auto [ec, val] = co_await stream.next();
            if (ec == error::closed) {
                co_return {std::error_code{}, std::move(acc)};
            }
            if (ec || !val.has_value()) {
                co_return {ec, std::move(acc)};
            }
            using Res = std::invoke_result_t<F &, Acc &&, stream_value_t<S> &&>;
            if constexpr (boost::capy::ContextAwaitable<Res>) {
                acc = co_await func(std::move(acc), std::move(*val));
            } else {
                acc = func(std::move(acc), std::move(*val));
            }
        }
    }

    template <class Acc, class F> auto operator()(Acc init, F func) const {
        return detail::StreamClosure<AsyncFoldFn, std::decay_t<Acc>, std::decay_t<F>>{
            std::tuple<std::decay_t<Acc>, std::decay_t<F>>(std::move(init), std::move(func))};
    }
};

inline constexpr AsyncFoldFn async_fold{};

struct CollectFn {
    template <async_stream S>
    boost::capy::task<boost::capy::results<std::vector<stream_value_t<S>>>>
    operator()(S stream) const {
        std::vector<stream_value_t<S>> out;
        for (;;) {
            auto [ec, val] = co_await stream.next();
            if (ec == error::closed) {
                co_return {std::error_code{}, std::move(out)};
            }
            if (ec || !val.has_value()) {
                co_return {ec, std::move(out)};
            }
            out.push_back(std::move(*val));
        }
    }

    auto operator()() const noexcept { return detail::StreamClosure<CollectFn>{}; }
};

inline constexpr CollectFn collect{};

struct CountFn {
    template <async_stream S>
    boost::capy::task<boost::capy::results<std::size_t>> operator()(S stream) const {
        std::size_t n = 0;
        for (;;) {
            auto [ec, val] = co_await stream.next();
            if (ec == error::closed) {
                co_return {std::error_code{}, n};
            }
            if (ec || !val.has_value()) {
                co_return {ec, n};
            }
            ++n;
        }
    }

    auto operator()() const noexcept { return detail::StreamClosure<CountFn>{}; }
};

inline constexpr CountFn count{};

struct FirstFn {
    template <async_stream S>
    boost::capy::task<boost::capy::results<std::optional<stream_value_t<S>>>>
    operator()(S stream) const {
        auto [ec, val] = co_await stream.next();
        if (ec == error::closed) {
            co_return {std::error_code{}, std::nullopt};
        }
        if (ec) {
            co_return {ec, std::nullopt};
        }
        co_return {std::error_code{}, std::move(val)};
    }

    auto operator()() const noexcept { return detail::StreamClosure<FirstFn>{}; }
};

inline constexpr FirstFn first{};

// ---------------------------------------------------------------------------
// Push-based subscription on a Boost.Capy executor
// ---------------------------------------------------------------------------

class Subscription {
  public:
    Subscription() = default;

    Subscription(std::stop_source stop_src, oneshot::Receiver<bool> done_rx) noexcept
        : stop_src_(std::move(stop_src)), done_rx_(std::move(done_rx)) {}

    Subscription(const Subscription &) = delete;
    Subscription &operator=(const Subscription &) = delete;
    Subscription(Subscription &&) noexcept = default;
    Subscription &operator=(Subscription &&) noexcept = default;

    void cancel() noexcept { stop_src_.request_stop(); }

    bool is_done() const noexcept { return done_rx_.is_ready(); }

    // Await completion of the background subscription task.
    boost::capy::task<boost::capy::results<>> wait() {
        auto [ec, done] = co_await done_rx_.recv();
        (void)done;
        if (ec == error::closed) {
            co_return {std::error_code{}};
        }
        co_return {ec};
    }

    boost::capy::task<boost::capy::results<>> on_empty() { return wait(); }

  private:
    std::stop_source stop_src_;
    oneshot::Receiver<bool> done_rx_;
};

namespace detail {

struct NoopDone {
    void operator()() const noexcept {}
};

struct NoopError {
    void operator()(std::error_code) const noexcept {}
    void operator()(std::exception_ptr) const noexcept {}
};

template <async_stream S, class OnNext, class OnDone, class OnError>
boost::capy::task<> run_subscription(S stream, OnNext on_next, OnDone on_done, OnError on_error,
                                     oneshot::Sender<bool> done_tx) {
    try {
        for (;;) {
            auto [ec, val] = co_await stream.next();
            if (ec == error::closed) {
                on_done();
                break;
            }
            if (ec) {
                if constexpr (std::invocable<OnError &, std::error_code>) {
                    on_error(ec);
                }
                break;
            }
            if (val.has_value()) {
                using Res = std::invoke_result_t<OnNext &, stream_value_t<S> &&>;
                if constexpr (boost::capy::ContextAwaitable<Res>) {
                    co_await on_next(std::move(*val));
                } else {
                    on_next(std::move(*val));
                }
            }
        }
    } catch (...) {
        if constexpr (std::invocable<OnError &, std::exception_ptr>) {
            on_error(std::current_exception());
        }
    }
    done_tx.send(true);
}

} // namespace detail

template <boost::capy::Executor Ex, async_stream S, class OnNext,
          class OnDone = detail::NoopDone, class OnError = detail::NoopError>
Subscription subscribe(Ex ex, S stream, OnNext on_next, OnDone on_done = {},
                       OnError on_error = {}) {
    auto [done_tx, done_rx] = oneshot::channel<bool>();
    std::stop_source stop_src;
    boost::capy::run_async(std::move(ex), stop_src.get_token())(detail::run_subscription(
        std::move(stream), std::move(on_next), std::move(on_done), std::move(on_error),
        std::move(done_tx)));
    return Subscription(std::move(stop_src), std::move(done_rx));
}

// ---------------------------------------------------------------------------
// Type erasure: AnyAsyncStream<T> & erase_stream()
// ---------------------------------------------------------------------------

template <channel_value T> class AnyAsyncStream {
    struct Concept {
        virtual ~Concept() = default;
        virtual boost::capy::task<boost::capy::results<std::optional<T>>> next() = 0;
    };

    template <async_stream S> struct Model final : Concept {
        S stream;
        explicit Model(S s) : stream(std::move(s)) {}
        boost::capy::task<boost::capy::results<std::optional<T>>> next() override {
            co_return co_await stream.next();
        }
    };

  public:
    using value_type = T;

    AnyAsyncStream() = default;

    template <async_stream S>
        requires (!std::same_as<std::decay_t<S>, AnyAsyncStream> &&
                  std::same_as<stream_value_t<S>, T>)
    explicit AnyAsyncStream(S &&stream)
        : impl_(std::make_unique<Model<std::decay_t<S>>>(std::forward<S>(stream))) {}

    AnyAsyncStream(const AnyAsyncStream &) = delete;
    AnyAsyncStream &operator=(const AnyAsyncStream &) = delete;
    AnyAsyncStream(AnyAsyncStream &&) noexcept = default;
    AnyAsyncStream &operator=(AnyAsyncStream &&) noexcept = default;

    explicit operator bool() const noexcept { return static_cast<bool>(impl_); }

    boost::capy::task<boost::capy::results<std::optional<T>>> next() {
        if (!impl_) {
            co_return {make_error_code(error::closed), std::nullopt};
        }
        co_return co_await impl_->next();
    }

  private:
    std::unique_ptr<Concept> impl_;
};

template <async_stream S> AnyAsyncStream<stream_value_t<S>> erase_stream(S &&stream) {
    return AnyAsyncStream<stream_value_t<S>>(std::forward<S>(stream));
}

template <channel_value T> AnyAsyncStream<T> erase_stream(AnyAsyncStream<T> &&stream) noexcept {
    return std::move(stream);
}

// ---------------------------------------------------------------------------
// StreamMap<T, Key>: concurrent lossless multiplexer of named heterogeneous streams
// ---------------------------------------------------------------------------

template <channel_value T, class Key = std::string> class StreamMap {
  public:
    using key_type = Key;
    using mapped_type = T;
    using value_type = std::pair<Key, T>;

    StreamMap() = default;
    StreamMap(const StreamMap &) = delete;
    StreamMap &operator=(const StreamMap &) = delete;
    StreamMap(StreamMap &&) noexcept = default;
    StreamMap &operator=(StreamMap &&) noexcept = default;

    template <async_stream S>
        requires std::same_as<stream_value_t<S>, T>
    void insert(Key key, S &&stream) {
        auto erased = erase_stream(std::forward<S>(stream));
        for (auto &entry : entries_) {
            if (entry.key == key) {
                entry.stream = std::move(erased);
                entry.pending.reset();
                entry.pending_error = {};
                entry.closed = false;
                return;
            }
        }
        entries_.push_back(Entry{std::move(key), std::move(erased), std::nullopt, {}, false});
    }

    bool remove(const Key &key) {
        for (auto it = entries_.begin(); it != entries_.end(); ++it) {
            if (it->key == key) {
                entries_.erase(it);
                if (!entries_.empty()) {
                    cursor_ %= entries_.size();
                } else {
                    cursor_ = 0;
                }
                return true;
            }
        }
        return false;
    }

    bool contains(const Key &key) const {
        for (const auto &entry : entries_) {
            if (entry.key == key) {
                return true;
            }
        }
        return false;
    }

    std::size_t size() const noexcept { return entries_.size(); }
    bool empty() const noexcept { return entries_.empty(); }
    void clear() noexcept {
        entries_.clear();
        cursor_ = 0;
    }

    boost::capy::task<boost::capy::results<std::optional<value_type>>> next() {
        for (;;) {
            prune_closed();
            const std::size_t n = entries_.size();
            if (n == 0) {
                co_return {make_error_code(error::closed), std::nullopt};
            }

            // Fast path: drain any already-buffered item or error in round-robin order.
            for (std::size_t offset = 0; offset < n; ++offset) {
                const std::size_t idx = (cursor_ + offset) % n;
                auto &entry = entries_[idx];
                if (entry.pending.has_value()) {
                    cursor_ = (idx + 1) % n;
                    std::optional<value_type> out(
                        std::in_place, entry.key, std::move(*entry.pending));
                    entry.pending.reset();
                    co_return {std::error_code{}, std::move(out)};
                }
                if (entry.pending_error) {
                    cursor_ = (idx + 1) % n;
                    auto err = std::exchange(entry.pending_error, std::error_code{});
                    co_return {err, std::nullopt};
                }
            }

            std::vector<std::size_t> active_indices;
            active_indices.reserve(n);
            std::vector<boost::capy::task<boost::capy::results<>>> tasks;
            tasks.reserve(n);

            for (std::size_t offset = 0; offset < n; ++offset) {
                const std::size_t idx = (cursor_ + offset) % n;
                active_indices.push_back(idx);
                tasks.push_back(pull_entry(entries_[idx]));
            }

            auto race = co_await boost::capy::when_any(std::move(tasks));
            if (race.index() == 0) {
                auto ec = std::get<0>(race);
                prune_closed();
                if ((co_await boost::capy::this_coro::stop_token).stop_requested()) {
                    co_return {boost::capy::make_error_code(boost::capy::error::canceled),
                               std::nullopt};
                }
                if (entries_.empty()) {
                    co_return {make_error_code(error::closed), std::nullopt};
                }
                co_return {ec, std::nullopt};
            }

            const std::size_t win_idx = active_indices[std::get<1>(race)];
            cursor_ = (win_idx + 1) % n;
            auto &winner = entries_[win_idx];
            if (winner.pending.has_value()) {
                std::optional<value_type> out(
                    std::in_place, winner.key, std::move(*winner.pending));
                winner.pending.reset();
                prune_closed();
                co_return {std::error_code{}, std::move(out)};
            }
            if (winner.pending_error) {
                auto err = std::exchange(winner.pending_error, std::error_code{});
                prune_closed();
                co_return {err, std::nullopt};
            }
        }
    }

  private:
    struct Entry {
        Key key;
        AnyAsyncStream<T> stream;
        std::optional<T> pending;
        std::error_code pending_error;
        bool closed{false};
    };

    static boost::capy::task<boost::capy::results<>> pull_entry(Entry &entry) {
        auto [ec, val] = co_await entry.stream.next();
        if (!ec && val.has_value()) {
            entry.pending.emplace(std::move(*val));
            co_return {std::error_code{}};
        }
        if (ec == error::closed) {
            entry.closed = true;
            co_return {ec};
        }
        if (ec == boost::capy::cond::canceled) {
            co_return {ec};
        }
        entry.pending_error = ec;
        co_return {std::error_code{}};
    }

    void prune_closed() {
        std::size_t i = 0;
        while (i < entries_.size()) {
            if (entries_[i].closed && !entries_[i].pending.has_value() &&
                !entries_[i].pending_error) {
                entries_.erase(entries_.begin() + static_cast<std::ptrdiff_t>(i));
                if (i < cursor_ && cursor_ > 0) {
                    --cursor_;
                }
            } else {
                ++i;
            }
        }
        if (!entries_.empty()) {
            cursor_ %= entries_.size();
        } else {
            cursor_ = 0;
        }
    }

    std::vector<Entry> entries_;
    std::size_t cursor_{0};
};

} // namespace capy_conduit
