#pragma once

#include <capy_conduit/channel_concepts.hpp>
#include <capy_conduit/error.hpp>

#include <boost/capy/concept/context_awaitable.hpp>
#include <boost/capy/error.hpp>
#include <boost/capy/ex/await_context.hpp>
#include <boost/capy/ex/coro_chain.hpp>
#include <boost/capy/ex/executor_ref.hpp>
#include <boost/capy/results.hpp>

#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstdint>
#include <exception>
#include <optional>
#include <stop_token>
#include <thread>
#include <tuple>
#include <utility>

namespace capy_conduit::oneshot {

template <channel_value T> class Sender;
template <channel_value T> class Receiver;

template <channel_value T> struct Channel {
    Sender<T> sender;
    Receiver<T> receiver;
};

// Lock-free single-word atomic state machine with intrusive refcounting
// (no std::mutex, no std::shared_ptr control block or virtual destructor;
// Sender and Receiver each hold a single raw pointer).
template <channel_value T> struct State {
    static constexpr std::uint8_t kSettled = 1u << 0;
    static constexpr std::uint8_t kWaiting = 1u << 1;
    static constexpr std::uint8_t kDetached = 1u << 2;
    static constexpr std::uint8_t kWriting = 1u << 3;
    static constexpr std::uint8_t kStopReq = 1u << 4;

    enum class Status : unsigned char { kEmpty, kValue, kError };

    // Starts at 2: one ref for Sender, one ref for Receiver.
    std::atomic<std::uint32_t> refs{2};
    std::atomic<std::uint8_t> flags{0};
    Status status{Status::kEmpty};
    std::optional<T> value;
    std::exception_ptr error;
    void *waiter{nullptr};
    using WakeFn = void (*)(void *waiter) noexcept;
    WakeFn wake{nullptr};

    void release() noexcept {
        if (refs.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            delete this;
        }
    }
};

template <channel_value T> class Sender {
  public:
    Sender() = default;

    explicit Sender(State<T> *state) noexcept : state_(state) {}

    Sender(const Sender &) = delete;
    Sender &operator=(const Sender &) = delete;

    Sender(Sender &&other) noexcept : state_(std::exchange(other.state_, nullptr)) {}

    Sender &operator=(Sender &&other) noexcept {
        if (this != &other) {
            close();
            state_ = std::exchange(other.state_, nullptr);
        }
        return *this;
    }

    ~Sender() { close(); }

    explicit operator bool() const noexcept { return state_ != nullptr; }

    bool send(T value) {
        std::optional<T> wrapped(std::move(value));
        return settle(State<T>::Status::kValue, wrapped, nullptr);
    }

    // Preserves `value` untouched if sending fails (already settled or receiver detached).
    bool send(std::optional<T> &value) { return settle(State<T>::Status::kValue, value, nullptr); }

    bool send_error(std::exception_ptr error) {
        std::optional<T> empty;
        return settle(State<T>::Status::kError, empty, std::move(error));
    }

    void close() {
        std::optional<T> empty;
        if (!settle(State<T>::Status::kValue, empty, nullptr) && state_ != nullptr) {
            std::exchange(state_, nullptr)->release();
        }
    }

    bool receiver_detached() const noexcept {
        if (state_ == nullptr) {
            return true;
        }
        return (state_->flags.load(std::memory_order_acquire) & State<T>::kDetached) != 0;
    }

  private:
    bool settle(typename State<T>::Status status, std::optional<T> &value,
                std::exception_ptr error) {
        State<T> *state = state_;
        if (state == nullptr) {
            return false;
        }
        std::uint8_t s = state->flags.load(std::memory_order_acquire);
        for (;;) {
            if (s & (State<T>::kWriting | State<T>::kSettled | State<T>::kDetached)) {
                return false;
            }
            if (state->flags.compare_exchange_weak(
                    s, static_cast<std::uint8_t>(s | State<T>::kWriting),
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }

        // Exclusive write ownership acquired. Write payload before publishing kSettled.
        state->status = status;
        state->value = std::move(value);
        state->error = std::move(error);

        // Atomically publish kSettled and claim any parked waiter (clearing kWaiting).
        s = state->flags.load(std::memory_order_acquire);
        bool wake_waiter = false;
        for (;;) {
            wake_waiter = ((s & State<T>::kWaiting) != 0) && ((s & State<T>::kDetached) == 0);
            const auto next_flags = static_cast<std::uint8_t>(
                (s & ~State<T>::kWaiting) | State<T>::kSettled);
            if (state->flags.compare_exchange_weak(
                    s, next_flags, std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }

        // Transfer pointer out before waking so we never touch `this` afterward.
        state_ = nullptr;
        if (wake_waiter) {
            void *waiter = state->waiter;
            typename State<T>::WakeFn wake = state->wake;
            state->waiter = nullptr;
            state->wake = nullptr;
            wake(waiter);
        }
        state->release();
        return true;
    }

    State<T> *state_{nullptr};
};

template <channel_value T> class Receiver {
    struct StopFn {
        Receiver *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopCallback = std::stop_callback<StopFn>;

  public:
    Receiver() = default;

    explicit Receiver(State<T> *state) noexcept : state_(state) {}

    Receiver(const Receiver &) = delete;
    Receiver &operator=(const Receiver &) = delete;

    Receiver(Receiver &&other) noexcept
        : state_(std::exchange(other.state_, nullptr)),
          ex_(other.ex_),
          chain_(std::move(other.chain_)),
          canceled_(std::exchange(other.canceled_, false)),
          parked_(std::exchange(other.parked_, false)),
          resumed_(std::exchange(other.resumed_, false)) {
        assert(!parked_ && "cannot move a parked oneshot::Receiver");
    }

    Receiver &operator=(Receiver &&other) noexcept {
        if (this != &other) {
            cleanup();
            state_ = std::exchange(other.state_, nullptr);
            ex_ = other.ex_;
            chain_ = std::move(other.chain_);
            canceled_ = std::exchange(other.canceled_, false);
            parked_ = std::exchange(other.parked_, false);
            resumed_ = std::exchange(other.resumed_, false);
            claimed_done_.store(false, std::memory_order_relaxed);
            assert(!parked_ && "cannot move a parked oneshot::Receiver");
        }
        return *this;
    }

    ~Receiver() { cleanup(); }

    explicit operator bool() const noexcept { return state_ != nullptr; }

    bool is_ready() const noexcept {
        if (state_ == nullptr) {
            return true;
        }
        return (state_->flags.load(std::memory_order_acquire) & State<T>::kSettled) != 0;
    }

    // Convenience helper so both `co_await std::move(rx)` and `co_await rx.recv()` work.
    Receiver recv() noexcept { return std::move(*this); }

    // Non-blocking poll. Returns nullopt if not yet settled or if closed without value.
    // Rethrows if sender called send_error().
    std::optional<T> try_recv() {
        if (state_ == nullptr) {
            return std::nullopt;
        }
        if ((state_->flags.load(std::memory_order_acquire) & State<T>::kSettled) == 0) {
            return std::nullopt;
        }
        State<T> *state = std::exchange(state_, nullptr);
        auto status = state->status;
        auto val = std::move(state->value);
        auto err = std::move(state->error);
        state->release();
        if (status == State<T>::Status::kError) {
            std::rethrow_exception(err);
        }
        return val;
    }

    // ContextAwaitable protocol
    bool await_ready() const noexcept { return false; }

    bool await_suspend(std::coroutine_handle<> h,
                       boost::capy::await_context const *env) noexcept {
        if (state_ == nullptr) {
            return false;
        }

        if (env->stop_token.stop_requested()) {
            detach_before_parking();
            canceled_ = true;
            return false;
        }

        std::uint8_t s = state_->flags.load(std::memory_order_acquire);
        if (s & State<T>::kSettled) {
            return false;
        }

        chain_ = env->park(h);
        ex_ = env->executor;
        state_->waiter = this;
        state_->wake = &Receiver::wake_from_sender;

        if (env->stop_token.stop_possible()) {
            stop_cb_.emplace(env->stop_token, StopFn{this});
        }

        parked_ = true;
        s = state_->flags.load(std::memory_order_acquire);
        for (;;) {
            if (s & State<T>::kSettled) {
                parked_ = false;
                state_->waiter = nullptr;
                state_->wake = nullptr;
                stop_cb_.reset();
                std::ignore = chain_.release_handle();
                return false;
            }
            if (s & State<T>::kStopReq) {
                if (s & State<T>::kWriting) {
                    std::this_thread::yield();
                    s = state_->flags.load(std::memory_order_acquire);
                    continue;
                }
                const auto next_flags = static_cast<std::uint8_t>(s | State<T>::kDetached);
                if (state_->flags.compare_exchange_weak(
                        s, next_flags, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    parked_ = false;
                    state_->waiter = nullptr;
                    state_->wake = nullptr;
                    stop_cb_.reset();
                    std::ignore = chain_.release_handle();
                    canceled_ = true;
                    return false;
                }
                continue;
            }
            const auto next_flags = static_cast<std::uint8_t>(s | State<T>::kWaiting);
            if (state_->flags.compare_exchange_weak(
                    s, next_flags, std::memory_order_acq_rel, std::memory_order_acquire)) {
                // Published: do not touch `this` after this point.
                return true;
            }
        }
    }

    [[nodiscard]] boost::capy::results<std::optional<T>> await_resume() {
        resumed_ = true;
        stop_cb_.reset();

        State<T> *state = std::exchange(state_, nullptr);
        if (canceled_) {
            if (state != nullptr) {
                state->release();
            }
            return {boost::capy::make_error_code(boost::capy::error::canceled), std::nullopt};
        }
        if (state == nullptr) {
            return {make_error_code(error::closed), std::nullopt};
        }

        auto status = state->status;
        auto val = std::move(state->value);
        auto err = std::move(state->error);
        state->release();

        if (status == State<T>::Status::kError) {
            std::rethrow_exception(err);
        }
        if (!val.has_value()) {
            return {make_error_code(error::closed), std::nullopt};
        }
        return {std::error_code{}, std::move(val)};
    }

  private:
    static void wake_from_sender(void *ptr) noexcept {
        auto *self = static_cast<Receiver *>(ptr);
        auto ex = self->ex_;
        auto chain = std::move(self->chain_);
        self->claimed_done_.store(true, std::memory_order_release);
        ex.post(std::move(chain));
    }

    void detach_before_parking() noexcept {
        if (state_ == nullptr) {
            return;
        }
        std::uint8_t s = state_->flags.load(std::memory_order_acquire);
        for (;;) {
            if (s & (State<T>::kSettled | State<T>::kDetached)) {
                return;
            }
            if (s & State<T>::kWriting) {
                std::this_thread::yield();
                s = state_->flags.load(std::memory_order_acquire);
                continue;
            }
            const auto next_flags = static_cast<std::uint8_t>(s | State<T>::kDetached);
            if (state_->flags.compare_exchange_weak(
                    s, next_flags, std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }
        }
    }

    void on_stop() noexcept {
        State<T> *state = state_;
        if (state == nullptr) {
            return;
        }
        std::uint8_t s = state->flags.load(std::memory_order_acquire);
        for (;;) {
            if (s & (State<T>::kSettled | State<T>::kWriting | State<T>::kDetached)) {
                return;
            }
            if (s & State<T>::kWaiting) {
                const auto next_flags = static_cast<std::uint8_t>(
                    (s & ~State<T>::kWaiting) | State<T>::kDetached);
                if (state->flags.compare_exchange_weak(
                        s, next_flags, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    state->waiter = nullptr;
                    state->wake = nullptr;
                    canceled_ = true;
                    auto ex = ex_;
                    auto chain = std::move(chain_);
                    claimed_done_.store(true, std::memory_order_release);
                    ex.post(std::move(chain));
                    return;
                }
            } else {
                const auto next_flags = static_cast<std::uint8_t>(s | State<T>::kStopReq);
                if (state->flags.compare_exchange_weak(
                        s, next_flags, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return;
                }
            }
        }
    }

    void cleanup() noexcept {
        if (state_ == nullptr) {
            stop_cb_.reset();
            std::ignore = chain_.release_handle();
            return;
        }

        if (parked_ && !resumed_) {
            // Destroyed while suspended (coroutine chain unwound).
            bool unclaimed = false;
            std::uint8_t s = state_->flags.load(std::memory_order_acquire);
            for (;;) {
                if (s & State<T>::kWaiting) {
                    if (s & State<T>::kWriting) {
                        std::this_thread::yield();
                        s = state_->flags.load(std::memory_order_acquire);
                        continue;
                    }
                    const auto next_flags = static_cast<std::uint8_t>(
                        (s & ~State<T>::kWaiting) | State<T>::kDetached);
                    if (state_->flags.compare_exchange_weak(
                            s, next_flags, std::memory_order_acq_rel, std::memory_order_acquire)) {
                        state_->waiter = nullptr;
                        state_->wake = nullptr;
                        unclaimed = true;
                        break;
                    }
                } else {
                    unclaimed = false;
                    break;
                }
            }
            if (!unclaimed) {
                while (!claimed_done_.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
            }
        } else {
            detach_before_parking();
        }

        stop_cb_.reset();
        std::ignore = chain_.release_handle();
        std::exchange(state_, nullptr)->release();
    }

    State<T> *state_{nullptr};
    boost::capy::executor_ref ex_;
    boost::capy::coro_chain chain_;
    std::atomic<bool> claimed_done_{false};
    bool canceled_{false};
    bool parked_{false};
    bool resumed_{false};
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_cb_;
};

template <channel_value T> Channel<T> channel() {
    auto *state = new State<T>();
    return {Sender<T>{state}, Receiver<T>{state}};
}

} // namespace capy_conduit::oneshot
