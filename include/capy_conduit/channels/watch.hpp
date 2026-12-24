#pragma once

#include <capy_conduit/channel_concepts.hpp>
#include <capy_conduit/error.hpp>

#include <boost/capy/concept/context_awaitable.hpp>
#include <boost/capy/error.hpp>
#include <boost/capy/ex/await_context.hpp>
#include <boost/capy/ex/coro_chain.hpp>
#include <boost/capy/ex/executor_ref.hpp>
#include <boost/capy/ex/work.hpp>
#include <boost/capy/results.hpp>

#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <tuple>
#include <type_traits>
#include <utility>

// Coroutine-native single-producer, multi-consumer latest-value channel
// (tokio::watch style). New receivers start having already seen the current
// version, so the first pull parks until the next update (use mark_changed()
// to observe the current value immediately).

namespace capy_conduit::watch {

template <typename T>
concept watch_value = channel_value<T> && std::copyable<T>;

namespace detail {

template <typename T,
          bool = std::is_trivially_copyable_v<T> && std::is_default_constructible_v<T> &&
                 std::is_copy_constructible_v<T> && std::is_copy_assignable_v<T>>
struct is_atomic_watch_fast : std::false_type {};

template <typename T>
struct is_atomic_watch_fast<T, true> : std::bool_constant<std::atomic<T>::is_always_lock_free> {};

template <typename T> inline constexpr bool kWatchAtomicFastPath = is_atomic_watch_fast<T>::value;

struct EmptyAtomicSlot {};

} // namespace detail

template <watch_value T> class Receiver;
template <watch_value T> class Sender;

template <watch_value T> struct Channel {
    Sender<T> sender;
    Receiver<T> receiver;
};

template <watch_value T> struct State {
    struct WaitNode {
        WaitNode *prev = nullptr;
        WaitNode *next = nullptr;
        enum class Stage : unsigned char { kInit, kQueued, kDone, kStopped, kGone };
        Stage stage = Stage::kInit;
        const std::uint64_t *owner = nullptr;
        boost::capy::executor_ref ex;
        boost::capy::coro_chain chain;
    };

    mutable std::mutex mutex;
    T current;
    using AtomicSlot = std::conditional_t<detail::kWatchAtomicFastPath<T>, std::atomic<T>,
                                          detail::EmptyAtomicSlot>;
#if defined(_MSC_VER)
    [[msvc::no_unique_address]] AtomicSlot atomic_current{};
#else
    [[no_unique_address]] AtomicSlot atomic_current{};
#endif
    std::uint64_t version = 1;
    bool closed = false;
    WaitNode *park_head = nullptr;
    WaitNode *park_tail = nullptr;

    explicit State(T initial) : current(std::move(initial)) {
        if constexpr (detail::kWatchAtomicFastPath<T>) {
            atomic_current.store(current, std::memory_order_relaxed);
        }
    }

    std::optional<T> borrow() const {
        if constexpr (detail::kWatchAtomicFastPath<T>) {
            return atomic_current.load(std::memory_order_acquire);
        } else {
            std::lock_guard lock(mutex);
            return current;
        }
    }

    void link(WaitNode *node) noexcept {
        node->prev = park_tail;
        node->next = nullptr;
        if (park_tail != nullptr) {
            park_tail->next = node;
        } else {
            park_head = node;
        }
        park_tail = node;
    }

    void unlink(WaitNode *node) noexcept {
        if (node->prev != nullptr) {
            node->prev->next = node->next;
        } else {
            park_head = node->next;
        }
        if (node->next != nullptr) {
            node->next->prev = node->prev;
        } else {
            park_tail = node->prev;
        }
        node->prev = node->next = nullptr;
    }

    bool store(T value) {
        boost::capy::work_queue ready;
        {
            std::lock_guard lock(mutex);
            if (closed) {
                return false;
            }
            current = std::move(value);
            if constexpr (detail::kWatchAtomicFastPath<T>) {
                atomic_current.store(current, std::memory_order_release);
            }
            ++version;
            auto *pending = park_head;
            park_head = park_tail = nullptr;
            while (pending != nullptr) {
                auto *node = pending;
                pending = pending->next;
                node->prev = node->next = nullptr;
                node->stage = WaitNode::Stage::kDone;
                ready.push(std::move(node->chain));
            }
        }
        while (auto item = ready.pop()) {
            boost::capy::coro_chain::from_address(item.release()).post();
        }
        return true;
    }

    void close() {
        boost::capy::work_queue ready;
        {
            std::lock_guard lock(mutex);
            if (closed) {
                return;
            }
            closed = true;
            auto *pending = park_head;
            park_head = park_tail = nullptr;
            while (pending != nullptr) {
                auto *node = pending;
                pending = pending->next;
                node->prev = node->next = nullptr;
                node->stage = WaitNode::Stage::kDone;
                ready.push(std::move(node->chain));
            }
        }
        while (auto item = ready.pop()) {
            boost::capy::coro_chain::from_address(item.release()).post();
        }
    }
};

template <watch_value T> class WaitAwaiter : private State<T>::WaitNode {
    using Node = typename State<T>::WaitNode;

    struct StopFn {
        WaitAwaiter *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopCallback = std::stop_callback<StopFn>;

  public:
    WaitAwaiter(std::shared_ptr<State<T>> state, std::uint64_t *seen) noexcept
        : state_(std::move(state)), seen_(seen) {
        this->owner = seen;
    }

    WaitAwaiter(const WaitAwaiter &) = delete;
    WaitAwaiter &operator=(const WaitAwaiter &) = delete;

    WaitAwaiter(WaitAwaiter &&other) noexcept
        : state_(std::move(other.state_)), seen_(other.seen_) {
        this->owner = other.owner;
        assert(other.stage == Node::Stage::kInit && "cannot move a suspended WaitAwaiter");
    }

    WaitAwaiter &operator=(WaitAwaiter &&) = delete;

    ~WaitAwaiter() {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            if (this->stage == Node::Stage::kQueued) {
                state_->unlink(this);
                this->stage = Node::Stage::kGone;
                std::ignore = this->chain.release_handle();
            }
        }
        stop_cb_.reset();
        std::ignore = this->chain.release_handle();
    }

    bool await_ready() const noexcept { return false; }

    bool await_suspend(std::coroutine_handle<> h,
                       boost::capy::await_context const *env) noexcept {
        auto *state = state_.get();
        if (state == nullptr || seen_ == nullptr) {
            fast_closed_ = true;
            return false;
        }
        if (env->stop_token.stop_requested()) {
            this->stage = Node::Stage::kStopped;
            return false;
        }

        auto try_read_locked = [&]() -> bool {
            if (*seen_ < state->version) {
                held_.emplace(state->current);
                *seen_ = state->version;
                fast_value_ = true;
                return true;
            }
            if (state->closed) {
                fast_closed_ = true;
                return true;
            }
            for (auto *node = state->park_head; node != nullptr; node = node->next) {
                if (node != this && node->owner != nullptr && node->owner == this->owner) {
                    violation_ = true;
                    return true;
                }
            }
            return false;
        };

        bool need_park = false;
        const bool stoppable = env->stop_token.stop_possible();

        {
            std::lock_guard lock(state->mutex);
            if (!try_read_locked()) {
                if (!stoppable) {
                    this->ex = env->executor;
                    this->chain = env->park(h);
                    this->stage = Node::Stage::kQueued;
                    state->link(this);
                    return true;
                }
                need_park = true;
            }
        }

        if (need_park) {
            stop_cb_.emplace(env->stop_token, StopFn{this});
            bool parked = false;
            {
                std::lock_guard lock(state->mutex);
                if (stop_requested_) {
                    this->stage = Node::Stage::kStopped;
                } else if (!try_read_locked()) {
                    this->ex = env->executor;
                    this->chain = env->park(h);
                    this->stage = Node::Stage::kQueued;
                    state->link(this);
                    parked = true;
                }
            }
            if (parked) {
                return true;
            }
            stop_cb_.reset();
        }
        return false;
    }

    [[nodiscard]] boost::capy::results<std::optional<T>> await_resume() {
        stop_cb_.reset();
        if (violation_) {
            throw std::logic_error(
                "capy_conduit::watch: concurrent wait on a single-consumer Receiver");
        }
        if (this->stage == Node::Stage::kStopped) {
            return {boost::capy::make_error_code(boost::capy::error::canceled), std::nullopt};
        }
        if (fast_value_) {
            return {std::error_code{}, std::move(held_)};
        }
        if (fast_closed_ || !state_ || seen_ == nullptr) {
            return {make_error_code(error::closed), std::nullopt};
        }

        std::optional<T> out;
        {
            std::lock_guard lock(state_->mutex);
            if (*seen_ < state_->version) {
                out.emplace(state_->current);
                *seen_ = state_->version;
            }
        }
        if (out.has_value()) {
            return {std::error_code{}, std::move(out)};
        }
        return {make_error_code(error::closed), std::nullopt};
    }

  private:
    void on_stop() noexcept {
        auto *state = state_.get();
        if (state == nullptr) {
            return;
        }
        boost::capy::executor_ref wake_ex;
        boost::capy::coro_chain wake_chain;
        {
            std::lock_guard lock(state->mutex);
            if (this->stage == Node::Stage::kQueued) {
                state->unlink(this);
                this->stage = Node::Stage::kStopped;
                wake_ex = this->ex;
                wake_chain = std::move(this->chain);
            } else if (this->stage == Node::Stage::kInit) {
                stop_requested_ = true;
            }
        }
        if (wake_chain) {
            wake_ex.post(std::move(wake_chain));
        }
    }

    std::shared_ptr<State<T>> state_;
    std::uint64_t *seen_;
    std::optional<T> held_;
    bool fast_value_ = false;
    bool fast_closed_ = false;
    bool violation_ = false;
    bool stop_requested_ = false;
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_cb_;
};

template <watch_value T> class Sender {
  public:
    Sender() = default;

    explicit Sender(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    Sender(const Sender &) = delete;
    Sender &operator=(const Sender &) = delete;

    Sender(Sender &&) noexcept = default;
    Sender &operator=(Sender &&other) noexcept {
        if (this != &other) {
            close();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~Sender() { close(); }

    explicit operator bool() const noexcept { return static_cast<bool>(state_); }

    bool send(T value) const {
        if (!state_) {
            return false;
        }
        return state_->store(std::move(value));
    }

    std::optional<T> borrow() const {
        if (!state_) {
            return std::nullopt;
        }
        return state_->borrow();
    }

    bool is_closed() const {
        if (!state_) {
            return true;
        }
        std::lock_guard lock(state_->mutex);
        return state_->closed;
    }

    void close() {
        if (state_) {
            state_->close();
            state_.reset();
        }
    }

    Receiver<T> subscribe() const { return Receiver<T>(state_); }

  private:
    std::shared_ptr<State<T>> state_;
};

template <watch_value T> class Receiver {
  public:
    using value_type = T;

    Receiver() = default;

    explicit Receiver(std::shared_ptr<State<T>> state) : state_(std::move(state)) {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            seen_ = state_->version;
        }
    }

    Receiver(const Receiver &other) : state_(other.state_), seen_(other.seen_) {}

    Receiver &operator=(const Receiver &other) {
        if (this != &other) {
            state_ = other.state_;
            seen_ = other.seen_;
        }
        return *this;
    }

    Receiver(Receiver &&) noexcept = default;
    Receiver &operator=(Receiver &&) noexcept = default;

    explicit operator bool() const noexcept { return static_cast<bool>(state_); }

    WaitAwaiter<T> recv() { return WaitAwaiter<T>(state_, state_ ? &seen_ : nullptr); }
    WaitAwaiter<T> next() { return recv(); }
    WaitAwaiter<T> changed() { return recv(); }

    std::optional<T> borrow() const {
        if (!state_) {
            return std::nullopt;
        }
        return state_->borrow();
    }

    bool has_changed() const {
        if (!state_) {
            return false;
        }
        std::lock_guard lock(state_->mutex);
        return seen_ < state_->version;
    }

    std::uint64_t version() const {
        if (!state_) {
            return 0;
        }
        std::lock_guard lock(state_->mutex);
        return state_->version;
    }

    void mark_changed() {
        if (!state_) {
            return;
        }
        std::lock_guard lock(state_->mutex);
        if (seen_ == state_->version && state_->version > 0) {
            --seen_;
        }
    }

    bool is_closed() const {
        if (!state_) {
            return true;
        }
        std::lock_guard lock(state_->mutex);
        return state_->closed;
    }

    void close() { state_.reset(); }

  private:
    std::shared_ptr<State<T>> state_;
    std::uint64_t seen_ = 0;
};

template <watch_value T> Channel<T> channel(T initial) {
    auto state = std::make_shared<State<T>>(std::move(initial));
    return {Sender<T>{state}, Receiver<T>{state}};
}

} // namespace capy_conduit::watch
