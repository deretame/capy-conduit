#pragma once

#include <capy_conduit/channel_concepts.hpp>
#include <capy_conduit/channels/mpsc.hpp>
#include <capy_conduit/error.hpp>

#include <boost/capy/concept/context_awaitable.hpp>
#include <boost/capy/error.hpp>
#include <boost/capy/ex/await_context.hpp>
#include <boost/capy/ex/coro_chain.hpp>
#include <boost/capy/ex/executor_ref.hpp>
#include <boost/capy/results.hpp>

#if defined(__has_include)
    #if __has_include(<moodycamel/concurrentqueue.h>)
        #include <moodycamel/concurrentqueue.h>
    #elif __has_include(<concurrentqueue/moodycamel/concurrentqueue.h>)
        #include <concurrentqueue/moodycamel/concurrentqueue.h>
    #else
        #include <concurrentqueue.h>
    #endif
#else
    #include <moodycamel/concurrentqueue.h>
#endif

#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <tuple>
#include <utility>

// Lock-free unbounded MPSC channel backed by moodycamel::ConcurrentQueue.
//
// Trade-off vs mpsc::unbounded():
//   - Guarantees per-producer FIFO, NOT strict global FIFO across producers.
//   - Scales dramatically better with multiple producers (no shared mutex on
//     fast-path send() or try_recv()), including for std::string and move-only
//     payloads such as std::unique_ptr<T>.
//   - Requires T to be default-initializable (moodycamel try_dequeue contract).
//   - Supports full Boost.Capy ContextAwaitable recv() parking, close(),
//     std::stop_token cancellation, optional ProducerToken for peak
//     multi-producer throughput, and try_recv_batch() bulk draining.

namespace capy_conduit::mpsc {

template <typename T>
concept lockfree_channel_value = channel_value<T> && std::default_initializable<T>;

template <lockfree_channel_value T> class LockfreeReceiver;
template <lockfree_channel_value T> class LockfreeSender;

template <lockfree_channel_value T> struct LockfreeChannel {
    LockfreeSender<T> sender;
    LockfreeReceiver<T> receiver;
};

template <lockfree_channel_value T> struct LockfreeState {
    using ProducerToken = moodycamel::ProducerToken;
    using ConsumerToken = moodycamel::ConsumerToken;

    struct RecvNode {
        enum class Stage : unsigned char { kInit, kQueued, kClaimed, kClosed, kStopped, kGone };
        Stage stage = Stage::kInit;
        boost::capy::executor_ref ex;
        boost::capy::coro_chain chain;
        virtual void store(T &&value) = 0;
    };

    moodycamel::ConcurrentQueue<T> queue;
    std::atomic<int> senders{1};
    std::atomic<bool> closed{false};
    // Dekker flag paired with seq_cst fence in try_send() and try_dequeue re-check
    // in LockfreeRecvAwaiter::await_suspend(): fast-path send() avoids wake_mutex
    // completely whenever no receiver is parked.
    std::atomic<bool> has_waiter{false};
    // Guards only recv_slot and park/wake/close transitions. Never held while
    // posting resumptions, destroying std::stop_callback, or on fast-path send/recv.
    mutable std::mutex wake_mutex;
    RecvNode *recv_slot = nullptr;

    explicit LockfreeState(std::size_t initial_capacity = 64) : queue(initial_capacity) {}

    void wake_waiter() {
        boost::capy::executor_ref wake_ex;
        boost::capy::coro_chain wake_chain;
        {
            std::lock_guard lock(wake_mutex);
            if (recv_slot != nullptr) {
                T item{};
                if (queue.try_dequeue(item)) {
                    auto *slot = recv_slot;
                    recv_slot = nullptr;
                    has_waiter.store(false, std::memory_order_release);
                    slot->store(std::move(item));
                    wake_ex = slot->ex;
                    wake_chain = std::move(slot->chain);
                }
            }
        }
        if (wake_chain) {
            wake_ex.post(std::move(wake_chain));
        }
    }

    bool try_send(T value) {
        if (closed.load(std::memory_order_acquire)) {
            return false;
        }
        queue.enqueue(std::move(value));
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (has_waiter.load(std::memory_order_seq_cst)) {
            wake_waiter();
        }
        return true;
    }

    bool try_send(const ProducerToken &token, T value) {
        if (closed.load(std::memory_order_acquire)) {
            return false;
        }
        queue.enqueue(token, std::move(value));
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (has_waiter.load(std::memory_order_seq_cst)) {
            wake_waiter();
        }
        return true;
    }

    void close() {
        boost::capy::executor_ref wake_ex;
        boost::capy::coro_chain wake_chain;
        {
            std::lock_guard lock(wake_mutex);
            bool expected = false;
            if (!closed.compare_exchange_strong(expected, true, std::memory_order_acq_rel,
                                                std::memory_order_relaxed)) {
                return;
            }
            if (recv_slot != nullptr) {
                auto *slot = recv_slot;
                recv_slot = nullptr;
                has_waiter.store(false, std::memory_order_release);
                T item{};
                if (queue.try_dequeue(item)) {
                    slot->store(std::move(item));
                } else {
                    slot->stage = RecvNode::Stage::kClosed;
                }
                wake_ex = slot->ex;
                wake_chain = std::move(slot->chain);
            }
        }
        if (wake_chain) {
            wake_ex.post(std::move(wake_chain));
        }
    }

    bool is_closed() const noexcept { return closed.load(std::memory_order_acquire); }
};

template <lockfree_channel_value T>
class LockfreeRecvAwaiter : private LockfreeState<T>::RecvNode {
    using Node = typename LockfreeState<T>::RecvNode;

    struct StopFn {
        LockfreeRecvAwaiter *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopCallback = std::stop_callback<StopFn>;

  public:
    LockfreeRecvAwaiter(std::shared_ptr<LockfreeState<T>> state,
                        typename LockfreeState<T>::ConsumerToken *ctok) noexcept
        : state_(std::move(state)), ctok_(ctok) {}

    LockfreeRecvAwaiter(const LockfreeRecvAwaiter &) = delete;
    LockfreeRecvAwaiter &operator=(const LockfreeRecvAwaiter &) = delete;

    LockfreeRecvAwaiter(LockfreeRecvAwaiter &&other) noexcept
        : state_(std::move(other.state_)), ctok_(other.ctok_) {
        assert(other.stage == Node::Stage::kInit &&
               "cannot move a suspended LockfreeRecvAwaiter");
    }

    LockfreeRecvAwaiter &operator=(LockfreeRecvAwaiter &&) = delete;

    ~LockfreeRecvAwaiter() {
        if (state_) {
            std::lock_guard lock(state_->wake_mutex);
            if (this->stage == Node::Stage::kQueued) {
                state_->recv_slot = nullptr;
                state_->has_waiter.store(false, std::memory_order_release);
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
        if (state == nullptr) {
            this->stage = Node::Stage::kClosed;
            return false;
        }
        if (env->stop_token.stop_requested()) {
            this->stage = Node::Stage::kStopped;
            return false;
        }

        auto try_pop = [&](T &out) {
            return ctok_ != nullptr ? state->queue.try_dequeue(*ctok_, out)
                                    : state->queue.try_dequeue(out);
        };

        // Lock-free fast path: zero mutex, zero stop_callback registration.
        {
            T item{};
            if (try_pop(item)) {
                held_.emplace(std::move(item));
                this->stage = Node::Stage::kClaimed;
                return false;
            }
            if (state->closed.load(std::memory_order_acquire)) {
                if (try_pop(item)) {
                    held_.emplace(std::move(item));
                    this->stage = Node::Stage::kClaimed;
                } else {
                    this->stage = Node::Stage::kClosed;
                }
                return false;
            }
        }

        // Slow path: queue looked empty; register stop_callback (if stoppable) and park
        // with Dekker re-check under wake_mutex.
        if (env->stop_token.stop_possible()) {
            stop_cb_.emplace(env->stop_token, StopFn{this});
        }

        bool parked = false;
        {
            std::lock_guard lock(state->wake_mutex);
            if (stop_requested_) {
                this->stage = Node::Stage::kStopped;
            } else if (state->recv_slot != nullptr) {
                violation_ = true;
            } else {
                state->has_waiter.store(true, std::memory_order_seq_cst);
                T item{};
                if (try_pop(item)) {
                    state->has_waiter.store(false, std::memory_order_release);
                    held_.emplace(std::move(item));
                    this->stage = Node::Stage::kClaimed;
                } else if (state->closed.load(std::memory_order_acquire)) {
                    if (try_pop(item)) {
                        held_.emplace(std::move(item));
                        this->stage = Node::Stage::kClaimed;
                    } else {
                        this->stage = Node::Stage::kClosed;
                    }
                    state->has_waiter.store(false, std::memory_order_release);
                } else {
                    this->ex = env->executor;
                    this->chain = env->park(h);
                    this->stage = Node::Stage::kQueued;
                    state->recv_slot = this;
                    parked = true;
                }
            }
        }
        if (parked) {
            return true;
        }
        stop_cb_.reset();
        return false;
    }

    [[nodiscard]] boost::capy::results<std::optional<T>> await_resume() {
        stop_cb_.reset();
        if (violation_) {
            throw std::logic_error(
                "capy_conduit::mpsc: concurrent receive on a single-consumer LockfreeReceiver");
        }
        switch (this->stage) {
        case Node::Stage::kClaimed:
            return {std::error_code{}, std::move(held_)};
        case Node::Stage::kStopped:
            return {boost::capy::make_error_code(boost::capy::error::canceled), std::nullopt};
        default:
            return {make_error_code(error::closed), std::nullopt};
        }
    }

  private:
    void store(T &&value) override {
        held_.emplace(std::move(value));
        this->stage = Node::Stage::kClaimed;
    }

    void on_stop() noexcept {
        auto *state = state_.get();
        if (state == nullptr) {
            return;
        }
        boost::capy::executor_ref wake_ex;
        boost::capy::coro_chain wake_chain;
        {
            std::lock_guard lock(state->wake_mutex);
            if (this->stage == Node::Stage::kQueued) {
                state->recv_slot = nullptr;
                state->has_waiter.store(false, std::memory_order_release);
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

    std::shared_ptr<LockfreeState<T>> state_;
    typename LockfreeState<T>::ConsumerToken *ctok_;
    std::optional<T> held_;
    bool violation_{false};
    bool stop_requested_{false};
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_cb_;
};

template <lockfree_channel_value T> class LockfreeSender {
  public:
    using ProducerToken = typename LockfreeState<T>::ProducerToken;

    LockfreeSender() = default;
    explicit LockfreeSender(std::shared_ptr<LockfreeState<T>> state) : state_(std::move(state)) {}

    LockfreeSender(const LockfreeSender &other) : state_(other.state_) {
        if (state_) {
            state_->senders.fetch_add(1, std::memory_order_relaxed);
        }
    }

    LockfreeSender &operator=(const LockfreeSender &other) {
        if (this != &other) {
            LockfreeSender copy(other);
            release();
            state_ = std::move(copy.state_);
        }
        return *this;
    }

    LockfreeSender(LockfreeSender &&) noexcept = default;
    LockfreeSender &operator=(LockfreeSender &&other) noexcept {
        if (this != &other) {
            release();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~LockfreeSender() { release(); }

    explicit operator bool() const noexcept { return static_cast<bool>(state_); }

    // Create a per-thread producer token for peak multi-producer throughput.
    ProducerToken make_producer_token() const { return ProducerToken(state_->queue); }

    bool send(T value) const {
        if (!state_) {
            return false;
        }
        return state_->try_send(std::move(value));
    }

    bool send(const ProducerToken &token, T value) const {
        if (!state_) {
            return false;
        }
        return state_->try_send(token, std::move(value));
    }

    void close() const {
        if (state_) {
            state_->close();
        }
    }

    bool is_closed() const noexcept { return !state_ || state_->is_closed(); }

  private:
    void release() {
        if (!state_) {
            return;
        }
        const bool last = (state_->senders.fetch_sub(1, std::memory_order_acq_rel) == 1);
        if (last) {
            state_->close();
        }
        state_.reset();
    }

    std::shared_ptr<LockfreeState<T>> state_;
};

template <lockfree_channel_value T> class LockfreeReceiver {
  public:
    using value_type = T;
    using ConsumerToken = typename LockfreeState<T>::ConsumerToken;

    LockfreeReceiver() = default;

    explicit LockfreeReceiver(std::shared_ptr<LockfreeState<T>> state)
        : state_(std::move(state)) {
        if (state_) {
            ctok_ = std::make_unique<ConsumerToken>(state_->queue);
        }
    }

    LockfreeReceiver(const LockfreeReceiver &) = delete;
    LockfreeReceiver &operator=(const LockfreeReceiver &) = delete;

    LockfreeReceiver(LockfreeReceiver &&) noexcept = default;
    LockfreeReceiver &operator=(LockfreeReceiver &&other) noexcept {
        if (this != &other) {
            close();
            state_ = std::move(other.state_);
            ctok_ = std::move(other.ctok_);
        }
        return *this;
    }

    ~LockfreeReceiver() { close(); }

    explicit operator bool() const noexcept { return static_cast<bool>(state_); }

    LockfreeRecvAwaiter<T> recv() { return LockfreeRecvAwaiter<T>(state_, ctok_.get()); }
    LockfreeRecvAwaiter<T> next() { return recv(); }

    std::optional<T> try_recv() {
        if (!state_) {
            return std::nullopt;
        }
        T item{};
        bool ok = ctok_ ? state_->queue.try_dequeue(*ctok_, item) : state_->queue.try_dequeue(item);
        if (ok) {
            return std::optional<T>(std::move(item));
        }
        return std::nullopt;
    }

    template <typename OutIt>
    std::size_t try_recv_batch(OutIt out, std::size_t max_items) {
        if (!state_ || max_items == 0) {
            return 0;
        }
        return ctok_ ? state_->queue.try_dequeue_bulk(*ctok_, out, max_items)
                     : state_->queue.try_dequeue_bulk(out, max_items);
    }

    bool is_closed() const noexcept { return !state_ || state_->is_closed(); }

    void close() {
        if (state_) {
            state_->close();
            state_.reset();
            ctok_.reset();
        }
    }

  private:
    std::shared_ptr<LockfreeState<T>> state_;
    std::unique_ptr<ConsumerToken> ctok_;
};

template <lockfree_channel_value T>
LockfreeChannel<T> lockfree_unbounded(std::size_t initial_capacity = 64) {
    auto state = std::make_shared<LockfreeState<T>>(initial_capacity);
    return {LockfreeSender<T>{state}, LockfreeReceiver<T>{state}};
}

} // namespace capy_conduit::mpsc
