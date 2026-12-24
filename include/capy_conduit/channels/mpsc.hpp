#pragma once

#include <capy_conduit/channel_concepts.hpp>
#include <capy_conduit/channels/detail/ring_buffer.hpp>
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
#include <coroutine>
#include <cstddef>
#include <deque>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <tuple>
#include <utility>

namespace capy_conduit::mpsc {

inline constexpr std::size_t kUnbounded = (std::numeric_limits<std::size_t>::max)();

template <channel_value T> class Receiver;
template <channel_value T> class Sender;
template <channel_value T> class BoundedSender;

template <channel_value T> struct Channel {
    Sender<T> sender;
    Receiver<T> receiver;
};

template <channel_value T> struct BoundedChannel {
    BoundedSender<T> sender;
    Receiver<T> receiver;
};

template <channel_value T> struct State {
    // Intrusive wait node for parked bounded sends (zero heap allocation on suspend).
    struct SendNode {
        SendNode *prev = nullptr;
        SendNode *next = nullptr;
        enum class Stage : unsigned char { kInit, kQueued, kClaimed, kClosed, kStopped, kGone };
        Stage stage = Stage::kInit;
        boost::capy::executor_ref ex;
        boost::capy::coro_chain chain;
        virtual T take_value() = 0;
    };

    // Intrusive wait node for the single parked receiver.
    struct RecvNode {
        enum class Stage : unsigned char { kInit, kQueued, kClaimed, kClosed, kStopped, kGone };
        Stage stage = Stage::kInit;
        boost::capy::executor_ref ex;
        boost::capy::coro_chain chain;
        virtual void store(T &&value) = 0;
    };

    std::deque<T> buffer;
    detail::RingBuffer<T> ring;
    std::size_t capacity{kUnbounded};
    bool bounded_mode{false};
    // Guards buffer/ring, `recv_slot`, `closed`, and the intrusive sender wait list.
    // Never held while posting resumptions or destroying std::stop_callback.
    mutable std::mutex mutex;
    RecvNode *recv_slot = nullptr;
    SendNode *wait_head = nullptr;
    SendNode *wait_tail = nullptr;
    std::atomic<int> senders{1};
    std::atomic<bool> closed{false};

    State() = default;
    explicit State(std::size_t cap) : ring(cap), capacity(cap), bounded_mode(true) {}

    bool has_buffered() const noexcept { return bounded_mode ? !ring.empty() : !buffer.empty(); }
    std::size_t buffered_size() const noexcept { return bounded_mode ? ring.size() : buffer.size(); }

    void push_buffered(T value) {
        if (bounded_mode) {
            ring.push_back(std::move(value));
        } else {
            buffer.push_back(std::move(value));
        }
    }

    T pop_buffered() {
        if (bounded_mode) {
            return ring.pop_front();
        }
        T out = std::move(buffer.front());
        buffer.pop_front();
        return out;
    }

    void queue_send(SendNode *node) noexcept {
        node->prev = wait_tail;
        node->next = nullptr;
        if (wait_tail != nullptr) {
            wait_tail->next = node;
        } else {
            wait_head = node;
        }
        wait_tail = node;
    }

    void unlink_send(SendNode *node) noexcept {
        if (node->prev != nullptr) {
            node->prev->next = node->next;
        } else {
            wait_head = node->next;
        }
        if (node->next != nullptr) {
            node->next->prev = node->prev;
        } else {
            wait_tail = node->prev;
        }
        node->prev = node->next = nullptr;
    }

    bool try_send(T value) {
        if (closed.load(std::memory_order_acquire)) {
            return false;
        }
        boost::capy::executor_ref wake_ex;
        boost::capy::coro_chain wake_chain;
        {
            std::lock_guard lock(mutex);
            if (closed.load(std::memory_order_relaxed)) {
                return false;
            }
            if (recv_slot != nullptr) {
                auto *slot = recv_slot;
                recv_slot = nullptr;
                slot->store(std::move(value));
                wake_ex = slot->ex;
                wake_chain = std::move(slot->chain);
            } else if (!bounded_mode || ring.size() < capacity) {
                push_buffered(std::move(value));
            } else {
                return false;
            }
        }
        if (wake_chain) {
            wake_ex.post(std::move(wake_chain));
        }
        return true;
    }

    void close() {
        boost::capy::work_queue ready;
        {
            std::lock_guard lock(mutex);
            bool expected = false;
            if (!closed.compare_exchange_strong(expected, true, std::memory_order_acq_rel,
                                                std::memory_order_relaxed)) {
                return;
            }
            if (recv_slot != nullptr) {
                auto *slot = recv_slot;
                recv_slot = nullptr;
                slot->stage = RecvNode::Stage::kClosed;
                ready.push(std::move(slot->chain));
            }
            auto *pending = wait_head;
            wait_head = wait_tail = nullptr;
            while (pending != nullptr) {
                auto *node = pending;
                pending = pending->next;
                node->prev = node->next = nullptr;
                node->stage = SendNode::Stage::kClosed;
                ready.push(std::move(node->chain));
            }
        }
        while (auto item = ready.pop()) {
            boost::capy::coro_chain::from_address(item.release()).post();
        }
    }

    std::optional<T> try_recv() {
        std::optional<T> out;
        boost::capy::executor_ref wake_ex;
        boost::capy::coro_chain wake_chain;
        {
            std::lock_guard lock(mutex);
            if (has_buffered()) {
                out.emplace(pop_buffered());
                if (bounded_mode && wait_head != nullptr) {
                    auto *claimed = wait_head;
                    unlink_send(claimed);
                    ring.push_back(claimed->take_value());
                    wake_ex = claimed->ex;
                    wake_chain = std::move(claimed->chain);
                }
            } else if (bounded_mode && wait_head != nullptr) {
                auto *claimed = wait_head;
                unlink_send(claimed);
                out.emplace(claimed->take_value());
                wake_ex = claimed->ex;
                wake_chain = std::move(claimed->chain);
            }
        }
        if (wake_chain) {
            wake_ex.post(std::move(wake_chain));
        }
        return out;
    }

    template <typename OutIt>
    std::size_t try_recv_batch(OutIt out, std::size_t max_items) {
        if (max_items == 0) {
            return 0;
        }
        std::size_t drained = 0;
        boost::capy::work_queue ready;
        {
            std::lock_guard lock(mutex);
            while (drained < max_items) {
                if (has_buffered()) {
                    *out++ = pop_buffered();
                    ++drained;
                    if (bounded_mode && wait_head != nullptr) {
                        auto *node = wait_head;
                        unlink_send(node);
                        ring.push_back(node->take_value());
                        ready.push(std::move(node->chain));
                    }
                } else if (bounded_mode && wait_head != nullptr) {
                    auto *node = wait_head;
                    unlink_send(node);
                    *out++ = node->take_value();
                    ++drained;
                    ready.push(std::move(node->chain));
                } else {
                    break;
                }
            }
        }
        while (auto item = ready.pop()) {
            boost::capy::coro_chain::from_address(item.release()).post();
        }
        return drained;
    }

    bool is_closed() const noexcept { return closed.load(std::memory_order_acquire); }
};

template <channel_value T> class SendAwaiter : private State<T>::SendNode {
    using Node = typename State<T>::SendNode;

    struct StopFn {
        SendAwaiter *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopCallback = std::stop_callback<StopFn>;

  public:
    SendAwaiter(std::shared_ptr<State<T>> state, T value)
        : state_(std::move(state)), value_(std::move(value)) {}

    SendAwaiter(const SendAwaiter &) = delete;
    SendAwaiter &operator=(const SendAwaiter &) = delete;

    SendAwaiter(SendAwaiter &&other) noexcept
        : state_(std::move(other.state_)), value_(std::move(other.value_)) {
        assert(other.stage == Node::Stage::kInit && "cannot move a suspended SendAwaiter");
    }

    SendAwaiter &operator=(SendAwaiter &&) = delete;

    ~SendAwaiter() {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            if (this->stage == Node::Stage::kQueued) {
                state_->unlink_send(this);
                this->stage = Node::Stage::kGone;
                std::ignore = this->chain.release_handle();
            }
        }
        // Destroy stop callback outside mutex to avoid AB-BA deadlock.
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

        boost::capy::executor_ref direct_ex;
        boost::capy::coro_chain direct_chain;
        bool need_park = false;
        const bool stoppable = env->stop_token.stop_possible();

        {
            std::lock_guard lock(state->mutex);
            if (state->closed.load(std::memory_order_relaxed)) {
                this->stage = Node::Stage::kClosed;
            } else if (state->recv_slot != nullptr) {
                auto *slot = state->recv_slot;
                state->recv_slot = nullptr;
                slot->store(std::move(*value_));
                value_.reset();
                direct_ex = slot->ex;
                direct_chain = std::move(slot->chain);
                this->stage = Node::Stage::kClaimed;
            } else if (!state->bounded_mode || state->ring.size() < state->capacity) {
                state->push_buffered(std::move(*value_));
                value_.reset();
                this->stage = Node::Stage::kClaimed;
            } else if (!stoppable) {
                this->ex = env->executor;
                this->chain = env->park(h);
                this->stage = Node::Stage::kQueued;
                state->queue_send(this);
                return true;
            } else {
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
                } else if (state->closed.load(std::memory_order_relaxed)) {
                    this->stage = Node::Stage::kClosed;
                } else if (state->recv_slot != nullptr) {
                    auto *slot = state->recv_slot;
                    state->recv_slot = nullptr;
                    slot->store(std::move(*value_));
                    value_.reset();
                    direct_ex = slot->ex;
                    direct_chain = std::move(slot->chain);
                    this->stage = Node::Stage::kClaimed;
                } else if (!state->bounded_mode || state->ring.size() < state->capacity) {
                    state->push_buffered(std::move(*value_));
                    value_.reset();
                    this->stage = Node::Stage::kClaimed;
                } else {
                    this->ex = env->executor;
                    this->chain = env->park(h);
                    this->stage = Node::Stage::kQueued;
                    state->queue_send(this);
                    parked = true;
                }
            }
            if (parked) {
                return true;
            }
            stop_cb_.reset();
        }

        if (direct_chain) {
            direct_ex.post(std::move(direct_chain));
        }
        return false;
    }

    [[nodiscard]] boost::capy::results<> await_resume() noexcept {
        stop_cb_.reset();
        switch (this->stage) {
        case Node::Stage::kClaimed:
            return {std::error_code{}};
        case Node::Stage::kStopped:
            return {boost::capy::make_error_code(boost::capy::error::canceled)};
        default:
            return {make_error_code(error::closed)};
        }
    }

  private:
    T take_value() override {
        this->stage = Node::Stage::kClaimed;
        T out = std::move(*value_);
        value_.reset();
        return out;
    }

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
                state->unlink_send(this);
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
    std::optional<T> value_;
    bool stop_requested_{false};
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_cb_;
};

template <channel_value T> class RecvAwaiter : private State<T>::RecvNode {
    using Node = typename State<T>::RecvNode;

    struct StopFn {
        RecvAwaiter *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopCallback = std::stop_callback<StopFn>;

  public:
    explicit RecvAwaiter(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    RecvAwaiter(const RecvAwaiter &) = delete;
    RecvAwaiter &operator=(const RecvAwaiter &) = delete;

    RecvAwaiter(RecvAwaiter &&other) noexcept : state_(std::move(other.state_)) {
        assert(other.stage == Node::Stage::kInit && "cannot move a suspended RecvAwaiter");
    }

    RecvAwaiter &operator=(RecvAwaiter &&) = delete;

    ~RecvAwaiter() {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            if (this->stage == Node::Stage::kQueued) {
                state_->recv_slot = nullptr;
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

        boost::capy::executor_ref wake_ex;
        boost::capy::coro_chain wake_chain;
        bool need_park = false;
        const bool stoppable = env->stop_token.stop_possible();

        auto try_take_locked = [&]() -> bool {
            if (state->has_buffered()) {
                held_.emplace(state->pop_buffered());
                if (state->bounded_mode && state->wait_head != nullptr) {
                    auto *claimed = state->wait_head;
                    state->unlink_send(claimed);
                    state->ring.push_back(claimed->take_value());
                    wake_ex = claimed->ex;
                    wake_chain = std::move(claimed->chain);
                }
                this->stage = Node::Stage::kClaimed;
                return true;
            }
            if (state->bounded_mode && state->wait_head != nullptr) {
                auto *claimed = state->wait_head;
                state->unlink_send(claimed);
                held_.emplace(claimed->take_value());
                wake_ex = claimed->ex;
                wake_chain = std::move(claimed->chain);
                this->stage = Node::Stage::kClaimed;
                return true;
            }
            if (state->closed.load(std::memory_order_relaxed)) {
                this->stage = Node::Stage::kClosed;
                return true;
            }
            if (state->recv_slot != nullptr) {
                violation_ = true;
                return true;
            }
            return false;
        };

        {
            std::lock_guard lock(state->mutex);
            if (!try_take_locked()) {
                if (!stoppable) {
                    this->ex = env->executor;
                    this->chain = env->park(h);
                    this->stage = Node::Stage::kQueued;
                    state->recv_slot = this;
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
                } else if (!try_take_locked()) {
                    this->ex = env->executor;
                    this->chain = env->park(h);
                    this->stage = Node::Stage::kQueued;
                    state->recv_slot = this;
                    parked = true;
                }
            }
            if (parked) {
                return true;
            }
            stop_cb_.reset();
        }

        if (wake_chain) {
            wake_ex.post(std::move(wake_chain));
        }
        return false;
    }

    [[nodiscard]] boost::capy::results<std::optional<T>> await_resume() {
        stop_cb_.reset();
        if (violation_) {
            throw std::logic_error(
                "capy_conduit::mpsc: concurrent receive on a single-consumer Receiver");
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
            std::lock_guard lock(state->mutex);
            if (this->stage == Node::Stage::kQueued) {
                state->recv_slot = nullptr;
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
    std::optional<T> held_;
    bool violation_{false};
    bool stop_requested_{false};
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_cb_;
};

template <channel_value T> class Sender {
  public:
    Sender() = default;

    explicit Sender(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    Sender(const Sender &other) : state_(other.state_) {
        if (state_) {
            state_->senders.fetch_add(1, std::memory_order_relaxed);
        }
    }

    Sender &operator=(const Sender &other) {
        if (this != &other) {
            Sender copy(other);
            release();
            state_ = std::move(copy.state_);
        }
        return *this;
    }

    Sender(Sender &&) noexcept = default;
    Sender &operator=(Sender &&other) noexcept {
        if (this != &other) {
            release();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~Sender() { release(); }

    explicit operator bool() const noexcept { return static_cast<bool>(state_); }

    bool send(T value) const {
        if (!state_) {
            return false;
        }
        return state_->try_send(std::move(value));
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
        bool last_sender = (state_->senders.fetch_sub(1, std::memory_order_acq_rel) == 1);
        if (last_sender) {
            state_->close();
        }
        state_.reset();
    }

    std::shared_ptr<State<T>> state_;
};

template <channel_value T> class BoundedSender {
  public:
    BoundedSender() = default;

    explicit BoundedSender(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    BoundedSender(const BoundedSender &other) : state_(other.state_) {
        if (state_) {
            state_->senders.fetch_add(1, std::memory_order_relaxed);
        }
    }

    BoundedSender &operator=(const BoundedSender &other) {
        if (this != &other) {
            BoundedSender copy(other);
            release();
            state_ = std::move(copy.state_);
        }
        return *this;
    }

    BoundedSender(BoundedSender &&) noexcept = default;
    BoundedSender &operator=(BoundedSender &&other) noexcept {
        if (this != &other) {
            release();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~BoundedSender() { release(); }

    explicit operator bool() const noexcept { return static_cast<bool>(state_); }

    SendAwaiter<T> send(T value) const { return SendAwaiter<T>(state_, std::move(value)); }

    bool try_send(T value) const {
        if (!state_) {
            return false;
        }
        return state_->try_send(std::move(value));
    }

    void close() const {
        if (state_) {
            state_->close();
        }
    }

    bool is_closed() const noexcept { return !state_ || state_->is_closed(); }

    std::size_t capacity() const noexcept { return state_ ? state_->capacity : 0; }

    std::size_t remaining_capacity() const {
        if (!state_) {
            return 0;
        }
        std::lock_guard lock(state_->mutex);
        return state_->ring.size() >= state_->capacity ? 0
                                                       : state_->capacity - state_->ring.size();
    }

  private:
    void release() {
        if (!state_) {
            return;
        }
        bool last_sender = (state_->senders.fetch_sub(1, std::memory_order_acq_rel) == 1);
        if (last_sender) {
            state_->close();
        }
        state_.reset();
    }

    std::shared_ptr<State<T>> state_;
};

template <channel_value T> class Receiver {
  public:
    using value_type = T;

    Receiver() = default;

    explicit Receiver(std::shared_ptr<State<T>> state) : state_(std::move(state)) {}

    Receiver(const Receiver &) = delete;
    Receiver &operator=(const Receiver &) = delete;

    Receiver(Receiver &&) noexcept = default;
    Receiver &operator=(Receiver &&other) noexcept {
        if (this != &other) {
            close();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    ~Receiver() { close(); }

    explicit operator bool() const noexcept { return static_cast<bool>(state_); }

    RecvAwaiter<T> recv() { return RecvAwaiter<T>(state_); }
    RecvAwaiter<T> next() { return RecvAwaiter<T>(state_); }

    std::optional<T> try_recv() {
        if (!state_) {
            return std::nullopt;
        }
        return state_->try_recv();
    }

    // Drains up to `max_items` ready items under a single mutex acquisition and
    // wakes any unblocked bounded senders outside the lock without heap allocation.
    template <typename OutIt>
    std::size_t try_recv_batch(OutIt out, std::size_t max_items = kUnbounded) {
        if (!state_) {
            return 0;
        }
        return state_->try_recv_batch(out, max_items);
    }

    bool is_closed() const noexcept { return !state_ || state_->is_closed(); }

    void close() {
        if (state_) {
            state_->close();
            state_.reset();
        }
    }

  private:
    std::shared_ptr<State<T>> state_;
};

template <channel_value T> Channel<T> unbounded() {
    auto state = std::make_shared<State<T>>();
    return {Sender<T>{state}, Receiver<T>{state}};
}

template <channel_value T> BoundedChannel<T> bounded(std::size_t capacity) {
    auto state = std::make_shared<State<T>>(capacity);
    return {BoundedSender<T>{state}, Receiver<T>{state}};
}

} // namespace capy_conduit::mpsc
