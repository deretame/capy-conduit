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
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <tuple>
#include <utility>

// Coroutine-native multi-producer, multi-consumer broadcast channel (tokio::broadcast style).
// Each receiver observes every value via its own cursor.
//
// `co_await rx.recv()` returns `boost::capy::results<std::optional<T>>`:
//   !ec, val engaged            - next value at the receiver's cursor;
//   ec == error::closed         - all senders are gone and receiver is drained (matches cond::eof);
//   ec == error::lagged         - receiver fell behind the ring buffer; cursor advanced to oldest
//                                 buffered value and `rx.last_lagged()` holds the skipped count;
//   ec == capy::error::canceled - stop_token canceled the receive.

namespace capy_conduit::broadcast {

template <typename T>
concept broadcast_value = channel_value<T> && std::copyable<T>;

struct broadcast_lagged : std::runtime_error {
    std::size_t skipped;
    explicit broadcast_lagged(std::size_t skipped)
        : std::runtime_error("capy_conduit::broadcast: receiver lagged"), skipped(skipped) {}
};

template <broadcast_value T> class Receiver;
template <broadcast_value T> class Sender;

template <broadcast_value T> struct Channel {
    Sender<T> sender;
    Receiver<T> receiver;
};

template <broadcast_value T> struct State {
    struct RecvNode {
        RecvNode *prev = nullptr;
        RecvNode *next = nullptr;
        enum class Stage : unsigned char { kInit, kQueued, kDone, kStopped, kGone };
        Stage stage = Stage::kInit;
        std::uint64_t *cursor = nullptr;
        std::size_t *last_lagged = nullptr;
        std::uint64_t pos = 0;
        enum class Outcome : unsigned char { kValue, kLagged, kClosed };
        Outcome outcome = Outcome::kClosed;
        std::optional<T> held;
        std::size_t lagged = 0;
        boost::capy::executor_ref ex;
        boost::capy::coro_chain chain;
    };

    mutable std::mutex mutex;
    detail::RingBuffer<T> buffer;
    std::size_t capacity = 0;
    std::uint64_t base_seq = 0;
    std::uint64_t next_seq() const noexcept { return base_seq + buffer.size(); }
    RecvNode *park_head = nullptr;
    RecvNode *park_tail = nullptr;
    std::atomic<int> senders{1};
    std::atomic<int> receivers{0};
    std::atomic<bool> closed{false};

    explicit State(std::size_t cap) : buffer(cap), capacity(cap) {}

    void link(RecvNode *node) noexcept {
        node->prev = park_tail;
        node->next = nullptr;
        if (park_tail != nullptr) {
            park_tail->next = node;
        } else {
            park_head = node;
        }
        park_tail = node;
    }

    void unlink(RecvNode *node) noexcept {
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

    void resolve(RecvNode *node) {
        if (closed.load(std::memory_order_relaxed)) {
            node->stage = RecvNode::Stage::kDone;
            node->outcome = RecvNode::Outcome::kClosed;
            return;
        }
        if (node->pos < base_seq) {
            node->stage = RecvNode::Stage::kDone;
            node->outcome = RecvNode::Outcome::kLagged;
            node->lagged = static_cast<std::size_t>(base_seq - node->pos);
            node->pos = base_seq;
            if (node->last_lagged != nullptr) {
                *node->last_lagged = node->lagged;
            }
        } else {
            node->stage = RecvNode::Stage::kDone;
            node->outcome = RecvNode::Outcome::kValue;
            node->held.emplace(buffer[static_cast<std::size_t>(node->pos - base_seq)]);
            ++node->pos;
        }
        if (node->cursor != nullptr) {
            *node->cursor = node->pos;
        }
    }

    bool try_send(T value) {
        if (closed.load(std::memory_order_acquire)) {
            return false;
        }
        boost::capy::work_queue ready;
        {
            std::lock_guard lock(mutex);
            if (closed.load(std::memory_order_relaxed) ||
                receivers.load(std::memory_order_relaxed) == 0) {
                return false;
            }
            if (buffer.size() == capacity) {
                (void)buffer.pop_front();
                ++base_seq;
            }
            buffer.push_back(std::move(value));
            auto *pending = park_head;
            park_head = park_tail = nullptr;
            while (pending != nullptr) {
                auto *node = pending;
                pending = pending->next;
                node->prev = node->next = nullptr;
                resolve(node);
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
            bool expected = false;
            if (!closed.compare_exchange_strong(expected, true, std::memory_order_acq_rel,
                                                std::memory_order_relaxed)) {
                return;
            }
            auto *pending = park_head;
            park_head = park_tail = nullptr;
            while (pending != nullptr) {
                auto *node = pending;
                pending = pending->next;
                node->prev = node->next = nullptr;
                node->stage = RecvNode::Stage::kDone;
                node->outcome = RecvNode::Outcome::kClosed;
                ready.push(std::move(node->chain));
            }
        }
        while (auto item = ready.pop()) {
            boost::capy::coro_chain::from_address(item.release()).post();
        }
    }

    bool is_closed() const noexcept { return closed.load(std::memory_order_acquire); }
};

template <broadcast_value T> class RecvAwaiter : private State<T>::RecvNode {
    using Node = typename State<T>::RecvNode;

    struct StopFn {
        RecvAwaiter *self;
        void operator()() const noexcept { self->on_stop(); }
    };

    using StopCallback = std::stop_callback<StopFn>;

  public:
    RecvAwaiter(std::shared_ptr<State<T>> state, std::uint64_t *cursor,
                std::size_t *last_lagged) noexcept
        : state_(std::move(state)) {
        this->cursor = cursor;
        this->last_lagged = last_lagged;
    }

    RecvAwaiter(const RecvAwaiter &) = delete;
    RecvAwaiter &operator=(const RecvAwaiter &) = delete;

    RecvAwaiter(RecvAwaiter &&other) noexcept : state_(std::move(other.state_)) {
        this->cursor = other.cursor;
        this->last_lagged = other.last_lagged;
        assert(other.stage == Node::Stage::kInit && "cannot move a suspended RecvAwaiter");
    }

    RecvAwaiter &operator=(RecvAwaiter &&) = delete;

    ~RecvAwaiter() {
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
        if (state == nullptr || this->cursor == nullptr) {
            this->stage = Node::Stage::kDone;
            this->outcome = Node::Outcome::kClosed;
            return false;
        }
        if (env->stop_token.stop_requested()) {
            this->stage = Node::Stage::kStopped;
            return false;
        }

        auto try_pull_locked = [&]() -> bool {
            this->pos = *this->cursor;
            if (this->pos < state->base_seq) {
                this->lagged = static_cast<std::size_t>(state->base_seq - this->pos);
                this->pos = state->base_seq;
                *this->cursor = this->pos;
                if (this->last_lagged != nullptr) {
                    *this->last_lagged = this->lagged;
                }
                this->stage = Node::Stage::kDone;
                this->outcome = Node::Outcome::kLagged;
                return true;
            }
            if (this->pos < state->next_seq()) {
                this->held.emplace(
                    state->buffer[static_cast<std::size_t>(this->pos - state->base_seq)]);
                ++this->pos;
                *this->cursor = this->pos;
                this->stage = Node::Stage::kDone;
                this->outcome = Node::Outcome::kValue;
                return true;
            }
            if (state->closed.load(std::memory_order_relaxed)) {
                this->stage = Node::Stage::kDone;
                this->outcome = Node::Outcome::kClosed;
                return true;
            }
            for (auto *node = state->park_head; node != nullptr; node = node->next) {
                if (node != this && node->cursor != nullptr && node->cursor == this->cursor) {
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
            if (!try_pull_locked()) {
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
                } else if (!try_pull_locked()) {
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
                "capy_conduit::broadcast: concurrent receive on a single-consumer Receiver");
        }
        if (this->stage == Node::Stage::kStopped) {
            return {boost::capy::make_error_code(boost::capy::error::canceled), std::nullopt};
        }
        switch (this->outcome) {
        case Node::Outcome::kValue:
            return {std::error_code{}, std::move(this->held)};
        case Node::Outcome::kLagged:
            return {make_error_code(error::lagged), std::nullopt};
        case Node::Outcome::kClosed:
            return {make_error_code(error::closed), std::nullopt};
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
    bool violation_ = false;
    bool stop_requested_ = false;
    // Declared last so it is destroyed first.
    std::optional<StopCallback> stop_cb_;
};

template <broadcast_value T> class Sender {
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
    std::size_t capacity() const noexcept { return state_ ? state_->capacity : 0; }

    std::size_t len() const {
        if (!state_) {
            return 0;
        }
        std::lock_guard lock(state_->mutex);
        return state_->buffer.size();
    }

    int receiver_count() const noexcept {
        return state_ ? state_->receivers.load(std::memory_order_acquire) : 0;
    }

    Receiver<T> subscribe() const { return Receiver<T>(state_, /*tail=*/true); }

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

template <broadcast_value T> class Receiver {
  public:
    using value_type = T;

    Receiver() = default;

    explicit Receiver(std::shared_ptr<State<T>> state) : Receiver(std::move(state), false) {}

    Receiver(std::shared_ptr<State<T>> state, bool tail) : state_(std::move(state)) {
        if (state_) {
            std::lock_guard lock(state_->mutex);
            if (tail) {
                pos_ = state_->next_seq();
            }
            state_->receivers.fetch_add(1, std::memory_order_relaxed);
        }
    }

    Receiver(const Receiver &) = delete;
    Receiver &operator=(const Receiver &) = delete;

    Receiver(Receiver &&other) noexcept
        : state_(std::move(other.state_)),
          pos_(other.pos_),
          last_lagged_(other.last_lagged_) {}

    Receiver &operator=(Receiver &&other) noexcept {
        if (this != &other) {
            release();
            state_ = std::move(other.state_);
            pos_ = other.pos_;
            last_lagged_ = other.last_lagged_;
        }
        return *this;
    }

    ~Receiver() { release(); }

    explicit operator bool() const noexcept { return static_cast<bool>(state_); }

    RecvAwaiter<T> recv() {
        return RecvAwaiter<T>(state_, state_ ? &pos_ : nullptr, state_ ? &last_lagged_ : nullptr);
    }
    RecvAwaiter<T> next() { return recv(); }

    // Skipped message count from the most recent lagged recv() or try_recv().
    std::size_t last_lagged() const noexcept { return last_lagged_; }

    std::optional<T> try_recv() {
        if (!state_) {
            return std::nullopt;
        }
        std::lock_guard lock(state_->mutex);
        if (pos_ < state_->base_seq) {
            auto skipped = static_cast<std::size_t>(state_->base_seq - pos_);
            pos_ = state_->base_seq;
            last_lagged_ = skipped;
            throw broadcast_lagged(skipped);
        }
        if (pos_ < state_->next_seq()) {
            std::optional<T> out;
            out.emplace(state_->buffer[static_cast<std::size_t>(pos_ - state_->base_seq)]);
            ++pos_;
            return out;
        }
        return std::nullopt;
    }

    std::size_t len() const {
        if (!state_) {
            return 0;
        }
        std::lock_guard lock(state_->mutex);
        std::uint64_t base = pos_ < state_->base_seq ? state_->base_seq : pos_;
        return base >= state_->next_seq() ? 0 : static_cast<std::size_t>(state_->next_seq() - base);
    }

    bool is_empty() const { return len() == 0; }
    bool is_closed() const noexcept { return !state_ || state_->is_closed(); }
    void close() { release(); }

  private:
    void release() {
        if (!state_) {
            return;
        }
        state_->receivers.fetch_sub(1, std::memory_order_acq_rel);
        state_.reset();
    }

    std::shared_ptr<State<T>> state_;
    std::uint64_t pos_ = 0;
    std::size_t last_lagged_ = 0;
};

template <broadcast_value T> Channel<T> channel(std::size_t capacity) {
    if (capacity == 0) {
        throw std::invalid_argument(
            "capy_conduit::broadcast::channel: capacity must be at least 1");
    }
    auto state = std::make_shared<State<T>>(capacity);
    return {Sender<T>{state}, Receiver<T>{state}};
}

} // namespace capy_conduit::broadcast
