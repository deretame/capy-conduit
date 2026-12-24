#include <capy_conduit/capy_conduit.hpp>

#include <boost/capy.hpp>
#include <boost/capy/test/run_blocking.hpp>
#include "test_suite.hpp"

#include <atomic>
#include <chrono>
#include <exception>
#include <iterator>
#include <memory>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace cc = capy_conduit;
namespace capy = boost::capy;

namespace {

struct MoveOnlyNonDefault {
    int value;
    explicit MoveOnlyNonDefault(int v) : value(v) {}
    MoveOnlyNonDefault(const MoveOnlyNonDefault &) = delete;
    MoveOnlyNonDefault &operator=(const MoveOnlyNonDefault &) = delete;
    MoveOnlyNonDefault(MoveOnlyNonDefault &&) noexcept = default;
    MoveOnlyNonDefault &operator=(MoveOnlyNonDefault &&) noexcept = default;
};

struct CopyableNonDefault {
    int value;
    explicit CopyableNonDefault(int v) : value(v) {}
};

// Compile-time verification that all channel awaitables satisfy ContextAwaitable.
static_assert(capy::ContextAwaitable<cc::oneshot::Receiver<int>>);
static_assert(capy::ContextAwaitable<cc::oneshot::Receiver<MoveOnlyNonDefault>>);
static_assert(capy::ContextAwaitable<cc::mpsc::SendAwaiter<int>>);
static_assert(capy::ContextAwaitable<cc::mpsc::SendAwaiter<MoveOnlyNonDefault>>);
static_assert(capy::ContextAwaitable<cc::mpsc::RecvAwaiter<int>>);
static_assert(capy::ContextAwaitable<cc::mpsc::RecvAwaiter<MoveOnlyNonDefault>>);
static_assert(capy::ContextAwaitable<cc::broadcast::RecvAwaiter<int>>);
static_assert(capy::ContextAwaitable<cc::broadcast::RecvAwaiter<CopyableNonDefault>>);
static_assert(capy::ContextAwaitable<cc::watch::WaitAwaiter<int>>);
static_assert(capy::ContextAwaitable<cc::watch::WaitAwaiter<CopyableNonDefault>>);

template <typename T>
T sync_run(capy::task<T> t) {
    std::optional<T> out;
    capy::test::run_blocking([&](T v) { out.emplace(std::move(v)); })(std::move(t));
    return std::move(*out);
}

template <typename T>
T sync_run(std::stop_token st, capy::task<T> t) {
    std::optional<T> out;
    capy::test::run_blocking(std::move(st), [&](T v) { out.emplace(std::move(v)); })(std::move(t));
    return std::move(*out);
}

void sync_run_void(capy::task<> t) {
    capy::test::run_blocking()(std::move(t));
}

void sync_run_void(std::stop_token st, capy::task<> t) {
    capy::test::run_blocking(std::move(st))(std::move(t));
}

template <typename Rx>
capy::task<std::vector<typename Rx::value_type>> collect_all(Rx &rx) {
    std::vector<typename Rx::value_type> out;
    for (;;) {
        auto [ec, val] = co_await rx.recv();
        if (ec == cc::error::closed) {
            break;
        }
        BOOST_TEST(!ec);
        BOOST_TEST(val.has_value());
        out.push_back(std::move(*val));
    }
    co_return out;
}

} // namespace

// ---------------------------------------------------------------------------
// oneshot tests
// ---------------------------------------------------------------------------

struct oneshot_test {
    void test_send_before_await() {
        auto [tx, rx] = cc::oneshot::channel<int>();
        BOOST_TEST(tx.send(42));
        BOOST_TEST(rx.is_ready());
        auto [ec, val] = sync_run([](cc::oneshot::Receiver<int> r)
                                      -> capy::task<capy::results<std::optional<int>>> {
            co_return co_await std::move(r);
        }(std::move(rx)));
        BOOST_TEST(!ec);
        BOOST_TEST(val.has_value());
        BOOST_TEST_EQ(*val, 42);
    }

    void test_send_from_thread() {
        auto [tx, rx] = cc::oneshot::channel<std::string>();
        std::jthread worker([tx = std::move(tx)]() mutable {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            BOOST_TEST(tx.send("pong"));
        });
        auto [ec, val] = sync_run([&]() -> capy::task<capy::results<std::optional<std::string>>> {
            co_return co_await rx.recv();
        }());
        BOOST_TEST(!ec);
        BOOST_TEST(val.has_value());
        BOOST_TEST_EQ(*val, std::string("pong"));
    }

    void test_close_and_drop() {
        auto [tx, rx] = cc::oneshot::channel<int>();
        tx.close();
        auto [ec, val] = sync_run([&]() -> capy::task<capy::results<std::optional<int>>> {
            co_return co_await std::move(rx);
        }());
        BOOST_TEST(ec == cc::error::closed);
        BOOST_TEST(ec == capy::cond::eof);
        BOOST_TEST(!val.has_value());
    }

    void test_send_error() {
        auto [tx, rx] = cc::oneshot::channel<int>();
        BOOST_TEST(tx.send_error(std::make_exception_ptr(std::runtime_error("boom"))));
        BOOST_TEST_THROWS(
            sync_run([&]() -> capy::task<capy::results<std::optional<int>>> {
                co_return co_await std::move(rx);
            }()),
            std::runtime_error);
    }

    void test_move_only_and_failure_preserves_value() {
        auto [tx, rx] = cc::oneshot::channel<MoveOnlyNonDefault>();
        auto first = std::optional<MoveOnlyNonDefault>(std::in_place, 7);
        BOOST_TEST(tx.send(first));

        auto second = std::optional<MoveOnlyNonDefault>(std::in_place, 9);
        BOOST_TEST(!tx.send(second));
        BOOST_TEST(second.has_value());
        BOOST_TEST_EQ(second->value, 9);

        auto [ec, val] = sync_run([&]() -> capy::task<capy::results<std::optional<MoveOnlyNonDefault>>> {
            co_return co_await std::move(rx);
        }());
        BOOST_TEST(!ec);
        BOOST_TEST(val.has_value());
        BOOST_TEST_EQ(val->value, 7);
    }

    void test_receiver_drop_marks_detached() {
        auto [tx, rx] = cc::oneshot::channel<int>();
        BOOST_TEST(!tx.receiver_detached());
        {
            auto dropped = std::move(rx);
            (void)dropped;
        }
        BOOST_TEST(tx.receiver_detached());
        BOOST_TEST(!tx.send(1));
    }

    void test_stop_token_cancels_parked() {
        auto [tx, rx] = cc::oneshot::channel<int>();
        std::stop_source stop_src;
        std::jthread canceller([&stop_src] {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            stop_src.request_stop();
        });
        auto [ec, val] = sync_run(
            stop_src.get_token(),
            [&]() -> capy::task<capy::results<std::optional<int>>> {
                co_return co_await std::move(rx);
            }());
        BOOST_TEST(ec == capy::cond::canceled);
        BOOST_TEST(!val.has_value());
        BOOST_TEST(tx.receiver_detached());
        BOOST_TEST(!tx.send(1));
    }

    void test_try_recv() {
        auto [tx, rx] = cc::oneshot::channel<int>();
        BOOST_TEST(!rx.try_recv().has_value());
        BOOST_TEST(tx.send(55));
        auto val = rx.try_recv();
        BOOST_TEST(val.has_value());
        BOOST_TEST_EQ(*val, 55);
        BOOST_TEST(!rx.try_recv().has_value());
    }

    void test_abandoned_while_parked() {
        // 1. Stopped thread_pool abandons a chain woken before pool destruction.
        {
            capy::thread_pool pool(1);
            auto [tx, rx] = cc::oneshot::channel<int>();
            std::stop_source stop_src;
            std::atomic<bool> started{false};
            capy::run_async(pool.get_executor(), stop_src.get_token())(
                [](cc::oneshot::Receiver<int> r, std::atomic<bool> &flag) -> capy::task<> {
                    flag.store(true, std::memory_order_release);
                    (void)co_await std::move(r);
                }(std::move(rx), started));
            while (!started.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            pool.stop();
            // Requesting stop posts the chain onto the stopped pool; ~thread_pool() unwinds it.
            stop_src.request_stop();
            BOOST_TEST(tx.receiver_detached());
            BOOST_TEST(!tx.send(1));
        }

        // 2. Direct coroutine destruction while suspended in oneshot::Receiver detaches cleanly.
        {
            capy::test::blocking_context ctx;
            auto ex = ctx.get_executor();
            auto [tx, rx] = cc::oneshot::channel<int>();

            auto t = [](cc::oneshot::Receiver<int> r) -> capy::task<> {
                (void)co_await std::move(r);
            }(std::move(rx));

            auto h = t.handle();
            t.release();
            capy::chain_state st;
            capy::await_context env{capy::executor_ref(ex), {}, nullptr, &st};
            h.promise().set_environment(&env);
            h.resume(); // parks inside oneshot::Receiver

            h.destroy(); // unwind while suspended
            BOOST_TEST(tx.receiver_detached());
            BOOST_TEST(!tx.send(1));
        }
    }

    void run() {
        test_send_before_await();
        test_send_from_thread();
        test_close_and_drop();
        test_send_error();
        test_move_only_and_failure_preserves_value();
        test_receiver_drop_marks_detached();
        test_stop_token_cancels_parked();
        test_try_recv();
        test_abandoned_while_parked();
    }
};

TEST_SUITE(oneshot_test, "capy_conduit.oneshot");

// ---------------------------------------------------------------------------
// mpsc tests
// ---------------------------------------------------------------------------

struct mpsc_test {
    void test_unbounded_fifo() {
        auto [tx, rx] = cc::mpsc::unbounded<int>();
        BOOST_TEST(tx.send(1));
        BOOST_TEST(tx.send(2));
        BOOST_TEST(tx.send(3));
        tx.close();
        BOOST_TEST(!tx.send(4));

        auto items = sync_run(collect_all(rx));
        BOOST_TEST_EQ(items.size(), 3u);
        BOOST_TEST_EQ(items[0], 1);
        BOOST_TEST_EQ(items[1], 2);
        BOOST_TEST_EQ(items[2], 3);
    }

    void test_unbounded_multi_thread_producers() {
        auto [tx, rx] = cc::mpsc::unbounded<int>();
        constexpr int kThreads = 4;
        constexpr int kPerThread = 200;

        std::vector<std::thread> threads;
        threads.reserve(kThreads);
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([tx, t] {
                for (int i = 0; i < kPerThread; ++i) {
                    BOOST_TEST(tx.send(t * kPerThread + i));
                }
            });
        }
        for (auto &th : threads) {
            th.join();
        }
        tx.close();

        auto items = sync_run(collect_all(rx));
        BOOST_TEST_EQ(items.size(), static_cast<std::size_t>(kThreads * kPerThread));
    }

    void test_bounded_fifo_and_capacity() {
        auto [tx, rx] = cc::mpsc::bounded<int>(4);
        BOOST_TEST_EQ(tx.capacity(), 4u);
        BOOST_TEST_EQ(tx.remaining_capacity(), 4u);

        sync_run_void([&]() -> capy::task<> {
            auto [e1] = co_await tx.send(1);
            auto [e2] = co_await tx.send(2);
            auto [e3] = co_await tx.send(3);
            BOOST_TEST(!e1 && !e2 && !e3);
        }());

        BOOST_TEST_EQ(tx.remaining_capacity(), 1u);
        BOOST_TEST(tx.try_send(4));
        BOOST_TEST(!tx.try_send(5));
        tx.close();

        auto items = sync_run(collect_all(rx));
        BOOST_TEST_EQ(items.size(), 4u);
        BOOST_TEST_EQ(items[0], 1);
        BOOST_TEST_EQ(items[3], 4);
    }

    void test_bounded_backpressure() {
        auto [tx, rx] = cc::mpsc::bounded<int>(1);
        BOOST_TEST(tx.try_send(10));

        std::atomic<bool> second_sent{false};
        std::jthread consumer([&rx, &second_sent] {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            BOOST_TEST(!second_sent.load(std::memory_order_acquire));
            auto first = rx.try_recv();
            BOOST_TEST(first.has_value());
            BOOST_TEST_EQ(*first, 10);
        });

        auto [ec] = sync_run([&]() -> capy::task<capy::results<>> {
            auto r = co_await tx.send(20);
            second_sent.store(true, std::memory_order_release);
            co_return r;
        }());
        consumer.join();

        BOOST_TEST(!ec);
        auto second = rx.try_recv();
        BOOST_TEST(second.has_value());
        BOOST_TEST_EQ(*second, 20);
    }

    void test_rendezvous_direct_handoff() {
        auto [tx, rx] = cc::mpsc::bounded<MoveOnlyNonDefault>(0);

        capy::thread_pool pool(2);
        std::atomic<int> received{0};
        std::atomic<bool> send_ok{false};

        capy::run_async(pool.get_executor())(
            [](cc::mpsc::BoundedSender<MoveOnlyNonDefault> s,
               std::atomic<bool> &ok) -> capy::task<> {
                auto [ec] = co_await s.send(MoveOnlyNonDefault(99));
                ok.store(!ec, std::memory_order_release);
            }(tx, send_ok));

        capy::run_async(pool.get_executor())(
            [](cc::mpsc::Receiver<MoveOnlyNonDefault> r,
               std::atomic<int> &got) -> capy::task<> {
                auto [ec, val] = co_await r.recv();
                if (!ec && val.has_value()) {
                    got.store(val->value, std::memory_order_release);
                }
            }(std::move(rx), received));

        pool.join();
        BOOST_TEST(send_ok.load(std::memory_order_acquire));
        BOOST_TEST_EQ(received.load(std::memory_order_acquire), 99);
    }

    void test_try_recv_batch_wakes_parked_senders() {
        auto [tx, rx] = cc::mpsc::bounded<int>(2);
        BOOST_TEST(tx.try_send(1));
        BOOST_TEST(tx.try_send(2));

        capy::thread_pool pool(2);
        std::atomic<int> sends_done{0};

        for (int v : {3, 4}) {
            capy::run_async(pool.get_executor())(
                [](cc::mpsc::BoundedSender<int> s, int val,
                   std::atomic<int> &done) -> capy::task<> {
                    auto [ec] = co_await s.send(val);
                    BOOST_TEST(!ec);
                    done.fetch_add(1, std::memory_order_release);
                }(tx, v, sends_done));
        }

        // Wait briefly for both senders to park on the full ring buffer.
        std::this_thread::sleep_for(std::chrono::milliseconds(20));

        std::vector<int> batch;
        std::size_t n = rx.try_recv_batch(std::back_inserter(batch), 8);
        pool.join();

        BOOST_TEST_EQ(sends_done.load(std::memory_order_acquire), 2);
        BOOST_TEST_EQ(n, 4u);
        BOOST_TEST_EQ(batch.size(), 4u);
        BOOST_TEST_EQ(batch[0], 1);
        BOOST_TEST_EQ(batch[1], 2);
        BOOST_TEST_EQ(batch[2] + batch[3], 7);
    }

    void test_stop_token_cancels_recv_and_send() {
        // Cancel parked recv
        {
            auto [tx, rx] = cc::mpsc::unbounded<int>();
            std::stop_source stop_src;
            std::jthread canceller([&stop_src] {
                std::this_thread::sleep_for(std::chrono::milliseconds(15));
                stop_src.request_stop();
            });
            auto [ec, val] = sync_run(
                stop_src.get_token(),
                [&]() -> capy::task<capy::results<std::optional<int>>> {
                    co_return co_await rx.recv();
                }());
            BOOST_TEST(ec == capy::cond::canceled);
            BOOST_TEST(!val.has_value());
            (void)tx;
        }
        // Cancel parked bounded send
        {
            auto [tx, rx] = cc::mpsc::bounded<int>(1);
            BOOST_TEST(tx.try_send(1));
            std::stop_source stop_src;
            std::jthread canceller([&stop_src] {
                std::this_thread::sleep_for(std::chrono::milliseconds(15));
                stop_src.request_stop();
            });
            auto [ec] = sync_run(
                stop_src.get_token(),
                [&]() -> capy::task<capy::results<>> {
                    co_return co_await tx.send(2);
                }());
            BOOST_TEST(ec == capy::cond::canceled);
            BOOST_TEST_EQ(*rx.try_recv(), 1);
            BOOST_TEST(!rx.try_recv().has_value());
        }
    }

    void test_concurrent_recv_violation() {
        auto [tx, rx] = cc::mpsc::unbounded<int>();
        BOOST_TEST_THROWS(
            sync_run_void([&]() -> capy::task<> {
                (void)co_await capy::when_all(rx.recv(), rx.recv());
            }()),
            std::logic_error);
        tx.close();
    }

    void test_thread_pool_multi_producer_stress() {
        auto [tx, rx] = cc::mpsc::bounded<int>(8);
        constexpr int kProducers = 4;
        constexpr int kPerProducer = 250;

        capy::thread_pool pool(4);
        std::atomic<long long> total_sum{0};
        std::atomic<int> total_count{0};

        for (int p = 0; p < kProducers; ++p) {
            capy::run_async(pool.get_executor())(
                [](cc::mpsc::BoundedSender<int> s) -> capy::task<> {
                    for (int i = 1; i <= kPerProducer; ++i) {
                        auto [ec] = co_await s.send(i);
                        BOOST_TEST(!ec);
                    }
                }(tx));
        }
        // Drop local sender so channel closes when all producer coroutines finish.
        {
            auto drop = std::move(tx);
            (void)drop;
        }

        capy::run_async(pool.get_executor())(
            [](cc::mpsc::Receiver<int> r, std::atomic<long long> &sum,
               std::atomic<int> &cnt) -> capy::task<> {
                long long local_sum = 0;
                int local_cnt = 0;
                for (;;) {
                    auto [ec, val] = co_await r.recv();
                    if (ec == cc::error::closed) {
                        break;
                    }
                    BOOST_TEST(!ec);
                    local_sum += *val;
                    ++local_cnt;
                }
                sum.store(local_sum, std::memory_order_release);
                cnt.store(local_cnt, std::memory_order_release);
            }(std::move(rx), total_sum, total_count));

        pool.join();
        const long long expected_per = static_cast<long long>(kPerProducer) * (kPerProducer + 1) / 2;
        BOOST_TEST_EQ(total_count.load(), kProducers * kPerProducer);
        BOOST_TEST_EQ(total_sum.load(), expected_per * kProducers);
    }

    void run() {
        test_unbounded_fifo();
        test_unbounded_multi_thread_producers();
        test_bounded_fifo_and_capacity();
        test_bounded_backpressure();
        test_rendezvous_direct_handoff();
        test_try_recv_batch_wakes_parked_senders();
        test_stop_token_cancels_recv_and_send();
        test_concurrent_recv_violation();
        test_thread_pool_multi_producer_stress();
    }
};

TEST_SUITE(mpsc_test, "capy_conduit.mpsc");

// ---------------------------------------------------------------------------
// broadcast tests
// ---------------------------------------------------------------------------

struct broadcast_test {
    void test_invalid_zero_capacity() {
        BOOST_TEST_THROWS((void)cc::broadcast::channel<int>(0), std::invalid_argument);
    }

    void test_fanout_and_tail_subscribe() {
        auto [tx, rx1] = cc::broadcast::channel<int>(4);
        BOOST_TEST_EQ(tx.receiver_count(), 1);
        BOOST_TEST(tx.send(1));
        auto rx2 = tx.subscribe();
        BOOST_TEST_EQ(tx.receiver_count(), 2);
        BOOST_TEST(tx.send(2));
        tx.close();

        auto r1 = sync_run(collect_all(rx1));
        auto r2 = sync_run(collect_all(rx2));
        BOOST_TEST_EQ(r1.size(), 2u);
        BOOST_TEST_EQ(r1[0], 1);
        BOOST_TEST_EQ(r1[1], 2);
        BOOST_TEST_EQ(r2.size(), 1u);
        BOOST_TEST_EQ(r2[0], 2);
    }

    void test_lagged_receiver_resumes_cleanly() {
        auto [tx, rx] = cc::broadcast::channel<int>(2);
        BOOST_TEST(tx.send(1));
        BOOST_TEST(tx.send(2));
        BOOST_TEST(tx.send(3)); // evicts 1

        auto [ec1, v1] = sync_run([&]() -> capy::task<capy::results<std::optional<int>>> {
            co_return co_await rx.recv();
        }());
        BOOST_TEST(ec1 == cc::error::lagged);
        BOOST_TEST(!v1.has_value());
        BOOST_TEST_EQ(rx.last_lagged(), 1u);

        auto [ec2, v2] = sync_run([&]() -> capy::task<capy::results<std::optional<int>>> {
            co_return co_await rx.recv();
        }());
        BOOST_TEST(!ec2);
        BOOST_TEST_EQ(*v2, 2);

        auto [ec3, v3] = sync_run([&]() -> capy::task<capy::results<std::optional<int>>> {
            co_return co_await rx.recv();
        }());
        BOOST_TEST(!ec3);
        BOOST_TEST_EQ(*v3, 3);
    }

    void test_try_recv_throws_broadcast_lagged() {
        auto [tx, rx] = cc::broadcast::channel<int>(2);
        BOOST_TEST(tx.send(10));
        BOOST_TEST(tx.send(20));
        BOOST_TEST(tx.send(30));
        BOOST_TEST(tx.send(40));

        bool caught = false;
        try {
            (void)rx.try_recv();
        } catch (const cc::broadcast::broadcast_lagged &e) {
            caught = true;
            BOOST_TEST_EQ(e.skipped, 2u);
        }
        BOOST_TEST(caught);
        BOOST_TEST_EQ(rx.last_lagged(), 2u);
        BOOST_TEST_EQ(*rx.try_recv(), 30);
        BOOST_TEST_EQ(*rx.try_recv(), 40);
        BOOST_TEST(!rx.try_recv().has_value());
    }

    void test_async_fanout_and_cancel() {
        auto [tx, rx1] = cc::broadcast::channel<int>(8);
        auto rx2 = tx.subscribe();

        capy::thread_pool pool(3);
        std::atomic<int> sum1{0};
        std::atomic<int> sum2{0};

        auto launch_reader = [&](cc::broadcast::Receiver<int> r, std::atomic<int> &sum) {
            capy::run_async(pool.get_executor())(
                [](cc::broadcast::Receiver<int> rx, std::atomic<int> &out) -> capy::task<> {
                    int s = 0;
                    for (;;) {
                        auto [ec, val] = co_await rx.recv();
                        if (ec == cc::error::closed) {
                            break;
                        }
                        BOOST_TEST(!ec);
                        s += *val;
                    }
                    out.store(s, std::memory_order_release);
                }(std::move(r), sum));
        };

        launch_reader(std::move(rx1), sum1);
        launch_reader(std::move(rx2), sum2);

        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        for (int i = 1; i <= 5; ++i) {
            BOOST_TEST(tx.send(i));
        }
        tx.close();

        pool.join();
        BOOST_TEST_EQ(sum1.load(), 15);
        BOOST_TEST_EQ(sum2.load(), 15);

        // Cancellation test
        auto [txc, rxc] = cc::broadcast::channel<int>(2);
        std::stop_source stop_src;
        std::jthread canceller([&stop_src] {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            stop_src.request_stop();
        });
        auto [ec, val] = sync_run(
            stop_src.get_token(),
            [&]() -> capy::task<capy::results<std::optional<int>>> {
                co_return co_await rxc.recv();
            }());
        BOOST_TEST(ec == capy::cond::canceled);
        BOOST_TEST(!val.has_value());
        (void)txc;
    }

    void run() {
        test_invalid_zero_capacity();
        test_fanout_and_tail_subscribe();
        test_lagged_receiver_resumes_cleanly();
        test_try_recv_throws_broadcast_lagged();
        test_async_fanout_and_cancel();
    }
};

TEST_SUITE(broadcast_test, "capy_conduit.broadcast");

// ---------------------------------------------------------------------------
// watch tests
// ---------------------------------------------------------------------------

struct watch_test {
    void test_updates_and_mark_changed() {
        auto [tx, rx] = cc::watch::channel<int>(10);
        BOOST_TEST_EQ(*rx.borrow(), 10);
        BOOST_TEST(!rx.has_changed());
        BOOST_TEST_EQ(rx.version(), 1u);

        rx.mark_changed();
        BOOST_TEST(rx.has_changed());
        auto [ec0, v0] = sync_run([&]() -> capy::task<capy::results<std::optional<int>>> {
            co_return co_await rx.changed();
        }());
        BOOST_TEST(!ec0);
        BOOST_TEST_EQ(*v0, 10);
        BOOST_TEST(!rx.has_changed());

        std::jthread producer([&tx] {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            BOOST_TEST(tx.send(25));
        });
        auto [ec1, v1] = sync_run([&]() -> capy::task<capy::results<std::optional<int>>> {
            co_return co_await rx.recv();
        }());
        producer.join();
        BOOST_TEST(!ec1);
        BOOST_TEST_EQ(*v1, 25);

        tx.close();
        auto [ec2, v2] = sync_run([&]() -> capy::task<capy::results<std::optional<int>>> {
            co_return co_await rx.recv();
        }());
        BOOST_TEST(ec2 == cc::error::closed);
        BOOST_TEST(ec2 == capy::cond::eof);
        BOOST_TEST(!v2.has_value());
    }

    void test_non_trivial_type_and_multiple_subscribers() {
        auto [tx, rx1] = cc::watch::channel<std::string>("alpha");
        auto rx2 = tx.subscribe();
        auto rx3 = rx1; // copyable Receiver

        BOOST_TEST_EQ(*rx1.borrow(), std::string("alpha"));
        BOOST_TEST_EQ(*rx2.borrow(), std::string("alpha"));

        capy::thread_pool pool(3);
        std::string got1, got2, got3;

        auto launch = [&](cc::watch::Receiver<std::string> r, std::string &dst) {
            capy::run_async(pool.get_executor())(
                [](cc::watch::Receiver<std::string> rx, std::string &out) -> capy::task<> {
                    auto [ec, val] = co_await rx.recv();
                    if (!ec && val.has_value()) {
                        out = *val;
                    }
                }(std::move(r), dst));
        };

        launch(std::move(rx1), got1);
        launch(std::move(rx2), got2);
        launch(std::move(rx3), got3);

        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        BOOST_TEST(tx.send("beta"));
        pool.join();

        BOOST_TEST_EQ(got1, std::string("beta"));
        BOOST_TEST_EQ(got2, std::string("beta"));
        BOOST_TEST_EQ(got3, std::string("beta"));
    }

    void test_stop_token_cancels() {
        auto [tx, rx] = cc::watch::channel<int>(1);
        std::stop_source stop_src;
        std::jthread canceller([&stop_src] {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            stop_src.request_stop();
        });
        auto [ec, val] = sync_run(
            stop_src.get_token(),
            [&]() -> capy::task<capy::results<std::optional<int>>> {
                co_return co_await rx.recv();
            }());
        BOOST_TEST(ec == capy::cond::canceled);
        BOOST_TEST(!val.has_value());
        (void)tx;
    }

    void run() {
        test_updates_and_mark_changed();
        test_non_trivial_type_and_multiple_subscribers();
        test_stop_token_cancels();
    }
};

TEST_SUITE(watch_test, "capy_conduit.watch");

// ---------------------------------------------------------------------------
// Boost.Capy composition (when_all / when_any) tests
// ---------------------------------------------------------------------------

struct composition_test {
    void test_when_all_across_channels() {
        auto [otx, orx] = cc::oneshot::channel<int>();
        auto [mtx, mrx] = cc::mpsc::unbounded<std::string>();

        std::jthread producer([otx = std::move(otx), mtx = std::move(mtx)]() mutable {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            otx.send(100);
            mtx.send("hello");
        });

        auto [ec, v1, v2] = sync_run(
            [&]() -> capy::task<capy::results<std::optional<int>, std::optional<std::string>>> {
                co_return co_await capy::when_all(std::move(orx), mrx.recv());
            }());

        BOOST_TEST(!ec);
        BOOST_TEST(v1.has_value());
        BOOST_TEST_EQ(*v1, 100);
        BOOST_TEST(v2.has_value());
        BOOST_TEST_EQ(*v2, std::string("hello"));
    }

    void test_when_any_select_cancels_loser() {
        auto [tx1, rx1] = cc::oneshot::channel<int>();
        auto [tx2, rx2] = cc::mpsc::unbounded<std::string>();

        std::jthread producer([&tx2] {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            tx2.send("winner");
        });

        auto result = sync_run(
            [&]() -> capy::task<std::variant<std::error_code, std::optional<int>, std::optional<std::string>>> {
                co_return co_await capy::when_any(std::move(rx1), rx2.recv());
            }());

        BOOST_TEST_EQ(result.index(), 2u);
        BOOST_TEST_EQ(*std::get<2>(result), std::string("winner"));
        // Losing oneshot receiver was canceled and detached by when_any's stop_token!
        BOOST_TEST(tx1.receiver_detached());
        BOOST_TEST(!tx1.send(1));
    }

    void test_destroy_while_suspended_all_channels() {
        capy::test::blocking_context ctx;
        auto ex = ctx.get_executor();

        auto park_and_destroy = [&](capy::task<> t) {
            auto h = t.handle();
            t.release();
            capy::chain_state st;
            capy::await_context env{capy::executor_ref(ex), {}, nullptr, &st};
            h.promise().set_environment(&env);
            h.resume();
            h.destroy();
        };

        // mpsc::RecvAwaiter
        {
            auto [tx, rx] = cc::mpsc::unbounded<int>();
            park_and_destroy([](cc::mpsc::Receiver<int> &r) -> capy::task<> {
                (void)co_await r.recv();
            }(rx));
            // Subsequent send & recv work cleanly after unlinked waiter was destroyed.
            BOOST_TEST(tx.send(7));
            BOOST_TEST_EQ(*rx.try_recv(), 7);
        }

        // mpsc::SendAwaiter
        {
            auto [tx, rx] = cc::mpsc::bounded<int>(1);
            BOOST_TEST(tx.try_send(1));
            park_and_destroy([](cc::mpsc::BoundedSender<int> &s) -> capy::task<> {
                (void)co_await s.send(2);
            }(tx));
            BOOST_TEST_EQ(*rx.try_recv(), 1);
            BOOST_TEST(!rx.try_recv().has_value());
        }

        // broadcast::RecvAwaiter
        {
            auto [tx, rx] = cc::broadcast::channel<int>(2);
            park_and_destroy([](cc::broadcast::Receiver<int> &r) -> capy::task<> {
                (void)co_await r.recv();
            }(rx));
            BOOST_TEST(tx.send(9));
            BOOST_TEST_EQ(*rx.try_recv(), 9);
        }

        // watch::WaitAwaiter
        {
            auto [tx, rx] = cc::watch::channel<int>(1);
            park_and_destroy([](cc::watch::Receiver<int> &r) -> capy::task<> {
                (void)co_await r.recv();
            }(rx));
            BOOST_TEST(tx.send(2));
            BOOST_TEST_EQ(*rx.borrow(), 2);
        }
    }

    void run() {
        test_when_all_across_channels();
        test_when_any_select_cancels_loser();
        test_destroy_while_suspended_all_channels();
    }
};

TEST_SUITE(composition_test, "capy_conduit.composition");
