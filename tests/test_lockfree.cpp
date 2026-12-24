#include <capy_conduit/channels/mpsc_lockfree.hpp>

#include <boost/capy.hpp>
#include <boost/capy/test/run_blocking.hpp>
#include "test_suite.hpp"

#include <atomic>
#include <chrono>
#include <iterator>
#include <memory>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace cc = capy_conduit;
namespace capy = boost::capy;

static_assert(capy::ContextAwaitable<cc::mpsc::LockfreeRecvAwaiter<int>>);
static_assert(capy::ContextAwaitable<cc::mpsc::LockfreeRecvAwaiter<std::unique_ptr<int>>>);

namespace {

template <typename T>
T lf_sync_run(capy::task<T> t) {
    std::optional<T> out;
    capy::test::run_blocking([&](T v) { out.emplace(std::move(v)); })(std::move(t));
    return std::move(*out);
}

template <typename T>
T lf_sync_run(std::stop_token st, capy::task<T> t) {
    std::optional<T> out;
    capy::test::run_blocking(std::move(st), [&](T v) { out.emplace(std::move(v)); })(std::move(t));
    return std::move(*out);
}

} // namespace

struct mpsc_lockfree_test {
    void test_basic_send_batch_and_recv() {
        auto [tx, rx] = cc::mpsc::lockfree_unbounded<int>();
        auto ptok = tx.make_producer_token();
        BOOST_TEST(tx.send(ptok, 1));
        BOOST_TEST(tx.send(2));
        BOOST_TEST(tx.send(ptok, 3));
        tx.close();
        BOOST_TEST(!tx.send(4));

        std::vector<int> out;
        std::size_t n = rx.try_recv_batch(std::back_inserter(out), 16);
        BOOST_TEST_EQ(n, 3u);
        BOOST_TEST_EQ(out.size(), 3u);
        BOOST_TEST_EQ(std::accumulate(out.begin(), out.end(), 0), 6);

        // Coroutine drain + closed detection
        auto [tx2, rx2] = cc::mpsc::lockfree_unbounded<int>();
        BOOST_TEST(tx2.send(10));
        BOOST_TEST(tx2.send(20));
        tx2.close();

        auto sum = lf_sync_run([&]() -> capy::task<int> {
            int acc = 0;
            for (;;) {
                auto [ec, val] = co_await rx2.recv();
                if (ec == cc::error::closed) {
                    BOOST_TEST(ec == capy::cond::eof);
                    break;
                }
                BOOST_TEST(!ec);
                acc += *val;
            }
            co_return acc;
        }());
        BOOST_TEST_EQ(sum, 30);
    }

    void test_move_only_and_multi_producer_stress() {
        auto [tx, rx] = cc::mpsc::lockfree_unbounded<std::unique_ptr<int>>();
        constexpr int kProducers = 4;
        constexpr int kPerProducer = 500;

        std::vector<std::thread> threads;
        threads.reserve(kProducers);
        for (int p = 0; p < kProducers; ++p) {
            threads.emplace_back([tx] {
                auto ptok = tx.make_producer_token();
                for (int i = 0; i < kPerProducer; ++i) {
                    BOOST_TEST(tx.send(ptok, std::make_unique<int>(1)));
                }
            });
        }

        // Drop local sender copy so channel closes once all producer threads exit.
        {
            auto drop = std::move(tx);
            (void)drop;
        }

        auto [got, sum] = lf_sync_run([&]() -> capy::task<std::pair<int, int>> {
            int count = 0;
            int total = 0;
            for (;;) {
                auto [ec, val] = co_await rx.recv();
                if (ec == cc::error::closed) {
                    break;
                }
                BOOST_TEST(!ec);
                BOOST_TEST(val.has_value());
                total += *(*val);
                ++count;
            }
            co_return std::pair<int, int>{count, total};
        }());

        for (auto &t : threads) {
            t.join();
        }
        BOOST_TEST_EQ(got, kProducers * kPerProducer);
        BOOST_TEST_EQ(sum, kProducers * kPerProducer);
    }

    void test_stop_token_cancels_parked() {
        auto [tx, rx] = cc::mpsc::lockfree_unbounded<std::string>();
        std::stop_source stop_src;
        std::jthread canceller([&stop_src] {
            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            stop_src.request_stop();
        });

        auto [ec, val] = lf_sync_run(
            stop_src.get_token(),
            [&]() -> capy::task<capy::results<std::optional<std::string>>> {
                co_return co_await rx.recv();
            }());
        BOOST_TEST(ec == capy::cond::canceled);
        BOOST_TEST(!val.has_value());
        (void)tx;
    }

    void test_concurrent_recv_violation_and_destroy_while_suspended() {
        // Concurrent receive throws std::logic_error
        {
            auto [tx, rx] = cc::mpsc::lockfree_unbounded<int>();
            BOOST_TEST_THROWS(
                capy::test::run_blocking()([&]() -> capy::task<> {
                    (void)co_await capy::when_all(rx.recv(), rx.recv());
                }()),
                std::logic_error);
            tx.close();
        }

        // Destroying coroutine while suspended cleanly unlinks waiter
        {
            capy::test::blocking_context ctx;
            auto ex = ctx.get_executor();
            auto [tx, rx] = cc::mpsc::lockfree_unbounded<int>();

            auto t = [](cc::mpsc::LockfreeReceiver<int> &r) -> capy::task<> {
                (void)co_await r.recv();
            }(rx);

            auto h = t.handle();
            t.release();
            capy::chain_state st;
            capy::await_context env{capy::executor_ref(ex), {}, nullptr, &st};
            h.promise().set_environment(&env);
            h.resume();
            h.destroy();

            BOOST_TEST(tx.send(77));
            auto v = rx.try_recv();
            BOOST_TEST(v.has_value());
            BOOST_TEST_EQ(*v, 77);
        }
    }

    void run() {
        test_basic_send_batch_and_recv();
        test_move_only_and_multi_producer_stress();
        test_stop_token_cancels_parked();
        test_concurrent_recv_violation_and_destroy_while_suspended();
    }
};

TEST_SUITE(mpsc_lockfree_test, "capy_conduit.mpsc_lockfree");
