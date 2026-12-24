#include <capy_conduit/capy_conduit.hpp>

#include <boost/capy.hpp>
#include <boost/capy/test/run_blocking.hpp>
#include "test_suite.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace cc = capy_conduit;
namespace capy = boost::capy;

// Compile-time checks: all channel receivers and stream types model async_stream.
static_assert(cc::async_stream<cc::mpsc::Receiver<int>>);
static_assert(cc::async_stream<cc::broadcast::Receiver<int>>);
static_assert(cc::async_stream<cc::watch::Receiver<int>>);
static_assert(cc::async_stream<cc::EmptyStream<int>>);
static_assert(cc::async_stream<cc::OnceStream<std::unique_ptr<int>>>);
static_assert(cc::async_stream<cc::FromVectorStream<std::unique_ptr<int>>>);
static_assert(cc::async_stream<cc::OneshotStream<int>>);
static_assert(cc::async_stream<cc::AnyAsyncStream<int>>);
static_assert(cc::async_stream<cc::StreamMap<int>>);

namespace {

template <typename T>
T stream_sync_run(capy::task<T> t) {
    std::optional<T> out;
    capy::test::run_blocking([&](T v) { out.emplace(std::move(v)); })(std::move(t));
    return std::move(*out);
}

template <typename T>
T stream_sync_run(std::stop_token st, capy::task<T> t) {
    std::optional<T> out;
    capy::test::run_blocking(std::move(st), [&](T v) { out.emplace(std::move(v)); })(std::move(t));
    return std::move(*out);
}

} // namespace

struct stream_test {
    void test_sources_empty_once_vector_oneshot() {
        auto [ec1, v1] = stream_sync_run(cc::collect(cc::from_vector(std::vector<int>{1, 2, 3})));
        BOOST_TEST(!ec1);
        BOOST_TEST((v1 == std::vector<int>{1, 2, 3}));

        auto [ec2, v2] = stream_sync_run(cc::collect(cc::once(7)));
        BOOST_TEST(!ec2);
        BOOST_TEST((v2 == std::vector<int>{7}));

        auto [ec3, v3] = stream_sync_run(cc::collect(cc::empty<int>()));
        BOOST_TEST(!ec3);
        BOOST_TEST(v3.empty());

        auto [tx, rx] = cc::oneshot::channel<std::string>();
        tx.send("one");
        auto [ec4, v4] = stream_sync_run(cc::collect(cc::from_oneshot(std::move(rx))));
        BOOST_TEST(!ec4);
        BOOST_TEST((v4 == std::vector<std::string>{"one"}));
    }

    void test_map_filter_take_pipeline_sync_and_async_lambdas() {
        auto [ec, vec] = stream_sync_run(
            cc::from_vector(std::vector<int>{1, 2, 3, 4, 5, 6})
            | cc::async_map([](int x) { return x * 2; })
            | cc::async_filter([](int x) { return x > 4; })
            | cc::async_take(3)
            | cc::collect());
        BOOST_TEST(!ec);
        BOOST_TEST((vec == std::vector<int>{6, 8, 10}));

        // Async (coroutine) transform and predicate
        auto [ec2, vec2] = stream_sync_run(
            cc::from_vector(std::vector<int>{1, 2, 3, 4})
            | cc::async_map([](int x) -> capy::task<int> { co_return x + 10; })
            | cc::async_filter([](int x) -> capy::task<bool> { co_return (x % 2) == 0; })
            | cc::collect());
        BOOST_TEST(!ec2);
        BOOST_TEST((vec2 == std::vector<int>{12, 14}));

        // Take beyond end finishes cleanly
        auto [ec3, vec3] = stream_sync_run(
            cc::collect(cc::from_vector(std::vector<int>{1, 2}) | cc::async_take(5)));
        BOOST_TEST(!ec3);
        BOOST_TEST((vec3 == std::vector<int>{1, 2}));
    }

    void test_skip_skip_while_take_while() {
        auto [ec1, v1] = stream_sync_run(cc::collect(
            cc::from_vector(std::vector<int>{1, 2, 3, 4, 5})
            | cc::async_skip(2)
            | cc::async_take_while([](int x) { return x < 5; })));
        BOOST_TEST(!ec1);
        BOOST_TEST((v1 == std::vector<int>{3, 4}));

        auto [ec2, v2] = stream_sync_run(cc::collect(
            cc::from_vector(std::vector<int>{1, 2, 3, 4, 5})
            | cc::async_skip_while([](int x) { return x < 3; })));
        BOOST_TEST(!ec2);
        BOOST_TEST((v2 == std::vector<int>{3, 4, 5}));
    }

    void test_scan_fold_count_first_for_each() {
        auto [ec1, scanned] = stream_sync_run(cc::collect(
            cc::from_vector(std::vector<int>{1, 2, 3, 4})
            | cc::async_scan(0, [](int acc, int v) { return acc + v; })));
        BOOST_TEST(!ec1);
        BOOST_TEST((scanned == std::vector<int>{1, 3, 6, 10}));

        auto [ec2, folded] = stream_sync_run(
            cc::from_vector(std::vector<int>{1, 2, 3, 4})
            | cc::async_fold(0, std::plus<>{}));
        BOOST_TEST(!ec2);
        BOOST_TEST_EQ(folded, 10);

        auto [ec3, n] = stream_sync_run(
            cc::count(cc::from_vector(std::vector<int>{1, 2, 3, 4, 5})));
        BOOST_TEST(!ec3);
        BOOST_TEST_EQ(n, 5u);

        auto [ec4, fst] = stream_sync_run(
            cc::first(cc::from_vector(std::vector<int>{42, 43})));
        BOOST_TEST(!ec4);
        BOOST_TEST(fst.has_value());
        BOOST_TEST_EQ(*fst, 42);

        auto [ec5, empty_fst] = stream_sync_run(cc::first(cc::empty<int>()));
        BOOST_TEST(!ec5);
        BOOST_TEST(!empty_fst.has_value());

        int sum = 0;
        auto [ec6] = stream_sync_run(
            cc::from_vector(std::vector<int>{1, 2, 3, 4})
            | cc::async_for_each([&sum](int v) { sum += v; }));
        BOOST_TEST(!ec6);
        BOOST_TEST_EQ(sum, 10);
    }

    void test_flat_map_and_zip() {
        auto [ec1, flat] = stream_sync_run(cc::collect(
            cc::from_vector(std::vector<int>{1, 2, 3})
            | cc::async_flat_map([](int x) {
                  return cc::from_vector(std::vector<int>{x, x * 10});
              })));
        BOOST_TEST(!ec1);
        BOOST_TEST((flat == std::vector<int>{1, 10, 2, 20, 3, 30}));

        auto a = cc::from_vector(std::vector<int>{1, 2, 3});
        auto b = cc::from_vector(std::vector<char>{'a', 'b', 'c'});
        auto [ec2, zipped] = stream_sync_run(cc::collect(cc::async_zip(std::move(a), std::move(b))));
        BOOST_TEST(!ec2);
        BOOST_TEST_EQ(zipped.size(), 3u);
        BOOST_TEST((zipped[0] == std::pair<int, char>{1, 'a'}));
        BOOST_TEST((zipped[1] == std::pair<int, char>{2, 'b'}));
        BOOST_TEST((zipped[2] == std::pair<int, char>{3, 'c'}));

        // Unequal lengths stop cleanly at the shorter stream.
        auto [ec3, zipped2] = stream_sync_run(cc::collect(cc::async_zip(
            cc::from_vector(std::vector<int>{1, 2}),
            cc::from_vector(std::vector<int>{10, 20, 30}))));
        BOOST_TEST(!ec3);
        BOOST_TEST_EQ(zipped2.size(), 2u);
    }

    void test_move_only_stream_pipeline() {
        std::vector<std::unique_ptr<int>> items;
        items.push_back(std::make_unique<int>(2));
        items.push_back(std::make_unique<int>(5));
        items.push_back(std::make_unique<int>(8));

        auto [ec, total] = stream_sync_run(
            cc::from_vector(std::move(items))
            | cc::async_filter([](const std::unique_ptr<int> &p) { return *p > 3; })
            | cc::async_map([](std::unique_ptr<int> p) { return *p * 10; })
            | cc::async_fold(0, std::plus<>{}));
        BOOST_TEST(!ec);
        BOOST_TEST_EQ(total, 130);
    }

    void test_merge_and_async_merge_lossless() {
        // Round-robin merge
        {
            auto [ec, res] = stream_sync_run(cc::collect(cc::merge(
                cc::from_vector(std::vector<int>{1, 2}),
                cc::from_vector(std::vector<int>{10, 20}))));
            BOOST_TEST(!ec);
            std::sort(res.begin(), res.end());
            BOOST_TEST((res == std::vector<int>{1, 2, 10, 20}));
        }

        // Concurrent async_merge over channels with async producers (verifies zero item loss!)
        {
            auto [tx1, rx1] = cc::mpsc::unbounded<int>();
            auto [tx2, rx2] = cc::mpsc::unbounded<int>();
            auto [tx3, rx3] = cc::mpsc::unbounded<int>();

            std::jthread p1([tx1 = std::move(tx1)]() mutable {
                for (int i = 1; i <= 50; ++i) {
                    tx1.send(i);
                }
                tx1.close();
            });
            std::jthread p2([tx2 = std::move(tx2)]() mutable {
                for (int i = 101; i <= 150; ++i) {
                    tx2.send(i);
                }
                tx2.close();
            });
            std::jthread p3([tx3 = std::move(tx3)]() mutable {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
                for (int i = 201; i <= 250; ++i) {
                    tx3.send(i);
                }
                tx3.close();
            });

            std::vector<cc::mpsc::Receiver<int>> sources;
            sources.push_back(std::move(rx1));
            sources.push_back(std::move(rx2));
            sources.push_back(std::move(rx3));

            auto [ec, res] = stream_sync_run(cc::collect(cc::async_merge(std::move(sources))));
            BOOST_TEST(!ec);
            BOOST_TEST_EQ(res.size(), 150u);
            std::sort(res.begin(), res.end());
            BOOST_TEST_EQ(res.front(), 1);
            BOOST_TEST_EQ(res.back(), 250);
        }
    }

    void test_any_stream_and_stream_map() {
        // AnyAsyncStream
        auto erased = cc::erase_stream(
            cc::from_vector(std::vector<int>{1, 2, 3})
            | cc::async_map([](int v) { return v + 10; }));
        auto [ec1, v1] = stream_sync_run(cc::collect(std::move(erased)));
        BOOST_TEST(!ec1);
        BOOST_TEST((v1 == std::vector<int>{11, 12, 13}));

        // StreamMap multiplexing heterogeneous streams + live channel
        auto [tx, rx] = cc::mpsc::unbounded<int>();
        std::jthread sender([tx = std::move(tx)]() mutable {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            tx.send(99);
            tx.close();
        });

        cc::StreamMap<int> map;
        map.insert("vec", cc::from_vector(std::vector<int>{1, 2}));
        map.insert("once", cc::once(10) | cc::async_map([](int v) { return v * 2; }));
        map.insert("chan", std::move(rx));
        BOOST_TEST_EQ(map.size(), 3u);
        BOOST_TEST(map.contains("chan"));

        auto [ec2, entries] = stream_sync_run(cc::collect(std::move(map)));
        BOOST_TEST(!ec2);
        BOOST_TEST_EQ(entries.size(), 4u);

        std::sort(entries.begin(), entries.end());
        BOOST_TEST((entries[0] == std::pair<std::string, int>{"chan", 99}));
        BOOST_TEST((entries[1] == std::pair<std::string, int>{"once", 20}));
        BOOST_TEST((entries[2] == std::pair<std::string, int>{"vec", 1}));
        BOOST_TEST((entries[3] == std::pair<std::string, int>{"vec", 2}));
    }

    void test_subscribe_and_cancellation() {
        // Normal subscribe completion
        {
            capy::thread_pool pool(2);
            std::vector<int> seen;
            std::atomic<bool> done{false};

            auto sub = cc::subscribe(
                pool.get_executor(),
                cc::from_vector(std::vector<int>{3, 4, 5}),
                [&seen](int v) { seen.push_back(v); },
                [&done] { done.store(true, std::memory_order_release); });

            auto [ec] = stream_sync_run(sub.wait());
            pool.join();
            BOOST_TEST(!ec);
            BOOST_TEST(done.load());
            BOOST_TEST((seen == std::vector<int>{3, 4, 5}));
        }

        // Cancel live subscribe on idle channel
        {
            capy::thread_pool pool(1);
            auto [tx, rx] = cc::mpsc::unbounded<int>();
            std::atomic<bool> got_cancel{false};

            auto sub = cc::subscribe(
                pool.get_executor(),
                std::move(rx),
                [](int) {},
                [] {},
                [&got_cancel](std::error_code ec) {
                    if (ec == capy::cond::canceled) {
                        got_cancel.store(true, std::memory_order_release);
                    }
                });

            std::this_thread::sleep_for(std::chrono::milliseconds(15));
            sub.cancel();
            auto [ec] = stream_sync_run(sub.on_empty());
            pool.join();
            BOOST_TEST(!ec);
            BOOST_TEST(got_cancel.load());
            (void)tx;
        }

        // Cancel StreamMap via stop_token
        {
            auto [tx1, rx1] = cc::mpsc::unbounded<int>();
            auto [tx2, rx2] = cc::mpsc::unbounded<int>();
            tx1.close(); // one closed, one idle

            cc::StreamMap<int> map;
            map.insert("a", std::move(rx1));
            map.insert("b", std::move(rx2));

            std::stop_source stop_src;
            std::jthread canceller([&stop_src] {
                std::this_thread::sleep_for(std::chrono::milliseconds(15));
                stop_src.request_stop();
            });

            auto [ec, val] = stream_sync_run(stop_src.get_token(), map.next());
            BOOST_TEST(ec == capy::cond::canceled);
            BOOST_TEST(!val.has_value());
            (void)tx2;
        }
    }

    void run() {
        test_sources_empty_once_vector_oneshot();
        test_map_filter_take_pipeline_sync_and_async_lambdas();
        test_skip_skip_while_take_while();
        test_scan_fold_count_first_for_each();
        test_flat_map_and_zip();
        test_move_only_stream_pipeline();
        test_merge_and_async_merge_lossless();
        test_any_stream_and_stream_map();
        test_subscribe_and_cancellation();
    }
};

TEST_SUITE(stream_test, "capy_conduit.stream");
