#include <capy_conduit/capy_conduit.hpp>

#include <boost/capy.hpp>
#include <boost/capy/test/run_blocking.hpp>

#include <chrono>
#include <functional>
#include <iostream>
#include <string>
#include <thread>
#include <variant>
#include <vector>

namespace cc = capy_conduit;
namespace capy = boost::capy;

// 1. oneshot: single-value request/response handoff across threads
capy::task<> demo_oneshot() {
    auto [tx, rx] = cc::oneshot::channel<std::string>();

    std::jthread worker([tx = std::move(tx)]() mutable {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        tx.send("pong");
    });

    auto [ec, val] = co_await std::move(rx);
    if (!ec) {
        std::cout << "[oneshot] got: " << *val << "\n";
    }
}

// 2. mpsc: bounded channel with coroutine backpressure (capacity == 0 for rendezvous)
capy::task<> demo_mpsc_bounded() {
    auto [tx, rx] = cc::mpsc::bounded<int>(2);

    capy::thread_pool pool(2);
    capy::run_async(pool.get_executor())(
        [](cc::mpsc::BoundedSender<int> s) -> capy::task<> {
            for (int i = 1; i <= 4; ++i) {
                auto [ec] = co_await s.send(i);
                if (ec) {
                    break;
                }
            }
            s.close();
        }(tx));

    std::cout << "[mpsc::bounded] received:";
    for (;;) {
        auto [ec, val] = co_await rx.recv();
        if (ec == cc::error::closed) {
            break;
        }
        std::cout << ' ' << *val;
    }
    std::cout << "\n";
    pool.join();
}

// 3. broadcast: multi-consumer fan-out with lag reporting
capy::task<> demo_broadcast() {
    auto [tx, rx_fast] = cc::broadcast::channel<int>(2);
    auto rx_slow = tx.subscribe(); // receives only messages sent after subscribe()

    tx.send(1);
    tx.send(2);
    tx.send(3); // buffer capacity is 2 -> evicts 1; receivers lag behind
    tx.close();

    auto [ec, first] = co_await rx_slow.recv();
    if (ec == cc::error::lagged) {
        std::cout << "[broadcast] slow receiver lagged, skipped=" << rx_slow.last_lagged() << "\n";
    }

    std::cout << "[broadcast] resumed values:";
    for (;;) {
        auto [rec, val] = co_await rx_slow.recv();
        if (rec == cc::error::closed) {
            break;
        }
        std::cout << ' ' << *val;
    }
    std::cout << "\n";
    (void)rx_fast;
    (void)first;
}

// 4. watch: latest-value state / config distribution
capy::task<> demo_watch() {
    auto [tx, rx] = cc::watch::channel<std::string>("v1");
    std::cout << "[watch] current: " << *rx.borrow() << "\n";

    std::jthread updater([&tx] {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        tx.send("v2");
    });

    auto [ec, val] = co_await rx.changed();
    if (!ec) {
        std::cout << "[watch] updated: " << *val << "\n";
    }
}

// 5. Composable stream pipelines & StreamMap
capy::task<> demo_streams() {
    auto pipeline = cc::from_vector(std::vector<int>{1, 2, 3, 4, 5, 6})
                    | cc::async_map([](int v) { return v * 2; })
                    | cc::async_filter([](int v) { return v > 4; })
                    | cc::async_take(3);

    auto [ec, sum] = co_await cc::async_fold(std::move(pipeline), 0, std::plus<>{});
    if (!ec) {
        std::cout << "[stream] pipeline fold sum: " << sum << "\n";
    }

    cc::StreamMap<int> map;
    map.insert("alpha", cc::from_vector(std::vector<int>{1, 2}));
    map.insert("beta", cc::once(99) | cc::async_map([](int v) { return v + 1; }));

    auto [mec, entries] = co_await cc::collect(std::move(map));
    if (!mec) {
        std::cout << "[StreamMap] entries:";
        for (const auto &[name, value] : entries) {
            std::cout << ' ' << name << '=' << value;
        }
        std::cout << "\n";
    }
}

// 6. Select across channels using boost::capy::when_any
capy::task<> demo_select() {
    auto [tx1, rx1] = cc::oneshot::channel<int>();
    auto [tx2, rx2] = cc::mpsc::unbounded<std::string>();

    std::jthread producer([&tx2] {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        tx2.send("from mpsc");
    });

    auto winner = co_await capy::when_any(std::move(rx1), rx2.recv());
    if (winner.index() == 2) {
        std::cout << "[when_any] winner #2: " << *std::get<2>(winner)
                  << " (oneshot detached=" << std::boolalpha << tx1.receiver_detached() << ")\n";
    }
}

#if defined(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE) && CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE
// 7. mpsc::lockfree_unbounded: high-throughput multi-producer lock-free queue
capy::task<> demo_mpsc_lockfree() {
    auto [tx, rx] = cc::mpsc::lockfree_unbounded<int>();
    auto ptok = tx.make_producer_token();
    tx.send(ptok, 10);
    tx.send(ptok, 20);
    tx.close();

    auto [ec, vals] = co_await cc::collect(std::move(rx));
    std::cout << "[mpsc::lockfree_unbounded] received:";
    if (!ec) {
        for (int v : vals) {
            std::cout << ' ' << v;
        }
    }
    std::cout << "\n";
}
#endif

capy::task<> run_all() {
    co_await demo_oneshot();
    co_await demo_mpsc_bounded();
    co_await demo_broadcast();
    co_await demo_watch();
    co_await demo_streams();
    co_await demo_select();
#if defined(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE) && CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE
    co_await demo_mpsc_lockfree();
#endif
}

int main() {
    capy::test::run_blocking()(run_all());
    return 0;
}
