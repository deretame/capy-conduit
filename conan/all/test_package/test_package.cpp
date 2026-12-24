#include <capy_conduit/capy_conduit.hpp>

#include <boost/capy.hpp>
#include <boost/capy/test/run_blocking.hpp>

#include <cassert>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace cc = capy_conduit;
namespace capy = boost::capy;

capy::task<> run_checks() {
    // oneshot
    {
        auto [tx, rx] = cc::oneshot::channel<std::string>();
        std::jthread worker([tx = std::move(tx)]() mutable { tx.send("pong"); });
        auto [ec, val] = co_await std::move(rx);
        assert(!ec && val.has_value() && *val == "pong");
    }

    // mpsc bounded
    {
        auto [tx, rx] = cc::mpsc::bounded<int>(2);
        tx.try_send(1);
        tx.try_send(2);
        tx.close();

        std::vector<int> out;
        for (;;) {
            auto [ec, val] = co_await rx.recv();
            if (ec == cc::error::closed) {
                break;
            }
            assert(!ec && val.has_value());
            out.push_back(*val);
        }
        assert((out == std::vector<int>{1, 2}));
    }

    // broadcast
    {
        auto [tx, rx] = cc::broadcast::channel<int>(2);
        tx.send(7);
        auto [ec, val] = co_await rx.recv();
        assert(!ec && val.has_value() && *val == 7);
    }

    // watch
    {
        auto [tx, rx] = cc::watch::channel<int>(1);
        tx.send(2);
        auto [ec, val] = co_await rx.changed();
        assert(!ec && val.has_value() && *val == 2);
    }

#if defined(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE) && CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE
    // mpsc lockfree_unbounded
    {
        auto [tx, rx] = cc::mpsc::lockfree_unbounded<int>();
        tx.send(99);
        tx.close();
        auto [ec, val] = co_await rx.recv();
        assert(!ec && val.has_value() && *val == 99);
    }
#endif
}

int main() {
    capy::test::run_blocking()(run_checks());
    return 0;
}
