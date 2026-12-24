# capy-conduit

English | [中文](README.zh-CN.md)

Header-only, **Tokio-inspired** C++20 coroutine-native async channels built on **[Boost.Capy](https://github.com/cppalliance/capy)** (`ContextAwaitable` / `coro_chain` / `results<...>`).

`capy-conduit` brings the four core channels from [`exec-conduit`](https://github.com/deretame/exec-conduit) (`tokio::sync` style) natively into Boost.Capy's coroutine protocol — zero heap allocation on suspend, full `std::stop_token` cooperative cancellation, safe `coro_chain` abandonment on teardown, and seamless composition with `boost::capy::when_all` and `boost::capy::when_any`.

| `capy-conduit` | Rust / Tokio equivalent |
| --- | --- |
| `oneshot` | `tokio::sync::oneshot` |
| `mpsc` (`unbounded`, `bounded`, rendezvous, `lockfree_unbounded`) | `tokio::sync::mpsc` |
| `broadcast` (`error::lagged` / `broadcast_lagged`) | `tokio::sync::broadcast` |
| `watch` (`borrow`, `mark_changed`, `changed`) | `tokio::sync::watch` |
| `async_stream` adaptors & `StreamMap` | `tokio_stream::StreamExt` / `StreamMap` |

## What's Inside

All channel awaitables model `boost::capy::ContextAwaitable` and return `boost::capy::results<...>` (`std::tuple<std::error_code, ...>`):

- **`capy_conduit::oneshot`** (`capy_conduit/channels/oneshot.hpp`)
  - Lock-free single-word atomic state machine with intrusive refcounting (no `std::mutex`, no `std::shared_ptr`).
  - Supports move-only & non-default-constructible payloads, `send`, `send(std::optional<T>&)` (preserves value on failure), `send_error(std::exception_ptr)`, `close`, `try_recv`, and `receiver_detached`.
  - Directly awaitable via `co_await std::move(rx)` or `co_await rx.recv()`.
- **`capy_conduit::mpsc`** (`capy_conduit/channels/mpsc.hpp`, `capy_conduit/channels/mpsc_lockfree.hpp`)
  - `unbounded<T>()` — strict global FIFO multi-producer, single-consumer channel.
  - `bounded<T>(capacity)` — contiguous ring buffer (`detail::RingBuffer`) with coroutine backpressure (`co_await tx.send(v)`), plus `capacity == 0` rendezvous mode for direct sender-to-receiver handoff.
  - `lockfree_unbounded<T>()` (feature `concurrentqueue`) — lock-free multi-producer, single-consumer channel backed by `moodycamel::ConcurrentQueue` (per-producer FIFO, optional `ProducerToken`, zero-mutex fast path, Dekker-fenced parking, `try_recv_batch`).
  - `try_send`, `try_recv`, and `try_recv_batch` (drains items under one lock and wakes parked senders via intrusive `boost::capy::work_queue` with zero heap allocation).
- **`capy_conduit::broadcast`** (`capy_conduit/channels/broadcast.hpp`)
  - Multi-producer, multi-consumer contiguous ring-buffered channel with per-receiver cursors and tail `subscribe()`.
  - Slow receivers receive `capy_conduit::error::lagged` (with `rx.last_lagged()` recording the exact skipped count and cursor advancing cleanly to the oldest retained item); `try_recv()` throws `broadcast_lagged`.
- **`capy_conduit::watch`** (`capy_conduit/channels/watch.hpp`)
  - Single-producer, multi-consumer latest-value channel with version tracking, `borrow()`, `has_changed()`, `mark_changed()`, `subscribe()`, and copyable `Receiver`.
  - Lock-free atomic `borrow()` fast path for small lock-free trivially copyable types (`std::atomic<T>::is_always_lock_free`).
- **Async Streams** (`capy_conduit/stream/async_stream.hpp`): composable `operator|` pipelines built directly on Boost.Capy (`ContextAwaitable` / `task` / `when_all` / `when_any`); all channel receivers satisfy `async_stream` out of the box.
  - Sources: `empty`, `once`, `from_vector`, `from_oneshot`.
  - Adaptors (support both sync and coroutine/awaitable callbacks): `async_map`, `async_filter`, `async_take`, `async_take_while`, `async_skip`, `async_skip_while`, `async_scan`, `async_flat_map`, `async_zip`, `merge`, `async_merge` (lossless concurrent fan-in via `when_any`).
  - Consumers (direct call or piped via `operator|`): `async_for_each`, `async_fold`, `collect`, `count`, `first`, and executor-driven push consumer `subscribe`.
  - Erasure & fan-in: `AnyAsyncStream` / `erase_stream`, `StreamMap` (dynamic concurrent lossless multiplexer).
- **Unified Error Codes** (`capy_conduit/error.hpp`)
  - `capy_conduit::error::closed` — channel closed and drained (compares equal to `boost::capy::cond::eof`).
  - `capy_conduit::error::lagged` — broadcast receiver lagged behind the ring buffer.
  - Cancellation returns `boost::capy::error::canceled` (compares equal to `boost::capy::cond::canceled` and `std::errc::operation_canceled`).

## Quick Examples

A complete runnable version lives in [`examples/quickstart.cpp`](examples/quickstart.cpp).

### 1. `oneshot`

```cpp
#include <capy_conduit/channels/oneshot.hpp>
#include <boost/capy/task.hpp>

boost::capy::task<> example() {
    auto [tx, rx] = capy_conduit::oneshot::channel<std::string>();

    std::jthread worker([tx = std::move(tx)]() mutable {
        tx.send("pong");
    });

    auto [ec, val] = co_await std::move(rx);
    // !ec && *val == "pong"
    // If tx.close() was called instead: ec == capy_conduit::error::closed (== boost::capy::cond::eof).
    // If tx.send_error(ep) was called: rethrows ep.
}
```

### 2. `mpsc` — bounded backpressure, rendezvous & `lockfree_unbounded`

```cpp
#include <capy_conduit/channels/mpsc.hpp>

// Use capacity == 0 for rendezvous (direct sender-to-receiver handoff).
auto [tx, rx] = capy_conduit::mpsc::bounded<int>(2);

// Producer coroutine:
auto [send_ec] = co_await tx.send(42);

// Consumer coroutine:
for (;;) {
    auto [ec, val] = co_await rx.recv();
    if (ec == capy_conduit::error::closed) {
        break;
    }
    // process *val
}
```

With `-DCAPY_CONDUIT_ENABLE_CONCURRENTQUEUE=ON`:

```cpp
#include <capy_conduit/channels/mpsc_lockfree.hpp>

auto [tx, rx] = capy_conduit::mpsc::lockfree_unbounded<int>();
auto ptok = tx.make_producer_token();
tx.send(ptok, 42);
auto [ec, val] = co_await rx.recv();
```

### 3. `broadcast` — fan-out with lag detection

```cpp
#include <capy_conduit/channels/broadcast.hpp>

auto [tx, rx_fast] = capy_conduit::broadcast::channel<int>(2);
auto rx_slow = tx.subscribe();

tx.send(1);
tx.send(2);
tx.send(3); // evicts 1

auto [ec, val] = co_await rx_slow.recv();
if (ec == capy_conduit::error::lagged) {
    // rx_slow.last_lagged() == 1; next co_await rx_slow.recv() yields 2.
}
```

### 4. `watch` — latest-value state updates

```cpp
#include <capy_conduit/channels/watch.hpp>

auto [tx, rx] = capy_conduit::watch::channel<std::string>("v1");
auto current = rx.borrow(); // std::optional<std::string>{"v1"}

tx.send("v2");
auto [ec, updated] = co_await rx.changed();
// !ec && *updated == "v2"
```

### 5. Composable stream pipelines & `StreamMap`

```cpp
#include <capy_conduit/stream/async_stream.hpp>

namespace cc = capy_conduit;

auto pipeline = cc::from_vector(std::vector<int>{1, 2, 3, 4, 5, 6})
                | cc::async_map([](int v) { return v * 2; })
                | cc::async_filter([](int v) { return v > 4; })
                | cc::async_take(3);

auto [ec, sum] = co_await cc::async_fold(std::move(pipeline), 0, std::plus<>{});
// !ec && sum == 24 (6 + 8 + 10)

// Multiplex named heterogeneous streams (channels, pipelines, etc.).
cc::StreamMap<int> map;
map.insert("alpha", cc::from_vector(std::vector<int>{1, 2}));
map.insert("beta", cc::once(99) | cc::async_map([](int v) { return v + 1; }));
auto [mec, entries] = co_await cc::collect(std::move(map));
```

### 6. `when_any` — select across channels

```cpp
#include <capy_conduit/capy_conduit.hpp>
#include <boost/capy/when_any.hpp>

auto winner = co_await boost::capy::when_any(std::move(oneshot_rx), mpsc_rx.recv());
// Losing branch is automatically canceled via std::stop_token.
```

## Building & CMake Integration

Requires CMake >= 3.20 and a C++20 compiler.

### Dependency Discovery (Optional Download)

`capy-conduit` checks for an existing `Boost::capy` target or an installed `boost_capy` CMake package (`find_package(boost_capy CONFIG QUIET)`) **first**:

- **Zero-setup auto-fetch (default)**: if `Boost::capy` is not already available and `CAPY_CONDUIT_FETCH_CAPY=ON`, CMake fetches [`cppalliance/capy`](https://github.com/cppalliance/capy) via `FetchContent`.
- **Bring your own Capy (no download)**: install `boost_capy` yourself (or `add_subdirectory` it before `capy-conduit`) and pass `-DCAPY_CONDUIT_FETCH_CAPY=OFF -DCMAKE_PREFIX_PATH=/path/to/capy-install` (or `-DFETCHCONTENT_SOURCE_DIR_BOOST_CAPY=/path/to/capy-src`).
- The same pattern applies to `concurrentqueue` (`CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE=ON`, `CAPY_CONDUIT_FETCH_CONCURRENTQUEUE=ON/OFF`).

```bash
cmake -B build -DCAPY_CONDUIT_ENABLE_CONCURRENTQUEUE=ON
cmake --build build
ctest --test-dir build --output-on-failure
```

### CMake Options

| Option | Default | Description |
| --- | --- | --- |
| `CAPY_CONDUIT_FETCH_CAPY` | `ON` | Fetch `cppalliance/capy` via `FetchContent` if `Boost::capy` is not already found |
| `CAPY_CONDUIT_CAPY_GIT_REPOSITORY` | `https://github.com/cppalliance/capy.git` | Git URL for Boost.Capy |
| `CAPY_CONDUIT_CAPY_GIT_TAG` | `develop` | Git branch, tag, or commit for Boost.Capy |
| `CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE` | `OFF` | Enable `mpsc::lockfree_unbounded` (`moodycamel::ConcurrentQueue`) |
| `CAPY_CONDUIT_FETCH_CONCURRENTQUEUE` | `ON` | Fetch `cameron314/concurrentqueue` via `FetchContent` when enabled and not found |
| `CAPY_CONDUIT_CONCURRENTQUEUE_GIT_REPOSITORY` | `https://github.com/cameron314/concurrentqueue.git` | Git URL for `concurrentqueue` |
| `CAPY_CONDUIT_CONCURRENTQUEUE_GIT_TAG` | `v1.0.5` | Git branch, tag, or commit for `concurrentqueue` |
| `CAPY_CONDUIT_INSTALL` | `ON` (top-level) | Generate install rules and exported CMake package configs |
| `CAPY_CONDUIT_INSTALL_CPS` | `OFF` | Install CPS (`capy-conduit.cps`) package metadata (requires CMake >= 4.3) |
| `CAPY_CONDUIT_BUILD_TESTS` | `ON` (top-level) | Build unit tests |
| `CAPY_CONDUIT_BUILD_EXAMPLES` | `ON` (top-level) | Build `examples/quickstart.cpp` |

### Consuming via CMake (`FetchContent` / `find_package` / CPS)

**`FetchContent` from GitHub:**

```cmake
include(FetchContent)
FetchContent_Declare(
    capy-conduit
    GIT_REPOSITORY https://github.com/deretame/capy-conduit.git
    GIT_TAG main
    GIT_SUBMODULES ""
)
FetchContent_MakeAvailable(capy-conduit)

target_link_libraries(my_app PRIVATE capy_conduit::capy_conduit)
```

**Installed package (`find_package`):**

```cmake
find_package(capy-conduit CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE capy_conduit::capy_conduit)
```

**CPS (CMake >= 4.3):**

Pass `-DCAPY_CONDUIT_INSTALL_CPS=ON` to emit `cps/capy-conduit/capy-conduit.cps` alongside the standard CMake config files. Note that CMake's CPS exporter requires any linked imported dependencies to reside in their package's canonical namespace (it works out of the box when `capy-conduit` is installed with `-DCAPY_CONDUIT_FETCH_CAPY=OFF` as a standalone header package, or when `Boost::capy` is linked in-tree via `$<BUILD_INTERFACE:Boost::capy>`).

### Conan 2 Usage

Consume directly from GitHub with Conan's [`git` requirement](https://docs.conan.io/2/devops/git_requires.html) (Conan 2.35+):

```python
def requirements(self):
    self.requires("capy-conduit/0.2.0", git="deretame/capy-conduit")
```

Or export locally:

```bash
conan create . -tf conan/all/test_package -s compiler.cppstd=20 --build=missing
# With lockfree_unbounded:
conan create . -tf conan/all/test_package -s compiler.cppstd=20 -o "capy-conduit/*:with_concurrentqueue=True" --build=missing
```

> **Note:** Because `Boost.Capy` is not yet published in ConanCenterIndex, the Conan package exports `capy-conduit`'s headers (and optional `concurrentqueue/1.0.5`), while consumers provide `Boost::capy` via CMake (`find_package(boost_capy)` or `FetchContent`), as demonstrated in [`conan/all/test_package/CMakeLists.txt`](conan/all/test_package/CMakeLists.txt).

### vcpkg Usage (Overlay Port)

A vcpkg overlay port is included in [`port/`](port/) (plus root [`vcpkg.json`](vcpkg.json)):

```bash
vcpkg install --overlay-ports=/path/to/capy-conduit/port capy-conduit --head
# With lockfree_unbounded:
vcpkg install --overlay-ports=/path/to/capy-conduit/port "capy-conduit[concurrentqueue]" --head
```

> **Note:** `Boost.Capy` is not yet in the official vcpkg registry; the overlay port installs `capy-conduit` with `-DCAPY_CONDUIT_FETCH_CAPY=OFF`, so consumer projects provide `Boost::capy` (e.g. via `FetchContent` or a local `boost_capy` install) before `find_package(capy-conduit CONFIG REQUIRED)`.

## License

MIT License — see [`LICENSE`](LICENSE).
