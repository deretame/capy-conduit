# capy-conduit

[English](README.md) | 中文

纯头文件（header-only）、**受 Rust Tokio 启发（Tokio-inspired）**、基于 **[Boost.Capy](https://github.com/cppalliance/capy)**（`ContextAwaitable` / `coro_chain` / `results<...>`）原生设计的 C++20 协程异步管道库。

`capy-conduit` 参考 [`exec-conduit`](https://github.com/deretame/exec-conduit)，把 `tokio::sync` 风格的四种核心异步通道带入 Boost.Capy 协程生态：挂起零堆分配、完整的 `std::stop_token` 协作式取消、执行上下文销毁时安全的 `coro_chain` 展开回收，并可与 `boost::capy::when_all` / `boost::capy::when_any` 无缝组合。

| `capy-conduit` | Rust / Tokio 对应概念 |
| --- | --- |
| `oneshot` | `tokio::sync::oneshot` |
| `mpsc`（`unbounded`、`bounded`、会合、`lockfree_unbounded`） | `tokio::sync::mpsc` |
| `broadcast`（`error::lagged` / `broadcast_lagged`） | `tokio::sync::broadcast` |
| `watch`（`borrow`、`mark_changed`、`changed`） | `tokio::sync::watch` |
| `async_stream` 算子与 `StreamMap` | `tokio_stream::StreamExt` / `StreamMap` |

## 模块一览

所有通道 awaitable 均满足 `boost::capy::ContextAwaitable`，并返回 `boost::capy::results<...>`（即 `std::tuple<std::error_code, ...>`）：

- **`capy_conduit::oneshot`**（`capy_conduit/channels/oneshot.hpp`）
  - 无锁单字节原子状态机 + 侵入式引用计数（无 `std::mutex`、无 `std::shared_ptr`）。
  - 支持仅可移动与非默认构造类型，提供 `send`、`send(std::optional<T>&)`（失败保留原值）、`send_error(std::exception_ptr)`、`close`、`try_recv`、`receiver_detached`。
  - 支持直接 `co_await std::move(rx)` 或 `co_await rx.recv()`。
- **`capy_conduit::mpsc`**（`capy_conduit/channels/mpsc.hpp`、`capy_conduit/channels/mpsc_lockfree.hpp`）
  - `unbounded<T>()` — 严格全局 FIFO 多生产者单消费者无界通道。
  - `bounded<T>(capacity)` — 连续环形缓冲区（`detail::RingBuffer`）+ 协程背压（`co_await tx.send(v)`）；`capacity == 0` 为会合（rendezvous）直接交接模式。
  - `lockfree_unbounded<T>()`（特性 `concurrentqueue`）— 基于 `moodycamel::ConcurrentQueue` 的无锁多生产者单消费者无界通道（单生产者内部 FIFO、可选 `ProducerToken`、快路径零互斥锁、Dekker 栅栏挂起唤醒、`try_recv_batch` 批量排空）。
  - 提供 `try_send`、`try_recv`、`try_recv_batch`（单次加锁批量 drain，通过侵入式 `boost::capy::work_queue` 在锁外零堆分配唤醒所有已释放背压的发送者）。
- **`capy_conduit::broadcast`**（`capy_conduit/channels/broadcast.hpp`）
  - 多生产者多消费者连续环形缓冲广播通道，每个消费者维护独立游标，支持 `subscribe()` 尾部订阅。
  - 慢消费者落后时 `co_await rx.recv()` 返回 `capy_conduit::error::lagged`（`rx.last_lagged()` 记录跳过条数，游标自动前进至最旧保留元素，下一次 `recv()` 无缝恢复）；`try_recv()` 抛出 `broadcast_lagged`。
- **`capy_conduit::watch`**（`capy_conduit/channels/watch.hpp`）
  - 单生产者多消费者最新值通道，带版本号、`borrow()`、`has_changed()`、`mark_changed()`、`subscribe()` 与可拷贝的 `Receiver`。
  - 对小标量等 `std::atomic<T>::is_always_lock_free` 类型启用无锁原子 `borrow()` 快路径。
- **异步流管道**（`capy_conduit/stream/async_stream.hpp`）：基于 Boost.Capy（`ContextAwaitable` / `task` / `when_all` / `when_any`）的可组合 `operator|` 管道，所有通道 `Receiver` 原生满足 `async_stream`。
  - 源：`empty`、`once`、`from_vector`、`from_oneshot`。
  - 算子（同时支持同步回调与协程/awaitable 回调）：`async_map`、`async_filter`、`async_take`、`async_take_while`、`async_skip`、`async_skip_while`、`async_scan`、`async_flat_map`、`async_zip`、`merge`、`async_merge`（基于 `when_any` 的无丢项并发扇入）。
  - 消费者（支持直接调用与 `operator|` 管道写法）：`async_for_each`、`async_fold`、`collect`、`count`、`first`，以及基于 Capy Executor 的推送式消费者 `subscribe`。
  - 类型擦除与多路复用：`AnyAsyncStream` / `erase_stream`、`StreamMap`（动态增删的异构并发无丢项多路复用器）。
- **统一错误码**（`capy_conduit/error.hpp`）
  - `capy_conduit::error::closed` — 通道已关闭且排空（等价于 `boost::capy::cond::eof`）。
  - `capy_conduit::error::lagged` — 广播接收者落后于环形缓冲区。
  - 取消统一返回 `boost::capy::error::canceled`（等价于 `boost::capy::cond::canceled` 与 `std::errc::operation_canceled`）。

## 使用示例

完整可编译运行的示例见 [`examples/quickstart.cpp`](examples/quickstart.cpp)。

### 1. `oneshot` — 单次值传递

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
    // 若调用 tx.close()：ec == capy_conduit::error::closed（同时等于 boost::capy::cond::eof）
    // 若调用 tx.send_error(ep)：co_await 会重新抛出 ep
}
```

### 2. `mpsc` — 有界背压、会合与 `lockfree_unbounded`

```cpp
#include <capy_conduit/channels/mpsc.hpp>

// capacity == 0 表示会合模式（rendezvous）：值直接从发送方交给接收方。
auto [tx, rx] = capy_conduit::mpsc::bounded<int>(2);

// 生产者协程：缓冲满时自动挂起而不是阻塞线程
auto [send_ec] = co_await tx.send(42);

// 消费者协程：
for (;;) {
    auto [ec, val] = co_await rx.recv();
    if (ec == capy_conduit::error::closed) {
        break;
    }
    // 处理 *val
}
```

开启 `-DCAPY_CONDUIT_ENABLE_CONCURRENTQUEUE=ON` 后：

```cpp
#include <capy_conduit/channels/mpsc_lockfree.hpp>

auto [tx, rx] = capy_conduit::mpsc::lockfree_unbounded<int>();
auto ptok = tx.make_producer_token();
tx.send(ptok, 42);
auto [ec, val] = co_await rx.recv();
```

### 3. `broadcast` — 多消费者广播与 lagging 感知

```cpp
#include <capy_conduit/channels/broadcast.hpp>

auto [tx, rx_fast] = capy_conduit::broadcast::channel<int>(2);
auto rx_slow = tx.subscribe();

tx.send(1);
tx.send(2);
tx.send(3); // 逐出 1

auto [ec, val] = co_await rx_slow.recv();
if (ec == capy_conduit::error::lagged) {
    // rx_slow.last_lagged() == 1；下一次 co_await rx_slow.recv() 会收到 2。
}
```

### 4. `watch` — 最新值状态 / 配置通知

```cpp
#include <capy_conduit/channels/watch.hpp>

auto [tx, rx] = capy_conduit::watch::channel<std::string>("v1");
auto current = rx.borrow(); // std::optional<std::string>{"v1"}

tx.send("v2");
auto [ec, updated] = co_await rx.changed();
// !ec && *updated == "v2"
```

### 5. 可组合异步流管道与 `StreamMap`

```cpp
#include <capy_conduit/stream/async_stream.hpp>

namespace cc = capy_conduit;

auto pipeline = cc::from_vector(std::vector<int>{1, 2, 3, 4, 5, 6})
                | cc::async_map([](int v) { return v * 2; })
                | cc::async_filter([](int v) { return v > 4; })
                | cc::async_take(3);

auto [ec, sum] = co_await cc::async_fold(std::move(pipeline), 0, std::plus<>{});
// !ec && sum == 24 (6 + 8 + 10)

// 多路复用多个具名异构流（通道、流管道均可直接插入）。
cc::StreamMap<int> map;
map.insert("alpha", cc::from_vector(std::vector<int>{1, 2}));
map.insert("beta", cc::once(99) | cc::async_map([](int v) { return v + 1; }));
auto [mec, entries] = co_await cc::collect(std::move(map));
```

### 6. 使用 `boost::capy::when_any` 实现多通道 select

```cpp
#include <capy_conduit/capy_conduit.hpp>
#include <boost/capy/when_any.hpp>

auto winner = co_await boost::capy::when_any(std::move(oneshot_rx), mpsc_rx.recv());
// 未胜出的分支会自动通过 std::stop_token 取消。
```

## 构建与包管理接入

要求 CMake >= 3.20 与支持 C++20 协程的编译器。

### 依赖查找与可选自动拉取

`capy-conduit` 会**优先**复用已有目标或已安装包（先检查 `TARGET Boost::capy`，再尝试 `find_package(boost_capy CONFIG QUIET)`）：

- **零配置自动拉取（默认）**：未找到 `Boost::capy` 且 `CAPY_CONDUIT_FETCH_CAPY=ON` 时，通过 `FetchContent` 自动拉取 [`cppalliance/capy`](https://github.com/cppalliance/capy)。
- **自行提供 Capy（不触发下载）**：自行编译安装 `boost_capy`（或在父工程中先 `add_subdirectory`），然后传入 `-DCAPY_CONDUIT_FETCH_CAPY=OFF -DCMAKE_PREFIX_PATH=/path/to/capy-install`（也可以在 `FETCH_CAPY=ON` 时传 `-DFETCHCONTENT_SOURCE_DIR_BOOST_CAPY=/path/to/capy-src` 直接使用本地源码目录）。
- `concurrentqueue` 采用完全一致的策略（`CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE=ON`、`CAPY_CONDUIT_FETCH_CONCURRENTQUEUE=ON/OFF`）。

```bash
cmake -B build -DCAPY_CONDUIT_ENABLE_CONCURRENTQUEUE=ON
cmake --build build
ctest --test-dir build --output-on-failure
```

### CMake 选项

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `CAPY_CONDUIT_FETCH_CAPY` | `ON` | 未找到 `Boost::capy` 时通过 `FetchContent` 自动拉取 `cppalliance/capy` |
| `CAPY_CONDUIT_CAPY_GIT_REPOSITORY` | `https://github.com/cppalliance/capy.git` | Boost.Capy 仓库地址 |
| `CAPY_CONDUIT_CAPY_GIT_TAG` | `develop` | Boost.Capy 分支 / tag / commit |
| `CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE` | `OFF` | 启用基于 `moodycamel::ConcurrentQueue` 的 `mpsc::lockfree_unbounded` |
| `CAPY_CONDUIT_FETCH_CONCURRENTQUEUE` | `ON` | 启用且未找到 `concurrentqueue` 时通过 `FetchContent` 自动拉取 |
| `CAPY_CONDUIT_CONCURRENTQUEUE_GIT_REPOSITORY` | `https://github.com/cameron314/concurrentqueue.git` | `concurrentqueue` 仓库地址 |
| `CAPY_CONDUIT_CONCURRENTQUEUE_GIT_TAG` | `v1.0.5` | `concurrentqueue` 分支 / tag / commit |
| `CAPY_CONDUIT_INSTALL` | `ON`（顶层工程时） | 生成 install 规则与 CMake 包导出文件 |
| `CAPY_CONDUIT_INSTALL_CPS` | `OFF` | 安装 CPS（`capy-conduit.cps`）包元数据（需要 CMake >= 4.3） |
| `CAPY_CONDUIT_BUILD_TESTS` | `ON`（顶层工程时） | 构建单元测试 |
| `CAPY_CONDUIT_BUILD_EXAMPLES` | `ON`（顶层工程时） | 构建 `examples/quickstart.cpp` |

### CMake 接入（`FetchContent` / `find_package` / CPS）

**从 GitHub `FetchContent` 引入：**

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

**已安装包引入（`find_package`）：**

```cmake
find_package(capy-conduit CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE capy_conduit::capy_conduit)
```

**CPS（CMake >= 4.3）：**

开启 `-DCAPY_CONDUIT_INSTALL_CPS=ON` 会同时安装 `cps/capy-conduit/capy-conduit.cps`。说明：CMake 当前要求被导出的已导入依赖目标位于其包的规范命名空间下，因此当 `capy-conduit` 以独立头文件包安装（`-DCAPY_CONDUIT_FETCH_CAPY=OFF`）或以 `FetchContent` 构建安装（`$<BUILD_INTERFACE:Boost::capy>`）时均可直接生成 CPS。

### Conan 2 使用

可直接通过 Conan 2.35+ 的 [`git` 依赖语法](https://docs.conan.io/2/devops/git_requires.html) 从 GitHub 拉取：

```python
def requirements(self):
    self.requires("capy-conduit/0.2.0", git="deretame/capy-conduit")
```

或本地导出测试：

```bash
conan create . -tf conan/all/test_package -s compiler.cppstd=20 --build=missing
# 开启 lockfree_unbounded：
conan create . -tf conan/all/test_package -s compiler.cppstd=20 -o "capy-conduit/*:with_concurrentqueue=True" --build=missing
```

> **提示：** 由于 `Boost.Capy` 尚未进入 ConanCenterIndex，Conan 包仅导出 `capy-conduit` 头文件（及可选依赖 `concurrentqueue/1.0.5`），消费方通过 CMake（`find_package(boost_capy)` 或 `FetchContent`）提供 `Boost::capy`，示例见 [`conan/all/test_package/CMakeLists.txt`](conan/all/test_package/CMakeLists.txt)。

### vcpkg 使用（Overlay Port）

仓库内置了 [`port/`](port/)（以及根目录 [`vcpkg.json`](vcpkg.json)），可作为 vcpkg overlay port 或自定义 git registry 使用：

```bash
vcpkg install --overlay-ports=/path/to/capy-conduit/port capy-conduit --head
# 开启 lockfree_unbounded：
vcpkg install --overlay-ports=/path/to/capy-conduit/port "capy-conduit[concurrentqueue]" --head
```

> **提示：** `Boost.Capy` 尚未进入官方 vcpkg 仓库；overlay port 安装时会传入 `-DCAPY_CONDUIT_FETCH_CAPY=OFF`，消费方工程只需在 `find_package(capy-conduit CONFIG REQUIRED)` 之前或之后自行提供 `Boost::capy`（例如 `FetchContent` 或本地安装的 `boost_capy`）。

## 许可证

MIT License — 详见 [`LICENSE`](LICENSE)。
