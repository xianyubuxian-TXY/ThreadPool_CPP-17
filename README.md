# ThreadPool

一个基于 C++17 的轻量级线程池实现，支持：

- 固定线程数模式（`MODE_FIXED`）
- 动态伸缩模式（`MODE_CACHED`）
- 任务队列限流（有界队列）
- 线程空闲回收（Cached 模式）
- 基于 `std::future` 的任务返回值和异常传递
- 多次 `start → stop → start` 循环使用

---

## 1. 文件结构

```text
.
├── threadpool.h          # 线程池实现（单头文件）
└── threadpool_test.cpp   # gtest 单元测试（可选）
```

---

## 2. 快速上手

### 2.1 创建和启动线程池

```cpp
#include "threadpool.h"

int main() {
    ThreadPool pool;

    // 可选：在 start() 前配置
    pool.setMode(PoolMode::MODE_FIXED);     // 默认就是 MODE_FIXED
    pool.setTaskQueMaxThreshHold(1024);     // 任务队列上限（可选）
    pool.setThreadSizeThreshHold(16);       // Cached 模式线程数上限（可选）

    // 启动线程池，指定初始线程数（默认用 hardware_concurrency）
    pool.start(4);

    // 使用 submitTask 提交任务
    auto f = pool.submitTask([](int a, int b) {
        return a + b;
    }, 1, 2);

    int result = f.get(); // 等待结果
    std::cout << result << std::endl; // 3

    // 手动 stop（也可以依赖析构自动 stop）
    pool.stop();
}
```

### 2.2 提交不同类型的任务

```cpp
ThreadPool pool;
pool.start(4);

// 返回 int
auto f1 = pool.submitTask([](int x) { return x * 2; }, 21);

// 返回 std::string
auto f2 = pool.submitTask([](std::string s1, std::string s2) {
    return s1 + s2;
}, std::string("hello "), std::string("world"));

// 返回 void
std::atomic<int> counter{0};
auto f3 = pool.submitTask([&counter]() {
    counter.fetch_add(1, std::memory_order_relaxed);
});

// 获取结果 / 等待执行完成
std::cout << f1.get() << std::endl;      // 42
std::cout << f2.get() << std::endl;      // hello world
f3.get();                                // 等待 void 任务结束
```

### 2.3 异常传播

在线程池中抛出的异常会通过 `std::future` 传递，在 `get()` 时抛出：

```cpp
auto f = pool.submitTask([]() -> int {
    throw std::runtime_error("boom");
});

try {
    int v = f.get(); // 这里会抛出 runtime_error
} catch (const std::runtime_error& e) {
    std::cerr << "task failed: " << e.what() << std::endl;
}
```

---

## 3. 线程池接口说明

### 3.1 构造与析构

```cpp
ThreadPool();              // 默认构造
~ThreadPool();             // 析构时自动调用 stop()
```

- 析构函数内部调用 `stop()`，保证线程池关闭、线程被 join。
- 禁止拷贝：
  ```cpp
  ThreadPool(const ThreadPool&) = delete;
  ThreadPool& operator=(const ThreadPool&) = delete;
  ```

### 3.2 配置接口（须在 `start()` 之前调用）

```cpp
void setMode(PoolMode mode);                 // 设置运行模式：固定/缓存
void setTaskQueMaxThreshHold(int threshold); // 任务队列最大长度
void setThreadSizeThreshHold(int threshold); // 线程数上限（仅 Cached 模式有效）
```

> ⚠️ 一旦线程池已经 `start()` 运行，再调用这些配置函数会被直接忽略。

#### PoolMode

```cpp
enum class PoolMode {
    MODE_FIXED,   // 固定线程数
    MODE_CACHED   // 动态伸缩（缓存）模式
};
```

- `MODE_FIXED`：线程数固定为 `start(initThreadSize)` 传入的值。
- `MODE_CACHED`：
  - 当「排队任务数 > 空闲线程数」且「当前线程数 < 线程数阈值」时，会自动创建新线程。
  - 空闲线程超过 `THREAD_MAX_IDLE_TIME` 秒（默认 60 秒）后会自动回收，直到降到初始线程数。

### 3.3 启动与停止

```cpp
void start(int initThreadSize = std::thread::hardware_concurrency());
void stop();
```

特性说明：

- `start()`：
  - 支持多次：`start → stop → start`。
  - 如果线程池已经在运行，再次调用 `start()` 会被忽略。
  - `initThreadSize <= 0` 时，会回退到默认值 4。
- `stop()`：
  - 幂等：多次调用只生效一次。
  - 会把 `isRunning` 置为 false，唤醒所有等待中的线程，并 `join` 所有工作线程。
  - **禁止在工作线程内部调用** `stop()`，实现中会检测并抛出异常，防止自 `join` 死锁：
    ```cpp
    throw std::runtime_error("禁止threads内线程自己调用stop,以免进入自join");
    ```

### 3.4 提交任务

```cpp
template<typename Func, typename... Args>
auto submitTask(Func&& func, Args&&... args)
    -> std::future<std::invoke_result_t<Func, Args...>>;
```

- 完全泛型：可接收任意可调用对象（lambda、函数、仿函数、`std::bind` 等）+ 任意参数。
- 返回值是对 `RType` 的 `std::future<RType>`。
- 内部实现：
  - 使用 `std::packaged_task<RType()>` 包装任务。
  - 利用 `std::tuple` + `std::apply` 实现参数完美转发。
- 线程安全：可以多线程同时调用 `submitTask()`。

> ❗**注意**：  
> - 如果线程池还未 `start()` 或已经 `stop()`，调用 `submitTask()` 会抛出：
>   ```cpp
>   throw std::runtime_error("ThreadPool is not running");
>   ```
> - 如果任务队列满了一直没有空位（当前实现中等待 1 秒超时），会抛出：
>   ```cpp
>   throw std::runtime_error("Task queue is full (timeout)");
>   ```

---

## 4. 设计与实现要点

### 4.1 任务队列与条件变量

```cpp
std::queue<Task> tasksQueue;
std::condition_variable notFull;   // 提交任务时使用
std::condition_variable notEmpty;  // 工作线程取任务时使用
std::mutex mtx;                    // 保护队列
```

生产者-消费者模型：

- 提交任务：
  - 如果队列已达上限，`submitTask` 会在 `notFull` 上等待，超时时间 1 秒。
  - 放入任务后唤醒一个在 `notEmpty` 上等待的工作线程。
- 工作线程：
  - 如果任务队列为空：
    - `MODE_FIXED`：在 `notEmpty` 上无限等待（直到被任务或 stop 唤醒）。
    - `MODE_CACHED`：`wait_for(1s)` 周期性超时，检查空闲时间是否超过阈值，超时则回收线程。

### 4.2 动态伸缩（Cached 模式）

关键逻辑在 `submitTask()` 中：

```cpp
if (s->mode == PoolMode::MODE_CACHED &&
    s->tasksQueue.size() > static_cast<size_t>(s->idleThreadNum.load()) &&
    s->curThreadNum.load() < s->threadMaxThreshold)
{
    needNewThread = true;
    s->curThreadNum.fetch_add(1);
    s->idleThreadNum.fetch_add(1);
}
```

- 当「排队任务数 > 空闲线程数」时，说明现有线程不够用了，可以考虑扩容。
- 同时要保证不超过 `threadMaxThreshold`。
- 在线程池外部创建新 `std::thread`，避免在持有队列锁时做耗时操作。

线程回收逻辑在 `workerLoop` 中：

- 每个线程记录自己最后一次执行任务的时间 `lastTime`。
- 若在 `MODE_CACHED` 下，`wait_for(1s)` 超时且：
  - 当前空闲时间大于 `threadMaxIdleTime`（默认 60s）
  - 当前线程数 > 初始线程数
- 则：
  - 在 `threadMtx` 下从 `threads` map 中删除自己，`detach` 后退出。
  - `curThreadNum--`，`idleThreadNum--`。

---

## 5. 单元测试（基于 GoogleTest）

如果你使用附带的 `threadpool_test.cpp`，里面包含了较全面的测试用例，例如：

- 基础功能：
  - 单任务返回值
  - 多任务并发累加
  - 不同返回类型（`void`/`int`/`std::string`）
  - 异常传播
- 并发与性能特征：
  - 固定线程数下的并行度
  - Fixed 模式不会“无限扩容”
  - Cached 模式在高负载下比单线程 Fixed 更快
- 生命周期：
  - `stop()` 后禁止提交任务
  - 多次 `start → stop → start`
  - 析构自动 `stop`
- 并发安全：
  - 多线程同时调用 `submitTask`
  - 小任务队列阈值 + 大量任务没有死锁

### 5.1 编译测试

假设已经安装 gtest，且 `threadpool.h` 和 `threadpool_test.cpp` 在同一目录：

```bash
g++ -std=c++17 threadpool_test.cpp -lgtest -lpthread -o threadpool_test
./threadpool_test
```

如果你的 gtest 没有自带 `main`，测试文件里已经提供了：

```cpp
int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
```

---

## 6. 使用注意事项与建议

1. **配置顺序**  
   所有 `setMode` / `setTaskQueMaxThreshHold` / `setThreadSizeThreshHold`  
   必须在 `start()` 之前调用，之后再调会被忽略。

2. **生命周期管理**
   - 可以手动 `stop()`，也可以直接让 `ThreadPool` 离开作用域，析构会自动 `stop()`。
   - 不要在工作线程内部调用 `stop()`（实现中会直接抛异常）。

3. **异常处理**
   - 尽量在任务内部捕获并处理业务异常。
   - 未捕获的异常会通过 `future.get()` 抛出，外层要做好 try-catch。

4. **任务队列满**
   - 当前实现里，当队列满且 1 秒内一直没有空位，会抛异常。
   - 你可以根据需要调整等待时间或策略（丢弃任务、返回 `std::optional<future>` 等）。

5. **长时间阻塞任务**
   - 如果任务执行时间极长，可能会影响整体吞吐。
   - 建议：把特别耗时或可能永久阻塞的操作拆分/限流。

---

## 7. 未来可扩展方向

如果你想进一步改造这个线程池，可以考虑：

- 支持任务优先级（比如高优先级任务先执行）
- 支持任务取消
- 提供统计接口（当前/历史任务数、平均耗时等）
- 使用 `std::shared_mutex` 优化读多写少场景
- 提供线程命名、钩子（线程创建/退出回调）等

