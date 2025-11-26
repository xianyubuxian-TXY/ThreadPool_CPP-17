#include <gtest/gtest.h>
#include "threadpool.h"

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

// 为了少写字
using namespace std::chrono;

// 简单工具：等待所有 future 完成
template <typename Futures>
void waitAll(Futures& futures) {
    for (auto& f : futures) {
        f.get();
    }
}

// ======================= 基础功能测试 =======================

// 1. 单个任务可以正常运行并返回结果
TEST(ThreadPoolBasic, SingleTaskReturnValue) {
    ThreadPool pool;
    pool.start(4);

    auto fut = pool.submitTask([]() {
        return 42;
    });

    EXPECT_EQ(fut.get(), 42);
    pool.stop();
}

// 2. 多个任务累加结果（测试并发执行 & 任务正确性）
TEST(ThreadPoolBasic, MultipleTasksAccumulate) {
    ThreadPool pool;
    pool.start(4);

    std::atomic<int> sum{0};
    const int taskCount = 100;

    std::vector<std::future<void>> futures;
    futures.reserve(taskCount);

    for (int i = 0; i < taskCount; ++i) {
        futures.emplace_back(pool.submitTask([&sum]() {
            sum.fetch_add(1, std::memory_order_relaxed);
        }));
    }

    waitAll(futures);
    EXPECT_EQ(sum.load(), taskCount);

    pool.stop();
}

// 3. 不同返回类型：void / int / std::string
TEST(ThreadPoolBasic, DifferentReturnTypes) {
    ThreadPool pool;
    pool.start(4);

    // void 任务
    std::atomic<int> x{0};
    auto f_void = pool.submitTask([&x]() { x.store(10, std::memory_order_relaxed); });

    // int 返回
    auto f_int = pool.submitTask([](int a, int b) {
        return a + b;
    }, 1, 2);

    // std::string 返回
    auto f_str = pool.submitTask([](std::string s1, std::string s2) {
        return s1 + s2;
    }, std::string("hello"), std::string(" world"));

    f_void.get();
    EXPECT_EQ(x.load(), 10);
    EXPECT_EQ(f_int.get(), 3);
    EXPECT_EQ(f_str.get(), "hello world");

    pool.stop();
}

// 4. 测试任务异常能否通过 future 传播
TEST(ThreadPoolBasic, TaskExceptionPropagates) {
    ThreadPool pool;
    pool.start(2);

    auto f = pool.submitTask([]() -> int {
        throw std::runtime_error("boom");
    });

    EXPECT_THROW(
        {
            try {
                (void)f.get();
            } catch (const std::runtime_error& e) {
                // message 不强依赖具体内容，只验证类型
                throw;
            }
        },
        std::runtime_error
    );

    pool.stop();
}

// ======================= 并发 & 性能特征测试 =======================

// 5. 固定线程数下的并行度：4 个线程处理 4 个耗时任务，耗时应明显小于串行
TEST(ThreadPoolConcurrency, FixedModeParallelism) {
    ThreadPool pool;
    pool.setMode(PoolMode::MODE_FIXED);
    pool.start(4);

    const int taskCount = 4;
    const auto sleepMs = 200ms;

    auto start = steady_clock::now();

    std::vector<std::future<void>> futures;
    futures.reserve(taskCount);
    for (int i = 0; i < taskCount; ++i) {
        futures.emplace_back(pool.submitTask([sleepMs]() {
            std::this_thread::sleep_for(sleepMs);
        }));
    }

    waitAll(futures);
    auto end = steady_clock::now();
    auto dur = duration_cast<milliseconds>(end - start).count();

    // 串行执行大约 4 * 200ms = 800ms
    // 有 4 个线程时应明显小得多，这里要求 < 500ms（留一点余量）
    EXPECT_LT(dur, 500);

    pool.stop();
}

// 6. Fixed 模式下不会无限扩容：2 个线程处理 4 个任务，应该至少花费接近 2 * sleep 时间
TEST(ThreadPoolConcurrency, FixedModeNoUnlimitedExpansion) {
    ThreadPool pool;
    pool.setMode(PoolMode::MODE_FIXED);
    pool.start(2);

    const int taskCount = 4;
    const auto sleepMs = 200ms;

    auto start = steady_clock::now();
    std::vector<std::future<void>> futures;
    futures.reserve(taskCount);

    for (int i = 0; i < taskCount; ++i) {
        futures.emplace_back(pool.submitTask([sleepMs]() {
            std::this_thread::sleep_for(sleepMs);
        }));
    }

    waitAll(futures);
    auto end = steady_clock::now();
    auto dur = duration_cast<milliseconds>(end - start).count();

    // 如果只有 2 条线程，4 个任务大致需要两个批次：
    // 理想并行耗时约 2 * 200ms = 400ms
    // 这里我们只要求 > 250ms，表示不是 “一瞬间就全跑完”（防止意外扩容太多）
    EXPECT_GT(dur, 250);

    pool.stop();
}

// 7. Cached 模式下，在压力较大时应该扩容，整体耗时应该明显短于 FIXED(1 线程) 的情况
TEST(ThreadPoolConcurrency, CachedModeFasterThanSingleFixed) {
    const int taskCount = 8;
    const auto sleepMs = 200ms;

    // 先测 Fixed: 1 线程
    ThreadPool fixedPool;
    fixedPool.setMode(PoolMode::MODE_FIXED);
    fixedPool.start(1);

    auto startFixed = steady_clock::now();
    std::vector<std::future<void>> fixedFutures;
    fixedFutures.reserve(taskCount);
    for (int i = 0; i < taskCount; ++i) {
        fixedFutures.emplace_back(fixedPool.submitTask([sleepMs]() {
            std::this_thread::sleep_for(sleepMs);
        }));
    }
    waitAll(fixedFutures);
    auto endFixed = steady_clock::now();
    auto fixedDur = duration_cast<milliseconds>(endFixed - startFixed).count();
    fixedPool.stop();

    // 再测 Cached: 起始 1 线程，允许最多 8 线程
    ThreadPool cachedPool;
    cachedPool.setMode(PoolMode::MODE_CACHED);
    cachedPool.setThreadSizeThreshHold(8);
    cachedPool.start(1);

    auto startCached = steady_clock::now();
    std::vector<std::future<void>> cachedFutures;
    cachedFutures.reserve(taskCount);
    for (int i = 0; i < taskCount; ++i) {
        cachedFutures.emplace_back(cachedPool.submitTask([sleepMs]() {
            std::this_thread::sleep_for(sleepMs);
        }));
    }
    waitAll(cachedFutures);
    auto endCached = steady_clock::now();
    auto cachedDur = duration_cast<milliseconds>(endCached - startCached).count();
    cachedPool.stop();

    // Cached 模式应该明显快于单线程 Fixed
    // 留一些缓冲：要求 cachedDur < fixedDur * 0.7
    EXPECT_LT(cachedDur, fixedDur * 7 / 10);
}

// ======================= 生命周期 & 线程安全行为 =======================

// 8. stop() 后不允许再提交任务，应抛出异常
TEST(ThreadPoolLifeCycle, SubmitAfterStopThrows) {
    ThreadPool pool;
    pool.start(2);

    auto f = pool.submitTask([] { return 1; });
    EXPECT_EQ(f.get(), 1);

    pool.stop();

    EXPECT_THROW(
        {
            pool.submitTask([] { return 2; });
        },
        std::runtime_error
    );
}

// 9. start -> stop 可以多次调用，不应崩溃，且每次都能正常执行任务
TEST(ThreadPoolLifeCycle, MultipleStartStopCycles) {
    ThreadPool pool;

    for (int round = 0; round < 3; ++round) {
        pool.setMode(PoolMode::MODE_FIXED);  // 未 start 前可以重复设置
        pool.start(2);

        auto f1 = pool.submitTask([round]() { return round + 1; });
        EXPECT_EQ(f1.get(), round + 1);

        pool.stop();
    }
}

// 10. 析构自动调用 stop：离开作用域前提交的任务应全部完成
TEST(ThreadPoolLifeCycle, DestructorStopsPool) {
    std::atomic<int> counter{0};

    {
        ThreadPool pool;
        pool.start(4);

        const int taskCount = 20;
        std::vector<std::future<void>> futures;
        futures.reserve(taskCount);

        for (int i = 0; i < taskCount; ++i) {
            futures.emplace_back(pool.submitTask([&counter]() {
                counter.fetch_add(1, std::memory_order_relaxed);
            }));
        }

        // 这里不一定要等 futures，全交给析构里的 stop 也可以
        waitAll(futures);
    } // 离开作用域，pool 析构

    EXPECT_EQ(counter.load(), 20);
}

// 11. 多线程并发地向线程池提交任务
TEST(ThreadPoolConcurrency, MultiProducerSubmit) {
    ThreadPool pool;
    pool.start(4);

    const int producerCount = 4;
    const int tasksPerProducer = 50;

    std::atomic<int> sum{0};
    std::vector<std::thread> producers;
    producers.reserve(producerCount);

    for (int p = 0; p < producerCount; ++p) {
        producers.emplace_back([&pool, &sum, tasksPerProducer]() {
            std::vector<std::future<void>> localFutures;
            localFutures.reserve(tasksPerProducer);
            for (int i = 0; i < tasksPerProducer; ++i) {
                localFutures.emplace_back(pool.submitTask([&sum]() {
                    sum.fetch_add(1, std::memory_order_relaxed);
                }));
            }
            waitAll(localFutures);
        });
    }

    for (auto& t : producers) {
        t.join();
    }

    pool.stop();

    EXPECT_EQ(sum.load(), producerCount * tasksPerProducer);
}

// 12. 小任务队列阈值 + 大量任务，验证不会死锁（虽然不强测超时分支）
TEST(ThreadPoolQueue, SmallQueueHighLoad) {
    ThreadPool pool;
    pool.setTaskQueMaxThreshHold(4);  // 很小的任务队列
    pool.start(4);

    const int taskCount = 40;
    std::atomic<int> sum{0};

    std::vector<std::future<void>> futures;
    futures.reserve(taskCount);

    for (int i = 0; i < taskCount; ++i) {
        futures.emplace_back(pool.submitTask([&sum]() {
            // 每个任务做一点点事，避免太快清空队列也避免太慢
            sum.fetch_add(1, std::memory_order_relaxed);
            std::this_thread::sleep_for(5ms);
        }));
    }

    waitAll(futures);
    pool.stop();

    EXPECT_EQ(sum.load(), taskCount);
}

// gtest 主函数（因为你链接时只用了 -lgtest，没有 -lgtest_main，所以需要自己提供 main）
int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
