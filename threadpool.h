#pragma once

#include <iostream>
#include <thread>
#include <mutex>
#include <atomic>
#include <condition_variable>
#include <future>
#include <queue>
#include <unordered_map>
#include <functional>
#include <tuple>
#include <type_traits>
#include <utility>
#include <stdexcept>
constexpr int TASK_MAX_THRESHOLD=1024;
constexpr int THREAD_MAX_THRESHOLD=1024;
constexpr int THREAD_MAX_IDLE_TIME=60;

enum class PoolMode 
{
    MODE_FIXED,
    MODE_CACHED
};


class ThreadPool{
public:
    ThreadPool()=default;

    //RALL机制
    ~ThreadPool(){
        stop();  // 析构时自动停掉线程池
    }

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    // 配置接口（必须在 start() 之前调用，否则直接忽略）
    void setMode(PoolMode mode){
        if(checkRunningState()) return;
        mode_=mode;
    }

    void setTaskQueMaxThreshHold(int threshold){
        if(checkRunningState()) return;
        taskMaxThreshold_=threshold;
    }

    void setThreadSizeThreshHold(int threshold){
        if(checkRunningState()) return;
        threadMaxThreshold_=threshold;
    }

    // 启动线程池（每次start，都要重新创建state_，避免干扰前一次start）
    void start(int initThreadSize = std::thread::hardware_concurrency()){
        //上锁，避免与stop并发
        std::lock_guard<std::mutex> lk(startStopMtx_);
        
        //如果已经运行，直接返回
        if(checkRunningState()) return;

        if(initThreadSize<=0) initThreadSize=4;

        //创建新的state_
        state_=std::make_shared<PoolState>();
        state_->mode=mode_;
        state_->taskMaxThreshold=taskMaxThreshold_;
        state_->threadMaxThreshold=threadMaxThreshold_;

        state_->initThreadSize=initThreadSize;
        state_->curThreadNum=initThreadSize;
        state_->idleThreadNum=initThreadSize;
        state_->isRunning.store(true,std::memory_order_release);

        //创建线程,并添加到state_.threads中
        for(int i=0;i<initThreadSize;i++){
            std::thread t([state=state_]{
                workerLoop(state); //每个线程都持有state_引用
            });
            std::lock_guard<std::mutex> lock(state_->threadMtx);
            state_->threads[t.get_id()]=std::move(t);
        }
    }

    // 停止线程池（幂等；禁止在 worker 线程中调用）
    void stop(){
        std::lock_guard<std::mutex> lk(startStopMtx_);
        
        auto s=state_; //快照

        //避免连续重复释放
        if(!s || !s->isRunning.load(std::memory_order_acquire)) return;

        /* 防御：禁止在池内 worker 线程中调用 stop，避免自 join*/
        {
            std::lock_guard<std::mutex> lk(s->threadMtx);
            auto it=s->threads.find(std::this_thread::get_id());
            if(it!=s->threads.end()){
                throw std::runtime_error("禁止threads内线程自己调用stop,以免进入自join");
            }
        }
        
        {
            //isRunning和 taskQue、notEmpty/notFull 一起构成了 wait 条件,必须对tasks_mutex加锁
            std::unique_lock<std::mutex> lk(s->mtx);
            s->isRunning.store(false,std::memory_order_release);
        }

        //唤醒所有阻塞的线程
        s->notEmpty.notify_all();
        s->notFull.notify_all();

        // 3. 等待所有线程结束（仅 join still-joinable 的）
        {
            std::lock_guard<std::mutex> tl(s->threadMtx);
            for (auto& pair : s->threads)
            {
                if (pair.second.joinable())
                {
                    pair.second.join();
                }
            }
            s->threads.clear();
        }

        // 释放 state_，让其引用计数减 1
        state_.reset();
    }

    // 提交任务，返回 future
    template<typename Func,typename... Args>
    auto submitTask(Func&& func,Args&&... args)
        ->std::future<std::invoke_result_t<Func,Args...>>
    {
        using RType=std::invoke_result_t<Func,Args...>;

        auto s=state_; //快照
        //检查线程池是否还在正常运行
        if (!s || !s->isRunning.load(std::memory_order_acquire))
        {
            throw std::runtime_error("ThreadPool is not running");
        }

        //用std::packaged_task封装任务
        auto taskPtr=std::make_shared<std::packaged_task<RType()>>(
            //完美转发
            [f=std::forward<Func>(func),tup=std::make_tuple(std::forward<Args>(args)...)]() mutable{
                //通过std::apply,将tup作为参数传给f
                return std::apply(std::move(f),std::move(tup));
            }
        );

        //用std::future绑定返回值
        std::future<RType> result=taskPtr->get_future();

        //是否需要新增线程
        bool needNewThread=false;
        
        // 1. 放入任务队列（有界队列 + 等待）
        {
            std::unique_lock<std::mutex> lk(s->mtx);
            
            // 等待队列有空位 / 或者池停止（）
            if(!s->notFull.wait_for(lk,std::chrono::seconds(1),[&]{
                return !s->isRunning.load(std::memory_order_acquire) ||
                        s->tasksQueue.size()< static_cast<size_t>(s->taskMaxThreshold);             
            }))
            {
                throw std::runtime_error("Task queue is full (timeout)");
            }
            
            if(!s->isRunning.load(std::memory_order_acquire)){
                throw std::runtime_error("ThreadPool stopped");
            }

            //用lamdba封装为function<void()>
            s->tasksQueue.emplace([taskPtr](){ (*taskPtr)();});

            // 2. 判断是否需要扩容 (仅 Cached 模式)：任务数>空闲线程数 && 当前线程数<线程数阈值
           if (s->mode == PoolMode::MODE_CACHED &&
                s->tasksQueue.size() > static_cast<size_t>(s->idleThreadNum.load(std::memory_order_relaxed)) &&
                s->curThreadNum.load(std::memory_order_relaxed) < s->threadMaxThreshold)
            {
                needNewThread = true;
                // 在队列锁下先更新计数，避免并发 submit 时的过度扩容
                s->curThreadNum.fetch_add(1, std::memory_order_relaxed);
                s->idleThreadNum.fetch_add(1, std::memory_order_relaxed);
            }
        } // 解锁任务队列

       // 唤醒一个工作线程
       s->notEmpty.notify_one();

        // 3. 动态扩容：在线程池锁外创建新线程（避免持有队列锁时做耗时操作）
        if(needNewThread){
            try{
                std::thread t([thisState=s](){
                    workerLoop(thisState);
                });

                std::lock_guard<std::mutex> lk(s->threadMtx);

                if (s->isRunning.load(std::memory_order_acquire))
                {
                    s->threads.emplace(t.get_id(), std::move(t));
                }
                else
                {
                    // 池已经停止，新线程会立刻退出，这里 join + 回滚计数
                    if (t.joinable()) t.join();
                    s->curThreadNum.fetch_sub(1, std::memory_order_relaxed);
                    s->idleThreadNum.fetch_sub(1, std::memory_order_relaxed);
                }
            }
            catch (...)
            {
                // 线程创建失败，回滚计数
                s->curThreadNum.fetch_sub(1, std::memory_order_relaxed);
                s->idleThreadNum.fetch_sub(1, std::memory_order_relaxed);
                throw;
            }
        }

        return result;
    }   
private:
    using Task=std::function<void()>;

    //线程池状态
    struct PoolState{
        //任务队列相关
        std::queue<Task> tasksQueue; //任务队列
        int taskMaxThreshold=TASK_MAX_THRESHOLD;//任务阈值
        std::mutex mtx;
        /*生产者-消费者模型*/
        std::condition_variable notFull;//用于“任务提交”
        std::condition_variable notEmpty;//用于“线程获取任务”

        //线程池相关
        std::unordered_map<std::thread::id,std::thread> threads;
        int threadMaxThreshold=THREAD_MAX_THRESHOLD; //线程池阈值
        int initThreadSize;  //最小线程数
        int threadMaxIdleTime=THREAD_MAX_IDLE_TIME;   //线程最大空闲时间
        std::mutex threadMtx;

        //状态
        PoolMode mode=PoolMode::MODE_FIXED;
        std::atomic_bool isRunning;     /*使用std::memory_order_release、std::memory_order_acquire，避免CPU调整对isRunning操作*/
        std::atomic_int curThreadNum;   //最小线程数<当前总线程数<线程池阈值
        std::atomic_int idleThreadNum;  //如果：当前空闲线程数<任务数——>扩容线程池
    };
    
private:
    //检查是否在正常运行
    bool checkRunningState(){
        return state_ && state_->isRunning.load(std::memory_order_acquire);
    }

    //主循环逻辑
    static void workerLoop(std::shared_ptr<PoolState> state){
        //获取当前时间
        auto lastTime=std::chrono::steady_clock::now();

        while(1){
            Task task;
            {
                std::unique_lock<std::mutex> lk(state->mtx);

                //MODE_CACHED模式会超时唤醒，同时也避免MODE_FIXED“虚假唤醒”
                while(state->tasksQueue.empty()){
                    //线程池停止了运行（调用了stop），直接退出
                    if(!state->isRunning.load(std::memory_order_acquire)){
                        return;
                    }
    
                    // Cached 模式下的超时回收机制（会每隔一定时间唤醒一次，清除空闲超时的线程）
                    if(state->mode==PoolMode::MODE_CACHED){
                        // 等待 1 秒，粒度可调，配合 THREAD_MAX_IDLE_TIME
                        //如果线程阻塞满1秒，且期间没有被其他线程唤醒，wait_for 会自动重新获取 lock，直到获取成功，然后返回 std::cv_status::timeout。此时整句判断结果为 true。
                        if(std::cv_status::timeout==state->notEmpty.wait_for(lk,std::chrono::seconds(1))){
                            auto now=std::chrono::steady_clock::now();
                            auto dur=std::chrono::duration_cast<std::chrono::seconds>(now-lastTime);
                            
                            // 空闲时间超过阈值 且 当前线程数 > 初始线程数，则回收当前线程
                            if(dur.count()>state->threadMaxIdleTime && state->curThreadNum.load(std::memory_order_relaxed)>state->initThreadSize){
                                std::lock_guard<std::mutex> tl(state->threadMtx);
                                auto it=state->threads.find(std::this_thread::get_id());
                                if(it!=state->threads.end()){
                                    // 必须先 detach 再 erase，避免在当前线程上下文析构 joinable thread
                                    it->second.detach();
                                    state->threads.erase(it);
                                    //更新当前池中：线程数、空闲线程数
                                    state->curThreadNum.fetch_sub(1,std::memory_order_relaxed);
                                    state->idleThreadNum.fetch_sub(1,std::memory_order_relaxed);
                                    return; //接收当前线程
                                }
                            }
                        }
                    }
                    else{   // Fixed 模式，死等直到唤醒或 stop
                        state->notEmpty.wait(lk);
                    }
                }

                //取任务
                if(!state->tasksQueue.empty()){
                    task=state->tasksQueue.front();
                    state->tasksQueue.pop();
                    //更新空闲线程数
                    state->idleThreadNum.fetch_sub(1,std::memory_order_relaxed);
                    //唤醒阻塞在notFull上的线程
                    state->notFull.notify_one();
                }

            }

            //task非空，则执行线程
            if(task){
                try{
                    task();
                }
                catch (const std::exception& e)
                {
                    std::cerr << "[ThreadPool] task threw std::exception: "
                              << e.what() << std::endl;
                }
                catch (...)
                {
                    std::cerr << "[ThreadPool] task threw unknown exception"
                              << std::endl;
                }
            }

            //task执行结束，更新状态
            state->idleThreadNum.fetch_add(1, std::memory_order_relaxed);
            lastTime = std::chrono::steady_clock::now();
        }
    }

private:
    /*因为允许start——>stop——>start：
        故mode_、task_max_threshhold_、thread_max_threshhold_可能会复用
        所以要在state外存储一份，用于复用
    */
    PoolMode mode_=PoolMode::MODE_FIXED;
    int taskMaxThreshold_=TASK_MAX_THRESHOLD;
    int threadMaxThreshold_=THREAD_MAX_THRESHOLD;
    std::shared_ptr<PoolState> state_;
    std::mutex startStopMtx_;

};