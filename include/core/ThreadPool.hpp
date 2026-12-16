
#pragma once

#include <vector>
#include <thread>
#include <functional>
#include <atomic>
#include "core/ThreadSafeQueue.hpp"

namespace pulse::core {

    class ThreadPool {
    public:

        // Initializes the thread pool with the specified number of threads.
        // By default, it uses the number of available CPU hardware threads.
        // max_queue_size defines the maximum number of tasks allowed in the queue.
        explicit ThreadPool(
            size_t num_threads = std::thread::hardware_concurrency(),
            size_t max_queue_size = 50000
        );

        // Destructor that ensures proper cleanup and graceful shutdown (RAII).
        ~ThreadPool();

        // Disable copy construction and copy assignment.
        // A ThreadPool cannot be copied because it manages worker threads and shared resources.
        ThreadPool(const ThreadPool&) = delete;
        ThreadPool& operator=(const ThreadPool&) = delete;

        // Adds a new task to the execution queue.
        // Returns true if the task was successfully enqueued,
        // or false if the task could not be accepted.
        bool enqueue(std::function<void()> task);

        // Gracefully shuts down the thread pool.
        // Stops accepting new tasks and waits for active workers
        // and pending tasks to finish.
        void shutdown();

        // Returns the number of tasks currently waiting in the queue.
        size_t pending_tasks() const;

        // Returns the number of currently active worker threads.
        // noexcept guarantees that this function will not throw exceptions.
        size_t active_workers() const noexcept;

    private:

        // Main execution loop for each worker thread.
        // Each worker retrieves tasks from the queue and executes them.
        // stop_token allows the worker to detect shutdown requests.
        void worker_loop(std::stop_token stop_token);

        // Thread-safe queue containing tasks waiting for execution.
        ThreadSafeQueue<std::function<void()>> task_queue_;

        // Collection of worker threads.
        // std::jthread automatically requests stop and joins on destruction.
        std::vector<std::jthread> workers_;

        // Atomic flag indicating whether the thread pool has been shut down.
        // Atomic operations ensure thread-safe access from multiple threads.
        std::atomic<bool> is_shutdown_{ false };
    };

} // namespace pulse::core
