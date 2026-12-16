
#include "core/ThreadPool.hpp"

#include <iostream>
#include <exception>

namespace pulse::core {

    // Initializes the thread pool and creates the worker threads.
    // Each worker executes the worker_loop function.
    ThreadPool::ThreadPool(size_t num_threads, size_t max_queue_size)
        : task_queue_(max_queue_size) {

        // Provide a fallback value if hardware_concurrency returns 0.
        if (num_threads == 0) {
            num_threads = 4;
        }

        // Reserve memory for all worker threads.
        workers_.reserve(num_threads);

        // Create the worker threads.
        // Each thread receives a stop_token to support graceful shutdown.
        for (size_t i = 0; i < num_threads; ++i) {
            workers_.emplace_back([this](std::stop_token st) {
                this->worker_loop(st);
                });
        }
    }

    // Destructor.
    // Ensures that the thread pool is properly shut down before destruction.
    ThreadPool::~ThreadPool() {
        shutdown();
    }

    // Adds a new task to the task queue.
    // Returns false if the thread pool has already been shut down.
    bool ThreadPool::enqueue(std::function<void()> task) {

        // Check whether the thread pool is shutting down or already stopped.
        if (is_shutdown_.load(std::memory_order_acquire)) {
            return false;
        }

        // Attempt to insert the task into the bounded thread-safe queue.
        // The task is moved to avoid unnecessary copying.
        return task_queue_.push(std::move(task));
    }

    // Gracefully shuts down the thread pool.
    // Ensures that the shutdown procedure is initiated only once.
    void ThreadPool::shutdown() {

        bool expected = false;

        // Atomically change the shutdown state from false to true.
        // Only one thread can successfully execute the shutdown procedure.
        if (is_shutdown_.compare_exchange_strong(expected, true)) {

            // Close the task queue.
            // Workers can finish processing pending tasks before exiting,
            // depending on the ThreadSafeQueue implementation.
            task_queue_.shutdown();

            // Request all worker threads to stop.
            for (auto& worker : workers_) {
                worker.request_stop();

                // Wait until the worker thread finishes execution.
                if (worker.joinable()) {
                    worker.join();
                }
            }
        }
    }

    // Returns the number of tasks currently waiting in the queue.
    size_t ThreadPool::pending_tasks() const {
        return task_queue_.size();
    }

    // Returns the total number of worker threads managed by the pool.
    size_t ThreadPool::active_workers() const noexcept {
        return workers_.size();
    }

    // Main execution loop for each worker thread.
    // Workers continuously retrieve and execute tasks from the queue.
    void ThreadPool::worker_loop(std::stop_token stop_token) {

        // Continue working until a stop request is received
        // and there are no more pending tasks.
        while (!stop_token.stop_requested() || !task_queue_.empty()) {

            // Wait for a task to become available.
            // Returns an empty optional if the queue is closed and empty.
            auto task_opt = task_queue_.wait_and_pop();

            // Exit if the queue has been shut down and no tasks remain.
            if (!task_opt.has_value()) {
                break;
            }

            try {
                // Execute the retrieved task.
                (*task_opt)();
            }
            catch (const std::exception& ex) {

                // Handle standard exceptions without terminating the worker.
                std::cerr << "[ThreadPool] Exception in worker thread: "
                    << ex.what() << "\n";
            }
            catch (...) {

                // Handle any other unexpected exceptions.
                std::cerr << "[ThreadPool] Unknown exception in worker thread.\n";
            }
        }
    }

} // namespace pulse::core
