#pragma once

#include <queue>
#include <mutex>
#include <condition_variable>
#include <optional>
#include <vector>
#include <chrono>
#include <atomic>

namespace pulse::core {

    // A thread-safe queue that allows multiple threads to safely exchange data.
    // Supports bounded capacity, blocking operations, batch retrieval, and graceful shutdown.
    template <typename T>
    class ThreadSafeQueue {
    public:

        // Initializes the queue with a configurable maximum capacity.
        explicit ThreadSafeQueue(size_t max_capacity = 50000)
            : max_capacity_(max_capacity) {}

        // Disable copy operations because synchronization resources cannot be copied safely.
        ThreadSafeQueue(const ThreadSafeQueue&) = delete;
        ThreadSafeQueue& operator=(const ThreadSafeQueue&) = delete;

        // Adds an item to the queue using move semantics.
        // Returns false if the queue is shut down or has reached its maximum capacity.
        bool push(T item) {

            //Lock the queue
            std::unique_lock<std::mutex> lock(mutex_);

            // Prevent new items from being added when the queue is closed or full.
            if (shutdown_ || queue_.size() >= max_capacity_) {
                return false; 
            }

            // Move the item into the queue to avoid unnecessary copying.
            queue_.push(std::move(item));

            // Release the mutex before notifying a waiting thread.
            lock.unlock(); 

            // Wake up one thread waiting for an available item.
            cond_var_.notify_one();

            return true;
        }


        // Waits until an item becomes available or the queue is shut down.
        // Uses a condition variable to avoid busy waiting and unnecessary CPU usage.
        std::optional<T> wait_and_pop() {

            //Lock the queue
            std::unique_lock<std::mutex> lock(mutex_);

            // Wait until the queue contains an item or shutdown is requested.
            cond_var_.wait(lock, [this] {
                return !queue_.empty() || shutdown_;
                });

            // Return an empty optional when shutdown is requested and no items remain.
            if (queue_.empty() && shutdown_) {
                return std::nullopt;
            }

            // Move the front item out of the queue.
            T item = std::move(queue_.front());
            queue_.pop();

            return item;
        }


        // Retrieves multiple items in a single operation.
        // Designed for batch-processing workloads such as SQLite BatchWriter.
        std::vector<T> pop_batch(size_t max_items, std::chrono::milliseconds timeout) {

            //Lock the queue
            std::unique_lock<std::mutex> lock(mutex_);

            // Wait until enough items are available, shutdown is requested,
            // or the specified timeout expires.
            cond_var_.wait_for(lock, timeout, [this, max_items] {
                return queue_.size() >= max_items || shutdown_;
                });

            std::vector<T> batch;

            // Determine how many items can be retrieved.
            const size_t items_to_pop = (queue_.size() < max_items) ? queue_.size() : max_items;

            // Reserve memory to reduce unnecessary reallocations.
            batch.reserve(items_to_pop);

            // Move the available items from the queue into the batch.
            for (size_t i = 0; i < items_to_pop; ++i) {
                batch.push_back(std::move(queue_.front()));
                queue_.pop();
            }

            return batch;
        }

         
        // Requests a graceful shutdown of the queue.
        // Wakes up all waiting threads so they can finish their operations.
        void shutdown() {
            {
                std::lock_guard<std::mutex> lock(mutex_);

                // Prevent further items from being added.
                shutdown_ = true;
            }

            // Notify all waiting threads that shutdown has been requested.
            cond_var_.notify_all();
        }

        // Returns the current number of items in the queue.
        size_t size() const {
            std::lock_guard<std::mutex> lock(mutex_);
            return queue_.size();
        }

        // Checks whether the queue currently contains no items.
        bool empty() const {
            std::lock_guard<std::mutex> lock(mutex_);
            return queue_.empty();
        }

        // Returns whether shutdown has been requested.
        bool is_shutdown() const noexcept {
            return shutdown_.load();
        }

     private:

         // Stores queued elements in FIFO (First In, First Out) order.
         std::queue<T> queue_;

         // Protects shared queue data against concurrent access.
         mutable std::mutex mutex_;

         // Coordinates communication between threads without busy waiting.
         std::condition_variable cond_var_;

         // Indicates whether the queue has entered shutdown mode.
         std::atomic<bool> shutdown_{ false };

         // Maximum number of elements allowed in the queue.
         size_t max_capacity_;
    };

} // namespace pulse::core