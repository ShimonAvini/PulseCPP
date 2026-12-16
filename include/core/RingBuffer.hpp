
#pragma once

#include <array>
#include <mutex>
#include <functional>
#include <limits>
#include <algorithm>

#include "models/TelemetryData.hpp"

namespace pulse::core {

    // A fixed-size, thread-safe circular buffer.
    // When the buffer is full, inserting a new element overwrites
    // the oldest stored element.
    template <typename T, size_t Capacity = 100>
    class RingBuffer {

        // Ensure that the buffer capacity is greater than zero.
        static_assert(Capacity > 0,
            "RingBuffer capacity must be greater than 0");

    public:

        // Default constructor.
        // Initializes the buffer and its internal counters.
        RingBuffer() = default;

        // Inserts a new element into the circular buffer.
        // If the buffer is full, the oldest element is overwritten.
        void push(const T& item) {

            // Lock the mutex to ensure exclusive access to the buffer.
            std::lock_guard<std::mutex> lock(mutex_);

            // Store the new element at the current head position.
            buffer_[head_] = item;

            // Move the head to the next position.
            // The modulo operator wraps the index back to zero
            // when the end of the buffer is reached.
            head_ = (head_ + 1) % Capacity;

            // Increase the number of stored elements
            // until the buffer reaches its maximum capacity.
            if (count_ < Capacity) {
                ++count_;
            }
        }

        // Calculates the minimum, maximum, and average values
        // using the provided value extraction function.
        //
        // The extractor converts an element of type T into a double.
        // The mutex ensures that the buffer is not modified
        // while statistics are being calculated.
        pulse::models::AggregatedStats compute_stats(
            const std::function<double(const T&)>& extractor
        ) const {

            // Lock the buffer during the entire calculation.
            std::lock_guard<std::mutex> lock(mutex_);

            // Initialize the statistics structure with default values.
            pulse::models::AggregatedStats stats{};

            // Return empty statistics if the buffer contains no elements.
            if (count_ == 0) {
                return stats;
            }

            // Initialize the minimum and maximum values.
            double min_v = std::numeric_limits<double>::max();
            double max_v = std::numeric_limits<double>::lowest();

            // Initialize the accumulator used to calculate the average.
            double sum = 0.0;

            // Iterate over all currently stored elements.
            for (size_t i = 0; i < count_; ++i) {

                // Extract the numeric value from the current element.
                const double val = extractor(buffer_[i]);

                // Update the minimum value.
                if (val < min_v) {
                    min_v = val;
                }

                // Update the maximum value.
                if (val > max_v) {
                    max_v = val;
                }

                // Add the current value to the total sum.
                sum += val;
            }

            // Store the calculated statistics.
            stats.min_val = min_v;
            stats.max_val = max_v;

            // Calculate the arithmetic average.
            stats.avg_val = sum / static_cast<double>(count_);

            // Store the number of elements used in the calculation.
            stats.sample_count = count_;

            return stats;
        }

        // Returns the current number of elements stored in the buffer.
        size_t size() const {

            // Ensure thread-safe access to the element counter.
            std::lock_guard<std::mutex> lock(mutex_);

            return count_;
        }

        // Returns the compile-time capacity of the buffer.
        // This function does not require locking because Capacity
        // is a compile-time constant.
        constexpr size_t capacity() const noexcept {
            return Capacity;
        }

    private:

        // Fixed-size array used to store the buffer elements.
        std::array<T, Capacity> buffer_{};

        // Index of the next position where a new element will be inserted.
        size_t head_{ 0 };

        // Number of valid elements currently stored in the buffer.
        size_t count_{ 0 };

        // Mutable mutex allows synchronization inside const member functions.
        mutable std::mutex mutex_;
    };

} // namespace pulse::core
