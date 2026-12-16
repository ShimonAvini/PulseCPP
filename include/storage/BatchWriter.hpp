
#pragma once

#include <thread>
#include <chrono>
#include <atomic>

#include "core/ThreadSafeQueue.hpp"
#include "storage/DatabaseManager.hpp"
#include "models/TelemetryData.hpp"

namespace pulse::storage {

    // Handles asynchronous batch writing of telemetry data to SQLite.
    // Collects incoming records and writes them to the database
    // in batches or at regular time intervals.
    class BatchWriter {
    public:

        // Initializes the BatchWriter.
        // Receives a database manager reference, maximum batch size,
        // and the interval between automatic batch flushes.
        BatchWriter(
            DatabaseManager& db_manager,
            size_t batch_size = 1000,
            std::chrono::milliseconds flush_interval =
            std::chrono::milliseconds(500)
        );

        // Destructor.
        // Ensures that pending records are flushed before destruction.
        ~BatchWriter();

        // Disable copy construction and copy assignment.
        // Prevents multiple objects from controlling the same writer thread.
        BatchWriter(const BatchWriter&) = delete;
        BatchWriter& operator=(const BatchWriter&) = delete;

        // Adds a telemetry record to the write queue.
        // Returns true if the record was successfully queued.
        // Designed to avoid performing database writes in the calling thread.
        bool enqueue(pulse::models::TelemetryPayload payload);

        // Stops the background writer thread.
        // Flushes all remaining queued records to the SQLite database.
        void stop();

    private:

        // Background worker function.
        // Waits for incoming telemetry records and writes them in batches.
        void writer_loop(std::stop_token stop_token);

        // Reference to the database manager responsible for SQLite operations.
        DatabaseManager& db_manager_;

        // Maximum number of records to collect before writing a batch.
        size_t batch_size_;

        // Maximum interval to wait before flushing collected records.
        std::chrono::milliseconds flush_interval_;

        // Thread-safe queue containing telemetry records waiting to be stored.
        pulse::core::ThreadSafeQueue<pulse::models::TelemetryPayload> write_queue_;

        // Background thread responsible for processing and writing batches.
        std::jthread writer_thread_;

        // Atomic flag indicating whether the writer has been stopped.
        std::atomic<bool> is_stopped_{ false };
    };

} // namespace pulse::storage
