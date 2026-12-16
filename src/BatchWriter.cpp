
#include "storage/BatchWriter.hpp"

namespace pulse::storage {

    // Initializes the BatchWriter and starts its background worker thread.
    BatchWriter::BatchWriter(
        DatabaseManager& db_manager,
        size_t batch_size,
        std::chrono::milliseconds flush_interval
    )
        : db_manager_(db_manager),
        batch_size_(batch_size),
        flush_interval_(flush_interval),
        write_queue_(100000) {

        // Start a dedicated background thread responsible for batch writing.
        // The thread executes writer_loop() until a shutdown is requested
        // and all pending records have been processed.
        writer_thread_ = std::jthread([this](std::stop_token st) {
            this->writer_loop(st);
            });
    }


    // Destructor.
    // Ensures that the background thread is stopped before the object is destroyed.
    BatchWriter::~BatchWriter() {
        stop();
    }


    // Adds a telemetry record to the thread-safe write queue.
    // Returns false if the writer has already been stopped
    // or if the queue cannot accept the new record.
    bool BatchWriter::enqueue(
        pulse::models::TelemetryPayload payload
    ) {

        // Check whether the writer has already been stopped.
        if (is_stopped_.load(std::memory_order_acquire)) {
            return false;
        }

        // Move the telemetry payload into the queue.
        // This avoids an unnecessary copy of the payload.
        return write_queue_.push(std::move(payload));
    }


    // Stops the background writer and waits for pending records to be processed.
    void BatchWriter::stop() {

        // Atomically ensure that the shutdown procedure is executed only once.
        bool expected = false;

        if (is_stopped_.compare_exchange_strong(expected, true)) {

            // Shut down the queue and notify any waiting worker threads.
            // Existing records remain available for processing.
            write_queue_.shutdown();

            // Request the background thread to stop.
            if (writer_thread_.joinable()) {
                writer_thread_.request_stop();

                // Wait until the worker thread finishes processing.
                writer_thread_.join();
            }
        }
    }


    // Background worker loop responsible for collecting and writing telemetry batches.
    void BatchWriter::writer_loop(std::stop_token stop_token) {

        // Continue processing while shutdown has not been requested
        // or there are still records waiting in the queue.
        while (!stop_token.stop_requested() || !write_queue_.empty()) {

            // Retrieve a batch of telemetry records.
            // The operation waits until the batch reaches the requested size,
            // the flush interval expires, or the queue is shut down.
            auto batch = write_queue_.pop_batch(
                batch_size_,
                flush_interval_
            );

            // Write the collected records to the SQLite database.
            if (!batch.empty()) {
                db_manager_.insert_batch(batch);
            }

            // Exit when the queue is shut down and all records have been processed.
            if (write_queue_.is_shutdown() && write_queue_.empty()) {
                break;
            }
        }
    }

} // namespace pulse::storage
