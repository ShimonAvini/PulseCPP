
#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <atomic>
#include "models/TelemetryData.hpp"
#include "core/ThreadSafeQueue.hpp"
#include "core/ThreadPool.hpp"
#include "core/RingBuffer.hpp"
#include "storage/DatabaseManager.hpp"
#include "storage/BatchWriter.hpp"

using namespace pulse::models;
using namespace pulse::core;

// ==========================================
// Test 1: JSON Serialization and Data Validation
// ==========================================

TEST(ModelsTest, JsonSerializationAndValidation) {

    // Define a raw JSON string representing telemetry data from an ESP32 sensor
    std::string raw_json = R"({
        "device_id": "esp32_sensor_01",
        "timestamp": 1762974000,
        "metrics": {
            "temperature": 25.5,
            "humidity": 60.0,
            "pressure": 1013.25
        }
    })";

    // Parse the JSON string into a nlohmann::json object
    auto j = nlohmann::json::parse(raw_json);

    // Convert the JSON object into a TelemetryPayload C++ object
    TelemetryPayload payload = j.get<TelemetryPayload>();

    // Verify that the telemetry payload contains valid data
    EXPECT_TRUE(payload.is_valid());

    // Verify that the device ID was correctly deserialized
    EXPECT_EQ(payload.device_id, "esp32_sensor_01");

    // Verify that the temperature value was correctly deserialized
    EXPECT_DOUBLE_EQ(payload.metrics.temperature, 25.5);

    // Simulate invalid sensor data by setting humidity above 100%
    payload.metrics.humidity = 150.0;

    // Verify that the validation logic rejects the invalid humidity value
    EXPECT_FALSE(payload.is_valid());
}


// ==========================================
// Test 2: Multi-Producer Multi-Consumer Stress Test
// ==========================================

TEST(ThreadSafeQueueTest, MultiProducerMultiConsumerStress) {

    // Create a thread-safe queue with a maximum capacity of 10,000 elements
    ThreadSafeQueue<int> queue(10000);

    // Define the number of producer and consumer threads
    constexpr int num_producers = 4;
    constexpr int num_consumers = 4;

    // Each producer will insert 1,000 elements into the queue
    constexpr int items_per_producer = 1000;

    // Atomic counter tracking the total number of consumed elements
    std::atomic<int> total_consumed{ 0 };

    // Atomic accumulator tracking the sum of all consumed values
    std::atomic<int> sum_consumed{ 0 };


    // ------------------------------------------
    // Create Consumer Threads
    // ------------------------------------------

    std::vector<std::jthread> consumers;

    for (int i = 0; i < num_consumers; ++i) {

        // Start a consumer thread that continuously retrieves elements
        consumers.emplace_back([&]() {

            // Wait for elements and consume them until the queue is shut down
            while (auto item = queue.wait_and_pop()) {

                // Atomically add the consumed value to the total sum
                sum_consumed.fetch_add(
                    *item,
                    std::memory_order_relaxed
                );

                // Atomically increment the number of consumed elements
                total_consumed.fetch_add(
                    1,
                    std::memory_order_relaxed
                );
            }
            });
    }


    // ------------------------------------------
    // Create Producer Threads
    // ------------------------------------------

    {
        std::vector<std::jthread> producers;

        for (int i = 0; i < num_producers; ++i) {

            // Start a producer thread that inserts elements into the queue
            producers.emplace_back([&]() {

                // Generate and push values from 1 to 1,000
                for (int val = 1; val <= items_per_producer; ++val) {

                    // Verify that each push operation succeeds
                    EXPECT_TRUE(queue.push(val));
                }
                });

        }

    } // All producer threads are automatically joined when the vector is destroyed


    // ------------------------------------------
    // Wait for Queue Processing and Shutdown
    // ------------------------------------------

    // Wait until the queue becomes empty
    while (!queue.empty()) {

        // Sleep briefly to avoid continuously polling the queue
        std::this_thread::sleep_for(
            std::chrono::milliseconds(1)
        );
    }

    // Shut down the queue and notify waiting consumer threads
    queue.shutdown();


    // ------------------------------------------
    // Join Consumer Threads
    // ------------------------------------------

    for (auto& c : consumers) {

        // Wait for each consumer thread to finish execution
        if (c.joinable()) {
            c.join();
        }
    }


    // ------------------------------------------
    // Verify Total Number of Consumed Elements
    // ------------------------------------------

    // Verify that all 4,000 produced elements were successfully consumed
    EXPECT_EQ(
        total_consumed.load(),
        num_producers * items_per_producer
    );


    // ------------------------------------------
    // Verify Mathematical Sum of Consumed Elements
    // ------------------------------------------

    // Calculate the expected sum of integers from 1 to 1,000
    // Using the arithmetic series formula: n * (n + 1) / 2
    int expected_sum_per_producer =
        (items_per_producer * (items_per_producer + 1)) / 2;

    // Verify that the total sum matches the expected result
    // Each of the four producers generates the same sequence
    EXPECT_EQ(
        sum_consumed.load(),
        num_producers * expected_sum_per_producer
    );
}


// ==========================================
// Test 3: ThreadPool Execution and Exception Safety
// ==========================================

TEST(ThreadPoolTest, ExecutesTasksAndSurvivesExceptions) {

    // Create a thread pool with 4 worker threads.
    ThreadPool pool(4);

    // Atomic counter used to track the number of successfully completed tasks.
    std::atomic<int> completed_tasks{ 0 };

    // Submit a task that intentionally throws an exception.
    // The thread pool should catch the exception and continue working
    // without terminating the worker thread or the application.
    pool.enqueue([]() {
        throw std::runtime_error("Simulated task failure");
        });

    // Submit 500 regular tasks to the thread pool.
    // Each task increments the shared atomic counter when executed.
    for (int i = 0; i < 500; ++i) {

        pool.enqueue([&completed_tasks]() {

            // Atomically increment the completed task counter.
            // memory_order_relaxed is sufficient because the counter
            // is only used for counting and does not synchronize other data.
            completed_tasks.fetch_add(
                1,
                std::memory_order_relaxed
            );
            });
    }

    // Shut down the thread pool.
    // Wait until all accepted tasks have finished execution.
    pool.shutdown();

    // Verify that all 500 regular tasks were successfully executed.
    // The task that throws an exception is not counted.
    EXPECT_EQ(completed_tasks.load(), 500);
}


// ==========================================
// Test 4: RingBuffer Overwrite and Statistics
// ==========================================

TEST(RingBufferTest, OverwritesOldestAndComputesStats) {

    // Create a RingBuffer with a maximum capacity of 5 elements.
    RingBuffer<double, 5> buffer;

    // Insert 7 values into the buffer.
    // Since the capacity is only 5, the two oldest values
    // (100.0 and 200.0) should be overwritten.
    buffer.push(100.0);
    buffer.push(200.0);
    buffer.push(10.0);
    buffer.push(20.0);
    buffer.push(30.0);
    buffer.push(40.0);
    buffer.push(50.0);

    // Verify that the buffer never exceeds its maximum capacity.
    EXPECT_EQ(buffer.size(), 5);

    // Calculate statistical values using an extractor function.
    // In this case, the stored values are already doubles,
    // so the extractor simply returns the original value.
    auto stats = buffer.compute_stats(
        [](const double& val) {
            return val;
        }
    );

    // Verify that exactly 5 samples were used in the calculation.
    EXPECT_EQ(stats.sample_count, 5);

    // Verify that the minimum value is correct.
    EXPECT_DOUBLE_EQ(stats.min_val, 10.0);

    // Verify that the maximum value is correct.
    EXPECT_DOUBLE_EQ(stats.max_val, 50.0);

    // Verify that the average is calculated correctly.
    // Expected calculation: (10 + 20 + 30 + 40 + 50) / 5 = 30.
    EXPECT_DOUBLE_EQ(stats.avg_val, 30.0);
}


// ==========================================
// Test 5: SQLite DatabaseManager and BatchWriter
// Verifies that all queued records are saved during graceful shutdown.
// ==========================================

TEST(StorageTest, AsyncBatchWriterFlushesAllRecordsOnStop) {

    // Use the storage namespace for DatabaseManager and BatchWriter.
    using namespace pulse::storage;

    // Create an SQLite database in RAM.
    // Using ":memory:" makes the test fast and avoids creating
    // a physical database file on disk.
    DatabaseManager db(":memory:");

    {
        // Create a BatchWriter connected to the database.
        // Each batch contains up to 100 records.
        // If the batch is not full, it can be flushed after 50 milliseconds.
        BatchWriter writer(
            db,
            100,
            std::chrono::milliseconds(50)
        );

        // Submit 350 telemetry records to the background writer.
        // The records will be collected and written asynchronously.
        for (int i = 1; i <= 350; ++i) {

            // Create a new telemetry payload.
            TelemetryPayload p;

            // Assign the sensor device identifier.
            p.device_id = "sensor_alpha";

            // Assign a unique timestamp to each record.
            p.timestamp = 1700000000 + i;

            // Populate the sensor measurements:
            // Temperature = 24.5
            // Humidity = 55.0
            // Pressure = 1012.0
            p.metrics = { 24.5, 55.0, 1012.0 };

            // Move the telemetry record into the BatchWriter queue.
            // Verify that the record was successfully accepted.
            EXPECT_TRUE(writer.enqueue(std::move(p)));
        }

        // Request a graceful shutdown.
        // The BatchWriter must process all remaining queued records
        // and flush them to SQLite before the worker thread exits.
        writer.stop();

    } // BatchWriter is destroyed here.
      // Its destructor calls stop() again, which should be safe.


    // Verify that all 350 telemetry records were saved in SQLite.
    EXPECT_EQ(
        db.get_total_records_count(),
        350
    );


    // Retrieve the history of sensor_alpha within the specified time range.
    // The query should return records with timestamps from
    // 1700000001 through 1700000010.
    auto history = db.get_history(
        "sensor_alpha",
        1700000001,
        1700000010
    );

    // Verify that exactly 10 records were retrieved.
    EXPECT_EQ(history.size(), 10);

    // Verify that the first record has the expected timestamp.
    EXPECT_EQ(
        history.front().timestamp,
        1700000001
    );

    // Verify that the last record has the expected timestamp.
    EXPECT_EQ(
        history.back().timestamp,
        1700000010
    );
}
