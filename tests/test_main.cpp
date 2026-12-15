
#include <gtest/gtest.h>
#include <thread>
#include <vector>
#include <atomic>
#include "models/TelemetryData.hpp"
#include "core/ThreadSafeQueue.hpp"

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
