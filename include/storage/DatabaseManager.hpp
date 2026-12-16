
#pragma once

#include <string>
#include <vector>
#include <mutex>
#include <sqlite3.h>

#include "models/TelemetryData.hpp"

namespace pulse::storage {

    // Manages SQLite database operations for telemetry data.
    // Responsible for storing, retrieving, and managing sensor records.
    class DatabaseManager {
    public:

        // Initializes the database connection using the specified database path.
        // Creates or opens the SQLite database.
        explicit DatabaseManager(const std::string& db_path);

        // Destructor.
        // Releases prepared statements and closes the database connection.
        ~DatabaseManager();

        // Disable copy construction and copy assignment.
        // Prevents multiple objects from owning and closing the same SQLite connection.
        DatabaseManager(const DatabaseManager&) = delete;
        DatabaseManager& operator=(const DatabaseManager&) = delete;

        // Inserts multiple telemetry records into the database
        // using a single transaction for improved performance.
        // Returns true if the batch was successfully inserted.
        bool insert_batch(
            const std::vector<pulse::models::TelemetryPayload>& batch
        );

        // Retrieves telemetry history for a specific device
        // within the specified timestamp range.
        // The maximum number of returned records is controlled by limit.
        std::vector<pulse::models::TelemetryPayload> get_history(
            const std::string& device_id,
            int64_t from_timestamp,
            int64_t to_timestamp,
            size_t limit = 1000
        );

        // Returns the total number of telemetry records stored in the database.
        // Useful for testing, diagnostics, and monitoring.
        int64_t get_total_records_count();

    private:

        // Executes an SQL statement that does not require parameter binding.
        // Used for database initialization and configuration.
        void execute_sql(const char* sql);

        // Prepares and initializes reusable SQL statements.
        // Prepared statements reduce repeated SQL parsing overhead.
        void prepare_statements();

        // Pointer to the active SQLite database connection.
        sqlite3* db_{ nullptr };

        // Prepared statement used for inserting telemetry records.
        sqlite3_stmt* insert_stmt_{ nullptr };

        // Prepared statement used for retrieving telemetry history.
        sqlite3_stmt* history_stmt_{ nullptr };

        // Mutex used to synchronize database access between multiple threads.
        std::mutex db_mutex_;
    };

} // namespace pulse::storage
