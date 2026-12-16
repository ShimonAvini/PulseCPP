
#include "storage/DatabaseManager.hpp"

#include <stdexcept>
#include <iostream>

namespace pulse::storage {

    // Initializes the SQLite database connection.
    // Opens an existing database or creates a new one if it does not exist.
    DatabaseManager::DatabaseManager(const std::string& db_path) {

        // Configure SQLite connection flags:
        // READWRITE     - Open the database with read and write permissions.
        // CREATE        - Create the database if it does not exist.
        // FULLMUTEX     - Enable serialized access to the SQLite connection.
        int flags = SQLITE_OPEN_READWRITE |
            SQLITE_OPEN_CREATE |
            SQLITE_OPEN_FULLMUTEX;

        // Open the SQLite database using the specified path.
        if (sqlite3_open_v2(db_path.c_str(), &db_, flags, nullptr) != SQLITE_OK) {

            // Retrieve the SQLite error message.
            std::string err = db_
                ? sqlite3_errmsg(db_)
                : "Unknown SQLite open error";

            // Release the database handle if it was partially initialized.
            if (db_) {
                sqlite3_close_v2(db_);
            }

            // Throw an exception if the database could not be opened.
            throw std::runtime_error(
                "Failed to open SQLite database: " + err
            );
        }

        // Apply SQLite performance and concurrency optimizations.
        // WAL improves read/write concurrency.
        execute_sql("PRAGMA journal_mode = WAL;");

        // NORMAL provides a balance between performance and durability.
        execute_sql("PRAGMA synchronous = NORMAL;");

        // Store temporary tables and indexes in memory when possible.
        execute_sql("PRAGMA temp_store = MEMORY;");

        // Create the telemetry table and a composite index
        // for efficient device and timestamp-based queries.
        const char* create_table_sql = R"(
            CREATE TABLE IF NOT EXISTS telemetry (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                temperature REAL NOT NULL,
                humidity REAL NOT NULL,
                pressure REAL NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_device_time
            ON telemetry(device_id, timestamp);
        )";

        // Execute the table and index creation statements.
        execute_sql(create_table_sql);

        // Prepare reusable SQL statements for database operations.
        prepare_statements();
    }


    // Destructor.
    // Releases prepared statements and closes the SQLite connection.
    DatabaseManager::~DatabaseManager() {

        // Finalize the prepared insert statement.
        if (insert_stmt_) {
            sqlite3_finalize(insert_stmt_);
        }

        // Finalize the prepared history query statement.
        if (history_stmt_) {
            sqlite3_finalize(history_stmt_);
        }

        // Close the database connection.
        if (db_) {
            sqlite3_close_v2(db_);
        }
    }


    // Executes an SQL command that does not require parameter binding.
    // Throws an exception if SQLite reports an execution error.
    void DatabaseManager::execute_sql(const char* sql) {

        char* err_msg = nullptr;

        // Execute the SQL command.
        if (sqlite3_exec(db_, sql, nullptr, nullptr, &err_msg) != SQLITE_OK) {

            // Extract the error message returned by SQLite.
            std::string error_str = err_msg
                ? err_msg
                : "Unknown SQL execution error";

            // Release the error message allocated by SQLite.
            sqlite3_free(err_msg);

            // Report the SQL execution failure.
            throw std::runtime_error("SQLite error: " + error_str);
        }
    }


    // Prepares reusable SQL statements.
    // Prepared statements avoid repeatedly parsing the same SQL commands.
    void DatabaseManager::prepare_statements() {

        // SQL statement used to insert a telemetry record.
        const char* insert_sql =
            "INSERT INTO telemetry "
            "(device_id, timestamp, temperature, humidity, pressure) "
            "VALUES (?, ?, ?, ?, ?);";

        // Prepare the insert statement.
        if (sqlite3_prepare_v2(
            db_,
            insert_sql,
            -1,
            &insert_stmt_,
            nullptr
        ) != SQLITE_OK) {

            throw std::runtime_error(
                "Failed to prepare insert statement: " +
                std::string(sqlite3_errmsg(db_))
            );
        }

        // SQL statement used to retrieve telemetry history.
        // Filters records by device ID and timestamp range.
        // Results are sorted chronologically and limited by the requested count.
        const char* history_sql =
            "SELECT device_id, timestamp, temperature, humidity, pressure "
            "FROM telemetry "
            "WHERE device_id = ? AND timestamp >= ? AND timestamp <= ? "
            "ORDER BY timestamp ASC LIMIT ?;";

        // Prepare the history query statement.
        if (sqlite3_prepare_v2(
            db_,
            history_sql,
            -1,
            &history_stmt_,
            nullptr
        ) != SQLITE_OK) {

            throw std::runtime_error(
                "Failed to prepare history statement: " +
                std::string(sqlite3_errmsg(db_))
            );
        }
    }


    // Inserts multiple telemetry records in a single database transaction.
    // Returns true if all records are successfully inserted.
    bool DatabaseManager::insert_batch(
        const std::vector<pulse::models::TelemetryPayload>& batch
    ) {

        // An empty batch does not require a database operation.
        if (batch.empty()) {
            return true;
        }

        // Protect the database connection and prepared statement
        // from concurrent access by multiple threads.
        std::lock_guard<std::mutex> lock(db_mutex_);

        try {

            // Start a new transaction.
            execute_sql("BEGIN TRANSACTION;");

            // Process each telemetry record in the batch.
            for (const auto& item : batch) {

                // Reset the prepared statement before reusing it.
                sqlite3_reset(insert_stmt_);

                // Clear previously bound parameters.
                sqlite3_clear_bindings(insert_stmt_);

                // Bind the device identifier.
                sqlite3_bind_text(
                    insert_stmt_,
                    1,
                    item.device_id.c_str(),
                    static_cast<int>(item.device_id.length()),
                    SQLITE_STATIC
                );

                // Bind the telemetry timestamp.
                sqlite3_bind_int64(
                    insert_stmt_,
                    2,
                    item.timestamp
                );

                // Bind the temperature measurement.
                sqlite3_bind_double(
                    insert_stmt_,
                    3,
                    item.metrics.temperature
                );

                // Bind the humidity measurement.
                sqlite3_bind_double(
                    insert_stmt_,
                    4,
                    item.metrics.humidity
                );

                // Bind the pressure measurement.
                sqlite3_bind_double(
                    insert_stmt_,
                    5,
                    item.metrics.pressure
                );

                // Execute the insert statement.
                if (sqlite3_step(insert_stmt_) != SQLITE_DONE) {

                    // Roll back the transaction if an insertion fails.
                    execute_sql("ROLLBACK;");

                    return false;
                }
            }

            // Commit the transaction after all records are inserted.
            execute_sql("COMMIT;");

            return true;
        }
        catch (const std::exception& ex) {

            // Log the database insertion error.
            std::cerr << "[DatabaseManager] Batch insert failed: "
                << ex.what() << "\n";

            // Attempt to roll back the transaction.
            // Ignore rollback errors to preserve the original failure.
            try {
                execute_sql("ROLLBACK;");
            }
            catch (...) {}

            return false;
        }
    }


    // Retrieves telemetry history for a specific device
    // within the requested timestamp range.
    std::vector<pulse::models::TelemetryPayload>
        DatabaseManager::get_history(
            const std::string& device_id,
            int64_t from_timestamp,
            int64_t to_timestamp,
            size_t limit
        ) {

        // Lock the database to prevent concurrent statement access.
        std::lock_guard<std::mutex> lock(db_mutex_);

        // Container used to store the retrieved telemetry records.
        std::vector<pulse::models::TelemetryPayload> results;

        // Reset the prepared statement before executing a new query.
        sqlite3_reset(history_stmt_);

        // Clear previously bound parameters.
        sqlite3_clear_bindings(history_stmt_);

        // Bind the device identifier.
        sqlite3_bind_text(
            history_stmt_,
            1,
            device_id.c_str(),
            static_cast<int>(device_id.length()),
            SQLITE_STATIC
        );

        // Bind the beginning of the requested time range.
        sqlite3_bind_int64(
            history_stmt_,
            2,
            from_timestamp
        );

        // Bind the end of the requested time range.
        sqlite3_bind_int64(
            history_stmt_,
            3,
            to_timestamp
        );

        // Bind the maximum number of records to retrieve.
        sqlite3_bind_int64(
            history_stmt_,
            4,
            static_cast<sqlite3_int64>(limit)
        );

        // Execute the query and process each returned row.
        while (sqlite3_step(history_stmt_) == SQLITE_ROW) {

            // Create a new telemetry object for the current database row.
            pulse::models::TelemetryPayload payload;

            // Retrieve the device identifier.
            const char* dev_id =
                reinterpret_cast<const char*>(
                    sqlite3_column_text(history_stmt_, 0)
                    );

            payload.device_id = dev_id ? dev_id : "";

            // Retrieve the timestamp.
            payload.timestamp =
                sqlite3_column_int64(history_stmt_, 1);

            // Retrieve the sensor measurements.
            payload.metrics.temperature =
                sqlite3_column_double(history_stmt_, 2);

            payload.metrics.humidity =
                sqlite3_column_double(history_stmt_, 3);

            payload.metrics.pressure =
                sqlite3_column_double(history_stmt_, 4);

            // Add the reconstructed telemetry object to the result vector.
            results.push_back(std::move(payload));
        }

        // Return all retrieved telemetry records.
        return results;
    }


    // Returns the total number of telemetry records stored in the database.
    int64_t DatabaseManager::get_total_records_count() {

        // Protect the database connection during the query.
        std::lock_guard<std::mutex> lock(db_mutex_);

        // Temporary statement used to count all telemetry records.
        sqlite3_stmt* count_stmt = nullptr;

        // Default count in case the query fails.
        int64_t count = 0;

        // Prepare the SQL COUNT query.
        if (sqlite3_prepare_v2(
            db_,
            "SELECT COUNT(*) FROM telemetry;",
            -1,
            &count_stmt,
            nullptr
        ) == SQLITE_OK) {

            // Execute the query and retrieve the result.
            if (sqlite3_step(count_stmt) == SQLITE_ROW) {

                count = sqlite3_column_int64(count_stmt, 0);
            }

            // Release the temporary prepared statement.
            sqlite3_finalize(count_stmt);
        }

        return count;
    }

} // namespace pulse::storage
