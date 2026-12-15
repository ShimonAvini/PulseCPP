#pragma once

#include <string>
#include <cstdint>
#include <cmath>
#include <nlohmann/json.hpp>

namespace pulse::models {

	// Represents the physical measurements collected by an environmental sensor.
	struct Metrics {
		double temperature{ 0.0 };
		double humidity{ 0.0 };
		double pressure{ 0.0 };

		// Validates that all sensor measurements contain finite and physically reasonable values.
		bool is_valid() const noexcept {
			if (std::isnan(temperature) || std::isinf(temperature)) return false;
			if (std::isnan(humidity) || std::isinf(humidity)) return false;
			if (std::isnan(pressure) || std::isinf(pressure)) return false;

			// Validate measurements against predefined environmental sensor ranges.
			if (temperature < -60.0 || temperature > 120.0) return false;
			if (humidity < 0.0 || humidity > 100.0) return false;
			if (pressure < 300.0 || pressure > 1300.0) return false;

			return true;
		}
	};

	// Automatically generates JSON serialization and deserialization functions for Metrics.
	NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(Metrics, temperature, humidity, pressure)

	// Represents a complete telemetry message received from an edge device.
	struct TelemetryPayload {
		std::string device_id;
		int64_t timestamp{ 0 };
		Metrics metrics;

		// Validates the device identifier, timestamp, and sensor measurements.
		bool is_valid() const noexcept {

			// Ensure the device identifier is present and does not exceed 64 characters.
			if (device_id.empty() || device_id.length() > 64) return false;

			// Ensure the timestamp contains a valid positive value.
			if (timestamp <= 0) return false;

			// Validate all sensor measurements.
			return metrics.is_valid();
		}
	};


	// Automatically generates JSON serialization and deserialization functions for TelemetryPayload.
	NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(TelemetryPayload, device_id, timestamp, metrics)

	// Defines the comparison operators supported by the alert evaluation system.
	enum class ComparisonOp {
		GreaterThan,
		LessThan,
		Equals
	};


	// Represents an alert rule associated with a specific device and sensor metric.
	struct AlertRule {
		int64_t id{ 0 };
		std::string device_id;
		std::string metric_name; // "temperature", "humidity", or "pressure"
		ComparisonOp op{ ComparisonOp::GreaterThan };
		double threshold{ 0.0 };
	};

	// Stores aggregated statistical results calculated from recent sensor measurements(ringBuffer).
	struct AggregatedStats {
		double min_val{ 0.0 };
		double max_val{ 0.0 };
		double avg_val{ 0.0 };
		size_t sample_count{ 0 };
	};

	// Automatically generates JSON serialization and deserialization functions for AggregatedStats.
	NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE(AggregatedStats, min_val, max_val, avg_val, sample_count)

} // namespace pulse::models