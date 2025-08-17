# lucas-iot-kafka-dbt

## Overview

This project demonstrates producing and consuming events from Kafka using Python.  
Development was done using vibe coding.

## Running the Project

1. **Start all services with Docker Compose:**

   ```shell
   docker-compose up
   ```

   This will start Kafka, Kafka UI, PostgreSQL, producer, and consumer.

2. **Producing and Consuming Events:**

   - The producer sends JSON events to Kafka.
   - The consumer reads events from Kafka and processes them.

## Kafka Connect Note

Kafka Connect was attempted for consuming from Kafka and inserting into PostgreSQL.  
However, it does not work well with schemaless JSON events.  
For production, it is recommended to use AVRO events with schemas for better compatibility and data integrity.

## Example Event

This is a sample JSON event produced and consumed in the system.  
It contains attributes used for billing:

```json
{
  "meter_id": "MTR-987654321",
  "timestamp": "2025-08-17T09:15:00Z",
  "cumulative_active_energy_import_kwh": 1456.74,
  "cumulative_active_energy_export_kwh": 22.17,
  "interval_active_energy_import_kwh": 0.40,
  "interval_active_energy_export_kwh": 0.00,
  "quality_flags": [
    "ACTUAL"
  ],
  "metadata": {
    "timezone": "UTC"
    // whatever metadata is needed
  }
}
```

## TODOs

- Add dbt transformation for analytics and reporting.
- Extend event attributes for insights (e.g., grid optimization, anomaly detection).
- Implement AVRO schemas for production readiness.
- Improve error handling and monitoring.
- For production, tuning is required for scalability and performance. Also, for Kafka, brokers, partitions, replication factor, etc. 
