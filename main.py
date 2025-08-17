#!/usr/bin/env python3
"""
High-Performance Smart Electricity Meter Kafka Producer

Uses confluent-kafka-python (Apache License 2.0) - business-friendly license
https://github.com/confluentinc/confluent-kafka-python/blob/master/LICENSE.txt

This producer simulates smart electricity meters sending readings every 15 minutes
to Kafka using async/await pattern for maximum throughput.
"""

import asyncio
import json
import logging
import random
import signal
import time
from datetime import datetime, timezone
from time import sleep
from typing import Dict, Any, List
import os

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SmartMeterEventGenerator:
    """Generates realistic smart electricity meter readings"""

    QUALITY_FLAGS = [
        ['ACTUAL'],  # 80% actual readings
        ['ESTIMATED'],  # 15% estimated
        ['TAMPER'],  # 3% tamper detected
        ['OUTAGE'],  # 2% power outage recovery
    ]

    FIRMWARE_VERSIONS = ['1.2.3', '1.2.4', '1.3.0', '1.3.1', '2.0.0']
    COMM_CHANNELS = ['RF', 'PLC', 'CELLULAR', 'ETHERNET', 'ZIGBEE']

    # Meter state tracking for realistic cumulative values
    _meter_states = {}

    @classmethod
    def generate_event(cls, meter_id: str = None) -> Dict[str, Any]:
        """Generate a single smart meter reading"""
        if meter_id is None:
            meter_id = f"MTR-{random.randint(100000000, 999999999)}"

        # Initialize or get existing meter state
        if meter_id not in cls._meter_states:
            cls._meter_states[meter_id] = {
                'cumulative_import': random.uniform(1000.0, 50000.0),  # Initial reading
                'cumulative_export': random.uniform(0.0, 1000.0),  # Solar/battery export
                'timezone': 'UTC',  # Default timezone
                'firmware_version': random.choice(cls.FIRMWARE_VERSIONS),
                'comm_channel': random.choice(cls.COMM_CHANNELS),
                'install_date': '2023-01-15T00:00:00Z', # Fixed installation date for simplicity
            }

        meter_state = cls._meter_states[meter_id]

        # Generate interval consumption (15-min period)
        # Typical household: 0.1-2.0 kWh per 15min (0.4-8.0 kWh/hour)
        base_consumption = random.uniform(0.1, 2.0)

        # Add realistic patterns (higher usage during peak hours' simulation)
        hour_factor = random.choice([0.7, 0.8, 1.0, 1.2, 1.5])  # Simulate time-of-day
        interval_import = round(base_consumption * hour_factor, 3)

        # Export (solar/battery) - typically much lower, sometimes zero
        export_probability = 0.3  # 30% chance of export
        interval_export = 0.0
        if random.random() < export_probability:
            interval_export = round(random.uniform(0.0, 0.8), 3)

        # Update cumulative values
        meter_state['cumulative_import'] += interval_import
        meter_state['cumulative_export'] += interval_export

        # Generate timestamp (end of 15-min interval)
        now = datetime.now(timezone.utc)
        # Round to nearest 15-minute mark
        minutes = (now.minute // 15) * 15
        timestamp = now.replace(minute=minutes, second=0, microsecond=0)

        # Quality flags with weighted random selection
        quality_flags = random.choices(
            cls.QUALITY_FLAGS,
            weights=[80, 15, 3, 2],  # Weighted probabilities
            k=1
        )[0]

        # Build the event
        event = {
            "meter_id": meter_id,
            "timestamp": timestamp.isoformat(),
            "cumulative_active_energy_import_kwh": round(meter_state['cumulative_import'], 2),
            "cumulative_active_energy_export_kwh": round(meter_state['cumulative_export'], 2),
            "interval_active_energy_import_kwh": interval_import,
            "interval_active_energy_export_kwh": interval_export,
            "quality_flags": quality_flags,
            "metadata": {
                "timezone": meter_state['timezone'],
                "firmware_version": meter_state['firmware_version'],
                "comm_channel": meter_state['comm_channel'],
                "install_date": meter_state['install_date'],
                "signal_strength_dbm": random.randint(-90, -40),
                "temperature_c": random.randint(-10, 50),
                "voltage_v": round(random.uniform(230.0, 250.0), 1),
            }
        }

        return event


class AsyncKafkaProducer:
    """Async Kafka producer for high throughput"""

    def __init__(self, config: Dict[str, Any], producer_id: int):
        self.config = config
        self.producer_id = producer_id
        self.producer = Producer(config['kafka'])
        self.events_produced = 0
        self.errors = 0
        self.running = True

    def delivery_report(self, err, msg):
        """Delivery report callback"""
        if err is not None:
            self.errors += 1
            logger.error(f'Producer {self.producer_id}: Message delivery failed: {err}')
        else:
            self.events_produced += 1

    async def produce_events(self, target_events: int, events_per_producer: int):
        """Produce events asynchronously"""
        logger.info(f"Producer {self.producer_id}: Starting to produce {events_per_producer} meter readings")

        produced = 0
        batch_size = self.config['batch_size']

        # Create a set of meter IDs for this producer to maintain state consistency
        meters_per_producer = max(1, events_per_producer // 100)  # ~100 readings per meter
        meter_ids = [
            f"MTR-{random.randint(100000000, 999999999):09d}-{self.producer_id}-{i}"
            for i in range(meters_per_producer)
        ]

        while produced < events_per_producer and self.running:
            # Produce a batch of events
            batch_end = min(produced + batch_size, events_per_producer)

            for _ in range(produced, batch_end):
                if not self.running:
                    break

                # Select a meter ID to maintain realistic cumulative progression
                meter_id = random.choice(meter_ids)
                event = SmartMeterEventGenerator.generate_event(meter_id)

                key = event['meter_id'].encode('utf-8')
                value = json.dumps(event).encode('utf-8')

                try:
                    self.producer.produce(
                        topic=self.config['topic'],
                        key=key,
                        value=value,
                        callback=self.delivery_report
                    )
                except BufferError:
                    # Producer queue is full, wait a bit
                    await asyncio.sleep(0.001)
                    continue

                produced += 1

            # Poll for delivery reports
            self.producer.poll(0)

            # Small async yield to prevent blocking
            await asyncio.sleep(60)

        # Final flush
        self.producer.flush(timeout=30)
        logger.info(f"Producer {self.producer_id}: Completed. Readings: {self.events_produced}, Errors: {self.errors}")

    def stop(self):
        """Stop producing events"""
        self.running = False
        self.producer.flush(timeout=10)


class KafkaProducerApp:
    """Main application class"""

    def __init__(self):
        self.config = self.load_config()
        self.producers: List[AsyncKafkaProducer] = []
        self.running = True

        # Setup signal handlers
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)

    def load_config(self) -> Dict[str, Any]:
        """Load configuration from environment variables"""
        return {
            'kafka': {
                'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
                'client.id': 'iot-producer',
                'acks': os.getenv('KAFKA_ACKS', '1'),  # 0=no ack, 1=leader ack, all=all replicas
                'retries': int(os.getenv('KAFKA_RETRIES', '3')),
                'batch.size': int(os.getenv('KAFKA_BATCH_SIZE', '65536')),  # 64KB
                'linger.ms': int(os.getenv('KAFKA_LINGER_MS', '5')),  # Wait 5ms to batch
                'compression.type': os.getenv('KAFKA_COMPRESSION', 'snappy'),
                'max.in.flight.requests.per.connection': int(os.getenv('KAFKA_MAX_IN_FLIGHT', '5')),
                # 'buffer.memory': int(os.getenv('KAFKA_BUFFER_MEMORY', '67108864')),  # 64MB # this doesn't exist for librdkafka
            },
            'topic': os.getenv('KAFKA_TOPIC', 'smart-meters'),
            'total_events': int(os.getenv('TOTAL_EVENTS', '1000000')),
            'num_producers': int(os.getenv('NUM_PRODUCERS', '10')),
            'batch_size': int(os.getenv('PRODUCER_BATCH_SIZE', '1000')),
        }

    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"Received signal {signum}, shutting down...")
        self.running = False
        for producer in self.producers:
            producer.stop()

    async def create_topic_if_needed(self):
        """Create Kafka topic if it doesn't exist"""
        admin_client = AdminClient({'bootstrap.servers': self.config['kafka']['bootstrap.servers']})

        # Get topic partitions from config
        partitions = int(os.getenv('KAFKA_TOPIC_PARTITIONS', '6'))
        replication_factor = int(os.getenv('KAFKA_REPLICATION_FACTOR', '1'))

        topic = NewTopic(
            topic=self.config['topic'],
            num_partitions=partitions,
            replication_factor=replication_factor
        )

        try:
            result = admin_client.create_topics([topic])
            for topic_name, future in result.items():
                try:
                    future.result()  # Wait for topic creation
                    logger.info(f"Topic '{topic_name}' created with {partitions} partitions")
                except Exception as e:
                    if "already exists" not in str(e):
                        logger.error(f"Failed to create topic '{topic_name}': {e}")
                    else:
                        logger.info(f"Topic '{topic_name}' already exists")
        except Exception as e:
            logger.error(f"Error creating topic: {e}")

    async def run(self):
        """Run the producer application"""
        logger.info("Starting Smart Electricity Meter Kafka Producer Application")
        logger.info(f"Configuration: {json.dumps(self.config, indent=2)}")

        # Create topic if needed
        await self.create_topic_if_needed()

        total_events = self.config['total_events']
        num_producers = self.config['num_producers']
        events_per_producer = total_events // num_producers

        logger.info(f"Target: {total_events:,} meter readings using {num_producers} producers")
        logger.info(f"Events per producer: {events_per_producer:,} readings")

        # Create producers
        self.producers = [
            AsyncKafkaProducer(self.config, i)
            for i in range(num_producers)
        ]

        # Start timing
        start_time = time.time()

        # Create tasks for all producers
        tasks = [
            asyncio.create_task(
                producer.produce_events(total_events, events_per_producer)
            )
            for producer in self.producers
        ]

        try:
            # Wait for all producers to complete
            await asyncio.gather(*tasks)

            # Calculate statistics
            end_time = time.time()
            duration = end_time - start_time

            total_produced = sum(p.events_produced for p in self.producers)
            total_errors = sum(p.errors for p in self.producers)
            events_per_second = total_produced / duration if duration > 0 else 0

            logger.info("=== METER READING PRODUCTION COMPLETED ===")
            logger.info(f"Duration: {duration:.2f} seconds")
            logger.info(f"Readings produced: {total_produced:,}")
            logger.info(f"Readings per second: {events_per_second:,.0f}")
            logger.info(f"Errors: {total_errors}")
            logger.info(f"Success rate: {(total_produced / total_events * 100):.2f}%")

        except asyncio.CancelledError:
            logger.info("Production cancelled")
        except Exception as e:
            logger.error(f"Error during production: {e}")

        finally:
            # Cleanup
            for producer in self.producers:
                producer.stop()


async def main():
    """Main entry point"""
    logger.info("Starting Smart Electricity Meter Kafka Producer")
    app = KafkaProducerApp()
    await app.run()


if __name__ == "__main__":
    # asyncio.run(main())
    logger.info("Starting Smart Electricity Meter Kafka Producer")
    # keep the service running indefinitely
    while True:
        try:
            asyncio.run(main())
        except Exception as e:
            logger.error(f"Error in main loop: {e}")
        sleep(10)  # Sleep before restarting the loop to avoid tight loop in case of persistent errors
        logger.info("Restarting Smart Electricity Meter Kafka Producer")
        # This allows the service to recover from transient errors without crashing
        continue
    # Note: The above infinite loop is for demonstration purposes. In production, you would want
    # to implement proper error handling and graceful shutdown mechanisms.
    # This is a simple way to keep the service running and handle any exceptions that may occur.
    # In a real-world scenario, you would likely use a more sophisticated approach to manage the
    # lifecycle of the application, such as using a process manager or service supervisor.
    # This ensures that the service can recover from transient errors and continue running.
    # However, for a production-grade application, consider using a more robust solution
