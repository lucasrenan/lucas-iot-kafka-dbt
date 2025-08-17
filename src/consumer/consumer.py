import json
import logging
import os
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass
from typing import List, Dict, Any, Optional
from queue import Queue, Empty

import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer, KafkaError, KafkaException

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class ConsumerConfig:
    """Configuration for the Kafka consumer and database."""
    # Kafka settings
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_group_id: str = "smart-meters-consumer-group"
    kafka_topic: str = "smart-meters"
    kafka_auto_offset_reset: str = "latest"
    kafka_enable_auto_commit: bool = False
    kafka_session_timeout_ms: int = 30000
    kafka_heartbeat_interval_ms: int = 10000
    kafka_max_poll_interval_ms: int = 300000
    kafka_fetch_min_bytes: int = 1

    # Database settings
    db_host: str = "localhost"
    db_port: int = 5432
    db_name: str = "smart_meters"
    db_user: str = "postgres"
    db_password: str = "password"
    db_table: str = "meter_readings"

    # Processing settings
    batch_size: int = 100
    max_workers: int = 4
    max_retries: int = 3
    retry_delay: float = 1.0

    @classmethod
    def from_env(cls) -> 'ConsumerConfig':
        """Create configuration from environment variables."""
        return cls(
            kafka_bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
            kafka_group_id=os.getenv('KAFKA_GROUP_ID', 'smart-meters-consumer-group'),
            kafka_topic=os.getenv('KAFKA_TOPIC', 'smart-meters'),
            db_host=os.getenv('DB_HOST', 'localhost'),
            db_port=int(os.getenv('DB_PORT', '5432')),
            db_name=os.getenv('DB_NAME', 'smart_meters'),
            db_user=os.getenv('DB_USER', 'postgres'),
            db_password=os.getenv('DB_PASSWORD', 'password'),
            db_table=os.getenv('DB_TABLE', 'meter_readings'),
            batch_size=int(os.getenv('BATCH_SIZE', '100')),
            max_workers=int(os.getenv('MAX_WORKERS', '4')),
        )


class DatabaseManager:
    """Manages database connections and operations."""

    def __init__(self, config: ConsumerConfig):
        self.config = config
        self._connection_pool = Queue(maxsize=config.max_workers * 2)
        self._initialize_pool()

    def _initialize_pool(self):
        """Initialize connection pool."""
        for _ in range(self.config.max_workers * 2):
            conn = self._create_connection()
            if conn:
                self._connection_pool.put(conn)

    def _create_connection(self) -> Optional[psycopg2.extensions.connection]:
        """Create a new database connection."""
        try:
            conn = psycopg2.connect(
                host=self.config.db_host,
                port=self.config.db_port,
                database=self.config.db_name,
                user=self.config.db_user,
                password=self.config.db_password,
                cursor_factory=psycopg2.extras.RealDictCursor
            )
            conn.autocommit = False
            return conn
        except psycopg2.Error as e:
            logger.error(f"Failed to create database connection: {e}")
            return None

    @contextmanager
    def get_connection(self):
        """Get a connection from the pool."""
        conn = None
        try:
            conn = self._connection_pool.get(timeout=10)
            if conn.closed:
                conn = self._create_connection()
            yield conn
        except Empty:
            logger.error("No available database connections")
            yield None
        except Exception as e:
            logger.error(f"Error getting database connection: {e}")
            yield None
        finally:
            if conn and not conn.closed:
                self._connection_pool.put(conn)

    def insert_batch(self, events: List[Dict[str, Any]]) -> bool:
        """Insert a batch of events into the database."""
        if not events:
            return True

        with self.get_connection() as conn:
            if not conn:
                return False

            try:
                cursor = conn.cursor()

                # Prepare the insert query
                insert_query = f"""
                    INSERT INTO {self.config.db_table} (data)
                    VALUES %s
                """

                # Prepare data for batch insert
                values = [(json.dumps(event),) for event in events]

                # Execute batch insert
                psycopg2.extras.execute_values(
                    cursor, insert_query, values, template=None, page_size=100
                )

                conn.commit()
                logger.info(f"Successfully inserted batch of {len(events)} events")
                return True

            except psycopg2.Error as e:
                logger.error(f"Database error during batch insert: {e}")
                conn.rollback()
                return False
            except Exception as e:
                logger.error(f"Unexpected error during batch insert: {e}")
                conn.rollback()
                return False
            finally:
                cursor.close()

    def close_all_connections(self):
        """Close all connections in the pool."""
        while not self._connection_pool.empty():
            try:
                conn = self._connection_pool.get_nowait()
                conn.close()
            except Empty:
                break


class SmartMeterConsumer:
    """Scalable Kafka consumer for smart meter events."""

    def __init__(self, config: ConsumerConfig):
        self.config = config
        self.db_manager = DatabaseManager(config)
        self.consumer = None
        self.running = False
        self.executor = None

        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.stop()

    def _create_consumer(self) -> Consumer:
        """Create and configure Kafka consumer."""
        consumer_conf = {
            'bootstrap.servers': self.config.kafka_bootstrap_servers,
            'group.id': self.config.kafka_group_id,
            'auto.offset.reset': self.config.kafka_auto_offset_reset,
            'enable.auto.commit': self.config.kafka_enable_auto_commit,
            'session.timeout.ms': self.config.kafka_session_timeout_ms,
            'heartbeat.interval.ms': self.config.kafka_heartbeat_interval_ms,
            'max.poll.interval.ms': self.config.kafka_max_poll_interval_ms,
            'fetch.min.bytes': self.config.kafka_fetch_min_bytes,
            'api.version.request': True,
            'broker.version.fallback': '2.8.0',
            'log_level': 3,  # LOG_ERR
        }

        consumer = Consumer(consumer_conf)
        consumer.subscribe([self.config.kafka_topic])
        return consumer

    def _process_batch(self, batch: List[Dict[str, Any]]) -> bool:
        """Process a batch of events with retry logic."""
        for attempt in range(self.config.max_retries):
            try:
                if self.db_manager.insert_batch(batch):
                    return True

                if attempt < self.config.max_retries - 1:
                    logger.warning(
                        f"Batch insert failed, retrying in {self.config.retry_delay}s (attempt {attempt + 1}/{self.config.max_retries})")
                    time.sleep(self.config.retry_delay * (attempt + 1))  # Exponential backoff

            except Exception as e:
                logger.error(f"Error processing batch (attempt {attempt + 1}): {e}")
                if attempt < self.config.max_retries - 1:
                    time.sleep(self.config.retry_delay * (attempt + 1))

        logger.error(f"Failed to process batch after {self.config.max_retries} attempts")
        return False

    def _validate_event(self, event: Dict[str, Any]) -> bool:
        """Validate event structure."""
        required_fields = ['meter_id', 'timestamp']

        try:
            for field in required_fields:
                if field not in event:
                    logger.warning(f"Event missing required field: {field}")
                    return False

            # Additional validation can be added here
            return True

        except Exception as e:
            logger.error(f"Error validating event: {e}")
            return False

    def start(self):
        """Start the consumer."""
        logger.info("Starting Smart Meter Consumer...")

        try:
            self.consumer = self._create_consumer()
            self.running = True
            self.executor = ThreadPoolExecutor(max_workers=self.config.max_workers)

            logger.info(f"Consumer started with {self.config.max_workers} workers, batch size {self.config.batch_size}")

            batch = []
            futures = []
            messages_to_commit = []

            while self.running:
                try:
                    # Poll for messages with timeout
                    msg = self.consumer.poll(timeout=1.0)

                    if msg is None:
                        # No message received, process any remaining batch
                        if batch:
                            future = self.executor.submit(self._process_batch, batch.copy())
                            futures.append((future, messages_to_commit.copy()))
                            batch.clear()
                            messages_to_commit.clear()
                        continue

                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            # End of partition event
                            logger.debug(f'Reached end of partition {msg.partition()} at offset {msg.offset()}')
                        else:
                            logger.error(f'Consumer error: {msg.error()}')
                        continue

                    # Process the message
                    try:
                        # Deserialize the message value
                        if msg.value() is None:
                            continue

                        event = json.loads(msg.value().decode('utf-8'))

                        if self._validate_event(event):
                            batch.append(event)
                            messages_to_commit.append(msg)

                        # Process batch when it reaches the configured size
                        if len(batch) >= self.config.batch_size:
                            future = self.executor.submit(self._process_batch, batch.copy())
                            futures.append((future, messages_to_commit.copy()))
                            batch.clear()
                            messages_to_commit.clear()

                    except json.JSONDecodeError as e:
                        logger.error(f"Failed to decode message: {e}")
                    except Exception as e:
                        logger.error(f"Error processing message: {e}")

                    # Handle completed futures and commit offsets
                    completed_futures = []
                    for future, msgs in futures:
                        if future.done():
                            try:
                                if future.result():  # Successful processing
                                    # Commit the last message in the batch to mark all as processed
                                    if msgs:
                                        self.consumer.commit(message=msgs[-1], asynchronous=False)
                                        logger.debug(
                                            f"Committed offset {msgs[-1].offset()} for partition {msgs[-1].partition()}")
                                else:
                                    logger.error("Failed to process batch, not committing offsets")
                            except Exception as e:
                                logger.error(f"Error handling completed future: {e}")
                            completed_futures.append((future, msgs))

                    # Remove completed futures
                    futures = [(f, m) for (f, m) in futures if (f, m) not in completed_futures]

                except KafkaException as e:
                    logger.error(f"Kafka exception: {e}")
                    time.sleep(5)  # Wait before retrying

                except Exception as e:
                    logger.error(f"Unexpected error in consumer loop: {e}")
                    time.sleep(5)

            # Process any remaining batch
            if batch:
                if self._process_batch(batch) and messages_to_commit:
                    self.consumer.commit(message=messages_to_commit[-1], asynchronous=False)

            # Wait for all futures to complete
            for future, msgs in futures:
                try:
                    future.result(timeout=30)
                    if msgs:
                        self.consumer.commit(message=msgs[-1], asynchronous=False)
                except Exception as e:
                    logger.error(f"Error in final batch processing: {e}")

        except Exception as e:
            logger.error(f"Fatal error in consumer: {e}")
            raise
        finally:
            self.stop()

    def stop(self):
        """Stop the consumer gracefully."""
        if not self.running:
            return

        logger.info("Stopping consumer...")
        self.running = False

        if self.consumer:
            self.consumer.close()

        if self.executor:
            self.executor.shutdown(wait=True)

        self.db_manager.close_all_connections()
        logger.info("Consumer stopped successfully")


def main():
    """Main entry point."""
    config = ConsumerConfig.from_env()
    consumer = SmartMeterConsumer(config)

    try:
        consumer.start()
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt")
    except Exception as e:
        logger.error(f"Consumer failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
