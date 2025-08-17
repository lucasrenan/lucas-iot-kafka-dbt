#!/bin/bash

# Setup script for lucas-iot-kafka-dbt Kafka Connect PostgreSQL Sink Connector
# This script waits for Kafka Connect to be ready and creates the connector

CONNECT_HOST="${CONNECT_HOST:-localhost}"

echo "Waiting for Kafka Connect to be ready..."

# Wait for Kafka Connect to be available
until curl -f -s http://$CONNECT_HOST:8083/connectors; do
  echo "Kafka Connect is not ready yet. Waiting..."

  sleep 10
done

echo "Kafka Connect is ready!"

# Check if connector already exists
CONNECTOR_NAME="lucas-postgres-sink-connector"
if curl -s http://$CONNECT_HOST:8083/connectors | grep -q "$CONNECTOR_NAME"; then
  echo "Connector $CONNECTOR_NAME already exists. Deleting it first..."
  curl -X DELETE http://$CONNECT_HOST:8083/connectors/$CONNECTOR_NAME
  sleep 5
fi

# Create the PostgreSQL sink connector
echo "Creating PostgreSQL sink connector..."
curl -X POST \
  http://$CONNECT_HOST:8083/connectors \
  -H "Content-Type: application/json" \
  -d @/postgres-sink-connector.json

# Check connector status
sleep 5
echo "Connector status:"
curl -s http://$CONNECT_HOST:8083/connectors/$CONNECTOR_NAME/status

echo "Setup complete!"
