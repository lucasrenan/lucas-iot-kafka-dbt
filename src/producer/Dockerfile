FROM python:3.13-slim

# Set working directory
WORKDIR /app

# Install system dependencies for confluent-kafka
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    librdkafka-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY producer.py .

# Create non-root user for security
RUN useradd -m -u 1001 producer
USER producer

# Logs show up immediately.
ENV PYTHONUNBUFFERED=1
# Prevents .pyc cache files from being written.
ENV PYTHONDONTWRITEBYTECODE=1

# Command to run the application
CMD ["python", "producer.py"]
