# Production-grade multi-service Dockerfile for NightWatch Atlas microservices
FROM python:3.11-slim

WORKDIR /app

# Install system dependencies required for database and networking compiling
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libc-dev \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy and install python dependencies
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Copy shared packages including schema and messaging library
COPY packages /app/packages
COPY certs /app/certs

# Define build argument for the specific service path (e.g. services/processor-ai or apps/control-plane)
ARG SERVICE_PATH
ENV SERVICE_PATH=${SERVICE_PATH}

# Copy the target service folder
COPY ${SERVICE_PATH} /app/${SERVICE_PATH}

# Set the operational directory to the service path
WORKDIR /app/${SERVICE_PATH}

# Run the primary service script
CMD ["python", "main.py"]
