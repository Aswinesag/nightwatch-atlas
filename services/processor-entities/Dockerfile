FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libc-dev \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY packages /app/packages
COPY certs /app/certs
COPY services/processor-entities /app/services/processor-entities

WORKDIR /app/services/processor-entities

ENV PYTHONPATH="/app:/app/packages"

CMD ["python", "main.py"]
