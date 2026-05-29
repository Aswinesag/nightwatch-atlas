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
COPY apps/control-plane /app/apps/control-plane

WORKDIR /app/apps/control-plane

ENV PYTHONPATH="/app:/app/packages"

EXPOSE 8000

CMD ["python", "main.py"]

