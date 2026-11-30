# ECR Public mirror of the Docker Official Image (avoids Docker Hub pull limits in CodeBuild)
FROM --platform=linux/arm64 public.ecr.aws/docker/library/python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements-container.txt .
RUN pip install -r requirements-container.txt

# kafka_publisher.py: Phase 2 Kafka publishing (only used when MSK_BOOTSTRAP_SERVERS is set)
COPY stream_alpaca.py kafka_publisher.py ./

# Run as a non-root user
RUN useradd --create-home --uid 10001 stream
USER stream

# ECS sends SIGTERM on stop; stream_alpaca.py flushes the buffer before exiting.
CMD ["python", "-u", "stream_alpaca.py"]
