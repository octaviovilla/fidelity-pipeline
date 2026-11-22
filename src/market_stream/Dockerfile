FROM --platform=linux/arm64 python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements-container.txt .
RUN pip install -r requirements-container.txt

COPY stream_alpaca.py .

# Run as a non-root user
RUN useradd --create-home --uid 10001 stream
USER stream

# ECS sends SIGTERM on stop; stream_alpaca.py flushes the buffer before exiting.
CMD ["python", "-u", "stream_alpaca.py"]
