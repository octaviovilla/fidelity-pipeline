# Image for the replay Job (k8s/jobs/replay.yaml). Build from the repo root,
# because it needs files from both scripts/ and src/market_stream/:
#   docker build --platform linux/arm64 -f scripts/replay.Dockerfile -t <repo>:v1 .
FROM --platform=linux/arm64 public.ecr.aws/docker/library/python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY scripts/requirements.txt scripts/requirements.txt
RUN pip install -r scripts/requirements.txt

# Keep the repo layout: replay_market_ticks.py finds kafka_publisher.py at ../src/market_stream.
COPY scripts/replay_market_ticks.py scripts/
COPY src/market_stream/kafka_publisher.py src/market_stream/

RUN useradd --create-home --uid 10001 replay
USER replay

ENTRYPOINT ["python", "-u", "scripts/replay_market_ticks.py"]
