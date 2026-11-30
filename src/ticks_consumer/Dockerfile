# Same base as src/market_stream: ECR Public mirror, avoids Docker Hub pull limits.
FROM --platform=linux/arm64 public.ecr.aws/docker/library/python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

# create_topic.py and lag_check.py share this image; their Jobs override the command.
COPY msk_auth.py validation.py consumer.py create_topic.py lag_check.py ./

RUN useradd --create-home --uid 10001 consumer
USER consumer

EXPOSE 8080
# Kubernetes sends SIGTERM on stop; consumer.py finishes its batch and leaves the group.
CMD ["python", "-u", "consumer.py"]
