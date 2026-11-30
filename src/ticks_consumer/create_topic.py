"""Create the market-ticks topic. Runs once as the create-topic Kubernetes Job.

The MSK brokers are only reachable inside the VPC, so this runs on the EKS
cluster as service account kafka-admin (KafkaAdminPodRole, which can create
this one topic and nothing else). If the topic already exists, it exits 0,
so the Job is safe to rerun.
"""
import logging
import os
import sys

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from msk_auth import kafka_auth_kwargs

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("create_topic")

TOPIC = os.environ.get("MARKET_TICKS_TOPIC", "market-ticks")
PARTITIONS = int(os.environ.get("PARTITIONS", "6"))
# 3 copies of each partition, one per broker. The cluster has 3 brokers
# (KAFKA_BROKER_COUNT in infra/lib/kafka-stack.ts); a replication factor
# above the broker count fails.
REPLICATION_FACTOR = int(os.environ.get("REPLICATION_FACTOR", "3"))


def main() -> int:
    admin = KafkaAdminClient(client_id="create-topic", **kafka_auth_kwargs())
    try:
        admin.create_topics([NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=REPLICATION_FACTOR)])
        log.info("Created topic %s with %d partitions", TOPIC, PARTITIONS)
    except TopicAlreadyExistsError:
        log.info("Topic %s already exists; nothing to do", TOPIC)
    except Exception as e:  # noqa: BLE001 - report and fail the Job
        log.error("Could not create %s: %s", TOPIC, e)
        return 1
    finally:
        admin.close()

    log.info("Topics now on the cluster: %s", sorted(KafkaAdminClient(**kafka_auth_kwargs()).list_topics()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
