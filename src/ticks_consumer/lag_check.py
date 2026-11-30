"""Report partition assignment and consumer lag for ticks-processor.

Phase 4 evidence (PLAN_KAFKA_EKS.md). Runs as the lag-check Kubernetes Job,
because MSK Serverless is only reachable inside the VPC. Read-only: its role
(TicksLagCheckPodRole) can describe the topic and the group, nothing else.
It never joins ticks-processor, so running it doesn't trigger a rebalance.

For each partition of market-ticks it prints:
  OWNER      which consumer pod owns it (client_id = pod name, see deployment.yaml)
  END        end offset: one past the last message written
  COMMITTED  how far ticks-processor has got
  LAG        END - COMMITTED: messages written but not yet processed

Usage:
  python lag_check.py                        # one snapshot
  python lag_check.py --every 30 --for 60    # a snapshot every 30 s for 60 min

Each snapshot ends with one machine-readable line, for charting later:
  LAG_SAMPLE ts=<iso> total_lag=<n> max_partition_lag=<n> members=<n> state=<state>
"""
import argparse
import logging
import os
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
from kafka.coordinator.protocol import ConsumerProtocolMemberAssignment

from msk_auth import kafka_auth_kwargs

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("lag_check")

TOPIC = os.environ.get("MARKET_TICKS_TOPIC", "market-ticks")
GROUP_ID = os.environ.get("CONSUMER_GROUP", "ticks-processor")


def assigned_partitions(member) -> list:
    """Partitions of TOPIC assigned to one group member.

    kafka-python normally decodes the assignment already. If it comes back
    as raw bytes, decode it here.
    """
    assignment = member.member_assignment
    if isinstance(assignment, (bytes, bytearray)):
        if not assignment:
            return []
        assignment = ConsumerProtocolMemberAssignment.decode(assignment)
    for topic, partitions in getattr(assignment, "assignment", None) or []:
        if topic == TOPIC:
            return sorted(partitions)
    return []


def snapshot(admin, probe) -> bool:
    partitions = sorted(probe.partitions_for_topic(TOPIC) or [])
    if not partitions:
        log.error("Topic %s not found. Has the create-topic Job run?", TOPIC)
        return False

    tps = [TopicPartition(TOPIC, p) for p in partitions]
    end = probe.end_offsets(tps)
    committed = admin.list_consumer_group_offsets(GROUP_ID)
    group = admin.describe_consumer_groups([GROUP_ID])[0]

    owner = {}
    for m in group.members:
        for p in assigned_partitions(m):
            owner[p] = m.client_id or m.member_id[:20]

    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    print(f"\n{now}  group={GROUP_ID}  state={group.state}  members={len(group.members)}")
    print(f"{'PART':>4}  {'OWNER':<42}  {'END':>10}  {'COMMITTED':>10}  {'LAG':>9}")

    total = max_lag = 0
    for tp in tps:
        c = committed.get(tp)
        c_off = c.offset if c is not None and c.offset >= 0 else None
        # No commit yet: the group will start from the beginning, so the whole
        # partition counts as lag.
        lag = end[tp] - (c_off or 0)
        total += lag
        max_lag = max(max_lag, lag)
        print(f"{tp.partition:>4}  {owner.get(tp.partition, '(unassigned)'):<42}  "
              f"{end[tp]:>10}  {'-' if c_off is None else c_off:>10}  {lag:>9}")

    print(f"LAG_SAMPLE ts={now} total_lag={total} max_partition_lag={max_lag} "
          f"members={len(group.members)} state={group.state}", flush=True)
    return True


def main() -> int:
    ap = argparse.ArgumentParser(description="Report ticks-processor partition assignment and lag.")
    ap.add_argument("--every", type=float, default=0, help="seconds between snapshots (0 = one snapshot)")
    ap.add_argument("--for", dest="minutes", type=float, default=0, help="minutes to keep sampling")
    args = ap.parse_args()

    admin = KafkaAdminClient(client_id="lag-check", **kafka_auth_kwargs())
    # No group_id: this consumer only reads metadata and end offsets.
    probe = KafkaConsumer(client_id="lag-check-probe", **kafka_auth_kwargs())
    deadline = time.time() + args.minutes * 60
    try:
        while True:
            if not snapshot(admin, probe):
                return 1
            if args.every <= 0 or time.time() + args.every > deadline:
                return 0
            time.sleep(args.every)
    finally:
        probe.close()
        admin.close()


if __name__ == "__main__":
    sys.exit(main())
