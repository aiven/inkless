#!/usr/bin/env python3
# Copyright (c) 2026 Aiven, Helsinki, Finland. https://aiven.io/
"""Defines how the upstream Apache Kafka ducktape system tests split into shards.

Each shard is a set of whole test files that one GitHub Actions job runs on its own
ducker cluster. Shards use whole files because `ducker-ak test` can't pass parametrized
ducktape targets (`file.py::Class.test@{...}`) through its `bash -c` wrapper.

A shard with `subsets: N` splits its tests into N jobs of about equal size with the ducktape
options `--subsets N --subset I`. The jobs are named `<shard>-<I+1>of<N>`. Use it for a file
that has too many parametrized tests for one job.

Usage:
  upstream-system-test-shards.py --check           Fail unless every upstream test file is in exactly one shard.
  upstream-system-test-shards.py --matrix [NAMES]  Print the GitHub Actions matrix JSON, optionally limited
                                                   to a comma-separated list of shard or job names.
"""

import argparse
import json
import sys
from pathlib import Path

TESTS_ROOT = Path("tests/kafkatest/tests")

# Inkless-owned tests have their own workflow (inkless-system-tests.yml).
EXCLUDED_DIRS = {"inkless"}

# Base classes that match the `*_test.py` discovery pattern but define no tests.
NO_TESTS = {
    "kafka_test.py",
    "streams/base_streams_test.py",
    "verifiable_consumer_test.py",
    "verifiable_share_consumer_test.py",
}

# Test files that fail on unmodified upstream Apache Kafka, so a failure says nothing about
# the fork. Each entry maps the file to the reason. Remove the entry and add the file to a
# shard once upstream fixes the test.
KNOWN_FAILING = {
    # The test expects the follower to lag behind a 1000 messages per second producer.
    # The follower keeps up, the tool reports `max lag is 0` throughout, and the test times
    # out with "Timed out waiting to reach non-zero number of replica lags". Reproduced on
    # upstream commit 3afec2a52d.
    "tools/replica_verification_test.py": "needs lag that a fast local cluster never shows",
}

# `nodes` is the largest `@cluster(num_nodes=N)` among the shard's tests, plus one for the
# ducktape driver (`ducker-ak up -n` counts the driver). Re-derive it with
# `ducktape --collect-only` when you add a test file.
SHARDS = {
    "client-consumer-protocol-migration": {
        "nodes": 9,
        "subsets": 3,
        "files": ["client/consumer_protocol_migration_test.py"],
    },
    "client-consumer": {
        "nodes": 11,
        "files": [
            "client/compression_test.py",
            "client/consumer_rolling_upgrade_test.py",
            "client/consumer_test.py",
            "client/pluggable_test.py",
            "client/share_consumer_test.py",
            "client/truncation_test.py",
        ],
    },
    "client-share-dlq": {
        "nodes": 12,
        "files": [
            "client/share_consumer_dlq_test.py",
            "client/share_consumer_dlq_tiered_storage_test.py",
        ],
    },
    "client-compatibility": {
        "nodes": 10,
        "files": [
            "client/client_compatibility_features_test.py",
            "client/client_compatibility_produce_consume_test.py",
        ],
    },
    "connect-distributed": {
        "nodes": 8,
        "files": ["connect/connect_distributed_test.py"],
    },
    "connect-other": {
        "nodes": 7,
        "files": [
            "connect/connect_plugin_discovery_test.py",
            "connect/connect_rest_test.py",
            "connect/connect_test.py",
        ],
    },
    "core-transactions": {
        "nodes": 10,
        "subsets": 4,
        "files": ["core/transactions_test.py"],
    },
    "core-upgrade-compatibility": {
        "nodes": 10,
        "files": [
            "core/compatibility_test_new_broker_test.py",
            "core/security_rolling_upgrade_test.py",
        ],
    },
    "core-upgrade-transactions": {
        "nodes": 10,
        "files": [
            "core/transactions_mixed_versions_test.py",
            "core/transactions_upgrade_test.py",
        ],
    },
    "core-upgrade-broker": {
        "nodes": 10,
        "subsets": 2,
        "files": ["core/upgrade_test.py"],
    },
    "core-replication": {
        "nodes": 10,
        "files": [
            "core/replication_replica_failure_test.py",
            "core/replication_test.py",
            "core/round_trip_fault_test.py",
            "core/snapshot_test.py",
        ],
    },
    "core-scale": {
        "nodes": 13,
        "files": ["core/replica_scale_test.py"],
    },
    "core-clients-and-quotas": {
        "nodes": 11,
        "files": [
            "core/consume_bench_test.py",
            "core/consumer_group_command_test.py",
            "core/controller_mutation_quota_test.py",
            "core/get_offset_shell_test.py",
            "core/group_mode_transactions_test.py",
            "core/produce_bench_test.py",
            "core/quota_test.py",
            "core/share_consume_bench_test.py",
            "core/share_group_command_test.py",
            "core/throttling_test.py",
        ],
    },
    "core-admin-and-faults": {
        "nodes": 11,
        "files": [
            "core/authorizer_test.py",
            "core/delegation_token_test.py",
            "core/eligible_leader_replicas_test.py",
            "core/fetch_from_follower_test.py",
            "core/log_dir_failure_test.py",
            "core/network_degrade_test.py",
            "core/quorum_reconfiguration_test.py",
            "core/reassign_partitions_test.py",
            "core/security_test.py",
        ],
    },
    "streams-upgrade": {
        "nodes": 10,
        "files": [
            "streams/streams_application_upgrade_test.py",
            "streams/streams_upgrade_test.py",
        ],
    },
    "streams-broker": {
        "nodes": 11,
        "files": [
            "streams/streams_broker_bounce_test.py",
            "streams/streams_broker_compatibility_test.py",
            "streams/streams_broker_down_resilience_test.py",
            "streams/streams_standby_replica_test.py",
        ],
    },
    "streams-other": {
        "nodes": 10,
        "files": [
            "streams/streams_named_repartition_topic_test.py",
            "streams/streams_optimized_test.py",
            "streams/streams_relational_smoke_test.py",
            "streams/streams_shutdown_deadlock_test.py",
            "streams/streams_smoke_test.py",
            "streams/streams_static_membership_test.py",
            "streams/streams_topology_description_plugin_test.py",
        ],
    },
    "tools": {
        "nodes": 5,
        "files": [
            "tools/kibosh_test.py",
            "tools/log_compaction_test.py",
            "tools/trogdor_test.py",
        ],
    },
}


def discovered_files():
    found = set()
    for path in TESTS_ROOT.rglob("*_test.py"):
        relative = path.relative_to(TESTS_ROOT)
        if relative.parts[0] in EXCLUDED_DIRS or relative.as_posix() in NO_TESTS | KNOWN_FAILING.keys():
            continue
        found.add(relative.as_posix())
    return found


def check():
    assigned = {}
    errors = []
    for name, shard in SHARDS.items():
        for file in shard["files"]:
            if file in assigned:
                errors.append(f"{file} is in both '{assigned[file]}' and '{name}'")
            assigned[file] = name
    found = discovered_files()
    for file in sorted(found - assigned.keys()):
        errors.append(f"{file} is in no shard; add it to SHARDS")
    for file in sorted(assigned.keys() - found):
        errors.append(f"{file} (shard '{assigned[file]}') doesn't exist; remove or rename it in SHARDS")
    for message in errors:
        print(f"error: {message}", file=sys.stderr)
    return 1 if errors else 0


def jobs():
    """Returns one job per shard, or one per subset for a shard with `subsets`."""
    for name, shard in SHARDS.items():
        targets = " ".join(f"tests/kafkatest/tests/{file}" for file in shard["files"])
        subsets = shard.get("subsets", 1)
        if subsets == 1:
            yield {"shard": name, "base": name, "nodes": shard["nodes"], "targets": targets, "args": ""}
            continue
        for index in range(subsets):
            yield {
                "shard": f"{name}-{index + 1}of{subsets}",
                "base": name,
                "nodes": shard["nodes"],
                "targets": targets,
                "args": f"--subsets {subsets} --subset {index}",
            }


def matrix(names):
    selected = list(jobs())
    if names:
        requested = [name.strip() for name in names.split(",") if name.strip()]
        known = {job["shard"] for job in selected} | {job["base"] for job in selected}
        unknown = [name for name in requested if name not in known]
        if unknown:
            print(f"error: unknown shard(s): {', '.join(unknown)}. Known: {', '.join(sorted(known))}", file=sys.stderr)
            return 1
        selected = [job for job in selected if job["shard"] in requested or job["base"] in requested]
    include = [{key: job[key] for key in ("shard", "nodes", "targets", "args")} for job in selected]
    print(json.dumps({"include": include}, separators=(",", ":")))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--check", action="store_true")
    group.add_argument("--matrix", nargs="?", const="", metavar="NAMES")
    args = parser.parse_args()
    return check() if args.check else matrix(args.matrix)


if __name__ == "__main__":
    sys.exit(main())
