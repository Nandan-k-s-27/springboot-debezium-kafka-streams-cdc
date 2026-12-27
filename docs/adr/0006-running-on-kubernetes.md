# 6. Running on Kubernetes

**Status:** proposed, not built

## Context
The repository runs on Docker Compose. A production deployment would probably use Kubernetes.

## Decision
- **Service:** a `StatefulSet` with a volume per pod. The volume saves a restore only after a clean stop. After a
  crash, Kafka Streams with exactly-once deletes the local state and reads it again from Kafka. Use the pod name
  as `group.instance.id`. Run at least two replicas, so that `num.standby.replicas=1` has an effect, and no more
  than there are partitions (3).
- **Probes:** `/actuator/health/liveness` and `/actuator/health/readiness`. Restoring state counts as not
  ready, but alive.
- **Kafka and Connect:** the Strimzi operator, with the connector as a `KafkaConnector` resource.
- **Secrets:** mounted as files, as in the compose stack.
- **Connect REST API:** only operators may reach it, for example through a `NetworkPolicy`. It has no login, and
  it can resolve the mounted secrets, so whoever reaches it can get the database password.

## Consequences
Rolling updates move one pod at a time. A pod that returns within the session timeout (10 seconds) causes no
rebalance; raise the timeout to cover a normal pod restart.

Follow-up: `enable.transactional.statestores`, new in Kafka 4.4 and off by default, should keep the local state
after a crash. It stays off until drills 1, 2 and 6 have passed with it.
