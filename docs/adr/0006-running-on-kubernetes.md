# 6. Running on Kubernetes

**Status:** proposed, not built

## Context
The repository runs on Docker Compose. A production deployment would probably use Kubernetes.

## Decision
- **Service:** a `StatefulSet` with a volume per pod, so a restarted pod finds its state and does not have to
  restore it. Use the pod name as `group.instance.id`. Run at least two replicas, so that
  `num.standby.replicas=1` has an effect, and no more than there are partitions (3).
- **Probes:** `/actuator/health/liveness` and `/actuator/health/readiness`. Restoring state counts as not
  ready, but alive.
- **Kafka and Connect:** the Strimzi operator, with the connector as a `KafkaConnector` resource.
- **Secrets:** mounted as files, as in the compose stack.

## Consequences
Rolling updates move one pod at a time. A pod that returns within the session timeout (10 seconds) causes no
rebalance; raise the timeout to cover a normal pod restart.
