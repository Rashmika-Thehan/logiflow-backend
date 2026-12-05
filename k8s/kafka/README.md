# Kafka on Kubernetes (Strimzi)

LogiFlow's Kafka runs as **3 controller nodes + 3 broker nodes** (KRaft, no ZooKeeper), managed by the [Strimzi](https://strimzi.io) operator.

| | Value |
|---|---|
| Strimzi operator | 1.3.1 (`scripts/install-strimzi.sh`) |
| Kafka | 4.3.2, metadata version `4.3-IV0` |
| Cluster name | `logiflow-kafka` (namespace `logiflow`) |
| Address for apps | `logiflow-kafka-kafka-bootstrap.logiflow.svc.cluster.local:9092` (plain, in-cluster only) |
| Durability | replication factor 3, `min.insync.replicas` 2, unclean leader election off |
| Topic creation | `auto.create.topics.enable=false`: topics exist only if declared in `kafka-topics.yaml` |

## Files

| File | What it holds |
|---|---|
| `kafka-cluster.yaml` | `KafkaNodePool` *controller* (3), `KafkaNodePool` *broker* (3), and the `Kafka` cluster with broker config |
| `kafka-topics.yaml` | One `KafkaTopic` per topic in `libs/contracts/src/kafka-topics.ts` |
| `../../scripts/install-strimzi.sh` | Installs or upgrades the operator into the `logiflow` namespace |

## Topics

| Topic | Partitions | Replicas | min ISR | Retention |
|---|---|---|---|---|
| `shipment.events` | 6 | 3 | 2 | 14 days |
| `dispatch.events` | 6 | 3 | 2 | 14 days |
| `driver.events` | 6 | 3 | 2 | 14 days |
| `tracking.events` | 12 | 3 | 2 | 24 hours |
| `notification.requests` | 3 | 3 | 2 | 3 days |

**Adding a topic:** add it to `libs/contracts/src/kafka-topics.ts` **and** to `kafka-topics.yaml`. Because auto-create is off, a service that uses a topic missing from the YAML gets errors instead of a silently created 1-partition topic.

**Partitions can only go up, never down.** Raising them moves keys (tenants) to different partitions, which briefly breaks per-tenant ordering. Do it in a quiet period.

## Install (fresh cluster)

```bash
kubectl apply -f k8s/namespace.yaml
./scripts/install-strimzi.sh
kubectl apply -f k8s/kafka/kafka-cluster.yaml
kubectl -n logiflow wait kafka/logiflow-kafka --for=condition=Ready --timeout=600s
kubectl apply -f k8s/kafka/kafka-topics.yaml
kubectl -n logiflow get kafkatopics            # every topic should show READY=True
```

Then apply `k8s/configmap.yaml` (it points `KAFKA_BROKER` at the bootstrap Service) and the microservices.

## Moving from the old single-node Kafka

The old `kafka` Deployment and Service were removed from `k8s/infra/infrastructure.yaml`. Its data is **not** migrated. That is safe because every service writes events to its own `OutboxEvent` table first:

1. Install the operator, the cluster and the topics (above) **while the old Kafka is still running**.
2. Let consumers catch up on the old cluster. Every group should show `LAG` 0:
   `kubectl -n logiflow exec deploy/kafka -- kafka-consumer-groups --bootstrap-server localhost:9092 --describe --all-groups`
3. Apply `k8s/configmap.yaml`, then `kubectl rollout restart deployment -n logiflow`. Services reconnect to the new cluster. Any outbox rows not yet published are sent there automatically.
4. Delete the old resources: `kubectl -n logiflow delete deployment/kafka service/kafka`.

## Sizing (single server today)

| Pool | Heap | Request / limit memory | Disk (PVC) |
|---|---|---|---|
| controller ×3 | 384 MB | 512 Mi / 768 Mi | 2 Gi each |
| broker ×3 | 1 GB | 1.5 Gi / 2 Gi | 20 Gi each |
| topic operator | — | 256 Mi / 384 Mi | — |
| cluster operator | — | set by Strimzi | — |

Kafka alone needs roughly **8.5 GB RAM at the limits and 66 GB of disk**. With the rest of LogiFlow, plan for at least a **16 GB / 100 GB** server.

**Single server = single point of failure.** Six nodes on one machine survive a crashed Kafka process and allow rolling restarts with no downtime. They do **not** survive the machine dying. The node pools use *preferred* pod anti-affinity. When more machines join the k3s cluster, Kubernetes places one controller and one broker per machine without config changes. You can then switch to `requiredDuringScheduling...` to enforce it.

## Day-2 commands

```bash
kubectl -n logiflow get kafka,kafkanodepools,kafkatopics
kubectl -n logiflow get pods -l strimzi.io/cluster=logiflow-kafka
kubectl -n logiflow logs deploy/strimzi-cluster-operator -f

# Rolling restart of the brokers, one at a time (Strimzi waits for in-sync replicas)
kubectl -n logiflow annotate strimzipodset logiflow-kafka-broker strimzi.io/manual-rolling-update=true

# Describe topics from inside a broker. Node IDs are shared across pools, so broker pod
# numbers don't start at 0; pick one by label.
BROKER=$(kubectl -n logiflow get pods -l strimzi.io/cluster=logiflow-kafka,strimzi.io/pool-name=broker -o name | head -1)
kubectl -n logiflow exec "$BROKER" -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
```

Do **not** edit Kafka pods, StatefulSets or PVCs by hand. Change the YAML here and `kubectl apply` it, and the operator reconciles the cluster.

## Local development

`docker/docker-compose.yml` still runs a single Kafka node for development. That is intentional: six JVMs need about 8 GB on a laptop.
