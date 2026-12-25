<h3 align="center">Hardware Constraints & Deployment Profiles</h3>

### Deployment Profiles

The same code runs in both profiles. Kafka scaling is changed through partition count, consumer thread count, and replica count; PostgreSQL remains a single database.

| Component | Production profile (designed for 10K TPS) | Local profile (laptop) |
|---|---|---|
| Transfer API | N stateless replicas behind a load balancer | 1 process |
| Ledger workers | Several processes, one consumer per partition | 1 process running one consumer thread per partition (e.g. 16 threads) |
| Kafka | 3 brokers, RF = 3, `min.insync.replicas = 2` | 1 broker, RF = 1 (optional 3-broker KRaft setup with small heaps for the broker-failure test) |
| PostgreSQL | One primary with a replica for availability | 1 instance and one schema |
| Redis | Redis Cluster or primary + replica | 1 instance |
| Load generator | Separate machines | Same laptop (competes for CPU) |
| Observability | Full stack with tracing | Prometheus + Grafana only |
