# Uranite Kafka Client

A native Apache Kafka client library written entirely in Uranite. Zero C runtime dependency — all network I/O, wire protocol encoding, and byte manipulation use raw Linux syscalls and inline assembly. Implements the Kafka binary protocol directly over TCP sockets.

## Features

- **Producer** — batching, partitioning (default hash + round-robin), linger, acks, flush, idempotent and transactional semantics
- **Consumer** — subscribe/assign, poll, commit (sync), seek, pause/resume, consumer group coordination (join/sync/heartbeat/leave), range and round-robin partition assignment
- **Admin** — create/delete topics, describe topics, describe cluster, describe/alter configs
- **Wire Protocol** — 26 request/response codec pairs covering 48 API keys (Produce, Fetch, Metadata, Offsets, FindCoordinator, JoinGroup, SyncGroup, Heartbeat, LeaveGroup, OffsetCommit, OffsetFetch, CreateTopics, DeleteTopics, DescribeConfigs, AlterConfigs, ApiVersions, SASL Handshake/Authenticate, InitProducerId, AddPartitionsToTxn, AddOffsetsToTxn, EndTxn, TxnOffsetCommit, ListOffsets, OffsetsForLeaderEpoch, and more)
- **Record Batch** — modern format (magic 2, KIP-98) encoding/decoding with CRC-32C validation; legacy format (magic 0/1) read support
- **Compression** — constants for none, gzip, snappy, lz4, zstd (codec integration at batch level)
- **SASL Authentication** — PLAIN, SCRAM-SHA-256/512, OAUTHBEARER, GSSAPI (Kerberos), AWS_MSK_IAM
- **Security Protocols** — PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
- **Metrics** — sensor/stat/reporter framework with Avg, Count, Max, Min, Total, Rate stats and configurable quotas
- **Futures** — `KafkaFuture` for async produce result tracking with callback support

## Requirements

- [Uranite compiler](https://github.com/uranite-lang/uranite) (built from source)
- Uranite standard library (`stdlibs/`)
- Linux x86_64 (raw syscalls for networking, memory allocation, time)
- Apache Kafka broker (tested with Kafka 2.x–3.x)

## Quick Start

### Compile

```bash
# From the kafka module directory
uranite examples/stress-test.urn -M /path/to/stdlibs -I src -o kafka-stress

# Or from the Uranite repo root
./build/uranite modules/kafka/examples/stress-test.urn \
    -M stdlibs \
    -I modules/kafka/src \
    -o /tmp/kafka-stress
```

### Producer

```uranite
package myapp

from kafka.producer.producer import KafkaProducer
from kafka.future import KafkaFuture

public function main() -> I32:
    KafkaProducer producer = new KafkaProducer( "my-producer", "127.0.0.1:9092" )
    producer.setAcks( 1 )
    producer.setBatchSize( 16384 )
    producer.setLingerMs( 5 )

    KafkaFuture future = producer.send( "my-topic", "key-1", "value-1" )
    producer.flush()

    if future.isSucceeded():
        I64 offset = future.getResult()

    producer.close()
    return 0
```

### Consumer

```uranite
package myapp

from kafka.consumer.consumer import KafkaConsumer
from kafka.consumer.fetcher import FetchedRecords, ConsumerRecord
from kafka.consumer.subscription import OFFSET_RESET_EARLIEST

public function main() -> I32:
    KafkaConsumer consumer = new KafkaConsumer( "my-consumer", "my-group", "127.0.0.1:9092" )
    consumer.setAutoOffsetReset( OFFSET_RESET_EARLIEST )
    consumer.setMaxPollRecords( 500 )
    consumer.subscribe( "my-topic" )

    FetchedRecords records = consumer.poll( 5000 )
    I64 recordIndex = 0
    while recordIndex < records.count:
        ConsumerRecord record = records.get( recordIndex )
        # process record...
        recordIndex = recordIndex + 1

    consumer.commitSync()
    consumer.close()
    return 0
```

### Admin

```uranite
package myapp

from kafka.admin.admin import KafkaAdminClient
from kafka.admin.types import NewTopic, TopicDescription

public function main() -> I32:
    KafkaAdminClient admin = new KafkaAdminClient( "my-admin", "127.0.0.1:9092" )

    NewTopic topic = new NewTopic( "events", 3, 1 )
    I64 errorCode = admin.createTopic( topic )

    TopicDescription description = admin.describeTopics( "events" )
    admin.close()
    return 0
```

### Transactions

```uranite
KafkaProducer producer = new KafkaProducer( "txn-producer", "127.0.0.1:9092" )
producer.enableTransactions( "my-txn-id", 60000 )
producer.initTransactions()

producer.beginTransaction()
producer.send( "topic-a", "key", "value-1" )
producer.send( "topic-b", "key", "value-2" )
producer.commitTransaction()

producer.close()
```

### Metrics

```uranite
from kafka.metrics.metrics import Metrics
from kafka.metrics.metric-config import MetricConfig
from kafka.metrics.metric-name import MetricName
from kafka.metrics.sensor import Sensor
from kafka.metrics.stats import Avg, Count, Max, Total

MetricConfig config = new MetricConfig()
Metrics metrics = new Metrics( config )

Sensor sendSensor = metrics.createSensor( "send-rate" )
MetricName avgLatency = new MetricName( "avg-latency", "producer", "Average send latency" )
metrics.addMetricToSensor( sendSensor, avgLatency, new Avg() )

sendSensor.record( 42 )
sendSensor.record( 58 )

metrics.close()
```

## Module Structure

```
src/
├── __mod__.urn              # Package root — re-exports all public API
├── client.urn               # KafkaClient — connection pool and metadata management
├── cluster.urn              # ClusterMetadata — broker/topic/partition topology
├── connection.urn           # BrokerConnection — TCP socket + Kafka framing + SASL/TLS
├── errors.urn               # KafkaError hierarchy matching broker error codes
├── future.urn               # KafkaFuture — async produce result with callbacks
├── structs.urn              # Shared data types (TopicPartition, BrokerMetadata, etc.)
├── admin/
│   ├── admin.urn            # KafkaAdminClient — topic/cluster management
│   └── types.urn            # NewTopic, TopicDescription, ConfigEntry, ClusterDescription
├── consumer/
│   ├── consumer.urn         # KafkaConsumer — high-level consumer
│   ├── coordinator.urn      # ConsumerCoordinator — group join/sync/heartbeat
│   ├── fetcher.urn          # Fetcher — fetch request/response pipeline
│   └── subscription.urn     # SubscriptionState — topic/partition tracking
├── metrics/
│   ├── metrics.urn          # Metrics registry — sensors, reporters
│   ├── sensor.urn           # Sensor — named measurement point
│   ├── stat.urn             # Stat interface
│   ├── stats.urn            # Avg, Count, Max, Min, Total, Rate
│   ├── kafka-metric.urn     # KafkaMetric — metric instance
│   ├── metric-name.urn      # MetricName — name/group/description
│   ├── metric-config.urn    # MetricConfig — time windows, samples, quotas
│   ├── measurable.urn       # Measurable interface
│   ├── compound-stat.urn    # CompoundStat with named sub-measurements
│   ├── quota.urn            # Quota — upper/lower bound enforcement
│   └── reporter.urn         # MetricsReporter interface + DictReporter
├── producer/
│   ├── producer.urn         # KafkaProducer — high-level producer
│   ├── accumulator.urn      # RecordAccumulator — batch queuing per partition
│   ├── sender.urn           # Sender — drains batches and sends produce requests
│   ├── partitioner.urn      # Partitioner interface + Default (murmur2) + RoundRobin
│   └── transaction-manager.urn  # TransactionManager — idempotent/transactional state machine
├── protocol/
│   ├── api.urn              # API key constants (48 keys)
│   ├── header.urn           # Request/response header framing
│   ├── types.urn            # Wire format primitives (varint, varlong, etc.)
│   ├── produce.urn          # Produce request/response
│   ├── fetch.urn            # Fetch request/response
│   ├── metadata.urn         # Metadata request/response
│   ├── create-topics.urn    # CreateTopics request/response
│   ├── delete-topics.urn    # DeleteTopics request/response
│   ├── describe-configs.urn # DescribeConfigs request/response
│   ├── alter-configs.urn    # AlterConfigs request/response
│   ├── api-versions.urn     # ApiVersions request/response
│   ├── join-group.urn       # JoinGroup request/response
│   ├── sync-group.urn       # SyncGroup request/response
│   ├── heartbeat.urn        # Heartbeat request/response
│   ├── leave-group.urn      # LeaveGroup request/response
│   ├── offset-commit.urn    # OffsetCommit request/response
│   ├── offset-fetch.urn     # OffsetFetch request/response
│   ├── list-offsets.urn     # ListOffsets request/response
│   ├── find-coordinator.urn # FindCoordinator request/response
│   ├── sasl-handshake.urn   # SaslHandshake request/response
│   ├── sasl-authenticate.urn # SaslAuthenticate request/response
│   ├── init-producer-id.urn # InitProducerId request/response
│   ├── add-partitions-to-txn.urn  # AddPartitionsToTxn
│   ├── add-offsets-to-txn.urn     # AddOffsetsToTxn
│   ├── end-txn.urn          # EndTxn
│   ├── txn-offset-commit.urn     # TxnOffsetCommit
│   └── leader-epoch-offset.urn   # OffsetsForLeaderEpoch
├── record/
│   ├── record.urn           # KafkaRecord + KafkaRecordHeader
│   ├── batch.urn            # RecordBatch + RecordBatchBuilder (magic 2)
│   ├── legacy-record.urn    # LegacyRecord (magic 0/1)
│   ├── legacy-batch.urn     # LegacyRecordBatch
│   ├── memory-records.urn   # MemoryRecords — batch iterator
│   └── compressor.urn       # Compression codec dispatch
└── sasl/
    ├── mechanism.urn        # SaslMechanism interface
    ├── plain.urn            # PLAIN authentication
    ├── scram.urn            # SCRAM-SHA-256/512
    ├── oauth.urn            # OAUTHBEARER
    ├── gssapi.urn           # GSSAPI (Kerberos)
    └── msk.urn              # AWS_MSK_IAM

examples/
└── stress-test.urn          # Full integration test: admin + producer + consumer + metrics

testing/                     # 44 targeted test files
├── test-admin*.urn          # Admin operations
├── test-consumer*.urn       # Consumer poll/fetch/group
├── test-produce*.urn        # Producer send
├── test-bootstrap.urn       # Cluster bootstrap
├── test-connect.urn         # Connection establishment
├── test-metadata.urn        # Metadata retrieval
├── test-sasl-*.urn          # SASL authentication
├── test-protocol-*.urn      # Wire protocol encoding
├── test-metrics-*.urn       # Metrics framework
├── test-structs.urn         # Data type construction
└── test-errors.urn          # Error hierarchy
```

## API Reference

### KafkaProducer

| Method | Description |
|--------|-------------|
| `KafkaProducer(clientId, bootstrapServers[])` | Connect to brokers via variadic `"host:port"` addresses |
| `send(topic, key, value) -> KafkaFuture` | Send a string key/value record |
| `sendToPartition(topic, partition, key, value) -> KafkaFuture` | Send to a specific partition |
| `flush()` | Flush all buffered records |
| `close()` | Flush and disconnect |
| `setAcks(acks)` | 0 = fire-and-forget, 1 = leader, -1 = all replicas |
| `setBatchSize(bytes)` | Max batch size in bytes (default 16384) |
| `setLingerMs(ms)` | Max time to wait for batch fill (default 0) |
| `setCompressionType(type)` | `COMPRESSION_NONE` / `GZIP` / `SNAPPY` / `LZ4` / `ZSTD` |
| `setPartitioner(partitioner)` | Custom `Partitioner` implementation |
| `enableTransactions(txnId, timeoutMs)` | Enable exactly-once transactional semantics |
| `initTransactions()` | Initialize the transactional producer |
| `beginTransaction()` | Start a new transaction |
| `commitTransaction()` | Commit the current transaction |
| `abortTransaction()` | Abort the current transaction |

### KafkaConsumer

| Method | Description |
|--------|-------------|
| `KafkaConsumer(clientId, groupId, bootstrapServers[])` | Connect with consumer group |
| `subscribe(topic) -> Boolean` | Subscribe to a topic (triggers rebalance) |
| `assign(topic, partition) -> Boolean` | Manually assign a partition |
| `unsubscribe()` | Unsubscribe from all topics |
| `poll(timeoutMs) -> FetchedRecords` | Fetch records within timeout |
| `commitSync() -> Boolean` | Commit current offsets synchronously |
| `seek(topic, partition, offset) -> Boolean` | Seek to a specific offset |
| `seekToBeginning(topic, partition) -> Boolean` | Seek to earliest offset |
| `seekToEnd(topic, partition) -> Boolean` | Seek to latest offset |
| `position(topic, partition) -> I64` | Current fetch position |
| `committed(topic, partition) -> I64` | Last committed offset |
| `pause(topic, partition) -> Boolean` | Pause fetching |
| `resume(topic, partition) -> Boolean` | Resume fetching |
| `setAutoOffsetReset(strategy)` | `OFFSET_RESET_EARLIEST` / `LATEST` / `NONE` |
| `setMaxPollRecords(n)` | Max records returned per poll |
| `close()` | Leave group and disconnect |

### KafkaAdminClient

| Method | Description |
|--------|-------------|
| `KafkaAdminClient(clientId, bootstrapServers[])` | Connect to brokers |
| `createTopic(NewTopic) -> I64` | Create a topic (returns error code, 0 = success) |
| `deleteTopic(topicName) -> I64` | Delete a topic |
| `describeTopics(topicName) -> TopicDescription` | Get topic metadata |
| `describeCluster() -> ClusterDescription` | Get cluster metadata |
| `describeTopicConfigs(topicName) -> I64` | Describe topic configuration |
| `alterTopicConfig(topic, key, value) -> I64` | Alter a topic config entry |
| `close()` | Disconnect |

### KafkaFuture

| Method | Description |
|--------|-------------|
| `isPending() -> Boolean` | Waiting for broker response |
| `isSucceeded() -> Boolean` | Produce succeeded |
| `isFailed() -> Boolean` | Produce failed |
| `getResult() -> I64` | Base offset on success |
| `getErrorCode() -> I64` | Broker error code on failure |
| `getErrorMessage() -> String` | Error description on failure |
| `addCallback(callbackAddr)` | Register completion callback |

## Architecture

```
Application
    │
    ├── KafkaProducer ── RecordAccumulator ── Sender ── BrokerConnection
    │                         │                             │
    │                    PartitionQueue[]            Wire Protocol Codec
    │                    PartitionBatch[]            (26 request/response pairs)
    │                                                       │
    ├── KafkaConsumer ── Fetcher ──────────────────── BrokerConnection
    │                    ConsumerCoordinator                 │
    │                    SubscriptionState            SASL Authentication
    │                                                 (PLAIN/SCRAM/OAuth/...)
    ├── KafkaAdminClient ───────────────────────── BrokerConnection
    │                                                       │
    └── KafkaClient ── ClusterMetadata              TCP Socket (raw syscall)
                       BrokerConnection[]
```

The producer accumulates records into per-partition batches (`RecordAccumulator`). When batches are ready (full or linger timeout), `Sender` drains them, encodes `ProduceRequest` messages, and sends over `BrokerConnection`. The connection handles Kafka request framing, correlation IDs, and optional SASL authentication.

The consumer coordinates with the group (join/sync/heartbeat via `ConsumerCoordinator`), then pipelines fetch requests through `Fetcher`. Records are decoded from `RecordBatch` wire format and returned as `FetchedRecords`.

All I/O is synchronous and single-threaded per connection. There is no C runtime dependency — sockets, memory allocation, time, and byte manipulation all go through Uranite's raw syscall layer.

## Testing

```bash
# Compile all 44 test files
STDLIBS=/path/to/stdlibs
for f in testing/*.urn; do
    timeout 10 ./build/uranite "$f" -M "$STDLIBS" -I src -o /tmp/kafka-test 2>&1 | tail -1
done

# Run the stress test (requires a Kafka broker at 127.0.0.1:9092)
./build/uranite examples/stress-test.urn -M "$STDLIBS" -I src -o /tmp/kafka-stress
/tmp/kafka-stress
```

The stress test runs six phases:
1. **Admin Setup** — create topic with 3 partitions
2. **Producer Stress** — blast 10,000 messages with sequenced keys
3. **Consumer Verify** — consume all records back, verify count
4. **Multi-Partition** — produce/consume across all partitions
5. **Burst** — high-throughput burst with timing metrics
6. **Cluster Inspection** — describe cluster and topic state

## Stats

- **120** source files
- **~24,000** lines of Uranite
- **26** wire protocol codec pairs
- **48** API key definitions
- **5** SASL mechanisms
- **6** stat implementations (Avg, Count, Max, Min, Total, Rate)
- **44** test files
- **0** lines of C

## License

GNU General Public License v3 — see [LICENSE](https://www.gnu.org/licenses/gpl-3.0.html).
