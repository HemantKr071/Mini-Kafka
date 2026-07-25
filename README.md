# Mini Kafka

A lightweight implementation of a **Kafka-like distributed messaging system** built **from scratch in Java**. This project is designed to understand how modern message brokers work internally by implementing their core components from the ground up, including networking, message storage, partitioning, offsets, persistence, concurrency, and request processing.

Rather than using existing messaging frameworks, every major component is built manually to explore distributed systems and backend engineering concepts.

---

## Features

- **Custom TCP Broker** for handling producer and consumer requests
- **Producer & Consumer Clients** with a custom text-based protocol
- **Topics** for logical message organization
- **Multiple Partitions** per topic
- **Key-based Partitioning** using hash-based routing
- **Sequential Offsets** for ordered message storage
- **Persistent Append-Only Log Storage**
- **Automatic Log Recovery** on broker restart
- **Fetch Messages by Offset**
- **Thread-safe Partition Writes**
- **Asynchronous Request Processing**
- **BlockingQueue-based Request Queue**
- **Dedicated Worker Threads** for processing client requests
- **Custom Application-Level Protocol**
  - `PRODUCE`
  - `FETCH`
- **Acknowledgement (ACK) Responses** after successful message storage
- **Modular Broker Architecture** with separated networking and business logic

---

## Architecture

```
                 Producer
                     │
                     ▼
               TCP Server
          (Network Layer)
                     │
                     ▼
              Request Queue
         (BlockingQueue)
                     │
                     ▼
            Worker Threads
        (Request Processor)
                     │
                     ▼
                 Broker
                     │
                     ▼
              Topic Manager
                     │
                     ▼
                  Topic
                     │
                     ▼
                Partition
                     │
                     ▼
              Message Store
          (Memory + Disk Log)
```

---

## Custom Protocol

### Produce Message

```
PRODUCE|orders|user1|Laptop
```

### Fetch Messages

```
FETCH|orders|1|0
```

---

## Concepts Implemented

- TCP Socket Programming
- Producer–Consumer Pattern
- BlockingQueue
- Worker Thread Architecture
- Thread Synchronization
- Dependency Injection
- Interface-based Design
- Hash-based Partitioning
- Append-Only Logging
- Offset Management
- Log Recovery
- Persistent Storage
- Concurrent Request Handling

---

## Tech Stack

- Java
- Maven
- Java Sockets
- Java Concurrency (`BlockingQueue`, Threads, Synchronization)
- File I/O (Persistent Log Storage)

---

## Roadmap

- [x] TCP Broker
- [x] Producer
- [x] Consumer
- [x] Topics
- [x] Partitions
- [x] Hash-based Partitioner
- [x] Offsets
- [x] Persistent Storage
- [x] Log Recovery
- [x] Request Queue
- [x] Worker Threads
- [x] Thread-safe Writes
- [ ] Configurable ACK Levels (`acks=0`, `acks=1`, `acks=all`)
- [ ] Consumer Groups
- [ ] Offset Commit
- [ ] Log Segmentation
- [ ] Replication
- [ ] Leader Election
- [ ] Broker Cluster

---

## Learning Goals

This project focuses on understanding the internal architecture of distributed messaging systems like Apache Kafka by implementing each component incrementally instead of relying on external libraries or frameworks.

---

## License

This project is licensed under the MIT License.
