# Disk log (`wal`)

The log keeps messages safe on the broker's disk until a collector has saved them. "WAL" stands for write-ahead log: a message is written to disk before the broker confirms it.

## Terms

| Term | Meaning |
|---|---|
| **Record** | One stored message. One CSV row becomes one record. |
| **Offset** | A record's number in the log: 0, 1, 2, ... |
| **Segment** | A file holding many consecutive records. A new one starts at about 16 MiB, or roughly 35,000 records of 450 bytes. |
| **Active segment** | The newest segment, and the only one being written to. |
| **Acknowledgement (ack)** | A collector's confirmation that a message is saved in the database. |
| **Checkpoint** | A small file recording which records have been acknowledged. |

```
data directory
|-- 00000000000000000000.seg    records 0 to 34,999
|-- 00000000000000035000.seg    records 35,000 to 69,999
|-- 00000000000000070000.seg    records from 70,000 (active)
|-- acks.ckpt                   which records are acknowledged
|-- meta                        this log's ID
`-- lock                        stops two brokers sharing the directory
```

Each segment is named after its first offset.

**Why use segments?** Space can be freed by deleting a whole file once all its records are acknowledged. With one large file, we would have to rewrite it.

**Why use a checkpoint?** Segments are never edited to mark a record as done. The checkpoint stores one bit per record instead, where 1 means acknowledged:

```
offset:  0 1 2 3 4 5 6 7
bit:     1 1 0 1 1 0 0 0     2, 5, 6 and 7 are still pending
```

## Storing a message

```mermaid
sequenceDiagram
    participant A as Publisher A
    participant B as Publisher B
    participant W as Log write loop
    participant S as Active segment file

    A->>W: Append(batch A)
    B->>W: Append(batch B)
    Note over W: Groups batches that are already waiting
    opt Active segment has reached 16 MiB
        W->>S: Create a new active segment
    end
    W->>S: Write both batches
    W->>S: Flush to disk (one flush for both)
    S-->>W: Flushed
    Note over W: Adds the records to the in-memory index
    W-->>A: First offset of batch A
    W-->>B: First offset of batch B
```

## Reading and acknowledging

```mermaid
sequenceDiagram
    participant Q as Broker queue
    participant L as Log
    participant S as Segment files
    participant C as acks.ckpt

    Q->>L: NextPending(from)
    L-->>Q: Offset of the next pending record
    Q->>L: Read(offset)
    L->>S: Read the record
    S-->>L: Bytes
    Note over L: Verifies the checksum
    L-->>Q: Payload
    Note over Q: A collector saves the message to the database
    Q->>L: Ack(offsets)
    Note over L: Sets one bit per record in memory
    opt A full segment has no pending records
        L->>S: Delete that segment file
    end
    loop Every second, if anything changed
        L->>C: Save the bits
    end
```

The checkpoint is saved once a second, not on every ack. A crash can therefore lose the most recent acks, and those messages are delivered again. The database ignores the repeats.

## Starting up after a crash

```mermaid
sequenceDiagram
    participant O as Broker startup
    participant L as Log
    participant S as Segment files
    participant C as acks.ckpt

    O->>L: Open(directory)
    L->>S: Scan every record and verify its checksum
    alt Damage in an older segment
        L-->>O: Error, the broker does not start
    else Damaged end of the newest segment
        L->>S: Cut the file after the last good record
    end
    L->>C: Load the saved bits
    alt Checkpoint missing or damaged
        Note over L: Treats every record as pending
    else Checkpoint is usable
        Note over L: Marks the saved records as acknowledged
    end
    L->>S: Delete full segments with no pending records
    L->>C: Save a fresh checkpoint
    L-->>O: Ready
```
