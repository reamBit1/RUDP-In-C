# P2P Group Chat and File Sharing over UDP (C implementation) - Report

Group: A (Reliable UDP, CLI), B (Discovery, Chat), C (Storage, Transfer, Fault tolerance). Language C (gcc, pthreads), Linux/WSL.

## 1. Protocol specification (version 1, big-endian)

### 1.1 RUDP packet header - 25 bytes
| Field | Bytes | Meaning |
|---|---|---|
| version | 1 | = 1 |
| type | 1 | 0x00 DATA, 0x20 ACK |
| flags | 1 | 0x01 ACK, 0x02 SYN, 0x04 FIN, 0x08 RETX |
| stream | 2 | stream id; each (peer, stream) has its own sequence space |
| seq | 4 | packet sequence number |
| ack | 4 | cumulative ACK (next expected seq) |
| wnd | 2 | receiver window (free slots) - flow control |
| length | 2 | payload bytes (max 1000) |
| sender | 4 | sender peer id |
| crc32 | 4 | CRC-32 of header (crc=0) + payload |

An ACK packet carries 4 payload bytes: the seq of the packet that caused it (selective ACK echo). A message is sent as a 4-byte length plus data, split into packets; the receiver reassembles it.

### 1.2 Application message (inside RUDP, and for heartbeats on the discovery socket)
version(1) | type(1) | sender(4) | payload_len(4) | payload

| Type | Code | Payload |
|---|---|---|
| HEARTBEAT | 0x01 | session(4) rudp_port(2) name_len(1) name |
| LEAVE | 0x04 | session(4) (sent 3 times; the session lets receivers ignore stale LEAVEs and late heartbeats) |
| CHAT | 0x10 | seq(4) text |
| CATALOG_REQUEST | 0x30 | empty |
| CATALOG_REPLY | 0x31 | total(2) index(2) file entry (id, name, size, chunk size, chunk count, file hash, chunk hashes, holders per chunk) |
| HAVE_CHUNK | 0x32 | file id(16) idx(4) have(1) |
| STORE_CHUNK | 0x40 | file id(16) idx(4) sha256(32) chunk bytes |
| STORE_OK | 0x41 | file id(16) idx(4) |
| CHUNK_REQUEST | 0x42 | file id(16) idx(4) |
| CHUNK_DATA | 0x43 | file id(16) idx(4) sha256(32) chunk bytes |
| CHUNK_ERROR | 0x44 | file id(16) idx(4) |

Streams: 0 control, 1 chat, 2-5 chunk transfers (idx mod 4). Messages of one stream are delivered to the application in order.

### 1.3 Message sequences
- **Join:** HEARTBEAT broadcast -> peers add it (and answer with their heartbeat) -> CATALOG_REQUEST -> CATALOG_REPLY per file -> CHUNK_REQUEST/CHUNK_DATA for chunks assigned to the newcomer -> HAVE_CHUNK to all.
- **Chat:** CHAT(seq n) to every peer; receiver delivers in order, holds back gaps, drops duplicates.
- **Share:** STORE_CHUNK to each assigned holder -> STORE_OK -> CATALOG_REPLY broadcast.
- **Download:** CHUNK_REQUEST per chunk (4 in parallel) -> CHUNK_DATA -> SHA-256 check -> reassemble -> whole-file SHA-256 check.
- **Leave/crash:** LEAVE x3 or no heartbeat for 3.5 s -> peer removed -> waiting requests move to next replica -> survivors re-replicate.

## 2. Design
- **Discovery:** heartbeat every 1 s (UDP broadcast, or localhost ports 50000-50059); silent 3.5 s = crashed; session id detects restarts.
- **Reliable UDP (A's protocol, packaged as a library):** selective-repeat window of 64 packets, cumulative + echoed-sequence (selective) ACKs, adaptive RTO (RFC 6298 with Karn's rule), per-packet exponential backoff, fast retransmit after 3 skipped ACKs, CRC-32, flow control by advertised window; no congestion control. One I/O thread owns the socket and all channel state; application threads only queue messages (a dead peer cannot stall the others); 8 delivery workers keep each stream in order.
- **Chat:** per-sender sequence numbers, hold-back buffer, duplicate removal, gap timeout 3 s; loss is repaired by RUDP. The table of known senders reuses slots of peers that left.
- **Membership:** LEAVE carries the session; heartbeats stop before LEAVE is sent and a short tombstone ignores late heartbeats, so a departed peer cannot reappear.
- **Storage:** 256 KB chunks, SHA-256 per chunk and per file. Placement by rendezvous hashing: every peer computes the same R=2 holders for each chunk without talking. The sharer keeps only chunks assigned to it and a downloader does not keep chunks, so no peer holds a full copy (with 4+ peers).
- **Multi-source download:** 4 worker threads, each chunk from a live replica; hashes verified.
- **Fault tolerance:** 2.5 s timeout per replica, timed-out peers tried last, crash notice wakes waiting requests at once, catalog updated, then every peer recomputes placement and copies chunks it is newly responsible for (re-replication).
- **Trade-offs:** R=2 doubles storage and push traffic; short timeout = fast failover but more false retries; chunk streams are separate so a big transfer does not block chat.

## 3. Flow diagrams
```
JOIN                          DOWNLOAD                          CRASH DURING DOWNLOAD
new --HEARTBEAT--> all        client --CHUNK_REQ--> P1          P2 killed (no LEAVE)
all --HEARTBEAT--> new        client --CHUNK_REQ--> P2          3.5 s: heartbeat timeout
new --CATALOG_REQ--> p        P1 --CHUNK_DATA--> client           -> request to P2 aborted
p --CATALOG_REPLY--> new      (P2 silent)                       client --CHUNK_REQ--> replica P3
new --CHUNK_REQ--> holders    verify chunk hash                 survivors recompute placement
new --HAVE_CHUNK--> all       reassemble + file hash            and copy missing chunks
```

## 4. Measured results
All on one PC (localhost), built-in loss simulator, final code. Single-CPU test machine, so numbers show protocol behaviour, not real network speed.

**RUDP, 2 MB transfer (`./test_rudp`)**

| Loss % | Time (s) | Throughput (Mbit/s) | Retransmissions |
|---|---|---|---|
| 0 | 0.03 | 551.7 | 0 |
| 1 | 0.73 | 22.0 | 25 |
| 5 | 1.98 | 8.1 | 170 |
| 10 | 2.63 | 6.1 | 447 |
| 20 | 4.04 | 4.0 | 930 |

Every transfer arrived with the correct SHA-256; 3 parallel streams (3 MB at 5% loss) also arrived correctly. A's file tool (`rudp_demo`) moved 3 MB through 10% loss, 5% duplication and 10% reordering byte-identical.

![RUDP vs loss](fig_rudp_loss_c.png)

**Group chat (`./test_modules`):** 3 peers, 200 messages each, 20% loss + 10% duplication + 20% reordering: all 1200 deliveries arrived, in order, with no duplicates, in 19 s (about 200 retransmissions per peer). 300 new senders in a row: no message lost.

**Membership:** crash detected 3.3 s after the last heartbeat (timeout 3.5 s); graceful LEAVE detected in under 1 s; restart (same id, new session) reported; restart on the same port works after a graceful leave and after a crash once it has been detected.

**Scale (`bash test_scale.sh N`)**, real processes, whole scenario (discovery, chat, share R=2, late joiner, download, crash, re-replication): 10, 30 and 50 peers all pass 14/14 checks.

| Peers | All peers discovered each other | Whole scenario |
|---|---|---|
| 10 | 1 s | 21 s |
| 30 | 4 s | 24 s |
| 50 | 5 s | 25 s |

![Discovery time vs peers](fig_scale_c.png)

**End-to-end (`bash test_e2e.sh`):** 5 peers + late joiner, 3 MB and 2.5 MB files, `--slow 600`: 14/14 checks pass, including a source killed during a download (hash still verified, chunks from several peers, replicas restored to 2).

**Quality checks:** AddressSanitizer + UBSan clean, ThreadSanitizer 0 warnings on all test programs.

**Limitations:** RUDP has no session handshake, so a program restarted on the same port within about 4 s of a crash is ignored (wait or use a new port). Real-LAN broadcast mode and Windows were not tested.

## 5. How to run
See README.md.
