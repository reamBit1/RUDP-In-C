# Integration review

## Finding 1: A's RUDP was not what the project used
The zip contained its own thread-based `rudp.c` (same 25-byte header, different code). A's file
(single-threaded, blocking send, own main(), 32-channel table with exit(1)) cannot be linked into a
multi-threaded peer as it is. It is now integrated: A's protocol logic is kept (header, CRC-32, Selective
Repeat window of 64, cumulative + echoed-seq ACK, RFC 6298 RTO, Karn, per-packet backoff, fast retransmit,
advertised window, loss/dup/reorder simulator). What was added around it:
 1. one I/O thread owns the socket and all channel state (A's logic needs no locks);
 2. A's blocking rudp_send() became a state machine (chan_pump): app threads only queue messages, so a dead
    peer cannot stall traffic to others (before: 20-30 s stalls);
 3. channels are allocated on demand and freed by rudp_forget() (A's table had 32 and called exit(1));
 4. messages of stream S are delivered by worker S % 8: in order per stream, slow handlers isolated;
 5. cross-thread state uses atomics; A's main() lives on as rudp_demo.c; table-driven CRC for speed.

## Finding 2: B's modules (membership, chat) - complete, with fixes
Complete: discovery, join/leave/crash/restart detection, group chat in order without duplicates under loss,
join sync (in transfer.c). Fixed:
 - chat: sender table (64 slots) was never freed, so every sender after the 64th was silently dropped
   (tested: 236 of 300 lost); slots of departed peers are now reused, held messages freed;
 - chat: messages of one stream could be handled out of order by a pool of 8 workers (first message of a new
   sender could be lost, seen 1 in 900); delivery is now ordered per stream;
 - membership: LEAVE now carries the session and leaves a short tombstone, heartbeats stop before LEAVE is
   sent, so a late heartbeat cannot bring a departed peer back; heartbeat handling is one critical section;
   callbacks are registered/fired under a lock (transfer.c registers one after start);
 - router: handler table protected by a mutex (race found by ThreadSanitizer);
 - chat_stats() accessor, atomic counters in transfer.c, /sync command added to main.c.

## Tests added
test_modules.c (membership join/leave/crash/restart, chat under 20% loss + dup + reorder, 300 new senders,
restart on the same port), test_scale.sh (N real peers, crash, re-replication), RUDP file tool check.
Results: all pass; AddressSanitizer+UBSan clean; ThreadSanitizer 0 warnings; 10, 30 and 50 peers pass 14/14.

## Known limits (honest list)
 - RUDP has no session handshake: a program that reuses the (IP, port) of an earlier one before the others
   have forgotten it (crash then restart on the same port within ~4 s) is ignored. Wait 4 s or use a new port.
   Fix needs a handshake in A's protocol.
 - A channel whose peer stopped answering is marked failed until the peer is forgotten (leave/timeout).
 - Heartbeats use plain UDP and the application message format, not RUDP.
 - Localhost mode supports 60 peers per PC (DISCOVERY_SPAN). Real-LAN broadcast mode was not tested here.
 - Tested on Linux only.
