# RUDP-In-C
This is a version 2 of our RUDP project, reconstructed in C.
The original Python version can be found in: https://github.com/famraz/RUDP-PeerNet.git

# PROJECT 

## P2P group chat and file sharing over UDP (C project: A + B + C integrated)
Plain C11, POSIX sockets and pthreads. Linux, macOS, or WSL on Windows. No libraries to install (own SHA-256).

## Details
A serverless peer-to-peer system written in C. Peers find each other on their own, 
chat as one group, and share files that are split into chunks and spread over several peers. 
Everything runs on UDP; the reliability that TCP would normally give (acknowledgements, retransmission, ordering) 
is built by us in rudp.c.

## Specifications
-RUDP packet (25 bytes header + up to 1000 bytes payload, big-endian): 
version, type, flags, stream, sequence, ack, window, length, sender id, CRC-32.

-Application message (inside RUDP): 
version (1), type (1), sender id (4), payload length (4), payload.

-Message types: 
HEARTBEAT, LEAVE, CHAT, CATALOG_REQUEST, CATALOG_REPLY, HAVE_CHUNK, STORE_CHUNK, STORE_OK, CHUNK_REQUEST, 
CHUNK_DATA, CHUNK_ERROR, REPLICATE_REQUEST.

## Build and test
    make    # builds p2p, rudp_demo, test_rudp, test_modules
    make test    # RUDP loss test + module tests + 5-process end-to-end test (about 2 min)
    bash test_scale.sh 10   # 10 real peers, whole scenario (about 20 s); also try 30 and 50
    make asan | make tsan   # same build with AddressSanitizer+UBSan / ThreadSanitizer

## Run it (one terminal per peer, same folder)
    ./p2p --name alice --port 6001
    ./p2p --name bob   --port 6002
    ./p2p --name carol --port 6003
    ./p2p --name dave  --port 6004

Several PCs on one network: add `--mode broadcast --host <this PC's IP>` (and `--known <other PC's IP>` if the
Wi-Fi blocks broadcast). Use a different port for every peer on the same PC.

## Commands: 
plain text = group chat
/peers 
/share FILE [R] 
/files 
/get ID_PREFIX [OUT] 
/check [ID] 
/stats 
/sync 
/quit

## Options: 
--loss 0.2 (simulate 20% packet loss on this peer), 
--slow MS (slow down serving chunks, for demos)


## Suggested Demo:
Start four peers. 
On alice run /share file1.bin, then /files and /stats everywhere: the chunks are spread, no peer holds all of them.
Start a fifth peer (./p2p --name erin --port 6005). 
Its join sync line shows the chunks it took over.
On erin run /get <file id>: chunk lines show which peer served each chunk, then the hash check.
Close one peer's terminal window (a crash) just before or during a /get. 
The others print left (timeout) and the download still finishes. 
After about 10 seconds /check shows the copies restored.
/quit in a window leaves gracefully; the others print left (leave) at once.

Restart rule: after a crash, wait about 4 seconds before starting a peer on the same port, or use a new port.


## Files
-> rudp.c / rudp.h:
Reliable UDP: A's protocol packaged as a thread-safe library (see INTEGRATION_NOTES.md) 
OWNER: A

-> rudp_demo.c:
A's original command-line file sender/receiver, on the library
OWNER: A

-> router.c/.h
Sends incoming messages to the module that handles their type; sends messages out
OWNER: B

-> membership.c/.h
Module 1: heartbeats, peer table, join / leave / crash / restart detection
OWNER: B

-> chat.c/.h
Module 2: ordered group chat, duplicate removal, hold-back buffer
OWNER: B

-> transfer.c/.h
Module 5 join sync, sharing, multi-source download, failover, re-replication
OWNER: B+C

-> storage.c/.h, catalog.c/.h, sha256.c/.h
Chunking, hashing, placement (rendezvous hashing), disk chunk store, catalog
OWNER: C

-> main.c, common.h
Command line, wiring of all modules, shared constants
OWNER: A

-> test_rudp.c, test_modules.c, test_e2e.sh, test_scale.sh
Tests
OWNER: ALL

-> report/REPORT.md, INTEGRATION_NOTES.md
Report and integration details
OWNER: ALL

| report/REPORT.md, STUDY_GUIDE.md                        | all   | Report and study guide                                                                  |
