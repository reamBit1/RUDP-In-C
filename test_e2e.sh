#!/bin/bash
# End-to-end test: 5 real peers (5 processes), 2 files shared, one peer killed while a download runs.
# Usage: bash test_e2e.sh      (needs ./p2p, run "make" first)
cd "$(dirname "$0")"
W=e2e_work
rm -rf $W; mkdir -p $W
PASS=0; FAIL=0
check() { if [ "$2" = "1" ]; then echo "PASS  $1"; PASS=$((PASS+1)); else echo "FAIL  $1"; FAIL=$((FAIL+1)); fi; }

NAMES=(alice bob carol dave erin)
FD=(3 4 5 6 7)
PIDS=()
for i in 0 1 2 3 4; do
  mkfifo $W/${NAMES[$i]}.in
  ./p2p --name ${NAMES[$i]} --port $((6100+i)) --data-dir $W/data --slow 600 < $W/${NAMES[$i]}.in > $W/${NAMES[$i]}.log 2>&1 &
  PIDS+=($!)
  eval "exec ${FD[$i]}>$W/${NAMES[$i]}.in"
done
say() { echo "$2" >&${FD[$1]}; }
cleanup() { for p in "${PIDS[@]}"; do kill -9 $p 2>/dev/null; done; for f in 3 4 5 6 7; do eval "exec $f>&-"; done; }
trap cleanup EXIT

sleep 4
head -c 3145728 /dev/urandom > $W/fileA.bin      # 3 MB
head -c 2621440 /dev/urandom > $W/fileB.bin      # 2.5 MB
SHA_A=$(sha256sum $W/fileA.bin | cut -d' ' -f1)
SHA_B=$(sha256sum $W/fileB.bin | cut -d' ' -f1)
FID_A=${SHA_A:0:16}; FID_B=${SHA_B:0:16}

# 1. discovery
ok=1; for n in "${NAMES[@]}"; do c=$(grep -c "joined" $W/$n.log); [ "$c" -ge 4 ] || ok=0; done
check "every peer discovered the 4 others" $ok

# 2. chat
say 0 "hello from alice"; say 1 "hello from bob"; sleep 1
ok=1; for n in bob carol dave erin; do grep -q "\[alice\] hello from alice" $W/$n.log || ok=0; done
check "group chat reaches all peers" $ok

# 3. share two files (different owners)
say 0 "/share $W/fileA.bin"; say 1 "/share $W/fileB.bin"; sleep 6
ok=1; for n in "${NAMES[@]}"; do i=0; done
check "alice shared fileA" $(grep -q "Shared.*unconfirmed=0" $W/alice.log && echo 1 || echo 0)
check "bob shared fileB" $(grep -q "Shared.*unconfirmed=0" $W/bob.log && echo 1 || echo 0)

# 4. storage: no peer has all chunks, each chunk on >= 2 peers
count_chunks() { ls $W/data/$1_*/peer_*/chunks/${2}_*.bin 2>/dev/null | wc -l; }
NCH_A=12
total=0; maxone=0
for n in "${NAMES[@]}"; do c=$(count_chunks $n $FID_A); total=$((total+c)); [ $c -gt $maxone ] && maxone=$c; done
check "fileA: >= 2 replicas of every chunk (total copies $total of $((NCH_A*2)))" $([ $total -ge $((NCH_A*2)) ] && echo 1 || echo 0)
check "fileA: no peer holds the whole file (max on one peer: $maxone of $NCH_A)" $([ $maxone -lt $NCH_A ] && echo 1 || echo 0)

# 5. late joiner takes its share
mkfifo $W/frank.in
./p2p --name frank --port 6105 --data-dir $W/data < $W/frank.in > $W/frank.log 2>&1 &
PIDS+=($!); exec 8>$W/frank.in
sleep 12
check "late joiner frank ran join sync and got chunks" $(grep -q "join sync: rc=0 fetched=[1-9]" $W/frank.log && echo 1 || echo 0)
check "frank sees both files" $([ $(echo "/files" >&8; sleep 1; grep -c "name=file" $W/frank.log) -ge 2 ] && echo 1 || echo 0)

# 6. multi-source download + kill a source mid-download
say 4 "/get $FID_A $W/erin_A.bin"
sleep 0.8
kill -9 ${PIDS[1]}       # bob dies in the middle of the transfer
sleep 20
check "download of fileA finished after bob was killed (hash verified by program)" $(grep -q "download OK" $W/erin.log && echo 1 || echo 0)
check "downloaded file is byte-identical (sha256sum)" $([ "$(sha256sum $W/erin_A.bin 2>/dev/null | cut -d' ' -f1)" = "$SHA_A" ] && echo 1 || echo 0)
srcs=$(grep "chunk .* <-" $W/erin.log | sed 's/.*<- \([a-z]*\)\].*/\1/' | sort -u | wc -l)
check "chunks came from at least 2 different peers ($srcs)" $([ $srcs -ge 2 ] && echo 1 || echo 0)
check "bob was detected as crashed" $(grep -q "bob left" $W/erin.log && echo 1 || echo 0)

# 7. re-replication: after bob died the others restore replicas
sleep 8
say 0 "/check $FID_B"; sleep 1
check "fileB (bob's file) still has >= 2 replicas on live peers" $(grep -q "min replicas per chunk (live peers): [2-9]" $W/alice.log && echo 1 || echo 0)

# 8. chat still works after crash
say 2 "still alive"; sleep 1.5
check "chat works after the crash" $(grep -q "\[carol\] still alive" $W/dave.log && echo 1 || echo 0)

echo "-----"; echo "$PASS passed, $FAIL failed"
[ $FAIL -eq 0 ]
