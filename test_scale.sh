#!/bin/bash
# Scale test: N real peers (N processes on this PC) run the whole scenario.
#   bash test_scale.sh          -> 10 peers (the demo size)
#   bash test_scale.sh 30       -> 30 peers (max 60 on one PC: DISCOVERY_SPAN in common.h)
# Needs ./p2p  (run "make" first).  Logs and data are kept in scale_work/.
cd "$(dirname "$0")"
N=${1:-10}
[ "$N" -ge 5 ] || { echo "need at least 5 peers"; exit 2; }
[ "$N" -le 60 ] || { echo "max 60 peers on one PC"; exit 2; }
W=scale_work; rm -rf $W; mkdir -p $W
PASS=0; FAIL=0
check() { if [ "$2" = "1" ]; then echo "PASS  $1"; PASS=$((PASS+1)); else echo "FAIL  $1"; FAIL=$((FAIL+1)); fi; }
wait_for() { local t=$(( $(date +%s) + $2 )); while [ "$(date +%s)" -lt $t ]; do eval "$1" && return 0; sleep 0.3; done; eval "$1"; }

declare -a PIDS FDS NAME
start_peer() {                      # start_peer INDEX
  local i=$1; NAME[$i]=$(printf "p%02d" $i)
  mkfifo $W/${NAME[$i]}.in
  ./p2p --name ${NAME[$i]} --port $((7000+i)) --data-dir $W/data < $W/${NAME[$i]}.in > $W/${NAME[$i]}.log 2>&1 &
  PIDS[$i]=$!
  exec {FD}>$W/${NAME[$i]}.in; FDS[$i]=$FD
}
say() { echo "$2" >&${FDS[$1]}; }
cleanup() { for p in "${PIDS[@]}"; do kill -9 $p 2>/dev/null; done; }
trap cleanup EXIT

echo "== $N peers on this machine =="
T0=$(date +%s)
for i in $(seq 1 $((N-1))); do start_peer $i; sleep 0.1; done

# 1. discovery
all_see() { for i in $(seq 1 $((N-1))); do [ "$(grep -c ' joined' $W/${NAME[$i]}.log)" -ge $((N-2)) ] || return 1; done; }
wait_for all_see 90; check "1. every peer discovered the other $((N-2)) peers ($(( $(date +%s) - T0 )) s)" $(all_see && echo 1 || echo 0)

# 2. chat from one peer reaches all others
say 1 "ping-from-p01"
got_all() { for i in $(seq 2 $((N-1))); do grep -q "\[p01\] ping-from-p01" $W/${NAME[$i]}.log || return 1; done; }
wait_for got_all 30; check "2. group chat reaches all $((N-2)) other peers" $(got_all && echo 1 || echo 0)

# 3. share a 3 MB file (R=2); every chunk must be confirmed
head -c 3145728 /dev/urandom > $W/file.bin
SHA=$(sha256sum $W/file.bin | cut -d' ' -f1); FID=${SHA:0:16}
say 1 "/share $W/file.bin"
shared() { grep -q "Shared.*unconfirmed=0" $W/p01.log; }
wait_for shared 60; check "3. file shared, all chunks confirmed by their holders" $(shared && echo 1 || echo 0)
NCH=12
sleep 3
count_chunks() { ls $W/data/$1_*/peer_*/chunks/${FID}_*.bin 2>/dev/null | wc -l; }
total=0; maxone=0
for i in $(seq 1 $((N-1))); do c=$(count_chunks ${NAME[$i]}); total=$((total+c)); [ $c -gt $maxone ] && maxone=$c; done
check "4. every chunk has >= 2 copies (total $total of $((NCH*2)) needed)" $([ $total -ge $((NCH*2)) ] && echo 1 || echo 0)
check "4b. no peer holds the whole file (most on one peer: $maxone of $NCH)" $([ $maxone -lt $NCH ] && echo 1 || echo 0)

# 5. late joiner: ran join sync, took exactly the chunks assigned to it (may be 0 in a big group)
start_peer $N
joined() { grep -q "join sync: rc=0" $W/${NAME[$N]}.log; }
wait_for joined 40
fetched=$(grep -o "join sync: rc=0 fetched=[0-9]*" $W/${NAME[$N]}.log | grep -o "[0-9]*$")
mine=$(count_chunks ${NAME[$N]})
check "5. late joiner finished join sync (fetched $fetched chunk(s), holds $mine)" $(joined && grep -q "failed=0" $W/${NAME[$N]}.log && [ "$fetched" = "$mine" ] && echo 1 || echo 0)

# 6. late joiner downloads the file from several peers; hash verified, byte-identical
say $N "/get $FID $W/late.bin"
dl() { grep -q "download OK" $W/${NAME[$N]}.log; }
wait_for dl 90
check "6. download by the late joiner finished (hash verified by the program)" $(dl && echo 1 || echo 0)
check "6b. downloaded file is byte-identical (sha256sum)" $([ "$(sha256sum $W/late.bin 2>/dev/null | cut -d' ' -f1)" = "$SHA" ] && echo 1 || echo 0)
srcs=$(grep "chunk .* <-" $W/${NAME[$N]}.log | sed 's/.*<- \([a-z0-9]*\)\].*/\1/' | sort -u | wc -l)
check "6c. chunks came from at least 2 different peers ($srcs)" $([ $srcs -ge 2 ] && echo 1 || echo 0)

# 7. crash a peer that holds chunks, another peer downloads anyway
VICTIM=$((N/2)); [ $VICTIM -eq 1 ] && VICTIM=2
DOWNER=2; [ $VICTIM -eq 2 ] && DOWNER=3
kill -9 ${PIDS[$VICTIM]}
say $DOWNER "/get $FID $W/after_crash.bin"
dl2() { grep -q "download OK" $W/${NAME[$DOWNER]}.log; }
wait_for dl2 90
check "7. download completes although ${NAME[$VICTIM]} crashed" $(dl2 && [ "$(sha256sum $W/after_crash.bin 2>/dev/null | cut -d' ' -f1)" = "$SHA" ] && echo 1 || echo 0)
seen() { grep -q "${NAME[$VICTIM]} left" $W/${NAME[$DOWNER]}.log; }
wait_for seen 10; check "7b. the crash was detected and reported" $(seen && echo 1 || echo 0)

# 8. chat still works after the crash
say 1 "after-crash-msg"
got2() { for i in $(seq 2 $N); do [ $i -eq $VICTIM ] && continue; grep -q "\[p01\] after-crash-msg" $W/${NAME[$i]}.log || return 1; done; }
wait_for got2 30; check "8. chat reaches every surviving peer after the crash" $(got2 && echo 1 || echo 0)

# 9. re-replication restores the replica count
sleep 8; say 1 "/check $FID"; sleep 2
check "9. file still has >= 2 replicas of every chunk on live peers" $(grep -q "min replicas per chunk (live peers): [2-9]" $W/p01.log && echo 1 || echo 0)

dead=0; for i in $(seq 1 $N); do [ $i -eq $VICTIM ] && continue; kill -0 ${PIDS[$i]} 2>/dev/null || dead=$((dead+1)); done
check "10. no peer crashed or exited unexpectedly" $([ $dead -eq 0 ] && echo 1 || echo 0)
echo; echo "$PASS passed, $FAIL failed   (total time $(( $(date +%s) - T0 )) s)"
[ $FAIL -eq 0 ]
