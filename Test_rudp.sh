#!/bin/bash
# Phase 1 tests for rudp.c.   Needs: gcc, python3, sha256sum.
# The Python rudp.py must be in $PYDIR (default: the parent folder) - used only for the interop tests.
#   Run:  bash test_c.sh
cd "$(dirname "$0")"
PYDIR=${PYDIR:-..}; T=/tmp/rudp_c_test; mkdir -p $T
gcc -O2 -Wall -Wextra -o rudp rudp.c || exit 1
gcc -O2 -Wall -Wextra -DMAX_RETX=4 -o rudp_fast rudp.c || exit 1      # fewer retries: dead-peer test finishes quickly
head -c 5000000 /dev/urandom > $T/in.bin
head -c 3000 /dev/urandom > $T/small.bin
fail=0
same() { [ "$(sha256sum < "$1")" = "$(sha256sum < "$2")" ]; }
result() { if same $T/in.bin $T/$1; then echo "PASS  $2"; else echo "FAIL  $2"; fail=1; fi; }

echo "1) C -> C, clean link, 5 MB"
./rudp recv 9101 $T/o1 > $T/r1.log & RP=$!; sleep 0.5
./rudp send 127.0.0.1 9101 $T/in.bin | tail -1; wait $RP; result o1 "C -> C clean"

echo; echo "2) C -> C, 20% loss + 5% duplicates + 10% reordering on BOTH sides (data and ACKs)"
./rudp recv 9102 $T/o2 20 5 10 > $T/r2.log & RP=$!; sleep 0.5
./rudp send 127.0.0.1 9102 $T/in.bin 20 5 10 | tail -1; wait $RP; tail -1 $T/r2.log; result o2 "C -> C lossy"

echo; echo "3) Python rudp.py sender -> C receiver (20% loss both ways)"
./rudp recv 9103 $T/o3 20 > $T/r3.log & RP=$!; sleep 0.5
PYTHONPATH=$PYDIR python3 - <<EOF
from rudp import RUDPSocket, LossyLink
s = RUDPSocket(link=LossyLink(0.2, 0.05, 0.1, seed=3))
s.send(("127.0.0.1", 9103), open("$T/in.bin", "rb").read(), timeout=120); s.close()
EOF
wait $RP; result o3 "Python -> C lossy"

echo; echo "4) C sender -> Python rudp.py receiver (20% loss both ways)"
PYTHONPATH=$PYDIR python3 - <<EOF &
import time
from rudp import RUDPSocket, LossyLink
r = RUDPSocket(port=9104, host="127.0.0.1", link=LossyLink(0.2, 0, 0, seed=4))
a, s, m = r.recv(timeout=120); open("$T/o4", "wb").write(m); time.sleep(2); r.close()
EOF
PP=$!; sleep 1
./rudp send 127.0.0.1 9104 $T/in.bin 20 5 10 | tail -1; wait $PP; result o4 "C -> Python lossy"

echo; echo "5) dead receiver: sender must give up cleanly (exit code 1)"
t0=$(date +%s); ./rudp_fast send 127.0.0.1 59998 $T/small.bin; code=$?
if [ $code -eq 1 ]; then echo "PASS  gave up after $(( $(date +%s) - t0 ))s"; else echo "FAIL  exit code $code"; fail=1; fi

echo; [ $fail -eq 0 ] && echo "ALL TESTS PASSED" || echo "SOME TESTS FAILED"
exit $fail
