# make            -> p2p (the peer program), rudp_demo (A's file-transfer tool), tests
# make test       -> RUDP loss test + module tests + 5-process end-to-end test
# make asan|tsan  -> same build with AddressSanitizer+UBSan / ThreadSanitizer (bug hunting)
CC      = gcc
CFLAGS  = -O2 -g -Wall -Wextra -pthread
SAN     =
SRC     = rudp.c sha256.c router.c membership.c chat.c storage.c catalog.c transfer.c
HDR     = *.h

all: p2p rudp_demo test_rudp test_modules

p2p: main.c $(SRC) $(HDR)
	$(CC) $(CFLAGS) $(SAN) -o $@ main.c $(SRC)

rudp_demo: rudp_demo.c rudp.c rudp.h common.h
	$(CC) $(CFLAGS) $(SAN) -o $@ rudp_demo.c rudp.c

test_rudp: test_rudp.c rudp.c sha256.c rudp.h common.h
	$(CC) $(CFLAGS) $(SAN) -o $@ test_rudp.c rudp.c sha256.c

test_modules: test_modules.c rudp.c sha256.c router.c membership.c chat.c $(HDR)
	$(CC) $(CFLAGS) $(SAN) -o $@ test_modules.c rudp.c sha256.c router.c membership.c chat.c

test: all
	./test_rudp
	./test_modules
	bash test_e2e.sh

asan:
	$(MAKE) clean
	$(MAKE) all SAN="-fsanitize=address,undefined -fno-omit-frame-pointer"

tsan:
	$(MAKE) clean
	$(MAKE) all SAN="-fsanitize=thread"

clean:
	rm -f p2p rudp_demo test_rudp test_modules
	rm -rf peer_runtime e2e_work
