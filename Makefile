CC = gcc
CFLAGS = -std=c11 -O2 -Wall -Wextra -Wpedantic -pthread
LDLIBS = -lpthread

.PHONY: all check bench clean
all: client main

client pool: pool.c
	$(CC) $(CFLAGS) $< -o $@ $(LDLIBS)

main pc: pc.c
	$(CC) $(CFLAGS) $< -o $@ $(LDLIBS)

check: all
	timeout 10 ./client
	timeout 30 ./client stress
	./main --check
	timeout 5 ./main
	timeout 8 ./main 3 1 1
	timeout 8 ./main 3 5 1
	timeout 8 ./main 3 1 5
	timeout 40 ./main 30 3 3

# 比较同一批 10000 个任务，编译时间不计入。
bench: pool.c
	@set -e; exe=$$(mktemp); trap 'rm -f "$$exe"' EXIT; \
	for n in 1 3 8 16; do \
		$(CC) $(CFLAGS) -DWORKERS=$$n $< -o "$$exe" $(LDLIBS); \
		echo "workers=$$n"; \
		bash -c 'time -p "$$1" stress' _ "$$exe"; \
	done

clean:
	rm -f client main pool pc
