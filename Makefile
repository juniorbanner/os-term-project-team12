CC = gcc
CFLAGS = -Wall -Wextra -pthread

.PHONY: all clean

all: server worker client

server: src/server.c src/jobs.c src/scheduler.c src/protocol.c src/protocol.h src/jobs.h src/scheduler.h
	$(CC) $(CFLAGS) -o server src/server.c src/jobs.c src/scheduler.c src/protocol.c

worker: src/worker.c src/protocol.c src/protocol.h
	$(CC) $(CFLAGS) -o worker src/worker.c src/protocol.c

client: src/client.c src/protocol.c src/protocol.h
	$(CC) $(CFLAGS) -o client src/client.c src/protocol.c

clean:
	rm -f server worker client
