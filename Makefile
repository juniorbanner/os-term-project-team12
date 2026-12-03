CC = gcc
CFLAGS = -Wall -Wextra -pthread

.PHONY: all clean

all: server worker client

server: src/server.c
	$(CC) $(CFLAGS) -o server src/server.c

worker: src/worker.c
	$(CC) $(CFLAGS) -o worker src/worker.c

client: src/client.c src/protocol.c src/protocol.h
	$(CC) $(CFLAGS) -o client src/client.c src/protocol.c

clean:
	rm -f server worker client
