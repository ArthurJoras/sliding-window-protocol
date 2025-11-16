# Makefile para compilar cliente e servidor - Janelas Deslizantes
# Para compilar: make
# Para limpar: make clean

CC = g++
CFLAGS = -Wall -pthread
TARGETS = client server

all: $(TARGETS)

client: client.cpp
	$(CC) $(CFLAGS) -o client client.cpp

server: server.cpp
	$(CC) $(CFLAGS) -o server server.cpp

clean:
	rm -f $(TARGETS)

.PHONY: all clean
