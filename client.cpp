#include <arpa/inet.h>
#include <libgen.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#define SERVER "127.0.0.1"
#define PORT 8888
#define BUFLEN 512
#define TIMEOUT 2000
#define MAX_RETRIES 5
#define FILENAME_PACKET 0xFFFFFFFF  // Mudado de 0xFF para evitar conflito com seq_num=255
#define WINDOW_SIZE 5
#define DATA_SIZE (BUFLEN - sizeof(packet_header_t))

typedef struct {
	int seq_num;
	unsigned short checksum;
} __attribute__((packed)) packet_header_t;

typedef struct {
	char data[BUFLEN];
	int length;
	int seq_num;
	struct timeval send_time;
	bool acked;
	int retries;
} window_frame_t;

typedef struct {
	int socket;
	struct sockaddr_in server_addr;
	FILE* file;
	char* filename;
	window_frame_t window[WINDOW_SIZE];
	int window_base;
	int next_seq_num;
	int total_packets;
	pthread_mutex_t mutex;
	bool transfer_complete;
} transfer_info_t;

void die(const char* s) {
	perror(s);
	exit(1);
}

unsigned short calculate_checksum(const char* data, size_t length) {
	unsigned int sum = 0;
	for (size_t i = 0; i < length; i++) {
		sum += (unsigned char)data[i];
	}
	// Fold 32-bit sum to 16 bits
	while (sum >> 16) {
		sum = (sum & 0xFFFF) + (sum >> 16);
	}
	return (unsigned short)~sum;
}

FILE* openFile(const char* filename) {
	FILE* file = fopen(filename, "rb");
	if (file == NULL) {
		die("Error opening file");
	}
	return file;
}

int createSocket() {
	int s = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
	if (s == -1) {
		die("Error creating socket");
	}
	return s;
}

void setupServerAddress(struct sockaddr_in* si_other) {
	memset((char*)si_other, 0, sizeof(*si_other));
	si_other->sin_family = AF_INET;
	si_other->sin_port = htons(PORT);

	if (inet_aton(SERVER, &si_other->sin_addr) == 0) {
		fprintf(stderr, "Invalid server address: %s\n", SERVER);
		exit(1);
	}
}

void setSocketTimeout(int socket) {
	struct timeval tv;
	tv.tv_sec = 0;
	tv.tv_usec = 100000;
	setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, (const char*)&tv, sizeof tv);
}

long getElapsedTime(struct timeval* start) {
	struct timeval now;
	gettimeofday(&now, NULL);
	return ((now.tv_sec - start->tv_sec) * 1000) +
	       ((now.tv_usec - start->tv_usec) / 1000);
}

int sendWithRetry(int socket, const char* data, size_t length, struct sockaddr_in* dest, int dest_len) {
	int retries = 0;
	int acknowledged = 0;

	while (!acknowledged && retries < MAX_RETRIES) {
		if (sendto(socket, data, length, 0, (struct sockaddr*)dest, dest_len) == -1) {
			die("Error sending packet");
		}

		struct timeval tv;
		tv.tv_sec = TIMEOUT / 1000;
		tv.tv_usec = (TIMEOUT % 1000) * 1000;
		setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, (const char*)&tv, sizeof tv);

		char ackBuf[10];
		int recvLen = recvfrom(socket, ackBuf, sizeof(ackBuf), 0, (struct sockaddr*)dest, (socklen_t*)&dest_len);
		if (recvLen == -1) {
			retries++;
			printf("Timeout, retrying... (%d/%d)\n", retries, MAX_RETRIES);
		} else {
			acknowledged = 1;
		}
	}

	return acknowledged;
}

int sendFilename(int socket, const char* filename, struct sockaddr_in* server_addr, int slen) {
	char filenameBuf[BUFLEN];
	// Colocar FILENAME_PACKET como int no início do buffer
	*((int*)filenameBuf) = FILENAME_PACKET;
	strncpy(filenameBuf + sizeof(int), filename, BUFLEN - sizeof(int) - 1);
	filenameBuf[BUFLEN - 1] = '\0';

	size_t packet_len = sizeof(int) + strlen(filename) + 1;
	printf("Sending filename: %s\n", filename);

	if (!sendWithRetry(socket, filenameBuf, packet_len, server_addr, slen)) {
		fprintf(stderr, "Failed to send filename after maximum retries\n");
		return 0;
	}

	printf("Filename acknowledged\n");
	return 1;
}

void* receiveAckThread(void* arg) {
	transfer_info_t* info = (transfer_info_t*)arg;
	int slen = sizeof(info->server_addr);

	setSocketTimeout(info->socket);

	while (!info->transfer_complete) {
		char ackBuf[32];
		int recvLen = recvfrom(info->socket, ackBuf, sizeof(ackBuf), 0,
		                       (struct sockaddr*)&info->server_addr, (socklen_t*)&slen);

		if (recvLen > 0) {
			int ack_num = *((int*)ackBuf);

			pthread_mutex_lock(&info->mutex);

			// Verificar se o ACK é para um pacote dentro da janela atual
			if (ack_num >= info->window_base && ack_num < info->window_base + WINDOW_SIZE) {
				int win_idx = ack_num % WINDOW_SIZE;
				if (info->window[win_idx].seq_num == ack_num && !info->window[win_idx].acked) {
					info->window[win_idx].acked = true;
					printf("ACK received for packet #%d\n", ack_num);

					// Deslizar a janela para frente enquanto a base estiver reconhecida
					while (info->window_base < info->total_packets) {
						int base_idx = info->window_base % WINDOW_SIZE;
						if (info->window[base_idx].acked && 
						    info->window[base_idx].seq_num == info->window_base) {
							info->window_base++;
							printf("Window slid to base=%d\n", info->window_base);
						} else {
							break;
						}
					}
				}
			}

			pthread_mutex_unlock(&info->mutex);
		}
	}

	pthread_exit(NULL);
}

void* sendFileThread(void* arg) {
	transfer_info_t* info = (transfer_info_t*)arg;
	int slen = sizeof(info->server_addr);

	if (!sendFilename(info->socket, info->filename, &info->server_addr, slen)) {
		pthread_exit(NULL);
	}

	fseek(info->file, 0, SEEK_END);
	long file_size = ftell(info->file);
	fseek(info->file, 0, SEEK_SET);
	info->total_packets = (file_size + DATA_SIZE - 1) / DATA_SIZE;

	printf("File size: %ld bytes, Total packets: %d\n", file_size, info->total_packets);

	for (int i = 0; i < WINDOW_SIZE; i++) {
		info->window[i].acked = true;
		info->window[i].seq_num = -1;
		info->window[i].retries = 0;
	}

	info->window_base = 0;
	info->next_seq_num = 0;
	info->transfer_complete = false;

	pthread_t ack_thread;
	if (pthread_create(&ack_thread, NULL, receiveAckThread, info) != 0) {
		die("Error creating ACK thread");
	}

	while (info->window_base < info->total_packets) {
		pthread_mutex_lock(&info->mutex);

		while (info->next_seq_num < info->total_packets &&
		       info->next_seq_num < info->window_base + WINDOW_SIZE) {
			int win_idx = info->next_seq_num % WINDOW_SIZE;

			fseek(info->file, info->next_seq_num * DATA_SIZE, SEEK_SET);

			packet_header_t* header = (packet_header_t*)info->window[win_idx].data;
			char* data_ptr = info->window[win_idx].data + sizeof(packet_header_t);
			size_t bytesRead = fread(data_ptr, 1, DATA_SIZE, info->file);

			header->seq_num = info->next_seq_num;
			header->checksum = calculate_checksum(data_ptr, bytesRead);

			info->window[win_idx].length = bytesRead + sizeof(packet_header_t);
			info->window[win_idx].seq_num = info->next_seq_num;
			info->window[win_idx].acked = false;
			info->window[win_idx].retries = 0;
			gettimeofday(&info->window[win_idx].send_time, NULL);

			if (sendto(info->socket, info->window[win_idx].data, info->window[win_idx].length,
			           0, (struct sockaddr*)&info->server_addr, slen) == -1) {
				perror("Error sending packet");
			} else {
				printf("Sent packet #%d (%zu data bytes, checksum=0x%04X)\n",
				       info->next_seq_num, bytesRead, header->checksum);
			}

			info->next_seq_num++;
		}

		for (int i = 0; i < WINDOW_SIZE; i++) {
			int seq = info->window_base + i;
			if (seq >= info->total_packets) break;

			int win_idx = seq % WINDOW_SIZE;

			if (!info->window[win_idx].acked && info->window[win_idx].seq_num == seq) {
				long elapsed = getElapsedTime(&info->window[win_idx].send_time);

				if (elapsed > TIMEOUT) {
					info->window[win_idx].retries++;

					if (info->window[win_idx].retries >= MAX_RETRIES) {
						printf("Max retries reached for packet #%d\n", seq);
						pthread_mutex_unlock(&info->mutex);
						info->transfer_complete = true;
						pthread_join(ack_thread, NULL);
						pthread_exit(NULL);
					}

					printf("Timeout! Retransmitting packet #%d (retry %d/%d)\n",
					       seq, info->window[win_idx].retries, MAX_RETRIES);

					gettimeofday(&info->window[win_idx].send_time, NULL);

					if (sendto(info->socket, info->window[win_idx].data, info->window[win_idx].length,
					           0, (struct sockaddr*)&info->server_addr, slen) == -1) {
						perror("Error retransmitting packet");
					}
				}
			}
		}

		pthread_mutex_unlock(&info->mutex);
		usleep(10000);
	}

	printf("All packets acknowledged! File sent successfully.\n");
	info->transfer_complete = true;
	pthread_join(ack_thread, NULL);

	pthread_exit(NULL);
}

int main(int argc, char* argv[]) {
	if (argc != 2) {
		fprintf(stderr, "Received %d arguments\n", argc - 1);
		fprintf(stderr, "Expected 1 argument: filename\n");
		exit(1);
	}

	FILE* file = openFile(argv[1]);

	int s = createSocket();

	struct sockaddr_in si_other;
	setupServerAddress(&si_other);

	transfer_info_t* info = (transfer_info_t*)malloc(sizeof(transfer_info_t));
	if (info == NULL) {
		die("Error allocating memory");
	}

	info->socket = s;
	info->server_addr = si_other;
	info->file = file;
	info->filename = basename(argv[1]);
	pthread_mutex_init(&info->mutex, NULL);

	pthread_t thread_id;
	printf("Starting file transfer with Sliding Window protocol (window size=%d)...\n", WINDOW_SIZE);
	if (pthread_create(&thread_id, NULL, sendFileThread, info) != 0) {
		die("Error creating thread");
	}

	pthread_join(thread_id, NULL);

	fclose(file);
	close(s);
	pthread_mutex_destroy(&info->mutex);
	free(info);

	printf("Transfer complete\n");
	return 0;
}
