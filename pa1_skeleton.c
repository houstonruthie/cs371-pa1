/*
# Copyright 2025 University of Kentucky
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# SPDX-License-Identifier: Apache-2.0
*/

/*
Please specify the group members here
# Student #1: Ruthie Houston
*/

#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define MAX_EVENTS 64
#define MESSAGE_SIZE 16
#define DEFAULT_CLIENT_THREADS 4

char *server_ip = "127.0.0.1";
int server_port = 12345;
int num_client_threads = DEFAULT_CLIENT_THREADS;
int num_requests = 1000000;

/*
 * This structure is used to store per-thread data in the client
 */
typedef struct {
    int epoll_fd;        /* File descriptor for the epoll instance, used for monitoring events on the socket. */
    int socket_fd;       /* File descriptor for the client socket connected to the server. */
    long long total_rtt; /* Accumulated Round-Trip Time (RTT) for all messages sent and received (in microseconds). */
    long total_messages; /* Total number of messages sent and received. */
    float request_rate;  /* Computed request rate (requests per second) based on RTT and total messages. */
} client_thread_data_t;

/* ---------- Helpers (small, boring, important) ---------- */

static void die_perror(const char *msg) {
    perror(msg);
    exit(EXIT_FAILURE);
}

/* Send exactly len bytes (TCP may send fewer per call). Returns 0 on success, -1 on failure. */
static int send_all(int fd, const void *buf, size_t len) {
    const char *p = (const char *)buf;
    size_t sent = 0;

    while (sent < len) {
        ssize_t n = send(fd, p + sent, len - sent, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

/* Receive exactly len bytes (TCP may deliver fewer per call). Returns 0 on success, -1 on failure/close. */
static int recv_all(int fd, void *buf, size_t len) {
    char *p = (char *)buf;
    size_t recvd = 0;

    while (recvd < len) {
        ssize_t n = recv(fd, p + recvd, len - recvd, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) return -1; /* peer closed */
        recvd += (size_t)n;
    }
    return 0;
}

static long long timeval_diff_us(struct timeval end, struct timeval start) {
    long long sec = (long long)(end.tv_sec - start.tv_sec);
    long long usec = (long long)(end.tv_usec - start.tv_usec);
    return sec * 1000000LL + usec;
}

/*
 * This function runs in a separate client thread to handle communication with the server
 */
void *client_thread_func(void *arg) {
    client_thread_data_t *data = (client_thread_data_t *)arg;
    struct epoll_event event, events[MAX_EVENTS];
    char send_buf[MESSAGE_SIZE] = "ABCDEFGHIJKMLNOP"; /* Send 16-Bytes message every time */
    char recv_buf[MESSAGE_SIZE];
    struct timeval start, end;

    /* Register this thread's socket in its own epoll instance */
    memset(&event, 0, sizeof(event));
    event.events = EPOLLIN;
    event.data.fd = data->socket_fd;
    if (epoll_ctl(data->epoll_fd, EPOLL_CTL_ADD, data->socket_fd, &event) < 0) {
        die_perror("client epoll_ctl(ADD socket)");
    }

    data->total_rtt = 0;
    data->total_messages = 0;
    data->request_rate = 0.0f;

    /* Send num_requests messages, wait for echo using epoll, measure RTT */
    for (int i = 0; i < num_requests; i++) {
        gettimeofday(&start, NULL);

        if (send_all(data->socket_fd, send_buf, MESSAGE_SIZE) < 0) {
            die_perror("client send_all");
        }

        /* Wait until the socket is readable (server echoed something back) */
        int n_ready = epoll_wait(data->epoll_fd, events, MAX_EVENTS, -1);
        if (n_ready < 0) {
            die_perror("client epoll_wait");
        }

        /* We expect the socket to be readable; read exactly 16 bytes */
        int got_readable = 0;
        for (int e = 0; e < n_ready; e++) {
            if (events[e].data.fd == data->socket_fd && (events[e].events & EPOLLIN)) {
                got_readable = 1;
                break;
            }
        }
        if (!got_readable) {
            /* In practice this shouldn't happen, but keep it safe */
            i--;
            continue;
        }

        if (recv_all(data->socket_fd, recv_buf, MESSAGE_SIZE) < 0) {
            die_perror("client recv_all");
        }

        gettimeofday(&end, NULL);

        long long rtt_us = timeval_diff_us(end, start);
        data->total_rtt += rtt_us;
        data->total_messages += 1;
    }

    /* Compute request rate: messages / seconds */
    if (data->total_rtt > 0 && data->total_messages > 0) {
        double total_seconds = (double)data->total_rtt / 1000000.0;
        data->request_rate = (float)((double)data->total_messages / total_seconds);
    } else {
        data->request_rate = 0.0f;
    }

    /* Cleanup per-thread resources */
    if (data->socket_fd >= 0) close(data->socket_fd);
    if (data->epoll_fd >= 0) close(data->epoll_fd);

    return NULL;
}

/*
 * This function orchestrates multiple client threads to send requests to a server,
 * collect performance data of each threads, and compute aggregated metrics of all threads.
 */
void run_client() {
    pthread_t threads[num_client_threads];
    client_thread_data_t thread_data[num_client_threads];
    struct sockaddr_in server_addr;

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons((uint16_t)server_port);
    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server IP: %s\n", server_ip);
        exit(EXIT_FAILURE);
    }

    /* Create sockets and epoll instances for client threads and connect to server */
    for (int i = 0; i < num_client_threads; i++) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) die_perror("client socket");

        if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
            die_perror("client connect");
        }

        int epfd = epoll_create1(0);
        if (epfd < 0) die_perror("client epoll_create1");

        thread_data[i].socket_fd = sock;
        thread_data[i].epoll_fd = epfd;
        thread_data[i].total_rtt = 0;
        thread_data[i].total_messages = 0;
        thread_data[i].request_rate = 0.0f;

        if (pthread_create(&threads[i], NULL, client_thread_func, &thread_data[i]) != 0) {
            die_perror("pthread_create");
        }
    }

    /* Wait for threads and aggregate metrics */
    long long total_rtt = 0;
    long total_messages = 0;
    double total_request_rate = 0.0;

    for (int i = 0; i < num_client_threads; i++) {
        if (pthread_join(threads[i], NULL) != 0) {
            die_perror("pthread_join");
        }

        /* Per-thread summary (required by project description) */
        long long avg_thread_rtt = 0;
        if (thread_data[i].total_messages > 0) {
            avg_thread_rtt = thread_data[i].total_rtt / thread_data[i].total_messages;
        }

        printf("[Thread %d] Messages: %ld | Avg RTT: %lld us | Req Rate: %.2f msg/s\n",
               i,
               thread_data[i].total_messages,
               avg_thread_rtt,
               thread_data[i].request_rate);

        total_rtt += thread_data[i].total_rtt;
        total_messages += thread_data[i].total_messages;
        total_request_rate += (double)thread_data[i].request_rate;
    }

    if (total_messages == 0) {
        printf("No messages were successfully sent/received.\n");
        return;
    }

    printf("Average RTT: %lld us\n", total_rtt / total_messages);
    printf("Total Request Rate: %f messages/s\n", total_request_rate);
}

void run_server() {
    int listen_fd;
    int epoll_fd;
    struct sockaddr_in addr;
    struct epoll_event event, events[MAX_EVENTS];

    /* Create listening socket */
    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) die_perror("server socket");

    /* Allow quick restart */
    int opt = 1;
    if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        die_perror("server setsockopt(SO_REUSEADDR)");
    }

    /* Bind to server_ip:server_port */
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)server_port);
    if (inet_pton(AF_INET, server_ip, &addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server IP: %s\n", server_ip);
        exit(EXIT_FAILURE);
    }

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        die_perror("server bind");
    }

    if (listen(listen_fd, SOMAXCONN) < 0) {
        die_perror("server listen");
    }

    /* Create epoll instance */
    epoll_fd = epoll_create1(0);
    if (epoll_fd < 0) die_perror("server epoll_create1");

    /* Register listening socket */
    memset(&event, 0, sizeof(event));
    event.events = EPOLLIN;
    event.data.fd = listen_fd;
    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &event) < 0) {
        die_perror("server epoll_ctl(ADD listen)");
    }

    printf("Server listening on %s:%d\n", server_ip, server_port);

    /* Server's run-to-completion event loop */
    while (1) {
        int n = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
        if (n < 0) {
            if (errno == EINTR) continue;
            die_perror("server epoll_wait");
        }

        for (int i = 0; i < n; i++) {
            int fd = events[i].data.fd;

            /* New connection */
            if (fd == listen_fd) {
                struct sockaddr_in client_addr;
                socklen_t client_len = sizeof(client_addr);
                int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
                if (client_fd < 0) {
                    perror("server accept");
                    continue;
                }

                memset(&event, 0, sizeof(event));
                event.events = EPOLLIN;
                event.data.fd = client_fd;
                if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &event) < 0) {
                    perror("server epoll_ctl(ADD client)");
                    close(client_fd);
                    continue;
                }

                continue;
            }

            /* Client sent data */
            if (events[i].events & EPOLLIN) {
                char buf[4096];
                ssize_t r = recv(fd, buf, sizeof(buf), 0);
                if (r <= 0) {
                    /* client closed or error */
                    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                    close(fd);
                    continue;
                }

                /* Echo back exactly what we received */
                ssize_t sent = 0;
                while (sent < r) {
                    ssize_t s = send(fd, buf + sent, (size_t)(r - sent), 0);
                    if (s < 0) {
                        if (errno == EINTR) continue;
                        /* On send failure, drop connection */
                        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                        close(fd);
                        break;
                    }
                    if (s == 0) {
                        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                        close(fd);
                        break;
                    }
                    sent += s;
                }
            } else {
                /* Any other epoll flags: close to be safe */
                epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                close(fd);
            }
        }
    }

    /* Not reached, but keep correct cleanup */
    close(listen_fd);
    close(epoll_fd);
}

int main(int argc, char *argv[]) {
    if (argc > 1 && strcmp(argv[1], "server") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);

        run_server();
    } else if (argc > 1 && strcmp(argv[1], "client") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);
        if (argc > 4) num_client_threads = atoi(argv[4]);
        if (argc > 5) num_requests = atoi(argv[5]);

        run_client();
    } else {
        printf("Usage: %s <server|client> [server_ip server_port num_client_threads num_requests]\n", argv[0]);
    }

    return 0;
}
