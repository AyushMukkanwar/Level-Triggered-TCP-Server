#define _GNU_SOURCE

#include <errno.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netdb.h>
#include <sys/epoll.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <stdbool.h>

#define PORT "3490" 
#define BACKLOG SOMAXCONN
#define MAX_BUF 8192
#define MAX_EVENTS 256 /* Maximum number of events to be returned from a single epoll_wait() call */

struct client_data {
    char *msg;
    char *out_buf;
    int fd;
    size_t position;
    size_t out_pos;
    bool want_write;
};

int setup_server() {
    struct addrinfo hints, *res;
    int sockfd;

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;  // use IPv4 or IPv6, whichever
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;     // fill in my IP for me

    int status = getaddrinfo(NULL, PORT, &hints, &res);
    if(status != 0) {
        fprintf(stderr, "%s\n", gai_strerror(status));
        return -1;
    }

    sockfd = socket(res->ai_family, res->ai_socktype | SOCK_NONBLOCK,
                                                 res->ai_protocol);

    if (sockfd == -1) {
        perror("socket");
        freeaddrinfo(res);
        return -1;
    }

    int yes = 1;

    if(setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) == -1) {
        perror("setsockopt");
        close(sockfd);
        freeaddrinfo(res);
        return -1;
    }

    if(bind(sockfd, res->ai_addr, res->ai_addrlen) == -1) {
        perror("bind error");
        close(sockfd);
        freeaddrinfo(res);
        return -1;
    }

    freeaddrinfo(res);

    if(listen(sockfd, BACKLOG) == -1) {
        perror("listen");
        close(sockfd);
        return -1;
    }

    printf("server listening at port %s...\n", PORT);

    return sockfd;
}

void remove_client(struct client_data* data, int epfd) {
    if (epoll_ctl(epfd, EPOLL_CTL_DEL, data->fd, NULL) == -1) {
        perror("epoll_ctl del client_fd error:");
    }

    close(data->fd);
    free(data->msg);
    free(data->out_buf);
    free(data);
}

void append_reply(struct client_data *data, const char* msg) {
    size_t msg_len = strlen(msg);
    if(msg_len <= MAX_BUF - data->out_pos) {
        memmove(data->out_buf + data->out_pos, msg, msg_len);
        data->out_pos += msg_len;
    }
}

int flush_output(struct client_data *data, int epfd) {
    while (data->out_pos > 0) {
        ssize_t n = send(data->fd, data->out_buf, data->out_pos, MSG_NOSIGNAL);
        if (n == -1) {
            if(errno == EINTR) {
                continue;
            }

            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                perror("send");
                return -1;
            }

            if(!data->want_write) {
                struct epoll_event ev;
                ev.events = EPOLLIN | EPOLLOUT;
                ev.data.ptr = data;
                data->want_write = true;


                if (epoll_ctl(epfd, EPOLL_CTL_MOD, data->fd, &ev) == -1) {
                    perror("epoll_ctl mod client error:");
                }
            }

            return 1;
        }
        memmove(data->out_buf, data->out_buf + n, data->out_pos - n);
        data->out_pos -= n;
    }

    if(data->want_write) {
        data->want_write = false;
        struct epoll_event ev;
        ev.events = EPOLLIN;
        ev.data.ptr = data;
        if(epoll_ctl(epfd, EPOLL_CTL_MOD, data->fd, &ev) == -1) {
            perror("epoll_ctl mod client error:");
        }
    }

    return 1;
}

int reply(struct client_data *data, int epfd, const char* msg) {
    append_reply(data, msg);
    return flush_output(data, epfd);
}

int main() {
    int epfd = epoll_create1(0);
    if (epfd == -1) {
        perror("epoll_create:");
        exit(EXIT_FAILURE);
    }

    int server_fd = setup_server();
    if(server_fd == -1) {
        printf("server setup failed\n");
        return -1;
    }

    struct epoll_event ev;
    ev.events = EPOLLIN;
    ev.data.ptr = &server_fd;
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, server_fd, &ev) == -1) {
        perror("epoll_ctl add server_fd error:");
        exit(EXIT_FAILURE);
    }

    struct epoll_event evlist[MAX_EVENTS];
    int ready;

    while(1) {
        ready = epoll_wait(epfd, evlist, MAX_EVENTS, -1);
        if(ready == -1) {
            if(errno == EINTR) {
                continue;
            } else {
                perror("epoll_wait error:");
                exit(EXIT_FAILURE);
            }
        }

        for(int i = 0; i < ready; i++) {
            struct sockaddr_storage addr;

            if(evlist[i].data.ptr == &server_fd) {
                // server
                socklen_t addr_size;

                addr_size = sizeof addr;
                int client_fd = accept4(server_fd, (struct sockaddr *)&addr,&addr_size, SOCK_NONBLOCK);

                if(client_fd == -1) {
                    continue;
                }

                struct epoll_event client_ev;
                struct client_data *data = malloc(sizeof(struct client_data));
                if(!data) {
                    perror("client_data malloc error");
                    close(client_fd);
                    continue;
                }

                data->fd = client_fd;
                data->msg = malloc(MAX_BUF);
                data->out_buf = malloc(MAX_BUF);
                data->want_write = false;

                if(!data->msg) {
                    perror("client_data msg malloc error");
                    close(client_fd);

                    if(data->out_buf) free(data->out_buf);
                    else perror("client_data out_buf malloc error");

                    free(data);
                    continue;
                }

                if(!data->out_buf) {
                    perror("client_data out_buf malloc error");
                    close(client_fd);

                    if(data->msg) free(data->msg);
                    else perror("client_data msg malloc error");

                    free(data);
                    continue;
                }


                data->position = 0;
                data->out_pos = 0;

                client_ev.data.ptr = data;
                client_ev.events = EPOLLIN;
                
                if (epoll_ctl(epfd, EPOLL_CTL_ADD, client_fd, &client_ev) == -1) {
                    perror("epoll_ctl add client_fd error:");
                    close(client_fd);
                    free(data->msg);
                    free(data->out_buf);
                    free(data);
                    continue;
                }

            } else if(evlist[i].events & (EPOLLERR | EPOLLHUP)) {
                struct client_data* data = evlist[i].data.ptr;
                remove_client(data, epfd);
            } else if(evlist[i].events & EPOLLOUT) {
                if(flush_output(evlist[i].data.ptr, epfd) == -1) {
                    remove_client(evlist[i].data.ptr, epfd);
                }
            } else {
                // client Input
                struct client_data* data = evlist[i].data.ptr;
                
                ssize_t bytes_read = recv(data->fd, data->msg + data->position, MAX_BUF - data->position, 0);

                if (bytes_read > 0) {
                    data->position += bytes_read;

                    char* needle = "\r\n\r\n";
                    const size_t needle_len = 4;
                    char* rq_end = memmem(data->msg, data->position, needle, needle_len);

                    while(rq_end) {
                        size_t offset = rq_end - data->msg;
                        memmove(data->msg, rq_end + needle_len, data->position - (offset + needle_len));
                        data->position = data->position - (offset + needle_len);

                        const char *msg =
                            "HTTP/1.1 200 OK\r\n"
                            "Content-Length: 2\r\n"
                            "\r\n"
                            "ok";

                        if(reply(evlist[i].data.ptr, epfd, msg) == -1) {
                            remove_client(data, epfd);
                            break;
                        }

                        rq_end = memmem(data->msg, data->position, needle, needle_len);
                    }

                } else if (bytes_read == 0) {
                    if(data->position == MAX_BUF) {
                        printf("Request too large\n");
                    }
                    remove_client(data, epfd);
                } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    perror("recv");
                    remove_client(data, epfd);
                }
            }
        }
    }
}