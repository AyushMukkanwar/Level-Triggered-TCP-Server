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
    bool want_read;
    bool want_write;
};

static const char *msg =
            "HTTP/1.1 200 OK\r\n"
            "Content-Length: 2\r\n"
            "\r\n"
            "ok";

static bool can_accept = true;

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


void activate_input(struct client_data *data, int epfd) {
    struct epoll_event ev;
    ev.events = EPOLLIN;
    if(data->want_write) ev.events |= EPOLLOUT;
    ev.data.ptr = data;

    if (epoll_ctl(epfd, EPOLL_CTL_MOD, data->fd, &ev) == -1) {
        perror("epoll_ctl mod client error:");
    } else {
        data->want_read = true;
    }
}

bool is_out_buff_full(struct client_data *data) {
    return data->out_pos + strlen(msg) > MAX_BUF;
}

void check_input(struct client_data *data, int epfd) {
    if(!is_out_buff_full(data) && !data->want_read) {
        activate_input(data, epfd);
    }
}

void remove_client(struct client_data* data, int epfd, int *server_fd) {
    if (epoll_ctl(epfd, EPOLL_CTL_DEL, data->fd, NULL) == -1) {
        perror("epoll_ctl del client_fd error:");
    }

    struct epoll_event ev;
    ev.events = EPOLLIN;
    ev.data.ptr = server_fd;

    close(data->fd);

    if(!can_accept) {
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, *server_fd, &ev) == -1) {
            perror("epoll_ctl add server_fd error:");
        } else {
            can_accept = true;
        }
    }

    free(data->msg);
    free(data->out_buf);
    free(data);
}

void append_reply(struct client_data *data) {
    size_t msg_len = strlen(msg);
    if(msg_len <= MAX_BUF - data->out_pos) {
        memmove(data->out_buf + data->out_pos, msg, msg_len);
        data->out_pos += msg_len;
        return;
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
                ev.events = EPOLLOUT;
                if(data->want_read) ev.events |= EPOLLIN;
                ev.data.ptr = data;

                if (epoll_ctl(epfd, EPOLL_CTL_MOD, data->fd, &ev) == -1) {
                    perror("epoll_ctl mod client error:");
                } else {
                    data->want_write = true;
                }
            }

            return 0;
        }
        memmove(data->out_buf, data->out_buf + n, data->out_pos - n);
        data->out_pos -= n;
    }

    // remove EPOLLOUT once out_buf is totally flushed
    if(data->want_write) {
        struct epoll_event ev;
        ev.events = EPOLLIN;
        ev.data.ptr = data;
        if (epoll_ctl(epfd, EPOLL_CTL_MOD, data->fd, &ev) == -1) {
            perror("epoll_ctl mod client error:");
        } else {
            data->want_write = false;
            data->want_read = true;
        }
    }

    return 1;
}

void activate_output_only(struct client_data *data, int epfd) {
    struct epoll_event ev;
    ev.events = EPOLLOUT;
    ev.data.ptr = data;
    if (epoll_ctl(epfd, EPOLL_CTL_MOD, data->fd, &ev) == -1) {
        perror("epoll_ctl mod client error:");
    } else {
        data->want_read = false;
        data->want_write = true;
    }
}

int process_req(struct client_data *data, int epfd, int *server_fd) {
    char* needle = "\r\n\r\n";
    const size_t needle_len = 4;
    char* rq_end = memmem(data->msg, data->position, needle, needle_len);

    while(rq_end) {
        if(is_out_buff_full(data)) {
            int n = flush_output(data, epfd);
            if(n == -1) {
                remove_client(data, epfd, server_fd);
                return -1;
            }
            if(n == 0 && data->want_read) {
                activate_output_only(data, epfd);
                return 0;
            }
        }

        size_t offset = rq_end - data->msg;
        memmove(data->msg, rq_end + needle_len, data->position - (offset + needle_len));
        data->position = data->position - (offset + needle_len);

        append_reply(data);
        
        rq_end = memmem(data->msg, data->position, needle, needle_len);
    }

    int n = flush_output(data, epfd);
    if(n == -1) {
        remove_client(data, epfd, server_fd);
        return -1;
    }

    return 1;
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
                    if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                        perror("accept4");

                        if(errno == EMFILE || errno == ENFILE) {
                            if (epoll_ctl(epfd, EPOLL_CTL_DEL, server_fd, NULL) == -1) {
                                perror("epoll_ctl del server_fd error:");
                            } else {
                                can_accept = false;
                            }
                        }
                    }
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
                data->want_read = true;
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
                remove_client(data, epfd, &server_fd);
            } else if(evlist[i].events & EPOLLOUT) {
                struct client_data *data = evlist[i].data.ptr;
                int n = flush_output(data, epfd);
                if(n == -1) {
                    remove_client(evlist[i].data.ptr, epfd, &server_fd);
                } else if (n == 1){
                    int p = process_req(evlist[i].data.ptr, epfd, &server_fd);
                    if(p == 1) check_input(data, epfd);
                }
            } else {
                // client Input
                struct client_data* data = evlist[i].data.ptr;
                
                ssize_t bytes_read = recv(data->fd, data->msg + data->position, MAX_BUF - data->position, 0);

                if (bytes_read > 0) {
                    data->position += bytes_read;
                    process_req(data, epfd, &server_fd);
                } else if (bytes_read == 0) {
                    if(data->position == MAX_BUF) {
                        printf("Request too large\n");
                    }
                    remove_client(data, epfd, &server_fd);
                } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    perror("recv");
                    remove_client(data, epfd, &server_fd);
                }
            }
        }
    }
}