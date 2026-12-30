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

#define PORT "3490" 
#define BACKLOG 10
#define MAX_BUF 1000 /* Maximum bytes fetched by a single read() */
#define MAX_EVENTS 10 /* Maximum number of events to be returned from a single epoll_wait() call */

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

void remove_client(int fd, int epfd) {
    if (epoll_ctl(epfd, EPOLL_CTL_DEL, fd, NULL) == -1) {
        perror("epoll_ctl del client_fd error:");
    } else {
        printf("Client disconnected cleanly.\n");
    }
    close(fd);
}

void reply(const char* msg, int client_fd) {
    size_t total_sent = 0;
    size_t msg_len = strlen(msg);

    while (total_sent < msg_len) {
        ssize_t n = send(client_fd, msg + total_sent, msg_len - total_sent, MSG_NOSIGNAL);
        if (n == -1) {
            perror("send");
            break;
        }
        total_sent += n;
    }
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
    ev.data.fd = server_fd;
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
            int fd = evlist[i].data.fd;
            struct sockaddr_storage addr;

            if(fd == server_fd) {
                socklen_t addr_size;

                addr_size = sizeof addr;
                int client_fd = accept(fd, (struct sockaddr *)&addr,&addr_size);

                if(client_fd == -1) {
                    continue;
                }

                struct epoll_event client_ev;
                client_ev.data.fd = client_fd;
                client_ev.events = EPOLLIN;
                
                if (epoll_ctl(epfd, EPOLL_CTL_ADD, client_fd, &client_ev) == -1) {
                    perror("epoll_ctl add client_fd error:");
                    close(client_fd);
                    continue;
                }

            } else if(evlist[i].events & (EPOLLERR | EPOLLHUP)) {
                remove_client(fd, epfd);
            } else {
                char buffer[1024];
                socklen_t addr_len = sizeof(addr);
                ssize_t bytes_read = recv(fd, buffer, sizeof(buffer) - 1, 0);

                if (bytes_read > 0) {
                    buffer[bytes_read] = '\0'; // Null-terminate so it can be printed as a string

                    if (getpeername(fd, (struct sockaddr *)&addr, &addr_len) == -1) {
                        perror("getpeername");
                        continue;
                    }

                    char ip_str[INET6_ADDRSTRLEN];
                    if (addr.ss_family == AF_INET) {
                        struct sockaddr_in *s = (struct sockaddr_in *)&addr;
                        inet_ntop(AF_INET, &s->sin_addr, ip_str, sizeof(ip_str));
                        printf("Client IP: %s, Port: %d, received: %s\n", ip_str, ntohs(s->sin_port), buffer);
                    } else if (addr.ss_family == AF_INET6) {
                        struct sockaddr_in6 *s = (struct sockaddr_in6 *)&addr;
                        inet_ntop(AF_INET6, &s->sin6_addr, ip_str, sizeof(ip_str));
                        printf("Client IP: %s, Port: %d, received: %s\n", ip_str, ntohs(s->sin6_port), buffer);
                    }

                    const char *msg = "Hello from server!\n";
                    reply(msg, fd);

                } else if (bytes_read == 0) {
                    remove_client(fd, epfd);
                } else {
                    perror("recv");
                    if(errno == ECONNRESET) {
                        remove_client(fd, epfd);
                    }
                }
            }
        }
    }

}