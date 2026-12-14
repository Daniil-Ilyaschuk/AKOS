#include "protocol.h"

static volatile sig_atomic_t running = 1;

static void handle_signal(int sig) {
    (void)sig;
    running = 0;
}

static void send_obs_heartbeat(int fd, const struct sockaddr_in *srv_addr) {
    Packet hb;
    memset(&hb, 0, sizeof(hb));
    hb.type = MSG_HEARTBEAT;
    hb.value = ROLE_OBSERVER;
    send_udp_packet(fd, &hb, srv_addr);
}

int main(int argc, char *argv[]) {
    if (argc < 3) {
        fd_printf(STDERR_FILENO,
                  "Использование: %s <ip> <port> [log_file]\n"
                  "Пример:        %s 127.0.0.1 8080\n",
                  argv[0], argv[0]);
        return 1;
    }

    const char *ip = argv[1];
    int port = atoi(argv[2]);
    int out_fd = -1;
    if (argc >= 4) {
        out_fd = open(argv[3], O_CREAT | O_WRONLY | O_TRUNC, 0644);
    }

    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    struct sockaddr_in srv_addr;
    int fd = create_udp_client(ip, port, &srv_addr);
    if (fd < 0) {
        if (out_fd != -1) close(out_fd);
        return 1;
    }

    Packet reg;
    memset(&reg, 0, sizeof(reg));
    reg.type = MSG_REG_OBSERVER;

    bool registered = false;
    for (int attempt = 0; attempt < 6 && running && !registered; attempt++) {
        send_udp_packet(fd, &reg, &srv_addr);
        int64_t deadline = now_ms() + 400;
        while (running && now_ms() < deadline) {
            int rem = (int)(deadline - now_ms());
            if (rem <= 0) break;
            struct pollfd pfd = { .fd = fd, .events = POLLIN };
            int rc = poll(&pfd, 1, rem > 100 ? 100 : rem);
            if (rc > 0 && (pfd.revents & POLLIN)) {
                Packet resp;
                struct sockaddr_in src;
                if (recv_udp_packet(fd, &resp, &src) != 1) continue;
                if (resp.type == MSG_REG_OK) {
                    registered = true;
                    break;
                } else if (resp.type == MSG_LOG) {
                    write_all(STDOUT_FILENO, resp.text, strlen(resp.text));
                    if (out_fd != -1) {
                        write_all(out_fd, resp.text, strlen(resp.text));
                    }
                    registered = true;
                    break;
                } else if (resp.type == MSG_ERROR) {
                    fd_printf(STDERR_FILENO, "[Наблюдатель] Ошибка сервера: %s", resp.text);
                    close(fd);
                    if (out_fd != -1) close(out_fd);
                    return 1;
                } else if (resp.type == MSG_SHUTDOWN) {
                    fd_printf(STDOUT_FILENO, "[Наблюдатель] Сервер завершил работу. Штатное отключение.\n");
                    close(fd);
                    if (out_fd != -1) close(out_fd);
                    return 0;
                }
            }
        }
    }

    if (!registered) {
        if (running) {
            fd_printf(STDERR_FILENO, "[Наблюдатель] Сервер %s:%d не отвечает.\n", ip, port);
        }
        close(fd);
        if (out_fd != -1) close(out_fd);
        return running ? 1 : 0;
    }

    int64_t last_hb = now_ms();
    bool server_shutdown = false;

    while (running) {
        int64_t now = now_ms();
        if (now - last_hb >= HEARTBEAT_INTERVAL_MS) {
            send_obs_heartbeat(fd, &srv_addr);
            last_hb = now;
        }

        struct pollfd pfd = { .fd = fd, .events = POLLIN };
        int rc = poll(&pfd, 1, 100);
        if (rc < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (rc == 0) continue;

        if (pfd.revents & POLLIN) {
            Packet pkt;
            struct sockaddr_in src;
            if (recv_udp_packet(fd, &pkt, &src) != 1) continue;

            if (pkt.type == MSG_LOG) {
                write_all(STDOUT_FILENO, pkt.text, strlen(pkt.text));
                if (out_fd != -1) {
                    write_all(out_fd, pkt.text, strlen(pkt.text));
                }
            } else if (pkt.type == MSG_SHUTDOWN) {
                fd_printf(STDOUT_FILENO, "[Наблюдатель] Сервер завершил работу. Штатное отключение.\n");
                server_shutdown = true;
                break;
            } else if (pkt.type == MSG_ERROR) {
                fd_printf(STDERR_FILENO, "[Наблюдатель] Ошибка сервера: %s", pkt.text);
                server_shutdown = true;
                break;
            }
        }
    }

    if (!server_shutdown) {
        fd_printf(STDOUT_FILENO, "\n[Наблюдатель] Отключен пользователем (SIGINT).\n");
        Packet bye;
        memset(&bye, 0, sizeof(bye));
        bye.type = MSG_BYE;
        bye.value = ROLE_OBSERVER;
        send_udp_packet(fd, &bye, &srv_addr);
    }

    close(fd);
    if (out_fd != -1) close(out_fd);
    return 0;
}