#include "protocol.h"

static volatile sig_atomic_t running = 1;

static void handle_signal(int sig) {
    (void)sig;
    running = 0;
}

static void send_dept_heartbeat(int fd, const struct sockaddr_in *srv_addr, int dept_id) {
    Packet hb;
    memset(&hb, 0, sizeof(hb));
    hb.type = MSG_HEARTBEAT;
    hb.id = dept_id;
    hb.value = ROLE_DEPT;
    send_udp_packet(fd, &hb, srv_addr);
}

int main(int argc, char *argv[]) {
    if (argc < 6) {
        fd_printf(STDERR_FILENO,
                  "Использование: %s <ip> <port> <dept_id> <service_ms> <item1> [item2 ...]\n"
                  "Пример:        %s 127.0.0.1 8080 1 600 101 102\n",
                  argv[0], argv[0]);
        return 1;
    }

    const char *ip = argv[1];
    int port = atoi(argv[2]);
    int dept_id = atoi(argv[3]);
    int service_ms = atoi(argv[4]);
    if (service_ms <= 0) service_ms = 500;

    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    struct sockaddr_in srv_addr;
    int fd = create_udp_client(ip, port, &srv_addr);
    if (fd < 0) return 1;

    Packet reg;
    memset(&reg, 0, sizeof(reg));
    reg.type = MSG_REG_DEPT;
    reg.id = dept_id;
    reg.value = service_ms;
    int item_count = argc - 5;
    if (item_count > MAX_ITEMS) item_count = MAX_ITEMS;
    reg.count = item_count;
    for (int i = 0; i < item_count; i++) {
        reg.items[i] = atoi(argv[5 + i]);
    }

    // Регистрация с повторами на случай потери UDP-дейтаграммы
    bool registered = false;
    bool has_pending = false;
    Packet pending_pkt;
    memset(&pending_pkt, 0, sizeof(pending_pkt));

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
                } else if (resp.type == MSG_SERVE_REQ) {
                    registered = true;
                    has_pending = true;
                    pending_pkt = resp;
                    break;
                } else if (resp.type == MSG_ERROR) {
                    fd_printf(STDERR_FILENO, "[Отдел %d] Ошибка сервера: %s", dept_id, resp.text);
                    close(fd);
                    return 1;
                } else if (resp.type == MSG_SHUTDOWN) {
                    fd_printf(STDOUT_FILENO, "[Отдел %d] Сервер завершает работу. Штатный выход.\n", dept_id);
                    close(fd);
                    return 0;
                }
            }
        }
    }

    if (!registered) {
        if (running) {
            fd_printf(STDERR_FILENO, "[Отдел %d] Сервер %s:%d не отвечает.\n", dept_id, ip, port);
        }
        close(fd);
        return running ? 1 : 0;
    }

    fd_printf(STDOUT_FILENO, "[Отдел %d] Подключен по UDP к %s:%d (обслуживание: %d мс, товаров: %d).\n",
              dept_id, ip, port, service_ms, item_count);

    int64_t last_hb = now_ms();
    bool server_shutdown = false;
    int last_done_seq = 0;
    Packet last_done_pkt;
    memset(&last_done_pkt, 0, sizeof(last_done_pkt));

    while (running) {
        Packet pkt;
        bool have_pkt = false;

        if (has_pending) {
            pkt = pending_pkt;
            has_pending = false;
            have_pkt = true;
        } else {
            int64_t now = now_ms();
            if (now - last_hb >= HEARTBEAT_INTERVAL_MS) {
                send_dept_heartbeat(fd, &srv_addr, dept_id);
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
                struct sockaddr_in src;
                if (recv_udp_packet(fd, &pkt, &src) == 1) {
                    have_pkt = true;
                }
            }
        }

        if (!have_pkt) continue;

        if (pkt.type == MSG_SERVE_REQ) {
            if (pkt.seq == last_done_seq && last_done_seq != 0) {
                send_udp_packet(fd, &last_done_pkt, &srv_addr);
                last_hb = now_ms();
                continue;
            }
            fd_printf(STDOUT_FILENO, "[Отдел %d] Обслуживаю покупателя %d (товар %d)...\n",
                      dept_id, pkt.id, pkt.item_id);

            // Имитация обслуживания с поддержкой heartbeat и быстрой реакцией на SIGINT/MSG_SHUTDOWN
            int64_t end_time = now_ms() + service_ms;
            while (running && now_ms() < end_time) {
                int64_t now = now_ms();
                if (now - last_hb >= HEARTBEAT_INTERVAL_MS) {
                    send_dept_heartbeat(fd, &srv_addr, dept_id);
                    last_hb = now;
                }
                int64_t rem = end_time - now;
                int step = (rem > 100) ? 100 : (int)rem;
                if (step <= 0) break;

                struct pollfd spfd = { .fd = fd, .events = POLLIN };
                int src_rc = poll(&spfd, 1, step);
                if (src_rc > 0 && (spfd.revents & POLLIN)) {
                    Packet extra;
                    struct sockaddr_in extra_src;
                    if (recv_udp_packet(fd, &extra, &extra_src) == 1 && extra.type == MSG_SHUTDOWN) {
                        server_shutdown = true;
                        break;
                    }
                }
            }

            if (server_shutdown) {
                fd_printf(STDOUT_FILENO, "[Отдел %d] Сервер завершает работу. Штатный выход.\n", dept_id);
                break;
            }
            if (!running) {
                fd_printf(STDOUT_FILENO, "\n[Отдел %d] Прерван во время обслуживания. Отключение...\n", dept_id);
                break;
            }

            Packet done;
            memset(&done, 0, sizeof(done));
            done.type = MSG_SERVE_DONE;
            done.id = pkt.id;
            done.item_id = pkt.item_id;
            done.dept_id = dept_id;
            done.seq = pkt.seq;
            send_udp_packet(fd, &done, &srv_addr);
            last_done_seq = pkt.seq;
            last_done_pkt = done;
            last_hb = now_ms();

            fd_printf(STDOUT_FILENO, "[Отдел %d] Выдал товар %d покупателю %d.\n",
                      dept_id, pkt.item_id, pkt.id);
        } else if (pkt.type == MSG_SHUTDOWN) {
            fd_printf(STDOUT_FILENO, "[Отдел %d] Сервер завершает работу. Штатный выход.\n", dept_id);
            server_shutdown = true;
            break;
        } else if (pkt.type == MSG_ERROR) {
            fd_printf(STDERR_FILENO, "[Отдел %d] Ошибка сервера: %s", dept_id, pkt.text);
            server_shutdown = true;
            break;
        }
    }

    if (!server_shutdown) {
        if (!running) {
            fd_printf(STDOUT_FILENO, "[Отдел %d] Отправка MSG_BYE и выход.\n", dept_id);
        }
        Packet bye;
        memset(&bye, 0, sizeof(bye));
        bye.type = MSG_BYE;
        bye.id = dept_id;
        bye.value = ROLE_DEPT;
        send_udp_packet(fd, &bye, &srv_addr);
    }

    close(fd);
    return 0;
}