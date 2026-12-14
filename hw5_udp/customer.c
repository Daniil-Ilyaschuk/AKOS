#include "protocol.h"

static volatile sig_atomic_t running = 1;

static void handle_signal(int sig) {
    (void)sig;
    running = 0;
}

static void send_cust_heartbeat(int fd, const struct sockaddr_in *srv_addr, int cust_id) {
    Packet hb;
    memset(&hb, 0, sizeof(hb));
    hb.type = MSG_HEARTBEAT;
    hb.id = cust_id;
    hb.value = ROLE_CUST;
    send_udp_packet(fd, &hb, srv_addr);
}

int main(int argc, char *argv[]) {
    if (argc < 5) {
        fd_printf(STDERR_FILENO,
                  "Использование: %s <ip> <port> <cust_id> <item1> [item2 ...]\n"
                  "Пример:        %s 127.0.0.1 8080 1 101 202 102\n",
                  argv[0], argv[0]);
        return 1;
    }

    const char *ip = argv[1];
    int port = atoi(argv[2]);
    int cust_id = atoi(argv[3]);
    int list_size = argc - 4;
    if (list_size > MAX_ITEMS) list_size = MAX_ITEMS;

    int items[MAX_ITEMS];
    for (int i = 0; i < list_size; i++) {
        items[i] = atoi(argv[4 + i]);
    }

    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    struct sockaddr_in srv_addr;
    int fd = create_udp_client(ip, port, &srv_addr);
    if (fd < 0) return 1;

    Packet reg;
    memset(&reg, 0, sizeof(reg));
    reg.type = MSG_REG_CUST;
    reg.id = cust_id;
    reg.count = list_size;
    for (int i = 0; i < list_size; i++) {
        reg.items[i] = items[i];
    }

    // Рукопожатие регистрации с повторами на случай потери UDP-пакета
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
                } else if (resp.type == MSG_CLOSED) {
                    fd_printf(STDOUT_FILENO, "[Покупатель %d] Магазин закрыт на вход, разворачиваюсь.\n", cust_id);
                    close(fd);
                    return 0;
                } else if (resp.type == MSG_SHUTDOWN) {
                    fd_printf(STDOUT_FILENO, "[Покупатель %d] Сервер завершает работу. Штатный выход.\n", cust_id);
                    close(fd);
                    return 0;
                } else if (resp.type == MSG_ERROR) {
                    fd_printf(STDERR_FILENO, "[Покупатель %d] Ошибка сервера: %s", cust_id, resp.text);
                    close(fd);
                    return 0;
                }
            }
        }
    }

    if (!registered) {
        if (running) {
            fd_printf(STDERR_FILENO, "[Покупатель %d] Сервер %s:%d не отвечает.\n", cust_id, ip, port);
        }
        close(fd);
        return running ? 1 : 0;
    }

    char list_str[128] = "[";
    size_t pos = 1;
    for (int i = 0; i < list_size; i++) {
        int n = snprintf(list_str + pos, sizeof(list_str) - pos, "%s%d",
                         (i > 0) ? ", " : "", items[i]);
        if (n < 0 || pos + (size_t)n >= sizeof(list_str) - 2) break;
        pos += (size_t)n;
    }
    list_str[pos++] = ']';
    list_str[pos] = '\0';

    fd_printf(STDOUT_FILENO, "[Покупатель %d] Зашел в магазин по UDP (%s:%d). Список покупок: %s.\n",
              cust_id, ip, port, list_str);

    int64_t last_hb = now_ms();
    int seq = 0;
    bool completed = true;
    bool server_shutdown = false;

    for (int i = 0; i < list_size && running; i++) {
        int item_id = items[i];
        seq++;
        fd_printf(STDOUT_FILENO, "[Покупатель %d] Запрашиваю товар %d...\n", cust_id, item_id);

        Packet req;
        memset(&req, 0, sizeof(req));
        req.type = MSG_BUY_REQ;
        req.id = cust_id;
        req.item_id = item_id;
        req.seq = seq;

        send_udp_packet(fd, &req, &srv_addr);
        int64_t last_req_sent = now_ms();
        last_hb = last_req_sent;

        bool got_item_result = false;
        while (running && !got_item_result) {
            int64_t now = now_ms();
            if (now - last_hb >= HEARTBEAT_INTERVAL_MS) {
                send_cust_heartbeat(fd, &srv_addr, cust_id);
                last_hb = now;
            }
            // Идемпотентный повтор запроса на случай потери UDP-пакета
            if (now - last_req_sent >= 1500) {
                send_udp_packet(fd, &req, &srv_addr);
                last_req_sent = now;
            }

            struct pollfd pfd = { .fd = fd, .events = POLLIN };
            int rc = poll(&pfd, 1, 100);
            if (rc < 0) {
                if (errno == EINTR) continue;
                completed = false;
                break;
            }
            if (rc == 0) continue;

            if (pfd.revents & POLLIN) {
                Packet resp;
                struct sockaddr_in src;
                if (recv_udp_packet(fd, &resp, &src) != 1) continue;

                if (resp.type == MSG_BUY_OK && resp.seq == seq) {
                    fd_printf(STDOUT_FILENO, "[Покупатель %d] Купил товар %d в отделе %d.\n",
                              cust_id, resp.item_id, resp.dept_id);
                    got_item_result = true;
                } else if (resp.type == MSG_ITEM_NOT_FOUND && resp.seq == seq) {
                    fd_printf(STDOUT_FILENO, "[Покупатель %d] Товар %d не найден, пропускаю.\n",
                              cust_id, resp.item_id);
                    got_item_result = true;
                } else if (resp.type == MSG_CLOSED) {
                    fd_printf(STDOUT_FILENO, "[Покупатель %d] Магазин закрыт на вход, разворачиваюсь.\n", cust_id);
                    completed = false;
                    server_shutdown = true;
                    break;
                } else if (resp.type == MSG_SHUTDOWN) {
                    fd_printf(STDOUT_FILENO, "[Покупатель %d] Сервер завершает работу. Штатный выход.\n", cust_id);
                    completed = false;
                    server_shutdown = true;
                    break;
                } else if (resp.type == MSG_ERROR) {
                    fd_printf(STDERR_FILENO, "[Покупатель %d] Ошибка сервера: %s", cust_id, resp.text);
                    completed = false;
                    server_shutdown = true;
                    break;
                }
            }
        }

        if (!completed || !running) {
            if (!running && !server_shutdown) {
                fd_printf(STDOUT_FILENO, "\n[Покупатель %d] Получен сигнал прерывания. Покидаю очередь.\n", cust_id);
            }
            completed = false;
            break;
        }

        // Небольшая пауза перехода между отделами
        int64_t pause_end = now_ms() + 200;
        while (running && now_ms() < pause_end) {
            msleep(50);
        }
    }

    if (completed && running) {
        Packet leave;
        memset(&leave, 0, sizeof(leave));
        leave.type = MSG_CUST_LEAVE;
        leave.id = cust_id;
        send_udp_packet(fd, &leave, &srv_addr);
        fd_printf(STDOUT_FILENO, "[Покупатель %d] Список завершен, покидаю магазин.\n", cust_id);
    } else if (!server_shutdown) {
        Packet bye;
        memset(&bye, 0, sizeof(bye));
        bye.type = MSG_BYE;
        bye.id = cust_id;
        bye.value = ROLE_CUST;
        send_udp_packet(fd, &bye, &srv_addr);
    }

    close(fd);
    return 0;
}