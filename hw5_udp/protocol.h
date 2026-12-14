#ifndef PROTOCOL_H
#define PROTOCOL_H

#define _POSIX_C_SOURCE 200809L
#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#endif

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MAX_DEPTS             16
#define MAX_CUSTOMERS         64
#define MAX_ITEMS             20
#define MAX_QUEUE             64
#define MAX_OBSERVERS         32
#define MAX_TEXT              256

#define HEARTBEAT_INTERVAL_MS 500
#define CLIENT_TIMEOUT_MS     2200

// Роли UDP-клиентов (передаются в поле value для MSG_HEARTBEAT и MSG_BYE)
typedef enum {
    ROLE_DEPT     = 1,
    ROLE_CUST     = 2,
    ROLE_OBSERVER = 3
} ClientRole;

// Типы сообщений протокола прикладного уровня поверх UDP
typedef enum {
    MSG_REG_DEPT       = 1,  // Регистрация отдела (id, value=service_ms, count, items[])
    MSG_REG_CUST       = 2,  // Регистрация покупателя (id, count, items[])
    MSG_REG_OBSERVER   = 3,  // Регистрация клиента-наблюдателя
    MSG_REG_OK         = 4,  // Подтверждение успешной регистрации клиента
    MSG_BUY_REQ        = 5,  // Запрос покупателя на покупку товара (id=cust_id, item_id, seq)
    MSG_BUY_OK         = 6,  // Подтверждение покупки (id=cust_id, item_id, dept_id, seq)
    MSG_ITEM_NOT_FOUND = 7,  // Товар отсутствует в ассортименте магазина (id=cust_id, item_id, seq)
    MSG_SERVE_REQ      = 8,  // Задание сервер -> отдел: обслужить покупателя (id=cust_id, item_id, dept_id, seq)
    MSG_SERVE_DONE     = 9,  // Ответ отдел -> сервер: покупатель обслужен (id=cust_id, item_id, dept_id, seq)
    MSG_CUST_LEAVE     = 10, // Покупатель завершил покупки и уходит (id=cust_id)
    MSG_LOG            = 11, // Событие симуляции сервер -> наблюдатель (text)
    MSG_CLOSED         = 12, // Магазин закрыт на вход
    MSG_SHUTDOWN       = 13, // Сервер завершает работу - клиентам предписано завершиться
    MSG_ERROR          = 14, // Ошибка регистрации/операции (text)
    MSG_HEARTBEAT      = 15, // Периодический пульс клиента (id, value=ClientRole)
    MSG_BYE            = 16  // Явное отключение клиента при SIGINT/SIGTERM (id, value=ClientRole)
} MsgType;

// Фиксированная UDP-дейтаграмма (~364 байта - гарантированно помещается в один IP-пакет без фрагментации)
typedef struct {
    int32_t type;
    int32_t id;
    int32_t item_id;
    int32_t dept_id;
    int32_t value;
    int32_t count;
    int32_t seq;
    int32_t items[MAX_ITEMS];
    char text[MAX_TEXT];
} Packet;

// Монотонное время в миллисекундах для таймаутов и heartbeat
static inline int64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000L);
}

// Кроссплатформенная задержка в миллисекундах (POSIX.1-2008)
static inline void msleep(int ms) {
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    while (nanosleep(&ts, &ts) == -1 && errno == EINTR) {
        // продолжаем сон, если прервано сигналом
    }
}

// Надежная запись буфера в файловый дескриптор через системный вызов write()
static inline int write_all(int fd, const void *buf, size_t len) {
    const char *ptr = (const char *)buf;
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = write(fd, ptr + sent, len - sent);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        sent += (size_t)n;
    }
    return 0;
}

// Вывод форматированного сообщения в дескриптор (STDOUT_FILENO / файл лога)
static inline void fd_printf(int fd, const char *fmt, ...) {
    char buf[512];
    va_list args;
    va_start(args, fmt);
    int len = vsnprintf(buf, sizeof(buf), fmt, args);
    va_end(args);
    if (len > 0) {
        size_t to_write = (size_t)len < sizeof(buf) ? (size_t)len : sizeof(buf) - 1;
        write_all(fd, buf, to_write);
    }
}

// Сравнение двух сетевых адресов IPv4 (IP + порт)
static inline bool addr_equal(const struct sockaddr_in *a, const struct sockaddr_in *b) {
    return a->sin_addr.s_addr == b->sin_addr.s_addr && a->sin_port == b->sin_port;
}

// Отправка UDP-пакета с переводом чисел в сетевой порядок байтов
static inline int send_udp_packet(int sock_fd, const Packet *pkt, const struct sockaddr_in *dest) {
    Packet net = *pkt;
    net.type    = (int32_t)htonl((uint32_t)pkt->type);
    net.id      = (int32_t)htonl((uint32_t)pkt->id);
    net.item_id = (int32_t)htonl((uint32_t)pkt->item_id);
    net.dept_id = (int32_t)htonl((uint32_t)pkt->dept_id);
    net.value   = (int32_t)htonl((uint32_t)pkt->value);
    net.count   = (int32_t)htonl((uint32_t)pkt->count);
    net.seq     = (int32_t)htonl((uint32_t)pkt->seq);
    for (int i = 0; i < MAX_ITEMS; i++) {
        net.items[i] = (int32_t)htonl((uint32_t)pkt->items[i]);
    }

    while (1) {
        ssize_t n = sendto(sock_fd, &net, sizeof(Packet), 0,
                           (const struct sockaddr *)dest, sizeof(*dest));
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        return (n == (ssize_t)sizeof(Packet)) ? 0 : -1;
    }
}

// Прием UDP-пакета с переводом чисел в локальный порядок байтов.
// Возвращает: 1 - пакет принят, 0 - неверный размер дейтаграммы, -1 - ошибка
static inline int recv_udp_packet(int sock_fd, Packet *pkt, struct sockaddr_in *src) {
    Packet net;
    socklen_t src_len = sizeof(*src);
    while (1) {
        ssize_t n = recvfrom(sock_fd, &net, sizeof(Packet), 0,
                             src ? (struct sockaddr *)src : NULL,
                             src ? &src_len : NULL);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n != (ssize_t)sizeof(Packet)) {
            return 0;
        }
        break;
    }

    pkt->type    = (int32_t)ntohl((uint32_t)net.type);
    pkt->id      = (int32_t)ntohl((uint32_t)net.id);
    pkt->item_id = (int32_t)ntohl((uint32_t)net.item_id);
    pkt->dept_id = (int32_t)ntohl((uint32_t)net.dept_id);
    pkt->value   = (int32_t)ntohl((uint32_t)net.value);
    pkt->count   = (int32_t)ntohl((uint32_t)net.count);
    pkt->seq     = (int32_t)ntohl((uint32_t)net.seq);
    for (int i = 0; i < MAX_ITEMS; i++) {
        pkt->items[i] = (int32_t)ntohl((uint32_t)net.items[i]);
    }
    memcpy(pkt->text, net.text, MAX_TEXT);
    pkt->text[MAX_TEXT - 1] = '\0';
    return 1;
}

// Создание UDP-сокета клиента и заполнение адреса сервера
static inline int create_udp_client(const char *ip, int port, struct sockaddr_in *srv_addr) {
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("socket");
        return -1;
    }

    memset(srv_addr, 0, sizeof(*srv_addr));
    srv_addr->sin_family = AF_INET;
    srv_addr->sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &srv_addr->sin_addr) <= 0) {
        fd_printf(STDERR_FILENO, "Ошибка: некорректный IP-адрес '%s'\n", ip);
        close(fd);
        return -1;
    }
    return fd;
}

#endif // PROTOCOL_H