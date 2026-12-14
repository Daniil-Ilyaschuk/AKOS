#include "protocol.h"

// Заявка покупателя в очереди отдела
typedef struct {
    int cust_id;
    int cust_slot;
    uint64_t cust_session; // уникальный номер сессии (защита от повторного использования слота)
    int item_id;
    int buy_seq;
} QueueEntry;

// Состояние отдела магазина (сохраняется на сервере при переподключении продавца)
typedef struct {
    int id;
    int assortment[MAX_ITEMS];
    int assortment_size;
    int service_ms;
    bool online;
    bool is_sleeping;
    struct sockaddr_in addr;
    int64_t last_seen;

    QueueEntry queue[MAX_QUEUE];
    int queue_size;

    bool has_serving;
    QueueEntry serving;
    int serve_seq;
    int64_t serve_sent_ms;
} Department;

// Состояние подключенного покупателя
typedef struct {
    bool active;
    int id;
    uint64_t session_id;
    struct sockaddr_in addr;
    int64_t last_seen;
    int waiting_dept_idx; // индекс отдела, где покупатель ждет/обслуживается (-1 если свободен)
    bool has_last_reply;
    int last_buy_seq;
    Packet last_buy_reply;
} Customer;

// Состояние подключенного наблюдателя
typedef struct {
    bool active;
    struct sockaddr_in addr;
    int64_t last_seen;
} Observer;

// Глобальное состояние сервера
static Department depts[MAX_DEPTS];
static int num_depts = 0;

static Customer customers[MAX_CUSTOMERS];
static int active_customers = 0;
static uint64_t next_session_id = 1;

static Observer observers[MAX_OBSERVERS];

// Иерархия блокировок: при вложенном захвате всегда сначала shop_mutex, затем obs_mutex
static pthread_mutex_t shop_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t obs_mutex  = PTHREAD_MUTEX_INITIALIZER;

static volatile sig_atomic_t server_running = 1;
static bool doors_closed = false;
static int sock_fd = -1;
static int log_fd = -1;
static int workday_sec = 0;
static int64_t start_time_ms = 0;

static void handle_signal(int sig) {
    (void)sig;
    server_running = 0;
}

static int count_active_observers_locked(void) {
    int cnt = 0;
    for (int i = 0; i < MAX_OBSERVERS; i++) {
        if (observers[i].active) cnt++;
    }
    return cnt;
}

// Рассылка события всем активным наблюдателям по UDP и запись в sim_log.txt
static void broadcast_event(bool print_on_server, const char *fmt, ...) {
    Packet pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.type = MSG_LOG;

    va_list args;
    va_start(args, fmt);
    int len = vsnprintf(pkt.text, sizeof(pkt.text), fmt, args);
    va_end(args);
    if (len <= 0) return;

    pthread_mutex_lock(&obs_mutex);
    if (print_on_server) {
        write_all(STDOUT_FILENO, pkt.text, strlen(pkt.text));
    }
    if (log_fd != -1) {
        write_all(log_fd, pkt.text, strlen(pkt.text));
    }
    for (int i = 0; i < MAX_OBSERVERS; i++) {
        if (observers[i].active) {
            send_udp_packet(sock_fd, &pkt, &observers[i].addr);
        }
    }
    pthread_mutex_unlock(&obs_mutex);
}

// --- Операции с отделами и очередями (вызываются под shop_mutex) ---

static int find_dept_idx_by_id(int dept_id) {
    for (int i = 0; i < num_depts; i++) {
        if (depts[i].id == dept_id) return i;
    }
    return -1;
}

static int find_dept_idx_by_addr(const struct sockaddr_in *addr) {
    for (int i = 0; i < num_depts; i++) {
        if (depts[i].online && addr_equal(&depts[i].addr, addr)) return i;
    }
    return -1;
}

static int find_dept_idx_for_item(int item_id) {
    for (int i = 0; i < num_depts; i++) {
        for (int j = 0; j < depts[i].assortment_size; j++) {
            if (depts[i].assortment[j] == item_id) return i;
        }
    }
    return -1;
}

static int find_customer_by_addr(const struct sockaddr_in *addr) {
    for (int i = 0; i < MAX_CUSTOMERS; i++) {
        if (customers[i].active && addr_equal(&customers[i].addr, addr)) return i;
    }
    return -1;
}

static bool enqueue_back(Department *d, QueueEntry e) {
    if (d->queue_size >= MAX_QUEUE) return false;
    d->queue[d->queue_size++] = e;
    return true;
}

static void enqueue_front(Department *d, QueueEntry e) {
    if (d->queue_size >= MAX_QUEUE) return;
    for (int i = d->queue_size; i > 0; i--) {
        d->queue[i] = d->queue[i - 1];
    }
    d->queue[0] = e;
    d->queue_size++;
}

static QueueEntry dequeue_front(Department *d) {
    QueueEntry e = d->queue[0];
    for (int i = 1; i < d->queue_size; i++) {
        d->queue[i - 1] = d->queue[i];
    }
    d->queue_size--;
    return e;
}

static void remove_customer_from_queue(Department *d, uint64_t session_id) {
    for (int i = 0; i < d->queue_size; i++) {
        if (d->queue[i].cust_session == session_id) {
            for (int j = i + 1; j < d->queue_size; j++) {
                d->queue[j - 1] = d->queue[j];
            }
            d->queue_size--;
            return;
        }
    }
}

// Назначение следующего покупателя из очереди свободному онлайн-отделу
static void dispatch_next_for_dept(Department *d) {
    while (d->online && !d->has_serving && d->queue_size > 0) {
        QueueEntry e = dequeue_front(d);
        Customer *c = &customers[e.cust_slot];
        if (!c->active || c->session_id != e.cust_session) {
            // Покупатель уже ушел - пропускаем
            continue;
        }

        d->has_serving = true;
        d->serving = e;
        d->serve_seq++;
        d->serve_sent_ms = now_ms();
        d->is_sleeping = false;

        broadcast_event(false, "Продавец отдела %d обслуживает покупателя %d (товар %d).\n",
                        d->id, e.cust_id, e.item_id);

        Packet req;
        memset(&req, 0, sizeof(req));
        req.type = MSG_SERVE_REQ;
        req.id = e.cust_id;
        req.item_id = e.item_id;
        req.dept_id = d->id;
        req.seq = d->serve_seq;
        send_udp_packet(sock_fd, &req, &d->addr);
        return;
    }
}

// Обработка отключения отдела (явного по MSG_BYE или по таймауту heartbeat)
static void mark_dept_offline(Department *d, bool timed_out) {
    if (!d->online) return;
    d->online = false;

    const char *reason = timed_out ? " (таймаут heartbeat)" : "";
    if (d->has_serving) {
        QueueEntry e = d->serving;
        d->has_serving = false;
        Customer *c = &customers[e.cust_slot];
        if (c->active && c->session_id == e.cust_session) {
            enqueue_front(d, e);
            broadcast_event(true, "[Отдел %d] Продавец отключился во время обслуживания%s! Покупатель %d возвращен в начало очереди.\n",
                            d->id, reason, e.cust_id);
        } else {
            broadcast_event(true, "[Отдел %d] Продавец отключился%s (ожидаем переподключения).\n",
                            d->id, reason);
        }
    } else {
        broadcast_event(true, "[Отдел %d] Продавец отключился%s (ожидаем переподключения).\n",
                        d->id, reason);
    }
}

// Обработка преждевременного ухода покупателя (MSG_BYE или таймаут heartbeat)
static void mark_customer_offline(int slot, bool timed_out) {
    Customer *c = &customers[slot];
    if (!c->active) return;

    int cust_id = c->id;
    uint64_t sess = c->session_id;
    int dept_idx = c->waiting_dept_idx;

    c->active = false;
    c->waiting_dept_idx = -1;
    active_customers--;

    const char *reason = timed_out ? "таймаут связи" : "разрыв связи";
    if (dept_idx >= 0 && dept_idx < num_depts) {
        Department *d = &depts[dept_idx];
        remove_customer_from_queue(d, sess);
        broadcast_event(true, "Покупатель %d вышел из очереди отдела %d (%s).\n",
                        cust_id, d->id, reason);
    } else {
        broadcast_event(true, "Покупатель %d неожиданно покинул магазин (%s).\n",
                        cust_id, reason);
    }
}

// --- Обработчики входящих UDP-пакетов ---

static void on_reg_observer(const struct sockaddr_in *src) {
    int64_t now = now_ms();
    pthread_mutex_lock(&obs_mutex);

    // Повторная регистрация от уже подключенного адреса
    for (int i = 0; i < MAX_OBSERVERS; i++) {
        if (observers[i].active && addr_equal(&observers[i].addr, src)) {
            observers[i].last_seen = now;
            Packet ok;
            memset(&ok, 0, sizeof(ok));
            ok.type = MSG_REG_OK;
            send_udp_packet(sock_fd, &ok, src);
            pthread_mutex_unlock(&obs_mutex);
            return;
        }
    }

    int free_slot = -1;
    for (int i = 0; i < MAX_OBSERVERS; i++) {
        if (!observers[i].active) {
            free_slot = i;
            break;
        }
    }
    if (free_slot == -1) {
        pthread_mutex_unlock(&obs_mutex);
        Packet err;
        memset(&err, 0, sizeof(err));
        err.type = MSG_ERROR;
        snprintf(err.text, MAX_TEXT, "Достигнут лимит наблюдателей.\n");
        send_udp_packet(sock_fd, &err, src);
        return;
    }

    // Отправляем подтверждение и приветствие до активации слота (исключает гонку порядка пакетов)
    Packet ok;
    memset(&ok, 0, sizeof(ok));
    ok.type = MSG_REG_OK;
    send_udp_packet(sock_fd, &ok, src);

    Packet welcome;
    memset(&welcome, 0, sizeof(welcome));
    welcome.type = MSG_LOG;
    snprintf(welcome.text, MAX_TEXT, ">>> Подключение к серверу магазина установлено. Ожидание событий...\n");
    send_udp_packet(sock_fd, &welcome, src);

    observers[free_slot].active = true;
    observers[free_slot].addr = *src;
    observers[free_slot].last_seen = now;
    int obs_count = count_active_observers_locked();
    pthread_mutex_unlock(&obs_mutex);

    fd_printf(STDOUT_FILENO, "[Сервер] Подключился наблюдатель (активных: %d).\n", obs_count);
}

static void on_reg_dept(const Packet *pkt, const struct sockaddr_in *src) {
    int64_t now = now_ms();
    pthread_mutex_lock(&shop_mutex);

    int idx = find_dept_idx_by_id(pkt->id);
    bool reconnected = (idx != -1);

    if (idx != -1 && depts[idx].online) {
        if (addr_equal(&depts[idx].addr, src)) {
            depts[idx].last_seen = now;
            Packet ok;
            memset(&ok, 0, sizeof(ok));
            ok.type = MSG_REG_OK;
            send_udp_packet(sock_fd, &ok, src);
            pthread_mutex_unlock(&shop_mutex);
            return;
        }
        pthread_mutex_unlock(&shop_mutex);
        Packet err;
        memset(&err, 0, sizeof(err));
        err.type = MSG_ERROR;
        snprintf(err.text, MAX_TEXT, "Отдел %d уже подключен к серверу.\n", pkt->id);
        send_udp_packet(sock_fd, &err, src);
        return;
    }

    if (idx == -1) {
        if (num_depts >= MAX_DEPTS) {
            pthread_mutex_unlock(&shop_mutex);
            Packet err;
            memset(&err, 0, sizeof(err));
            err.type = MSG_ERROR;
            snprintf(err.text, MAX_TEXT, "Превышен лимит отделов.\n");
            send_udp_packet(sock_fd, &err, src);
            return;
        }
        idx = num_depts++;
        memset(&depts[idx], 0, sizeof(Department));
        depts[idx].id = pkt->id;
    }

    Department *d = &depts[idx];
    int cnt = (pkt->count < 0) ? 0 : ((pkt->count > MAX_ITEMS) ? MAX_ITEMS : pkt->count);
    d->assortment_size = cnt;
    for (int i = 0; i < cnt; i++) {
        d->assortment[i] = pkt->items[i];
    }
    d->service_ms = (pkt->value > 0) ? pkt->value : 500;
    d->online = true;
    d->addr = *src;
    d->last_seen = now;
    d->is_sleeping = (d->queue_size == 0);

    Packet ok;
    memset(&ok, 0, sizeof(ok));
    ok.type = MSG_REG_OK;
    send_udp_packet(sock_fd, &ok, src);

    if (reconnected) {
        broadcast_event(true, "[Отдел %d] Продавец вернулся на рабочее место (в очереди: %d).\n",
                        d->id, d->queue_size);
    } else {
        broadcast_event(true, "[Отдел %d] Открыт и готов к работе (товаров в ассортименте: %d).\n",
                        d->id, d->assortment_size);
    }

    dispatch_next_for_dept(d);
    if (!d->has_serving) {
        d->is_sleeping = true;
    }
    pthread_mutex_unlock(&shop_mutex);
}

static void on_serve_done(const Packet *pkt, const struct sockaddr_in *src) {
    int64_t now = now_ms();
    pthread_mutex_lock(&shop_mutex);

    int idx = find_dept_idx_by_addr(src);
    if (idx == -1) {
        pthread_mutex_unlock(&shop_mutex);
        return;
    }

    Department *d = &depts[idx];
    d->last_seen = now;

    if (!d->has_serving ||
        d->serving.cust_id != pkt->id ||
        d->serving.item_id != pkt->item_id ||
        d->serve_seq != pkt->seq) {
        pthread_mutex_unlock(&shop_mutex);
        return;
    }

    QueueEntry e = d->serving;
    d->has_serving = false;

    Customer *c = &customers[e.cust_slot];
    if (!c->active || c->session_id != e.cust_session) {
        broadcast_event(false, "Продавец отдела %d закончил, но покупатель %d уже покинул магазин.\n",
                        d->id, e.cust_id);
    } else {
        c->waiting_dept_idx = -1;

        Packet ok;
        memset(&ok, 0, sizeof(ok));
        ok.type = MSG_BUY_OK;
        ok.id = e.cust_id;
        ok.item_id = e.item_id;
        ok.dept_id = d->id;
        ok.seq = e.buy_seq;

        c->has_last_reply = true;
        c->last_buy_seq = e.buy_seq;
        c->last_buy_reply = ok;
        send_udp_packet(sock_fd, &ok, &c->addr);

        broadcast_event(false, "Покупатель %d покупает товар %d в отделе %d.\n",
                        e.cust_id, e.item_id, d->id);
    }

    dispatch_next_for_dept(d);
    if (!d->has_serving) {
        d->is_sleeping = true;
        broadcast_event(false, "Продавец отдела %d засыпает из-за отсутствия покупателей.\n", d->id);
    }

    pthread_mutex_unlock(&shop_mutex);
}

static void on_reg_cust(const Packet *pkt, const struct sockaddr_in *src) {
    int64_t now = now_ms();
    pthread_mutex_lock(&shop_mutex);

    int existing = find_customer_by_addr(src);
    if (existing != -1) {
        customers[existing].last_seen = now;
        Packet ok;
        memset(&ok, 0, sizeof(ok));
        ok.type = MSG_REG_OK;
        send_udp_packet(sock_fd, &ok, src);
        pthread_mutex_unlock(&shop_mutex);
        return;
    }

    if (doors_closed || !server_running) {
        Packet closed;
        memset(&closed, 0, sizeof(closed));
        closed.type = MSG_CLOSED;
        send_udp_packet(sock_fd, &closed, src);
        broadcast_event(true, "Покупатель %d пришел после закрытия дверей и разворачивается.\n", pkt->id);
        pthread_mutex_unlock(&shop_mutex);
        return;
    }

    int slot = -1;
    for (int i = 0; i < MAX_CUSTOMERS; i++) {
        if (!customers[i].active) {
            slot = i;
            break;
        }
    }
    if (slot == -1) {
        pthread_mutex_unlock(&shop_mutex);
        Packet err;
        memset(&err, 0, sizeof(err));
        err.type = MSG_ERROR;
        snprintf(err.text, MAX_TEXT, "Достигнут лимит покупателей в магазине.\n");
        send_udp_packet(sock_fd, &err, src);
        return;
    }

    Customer *c = &customers[slot];
    memset(c, 0, sizeof(Customer));
    c->active = true;
    c->id = pkt->id;
    c->session_id = next_session_id++;
    c->addr = *src;
    c->last_seen = now;
    c->waiting_dept_idx = -1;
    active_customers++;

    Packet ok;
    memset(&ok, 0, sizeof(ok));
    ok.type = MSG_REG_OK;
    send_udp_packet(sock_fd, &ok, src);

    char list_str[128] = "[";
    size_t pos = 1;
    int item_cnt = (pkt->count < 0) ? 0 : ((pkt->count > MAX_ITEMS) ? MAX_ITEMS : pkt->count);
    for (int i = 0; i < item_cnt; i++) {
        int n = snprintf(list_str + pos, sizeof(list_str) - pos, "%s%d",
                         (i > 0) ? ", " : "", pkt->items[i]);
        if (n < 0 || pos + (size_t)n >= sizeof(list_str) - 2) break;
        pos += (size_t)n;
    }
    list_str[pos++] = ']';
    list_str[pos] = '\0';

    broadcast_event(true, "Покупатель %d вошел в магазин. Список покупок: %s.\n", c->id, list_str);
    pthread_mutex_unlock(&shop_mutex);
}

static void on_buy_req(const Packet *pkt, const struct sockaddr_in *src) {
    int64_t now = now_ms();
    pthread_mutex_lock(&shop_mutex);

    int slot = find_customer_by_addr(src);
    if (slot == -1) {
        pthread_mutex_unlock(&shop_mutex);
        return;
    }

    Customer *c = &customers[slot];
    c->last_seen = now;

    // Защита от дубликата UDP-пакета: возвращаем кэшированный ответ для того же seq
    if (c->has_last_reply && c->last_buy_seq == pkt->seq) {
        send_udp_packet(sock_fd, &c->last_buy_reply, src);
        pthread_mutex_unlock(&shop_mutex);
        return;
    }
    if (c->waiting_dept_idx != -1) {
        pthread_mutex_unlock(&shop_mutex);
        return;
    }

    int dept_idx = find_dept_idx_for_item(pkt->item_id);
    if (dept_idx == -1) {
        Packet nf;
        memset(&nf, 0, sizeof(nf));
        nf.type = MSG_ITEM_NOT_FOUND;
        nf.id = c->id;
        nf.item_id = pkt->item_id;
        nf.seq = pkt->seq;
        c->has_last_reply = true;
        c->last_buy_seq = pkt->seq;
        c->last_buy_reply = nf;
        send_udp_packet(sock_fd, &nf, src);
        broadcast_event(false, "Покупатель %d не нашел товар %d в магазине.\n", c->id, pkt->item_id);
        pthread_mutex_unlock(&shop_mutex);
        return;
    }

    Department *d = &depts[dept_idx];
    QueueEntry e;
    e.cust_id = c->id;
    e.cust_slot = slot;
    e.cust_session = c->session_id;
    e.item_id = pkt->item_id;
    e.buy_seq = pkt->seq;

    if (!enqueue_back(d, e)) {
        Packet err;
        memset(&err, 0, sizeof(err));
        err.type = MSG_ERROR;
        snprintf(err.text, MAX_TEXT, "Очередь в отдел %d переполнена.\n", d->id);
        send_udp_packet(sock_fd, &err, src);
        pthread_mutex_unlock(&shop_mutex);
        return;
    }

    c->waiting_dept_idx = dept_idx;
    broadcast_event(false, "Покупатель %d направляется в отдел %d за товаром %d и встает в очередь (в очереди: %d).\n",
                    c->id, d->id, pkt->item_id, d->queue_size);

    if (d->online && d->is_sleeping) {
        d->is_sleeping = false;
        broadcast_event(false, "Продавец отдела %d просыпается!\n", d->id);
    } else if (!d->online) {
        broadcast_event(false, "Отдел %d временно без продавца — покупатель %d ждет его возвращения.\n",
                        d->id, c->id);
    }

    dispatch_next_for_dept(d);
    pthread_mutex_unlock(&shop_mutex);
}

static void on_cust_leave(const struct sockaddr_in *src) {
    pthread_mutex_lock(&shop_mutex);
    int slot = find_customer_by_addr(src);
    if (slot != -1) {
        int cust_id = customers[slot].id;
        customers[slot].active = false;
        customers[slot].waiting_dept_idx = -1;
        active_customers--;
        broadcast_event(true, "Покупатель %d завершил список покупок и покинул магазин.\n", cust_id);
    }
    pthread_mutex_unlock(&shop_mutex);
}

static void on_heartbeat(const Packet *pkt, const struct sockaddr_in *src) {
    int64_t now = now_ms();
    if (pkt->value == ROLE_OBSERVER) {
        pthread_mutex_lock(&obs_mutex);
        for (int i = 0; i < MAX_OBSERVERS; i++) {
            if (observers[i].active && addr_equal(&observers[i].addr, src)) {
                observers[i].last_seen = now;
                break;
            }
        }
        pthread_mutex_unlock(&obs_mutex);
        return;
    }

    pthread_mutex_lock(&shop_mutex);
    if (pkt->value == ROLE_DEPT) {
        int idx = find_dept_idx_by_addr(src);
        if (idx != -1) depts[idx].last_seen = now;
    } else if (pkt->value == ROLE_CUST) {
        int slot = find_customer_by_addr(src);
        if (slot != -1) customers[slot].last_seen = now;
    }
    pthread_mutex_unlock(&shop_mutex);
}

static void on_bye(const Packet *pkt, const struct sockaddr_in *src) {
    if (pkt->value == ROLE_OBSERVER) {
        pthread_mutex_lock(&obs_mutex);
        bool removed = false;
        for (int i = 0; i < MAX_OBSERVERS; i++) {
            if (observers[i].active && addr_equal(&observers[i].addr, src)) {
                observers[i].active = false;
                removed = true;
                break;
            }
        }
        int obs_count = count_active_observers_locked();
        pthread_mutex_unlock(&obs_mutex);
        if (removed) {
            fd_printf(STDOUT_FILENO, "[Сервер] Наблюдатель отключился (активных: %d).\n", obs_count);
        }
        return;
    }

    pthread_mutex_lock(&shop_mutex);
    if (pkt->value == ROLE_DEPT) {
        int idx = find_dept_idx_by_addr(src);
        if (idx != -1) mark_dept_offline(&depts[idx], false);
    } else if (pkt->value == ROLE_CUST) {
        int slot = find_customer_by_addr(src);
        if (slot != -1) mark_customer_offline(slot, false);
    }
    pthread_mutex_unlock(&shop_mutex);
}

// Сторожевой поток: контроль рабочего дня и heartbeat-таймаутов всех UDP-клиентов
static void *watchdog_worker(void *arg) {
    (void)arg;
    while (server_running) {
        msleep(200);
        if (!server_running) break;

        int64_t now = now_ms();

        // Проверка таймаутов отделов, покупателей и рабочего дня
        pthread_mutex_lock(&shop_mutex);
        for (int i = 0; i < num_depts; i++) {
            if (depts[i].online && (now - depts[i].last_seen) > CLIENT_TIMEOUT_MS) {
                mark_dept_offline(&depts[i], true);
            } else if (depts[i].online && depts[i].has_serving &&
                       (now - depts[i].serve_sent_ms) >= (int64_t)depts[i].service_ms + 1000LL) {
                Packet req;
                memset(&req, 0, sizeof(req));
                req.type = MSG_SERVE_REQ;
                req.id = depts[i].serving.cust_id;
                req.item_id = depts[i].serving.item_id;
                req.dept_id = depts[i].id;
                req.seq = depts[i].serve_seq;
                send_udp_packet(sock_fd, &req, &depts[i].addr);
                depts[i].serve_sent_ms = now;
            }
        }
        for (int i = 0; i < MAX_CUSTOMERS; i++) {
            if (customers[i].active && (now - customers[i].last_seen) > CLIENT_TIMEOUT_MS) {
                mark_customer_offline(i, true);
            }
        }

        if (workday_sec > 0) {
            if (!doors_closed && (now - start_time_ms) >= (int64_t)workday_sec * 1000LL) {
                doors_closed = true;
                broadcast_event(true, ">>> Время вышло: магазин закрывает двери на вход!\n");
            }
            if (doors_closed && active_customers == 0) {
                broadcast_event(true, "Все покупатели обслужены. Магазин закрыт.\n");
                server_running = 0;
            }
        }
        pthread_mutex_unlock(&shop_mutex);

        // Проверка таймаутов наблюдателей
        pthread_mutex_lock(&obs_mutex);
        int dropped_obs = 0;
        for (int i = 0; i < MAX_OBSERVERS; i++) {
            if (observers[i].active && (now - observers[i].last_seen) > CLIENT_TIMEOUT_MS) {
                observers[i].active = false;
                dropped_obs++;
            }
        }
        int obs_count = count_active_observers_locked();
        pthread_mutex_unlock(&obs_mutex);

        for (int i = 0; i < dropped_obs; i++) {
            fd_printf(STDOUT_FILENO, "[Сервер] Наблюдатель отключился по таймауту (активных: %d).\n", obs_count);
        }
    }
    return NULL;
}

// Каскадная рассылка MSG_SHUTDOWN всем активным UDP-клиентам при остановке сервера
static void notify_all_shutdown(void) {
    Packet bye;
    memset(&bye, 0, sizeof(bye));
    bye.type = MSG_SHUTDOWN;

    // Отправляем дважды с паузой 30 мс для надежности поверх UDP
    for (int attempt = 0; attempt < 2; attempt++) {
        pthread_mutex_lock(&shop_mutex);
        for (int i = 0; i < num_depts; i++) {
            if (depts[i].online) {
                send_udp_packet(sock_fd, &bye, &depts[i].addr);
            }
        }
        for (int i = 0; i < MAX_CUSTOMERS; i++) {
            if (customers[i].active) {
                send_udp_packet(sock_fd, &bye, &customers[i].addr);
            }
        }
        pthread_mutex_unlock(&shop_mutex);

        pthread_mutex_lock(&obs_mutex);
        for (int i = 0; i < MAX_OBSERVERS; i++) {
            if (observers[i].active) {
                send_udp_packet(sock_fd, &bye, &observers[i].addr);
            }
        }
        pthread_mutex_unlock(&obs_mutex);

        if (attempt == 0) msleep(30);
    }
}

int main(int argc, char *argv[]) {
    if (argc < 3) {
        fd_printf(STDERR_FILENO, "Использование: %s <ip> <port> [workday_sec]\n", argv[0]);
        fd_printf(STDERR_FILENO, "Пример:        %s 0.0.0.0 8080 0   (0 = работа до Ctrl+C)\n", argv[0]);
        return 1;
    }

    const char *bind_ip = argv[1];
    int port = atoi(argv[2]);
    workday_sec = (argc >= 4) ? atoi(argv[3]) : 0;

    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    log_fd = open("sim_log.txt", O_CREAT | O_WRONLY | O_TRUNC, 0644);

    sock_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock_fd < 0) {
        perror("socket");
        return 1;
    }

    int opt = 1;
    setsockopt(sock_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, bind_ip, &addr.sin_addr) <= 0) {
        fd_printf(STDERR_FILENO, "Ошибка: некорректный IP-адрес '%s'\n", bind_ip);
        close(sock_fd);
        return 1;
    }

    if (bind(sock_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(sock_fd);
        return 1;
    }

    start_time_ms = now_ms();
    broadcast_event(true, "=== UDP-сервер магазина запущен на %s:%d (лимит дня: %s) ===\n",
                    bind_ip, port, (workday_sec > 0) ? "по таймеру" : "до Ctrl+C");

    pthread_t watchdog_tid;
    if (pthread_create(&watchdog_tid, NULL, watchdog_worker, NULL) != 0) {
        perror("pthread_create");
        close(sock_fd);
        if (log_fd != -1) close(log_fd);
        return 1;
    }

    // Основной асинхронный цикл приема UDP-дейтаграмм
    while (server_running) {
        struct pollfd pfd = { .fd = sock_fd, .events = POLLIN };
        int rc = poll(&pfd, 1, 100);
        if (rc < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (rc == 0) continue;

        if (pfd.revents & POLLIN) {
            Packet pkt;
            struct sockaddr_in src;
            int res = recv_udp_packet(sock_fd, &pkt, &src);
            if (res != 1) continue;

            switch (pkt.type) {
                case MSG_REG_OBSERVER: on_reg_observer(&src); break;
                case MSG_REG_DEPT:     on_reg_dept(&pkt, &src); break;
                case MSG_SERVE_DONE:   on_serve_done(&pkt, &src); break;
                case MSG_REG_CUST:     on_reg_cust(&pkt, &src); break;
                case MSG_BUY_REQ:      on_buy_req(&pkt, &src); break;
                case MSG_CUST_LEAVE:   on_cust_leave(&src); break;
                case MSG_HEARTBEAT:    on_heartbeat(&pkt, &src); break;
                case MSG_BYE:          on_bye(&pkt, &src); break;
                default: break;
            }
        }
    }

    broadcast_event(true, ">>> Сервер завершает работу и отключает всех клиентов...\n");
    notify_all_shutdown();

    pthread_join(watchdog_tid, NULL);

    close(sock_fd);
    if (log_fd != -1) close(log_fd);
    fd_printf(STDOUT_FILENO, "=== UDP-сервер корректно остановлен. ===\n");
    return 0;
}