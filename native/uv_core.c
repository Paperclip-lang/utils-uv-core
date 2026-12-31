#include <limits.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include <uv.h>
#include "paper_external.h"

#if defined(PAPER_UV_STATIC)
#define UV_CORE_API
#elif defined(_WIN32)
#define UV_CORE_API __declspec(dllexport)
#else
#define UV_CORE_API __attribute__((visibility("default")))
#endif

#define BUFFER_SIZE (16 * 1024)
#define SOCKET_LIMIT 128

enum EventKind { EVENT_NONE, EVENT_ACCEPT, EVENT_DATA, EVENT_WRITTEN, EVENT_END, EVENT_ERROR };
enum SocketState { IDLE, LISTENER, READING, STAGING, WRITING, TERMINAL };

typedef struct Context Context;
typedef struct Socket Socket;
typedef struct Event Event;
typedef struct Operation Operation;

struct Event {
    Event *next;
    enum EventKind kind;
    int32_t handle;
    int32_t source;
    int32_t status;
    int32_t size;
    const char *bytes;
};

struct Socket {
    uv_tcp_t tcp;
    uv_write_t write;
    Context *context;
    Socket *next;
    Event event;
    Operation *waiter;
    int32_t listener;
    int32_t id;
    enum SocketState state;
    int32_t write_size;
    int32_t staged;
    int read_interrupted;
    char bytes[BUFFER_SIZE];
};

struct Context {
    uv_loop_t loop;
    Context *next;
    int32_t id;
    Socket *sockets;
    int32_t socket_count;
    Event *event_head;
    Event *event_tail;
    int32_t event_socket;
    int32_t event_status;
    int32_t event_size;
    char event_bytes[BUFFER_SIZE];
    char listen_host[254];
    size_t listen_host_length;
    PaperExternalDriver driver;
    uv_timer_t deadline;
    uv_async_t wake;
    int driver_status;
    int deadline_initialized;
    int wake_initialized;
    int closing;
    size_t pending;
    size_t closed_waiters;
    size_t operation_refs;
};

struct Operation {
    PaperExternalOperation external;
    Context *context;
    Socket *socket;
    enum EventKind expected;
    Event result;
    char bytes[BUFFER_SIZE];
};

/* Libuv handles belong to the thread that drives their loop. IDs are unique
 * across threads, so a foreign or closed handle cannot resolve to a new one. */
static _Thread_local Context *contexts;
static atomic_uint_fast64_t next_id = 1;

static int32_t allocate_id(void) {
    uint_fast64_t id = atomic_fetch_add_explicit(&next_id, 1, memory_order_relaxed);
    return id <= INT32_MAX ? (int32_t) id : UV_ENOSPC;
}

static Context *find_context(int32_t id) {
    for (Context *context = contexts; context; context = context->next) {
        if (context->id == id) return context;
    }
    return NULL;
}

static Socket *find_socket(Context *context, int32_t id) {
    if (!context) return NULL;
    for (Socket *socket = context->sockets; socket; socket = socket->next) {
        if (socket->id == id && !uv_is_closing((uv_handle_t *) &socket->tcp)) return socket;
    }
    return NULL;
}

static void queue_event(Context *context, Event *event, enum EventKind kind,
                        int32_t handle, int32_t source, int32_t status, const char *bytes, int32_t size) {
    if (event->kind) return;
    event->kind = kind;
    event->handle = handle;
    event->source = source;
    event->status = status;
    event->bytes = bytes;
    event->size = size;
    if (context->event_tail) context->event_tail->next = event;
    else context->event_head = event;
    context->event_tail = event;
}

static void remove_event(Context *context, Event *event) {
    if (!event->kind) return;
    Event *previous = NULL;
    for (Event *entry = context->event_head; entry; entry = entry->next) {
        if (entry == event) {
            if (previous) previous->next = entry->next;
            else context->event_head = entry->next;
            if (context->event_tail == entry) context->event_tail = previous;
            break;
        }
        previous = entry;
    }
    event->kind = EVENT_NONE;
    event->next = NULL;
}

static void tcp_event(Socket *socket, enum EventKind kind, int32_t status, int32_t size) {
    int32_t source = kind == EVENT_ACCEPT ? socket->listener : socket->id;
    queue_event(socket->context, &socket->event, kind, socket->id, source, status, socket->bytes, size);
}

static int new_socket(Context *context, Socket **out) {
    int32_t id = allocate_id();
    if (id < 0) return id;
    Socket *socket = calloc(1, sizeof(*socket));
    if (!socket) return UV_ENOMEM;
    int status = uv_tcp_init(&context->loop, &socket->tcp);
    if (status < 0) {
        free(socket);
        return status;
    }
    socket->id = id;
    socket->context = context;
    socket->tcp.data = socket;
    socket->next = context->sockets;
    context->sockets = socket;
    context->socket_count++;
    *out = socket;
    return 0;
}

static void on_close(uv_handle_t *handle) {
    Socket *socket = handle->data;
    Context *context = socket->context;
    Socket **link = &context->sockets;
    while (*link != socket) link = &(*link)->next;
    *link = socket->next;
    context->socket_count--;
    free(socket);
}

static void close_socket(Socket *socket) {
    if (socket->state == LISTENER) {
        for (Socket *client = socket->context->sockets; client; client = client->next) {
            if (client->listener == socket->id && client->event.kind == EVENT_ACCEPT) close_socket(client);
        }
    }
    if (socket->waiter) {
        socket->context->closed_waiters++;
        socket->waiter->socket = NULL;
        socket->waiter->result.kind = EVENT_ERROR;
        socket->waiter->result.status = UV_ECANCELED;
        socket->waiter = NULL;
    }
    remove_event(socket->context, &socket->event);
    uv_close((uv_handle_t *) &socket->tcp, on_close);
}

static void on_connection(uv_stream_t *stream, int status) {
    Socket *listener = stream->data;
    Context *context = listener->context;
    Socket *client = NULL;
    if (status == 0) status = new_socket(context, &client);
    if (status == 0) status = uv_accept(stream, (uv_stream_t *) &client->tcp);
    if (status < 0) {
        if (client) close_socket(client);
        tcp_event(listener, EVENT_ERROR, status, 0);
    } else if (context->socket_count > SOCKET_LIMIT) {
        close_socket(client);
    } else {
        client->listener = listener->id;
        tcp_event(client, EVENT_ACCEPT, 0, 0);
    }
}

static void on_alloc(uv_handle_t *handle, size_t suggested, uv_buf_t *buffer) {
    (void) suggested;
    Socket *socket = handle->data;
    *buffer = uv_buf_init(socket->bytes, BUFFER_SIZE);
}

static void on_read(uv_stream_t *stream, ssize_t count, const uv_buf_t *buffer) {
    (void) buffer;
    if (!count) return;
    Socket *socket = stream->data;
    uv_read_stop(stream);
    if (count > 0) {
        socket->state = IDLE;
        tcp_event(socket, EVENT_DATA, 0, (int32_t) count);
    } else {
        socket->state = TERMINAL;
        if (count == UV_EOF) tcp_event(socket, EVENT_END, 0, 0);
        else tcp_event(socket, EVENT_ERROR, (int32_t) count, 0);
    }
}

static void on_write(uv_write_t *request, int status) {
    Socket *socket = request->data;
    if (uv_is_closing((uv_handle_t *) &socket->tcp)) return;
    socket->state = status < 0 ? TERMINAL : IDLE;
    tcp_event(socket, status < 0 ? EVENT_ERROR : EVENT_WRITTEN, status, 0);
}

UV_CORE_API int32_t paper_uv_context_create(void) {
    int32_t id = allocate_id();
    if (id < 0) return id;
    Context *context = calloc(1, sizeof(*context));
    if (!context) return UV_ENOMEM;
    int status = uv_loop_init(&context->loop);
    if (status < 0) {
        free(context);
        return status;
    }
    context->id = id;
    context->next = contexts;
    contexts = context;
    return id;
}

UV_CORE_API int32_t paper_uv_context_close(int32_t id) {
    Context **link = &contexts;
    while (*link && (*link)->id != id) link = &(*link)->next;
    Context *context = *link;
    if (!context) return 0;
    for (Socket *socket = context->sockets; socket; socket = socket->next) {
        if (!uv_is_closing((uv_handle_t *) &socket->tcp)) close_socket(socket);
    }
    if (context->deadline_initialized) uv_close((uv_handle_t *) &context->deadline, NULL);
    if (context->wake_initialized) uv_close((uv_handle_t *) &context->wake, NULL);
    uv_run(&context->loop, UV_RUN_DEFAULT);
    int status = uv_loop_close(&context->loop);
    if (status < 0) return status;
    *link = context->next;
    context->closing = 1;
    if (!context->operation_refs) free(context);
    return 0;
}

UV_CORE_API int32_t paper_uv_run(int32_t id, int32_t wait) {
    Context *context = find_context(id);
    if (!context) return UV_EBADF;
    if (context->pending) return UV_EBUSY;
    int active = uv_run(&context->loop, wait && !context->event_head ? UV_RUN_ONCE : UV_RUN_NOWAIT);
    return active || context->event_head;
}

UV_CORE_API int32_t paper_uv_next(int32_t id) {
    Context *context = find_context(id);
    if (!context) return UV_EBADF;
    if (context->pending) return UV_EBUSY;
    Event *event = context->event_head;
    if (!event) return 0;
    int32_t kind = event->kind;
    context->event_socket = event->handle;
    context->event_status = event->status;
    context->event_size = event->size;
    if (event->size) memcpy(context->event_bytes, event->bytes, (size_t) event->size);
    remove_event(context, event);
    return kind;
}

UV_CORE_API int32_t paper_uv_event_socket(int32_t id) {
    Context *context = find_context(id);
    return context ? context->event_socket : UV_EBADF;
}

UV_CORE_API int32_t paper_uv_event_status(int32_t id) {
    Context *context = find_context(id);
    return context ? context->event_status : UV_EBADF;
}

UV_CORE_API int32_t paper_uv_event_size(int32_t id) {
    Context *context = find_context(id);
    return context ? context->event_size : UV_EBADF;
}

UV_CORE_API uint8_t paper_uv_event_byte(int32_t id, int32_t offset) {
    Context *context = find_context(id);
    if (!context || offset < 0 || offset >= context->event_size) return 0;
    return (uint8_t) context->event_bytes[offset];
}

static int32_t listen_address(Context *context, const struct sockaddr *address) {
    if (context->socket_count >= SOCKET_LIMIT) return UV_ENOSPC;
    Socket *socket = NULL;
    int status = new_socket(context, &socket);
    if (status < 0) return status;
    socket->state = LISTENER;
    status = uv_tcp_bind(&socket->tcp, address, 0);
    if (status == 0) status = uv_listen((uv_stream_t *) &socket->tcp, 128, on_connection);
    if (status < 0) {
        close_socket(socket);
        return status;
    }
    return socket->id;
}

UV_CORE_API int32_t paper_uv_tcp_listen(int32_t id, uint16_t port) {
    Context *context = find_context(id);
    if (!context) return UV_EBADF;
    struct sockaddr_in address;
    int status = uv_ip4_addr("127.0.0.1", port, &address);
    if (status < 0) return status;
    return listen_address(context, (const struct sockaddr *) &address);
}

UV_CORE_API int32_t paper_uv_tcp_host_start(int32_t id) {
    Context *context = find_context(id);
    if (!context) return UV_EBADF;
    context->listen_host_length = 0;
    return 0;
}

UV_CORE_API int32_t paper_uv_tcp_host_byte(int32_t id, uint8_t byte) {
    Context *context = find_context(id);
    if (!context) return UV_EBADF;
    if (byte <= 32 || byte >= 127 || context->listen_host_length >= sizeof(context->listen_host) - 1) {
        return UV_EINVAL;
    }
    context->listen_host[context->listen_host_length++] = (char) byte;
    return 0;
}

UV_CORE_API int32_t paper_uv_tcp_listen_host(int32_t id, uint16_t port) {
    Context *context = find_context(id);
    if (!context) return UV_EBADF;
    if (!context->listen_host_length) return UV_EINVAL;
    context->listen_host[context->listen_host_length] = '\0';
    context->listen_host_length = 0;
    const char *host = context->listen_host;
    struct sockaddr_in ipv4;
    struct sockaddr_in6 ipv6;
    if (uv_ip4_addr(host, port, &ipv4) == 0) {
        return listen_address(context, (const struct sockaddr *) &ipv4);
    }
    if (uv_ip6_addr(host, port, &ipv6) == 0) {
        return listen_address(context, (const struct sockaddr *) &ipv6);
    }

    struct addrinfo hints = {0};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    uv_getaddrinfo_t lookup;
    int status = uv_getaddrinfo(&context->loop, &lookup, NULL, host, NULL, &hints);
    if (status < 0) return status;
    status = UV_EADDRNOTAVAIL;
    for (const struct addrinfo *address = lookup.addrinfo; address; address = address->ai_next) {
        if (address->ai_family == AF_INET) {
            memcpy(&ipv4, address->ai_addr, sizeof(ipv4));
            ipv4.sin_port = htons(port);
            status = listen_address(context, (const struct sockaddr *) &ipv4);
        } else if (address->ai_family == AF_INET6) {
            memcpy(&ipv6, address->ai_addr, sizeof(ipv6));
            ipv6.sin6_port = htons(port);
            status = listen_address(context, (const struct sockaddr *) &ipv6);
        }
        if (status > 0) break;
    }
    uv_freeaddrinfo(lookup.addrinfo);
    return status;
}

UV_CORE_API int32_t paper_uv_tcp_port(int32_t id, int32_t handle) {
    Socket *socket = find_socket(find_context(id), handle);
    if (!socket || socket->state != LISTENER) return UV_EBADF;
    struct sockaddr_storage address;
    int length = sizeof(address);
    int status = uv_tcp_getsockname(&socket->tcp, (struct sockaddr *) &address, &length);
    if (status < 0) return status;
    if (address.ss_family == AF_INET) return ntohs(((const struct sockaddr_in *) &address)->sin_port);
    if (address.ss_family == AF_INET6) return ntohs(((const struct sockaddr_in6 *) &address)->sin6_port);
    return UV_EAFNOSUPPORT;
}

UV_CORE_API int32_t paper_uv_tcp_read(int32_t id, int32_t handle) {
    Socket *socket = find_socket(find_context(id), handle);
    if (!socket) return UV_EBADF;
    if (socket->state != IDLE || socket->event.kind) return UV_EBUSY;
    if (socket->read_interrupted) {
        socket->read_interrupted = 0;
        return UV_ETIMEDOUT;
    }
    int status = uv_read_start((uv_stream_t *) &socket->tcp, on_alloc, on_read);
    if (status == 0) socket->state = READING;
    return status;
}

UV_CORE_API int32_t paper_uv_tcp_interrupt_read(int32_t id, int32_t handle) {
    Socket *socket = find_socket(find_context(id), handle);
    if (!socket) return UV_EBADF;
    if (socket->state != READING) {
        socket->read_interrupted = 1;
        return 0;
    }
    int status = uv_read_stop((uv_stream_t *) &socket->tcp);
    if (status < 0) return status;
    socket->state = IDLE;
    tcp_event(socket, EVENT_ERROR, UV_ETIMEDOUT, 0);
    return 0;
}

UV_CORE_API int32_t paper_uv_tcp_write_begin(int32_t id, int32_t handle, uint64_t size) {
    Socket *socket = find_socket(find_context(id), handle);
    if (!socket) return UV_EBADF;
    if (socket->state != IDLE || socket->event.kind) return UV_EBUSY;
    if (!size || size > BUFFER_SIZE) return UV_EINVAL;
    socket->write_size = (int32_t) size;
    socket->staged = 0;
    socket->state = STAGING;
    return 0;
}

UV_CORE_API void paper_uv_tcp_write_byte(int32_t id, int32_t handle, uint8_t byte) {
    Socket *socket = find_socket(find_context(id), handle);
    if (!socket || socket->state != STAGING || socket->staged == socket->write_size) return;
    socket->bytes[socket->staged++] = (char) byte;
}

UV_CORE_API int32_t paper_uv_tcp_write_end(int32_t id, int32_t handle) {
    Socket *socket = find_socket(find_context(id), handle);
    if (!socket) return UV_EBADF;
    if (socket->state != STAGING) return UV_EBUSY;
    socket->state = IDLE;
    if (socket->staged != socket->write_size) return UV_EINVAL;
    uv_buf_t buffer = uv_buf_init(socket->bytes, (unsigned int) socket->write_size);
    socket->write.data = socket;
    int status = uv_write(&socket->write, (uv_stream_t *) &socket->tcp, &buffer, 1, on_write);
    if (status == 0) socket->state = WRITING;
    return status;
}

UV_CORE_API int32_t paper_uv_tcp_close(int32_t id, int32_t handle) {
    Socket *socket = find_socket(find_context(id), handle);
    if (!socket) return UV_EBADF;
    close_socket(socket);
    return 0;
}

static void deadline_reached(uv_timer_t *timer) { (void) timer; }
static void wake_received(uv_async_t *wake) { (void) wake; }

static int matches_waiter(const Event *event, const Operation *operation) {
    return event->source == operation->socket->id &&
           (event->kind == operation->expected || event->kind == EVENT_ERROR || event->kind == EVENT_END);
}

static int has_ready_waiter(Context *context) {
    if (context->closed_waiters) return 1;
    for (const Event *event = context->event_head; event; event = event->next) {
        Socket *socket = find_socket(context, event->source);
        if (socket && socket->waiter && matches_waiter(event, socket->waiter)) return 1;
    }
    return 0;
}

static void drive(void *state, uint64_t timeout) {
    Context *context = state;
    if (context->closing) return;
    if (!timeout) {
        uv_run(&context->loop, UV_RUN_NOWAIT);
        return;
    }
    // A nonblocking executor turn may already have queued a completion.
    // Sleep only if the queued events cannot satisfy an awaiting operation.
    if (has_ready_waiter(context)) return;
    if (timeout != UINT64_MAX) {
        uint64_t milliseconds = timeout / 1000000 + (timeout % 1000000 != 0);
        uv_update_time(&context->loop);
        uv_timer_start(&context->deadline, deadline_reached, milliseconds, 0);
    }
    uv_run(&context->loop, UV_RUN_ONCE);
    if (timeout != UINT64_MAX) uv_timer_stop(&context->deadline);
}

static void wake_driver(void *state) {
    Context *context = state;
    if (!context->closing) uv_async_send(&context->wake);
}

static int initialize_driver(Context *context) {
    if (context->wake_initialized || context->driver_status < 0) return context->driver_status;
    int status = uv_timer_init(&context->loop, &context->deadline);
    if (status == 0) {
        context->deadline_initialized = 1;
        status = uv_async_init(&context->loop, &context->wake, wake_received);
    }
    if (status == 0) {
        context->wake_initialized = 1;
        uv_unref((uv_handle_t *) &context->wake);
        context->driver = (PaperExternalDriver){context, drive, wake_driver};
    }
    context->driver_status = status;
    return status;
}

static void release_operation(Operation *operation, int abandoned) {
    Context *context = operation->context;
    if (context) {
        if (abandoned && operation->result.kind == EVENT_ACCEPT && !context->closing) {
            Socket *client = find_socket(context, operation->result.handle);
            if (client) close_socket(client);
        }
        if (--context->operation_refs == 0 && context->closing) free(context);
    }
    free(operation);
}

static void drop_operation_result(void *result) {
    release_operation((Operation *) *(uintptr_t *) result, 1);
}

static int step_operation(PaperExternalOperation *external, int cancel, uintptr_t *result) {
    Operation *operation = (Operation *) external;
    Socket *socket = operation->socket;
    Context *context = operation->context;
    if (!cancel && socket) {
        Event *event = context->event_head;
        while (event && !matches_waiter(event, operation)) event = event->next;
        if (!event) return 0;
        operation->result = *event;
        if (event->size) memcpy(operation->bytes, event->bytes, (size_t) event->size);
        remove_event(context, event);
    }
    if (socket) {
        socket->waiter = NULL;
        if (cancel && operation->expected != EVENT_ACCEPT) close_socket(socket);
    }
    operation->socket = NULL;
    if (context) {
        context->pending--;
        if (!socket) context->closed_waiters--;
    }
    if (cancel) release_operation(operation, 1);
    else *result = (uintptr_t) operation;
    return 1;
}

UV_CORE_API uintptr_t paper_uv_submit(int32_t id, int32_t handle, int32_t kind, int32_t status) {
    Operation *operation = calloc(1, sizeof(*operation));
    if (!operation) return 0;
    operation->external.step = step_operation;
    operation->external.drop_result = drop_operation_result;
    operation->result.handle = handle;
    Context *context = find_context(id);
    Socket *socket = find_socket(context, handle);
    int submitted_write = kind == EVENT_WRITTEN && status >= 0;
    if (status >= 0) {
        if (!socket) status = UV_EBADF;
        else if (socket->waiter) status = UV_EBUSY;
        else if ((kind == EVENT_ACCEPT && socket->state != LISTENER) ||
                 (kind == EVENT_WRITTEN && socket->state != WRITING)) status = UV_EINVAL;
        else if (kind != EVENT_ACCEPT && kind != EVENT_DATA && kind != EVENT_WRITTEN) status = UV_EINVAL;
        else status = initialize_driver(context);
        if (status == 0 && kind == EVENT_DATA) status = paper_uv_tcp_read(id, handle);
    }
    if (status < 0) {
        if (submitted_write && socket && !socket->waiter && socket->state == WRITING) close_socket(socket);
        operation->result.kind = EVENT_ERROR;
        operation->result.status = status;
    } else {
        operation->expected = kind;
        operation->external.driver = &context->driver;
        operation->context = context;
        operation->socket = socket;
        socket->waiter = operation;
        context->pending++;
        context->operation_refs++;
    }
    return (uintptr_t) operation;
}

UV_CORE_API int32_t paper_uv_result_field(uintptr_t result, int32_t field) {
    const Operation *operation = (const Operation *) result;
    if (field == 0) return operation->result.kind;
    if (field == 1) return operation->result.handle;
    if (field == 2) return operation->result.status;
    return operation->result.size;
}

UV_CORE_API uint8_t paper_uv_result_byte(uintptr_t result, int32_t offset) {
    const Operation *operation = (const Operation *) result;
    if (offset < 0 || offset >= operation->result.size) return 0;
    return (uint8_t) operation->bytes[offset];
}

UV_CORE_API void paper_uv_result_release(uintptr_t result) {
    release_operation((Operation *) result, 0);
}
