/*
 * Copyright 2008-2026 Aerospike, Inc.
 *
 * Portions may be licensed to Aerospike, Inc. under one or more contributor
 * license agreements.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
#pragma once

#include <aerospike/as_admin.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_listener.h>
#include <aerospike/as_queue.h>
#include <aerospike/as_proto.h>
#include <aerospike/as_socket.h>
#include <citrusleaf/cf_clock.h>
#include <citrusleaf/cf_ll.h>
#include <pthread.h>

#if defined(AS_USE_LIBEV)
#include <ev.h>
#elif defined(AS_USE_LIBUV)
#include <uv.h>
struct as_uv_tls;
#elif defined(AS_USE_LIBEVENT)
#include <event2/event.h>
#else
#endif

#ifdef __cplusplus
extern "C" {
#endif

//---------------------------------
// Types
//---------------------------------

#define AS_ASYNC_STATE_UNREGISTERED 0
#define AS_ASYNC_STATE_REGISTERED 1
#define AS_ASYNC_STATE_DELAY_QUEUE 2
#define AS_ASYNC_STATE_CONNECT 3
#define AS_ASYNC_STATE_TLS_CONNECT 4
#define AS_ASYNC_STATE_AUTH_WRITE 5
#define AS_ASYNC_STATE_AUTH_READ_HEADER 6
#define AS_ASYNC_STATE_AUTH_READ_BODY 7
#define AS_ASYNC_STATE_COMMAND_WRITE 8
#define AS_ASYNC_STATE_COMMAND_READ_HEADER 9
#define AS_ASYNC_STATE_COMMAND_READ_BODY 10
#define AS_ASYNC_STATE_QUEUE_ERROR 11
#define AS_ASYNC_STATE_RETRY 12

#define AS_ASYNC_FLAGS_DESERIALIZE 1
#define AS_ASYNC_FLAGS_READ 2
#define AS_ASYNC_FLAGS_HAS_TIMER 4
#define AS_ASYNC_FLAGS_USING_SOCKET_TIMER 8
#define AS_ASYNC_FLAGS_EVENT_RECEIVED 16
#define AS_ASYNC_FLAGS_FREE_BUF 32
#define AS_ASYNC_FLAGS_LINEARIZE 64
#define AS_ASYNC_FLAGS_HEAP_REC 128

#define AS_ASYNC_AUTH_RETURN_CODE 1

#define AS_EVENT_CONNECTION_COMPLETE 0
#define AS_EVENT_CONNECTION_PENDING 1
#define AS_EVENT_CONNECTION_ERROR 2

#define AS_EVENT_QUEUE_INITIAL_CAPACITY 256
	
struct as_event_command;
struct as_event_executor;

typedef struct {
#if defined(AS_USE_LIBEV)
	struct ev_io watcher;
	as_socket socket;
#elif defined(AS_USE_LIBUV)
	uv_tcp_t socket;
	struct as_uv_tls* tls;
	// Reuse memory for requests, because only one request is active at a time.
	union {
		uv_connect_t connect;
		uv_write_t write;
	} req;
	uint64_t last_used;
#elif defined(AS_USE_LIBEVENT)
	struct event watcher;
	as_socket socket;
#else
#endif
	int watching;
	bool pipeline;
} as_event_connection;

typedef struct {
	as_event_connection base;
	struct as_event_command* cmd;
} as_async_connection;

typedef struct {
	as_pipe_listener listener;
	void* udata;
} as_queued_pipe_cb;

typedef void (*as_event_executable) (as_event_loop* event_loop, void* udata);
typedef bool (*as_event_parse_results_fn) (struct as_event_command* cmd);
typedef void (*as_event_executor_complete_fn) (struct as_event_executor* executor);

typedef struct as_event_command {
#if defined(AS_USE_LIBEV)
	struct ev_timer timer;
#elif defined(AS_USE_LIBUV)
	uv_timer_t timer;
#elif defined(AS_USE_LIBEVENT)
	struct event timer;
#else
#endif
	uint64_t total_deadline;
	uint32_t total_timeout;
	uint32_t connect_timeout;
	uint32_t socket_timeout;
	uint32_t timeout_delay;
	uint32_t max_retries;
	as_policy_replica replica;
	as_event_loop* event_loop;
	as_event_state* event_state;
	as_event_connection* conn;
	as_cluster* cluster;
	as_node* node;
	const char* ns;
	as_ns_metrics* metrics;
	void* partition;  // as_partition* or as_partition_shm*
	void* udata;
	as_event_parse_results_fn parse_results;
	as_pipe_listener pipe_listener;
	cf_ll_element pipe_link;
	
	uint8_t* buf;
	// See as_command.command_begin.
	uint64_t command_begin;
	// Monotonic nanoseconds at the start of the namespace latency sample.
	// AS_LATENCY_NOT_STARTED until this command records namespace metrics.
	// See as_node_add_rpc_latency().
	uint64_t rpc_begin;
	// Monotonic nanoseconds when this command started opening a new connection.
	// AS_LATENCY_NOT_STARTED when no connection-open latency is recorded.
	// See as_event_conn_begin().
	uint64_t conn_begin;
	uint32_t iteration;
	uint32_t command_sent_counter;
	uint32_t write_offset;
	uint32_t write_len;
	uint32_t read_capacity;
	uint32_t len;
	uint32_t pos;

	uint8_t type;
	uint8_t proto_type;
	uint8_t proto_type_rcv;
	uint8_t state;
	uint8_t flags;
	uint8_t replica_size;
	uint8_t replica_index;
	uint8_t replica_index_sc; // Used in batch only.

	struct as_txn* txn;
	uint8_t* ubuf; // Uncompressed send buffer. Used when compression is enabled.
	uint32_t ubuf_size;
	uint32_t bytes_in;
	uint32_t bytes_out;
	as_latency_type latency_type;
	// See as_command.metrics_sample_decision.
	bool metrics_sample_decision;
	// See as_command.metrics_whole_call.
	bool metrics_whole_call;
	// Whether a full connection pool was counted. See as_event_add_attempt_failure().
	bool metrics_pool_refused;
} as_event_command;

typedef struct {
	as_event_executable executable;
	void* udata;
} as_event_commander;

typedef struct as_event_executor {
	pthread_mutex_t lock;
	struct as_event_command** commands;
	as_event_loop* event_loop;
	as_event_executor_complete_fn complete_fn;
	void* udata;
	as_error* err;
	char* ns;
	uint64_t cluster_key;
	uint32_t max_concurrent;
	uint32_t max;
	uint32_t count;
	uint32_t queued;
	bool notify;
	bool valid;
	// User-call sampler decision. Partition retries reuse it.
	bool metrics_sample_decision;
	// Start of the user call's cluster latency sample. AS_LATENCY_NOT_STARTED when not sampled.
	// Partition retries reuse it. See as_cluster_add_call_latency().
	uint64_t metrics_call_begin;
} as_event_executor;

/**
 * @private
 * Store a sampler decision on this command. count_command is true when this
 * command is the whole user call. It increments cluster.command.count and
 * records v3 command latency. Node sub-commands pass false.
 * See as_command.metrics_sample_decision and as_command.metrics_whole_call.
 */
static inline void
as_event_command_apply_sample(as_event_command* cmd, bool sampled, bool count_command)
{
	cmd->metrics_sample_decision = sampled;
	cmd->metrics_whole_call = count_command;

	if (cmd->metrics_sample_decision && count_command) {
		as_incr_uint64(&cmd->cluster->command_count);
	}
}

/**
 * @private
 * Draw the operational sampler once for this command.
 * See as_event_command_apply_sample().
 */
static inline void
as_event_command_select_sample(as_event_command* cmd, bool count_command)
{
	bool sampled = as_cluster_sample_operational(cmd->cluster);
	as_event_command_apply_sample(cmd, sampled, count_command);
}

/**
 * @private
 * Store the sampler decision on a single-key command. batch_sampled is NULL
 * when this command is its own user call, which draws the sampler and counts
 * the command. Otherwise, it points to the user-batch decision of a single-key
 * batch fallback. See as_command_execute_key().
 */
static inline void
as_event_command_sample_key(as_event_command* cmd, const bool* batch_sampled)
{
	if (!batch_sampled) {
		as_event_command_select_sample(cmd, true);
		return;
	}

	// A single-key batch fallback already counted the batch. Record batch latency.
	if (cmd->latency_type != AS_LATENCY_TYPE_NONE) {
		cmd->latency_type = AS_LATENCY_TYPE_BATCH;
	}
	as_event_command_apply_sample(cmd, *batch_sampled, false);
}

/**
 * @private
 * Start the connection-open clock before an async connect. Same gate as the
 * sync path in as_node_create_connection(). Not sampler-gated.
 * See as_node.conn_latency.
 */
static inline void
as_event_conn_begin(as_event_command* cmd)
{
	cmd->conn_begin = AS_LATENCY_NOT_STARTED;

	if (as_cluster_operational_recording(cmd->cluster)) {
		cmd->conn_begin = cf_getns();
	}
}

/**
 * @private
 * Record the failure of this attempt once. Clears cmd->metrics so a later error
 * path for the same attempt does not count it again. as_event_command_begin()
 * sets it for the next attempt. A full connection pool counts once per command,
 * including when the error callback of a command that runs out of retries passes
 * it again. A connection that fails to open does not count. See
 * as_node_add_attempt_failure().
 */
static inline void
as_event_add_attempt_failure(as_event_command* cmd, as_status status, bool server_timeout)
{
	as_ns_metrics* metrics = cmd->metrics;
	cmd->metrics = NULL;

	if (status == AEROSPIKE_ERR_NO_MORE_CONNECTIONS) {
		if (cmd->metrics_pool_refused) {
			return;
		}
		cmd->metrics_pool_refused = true;
	}
	else if (cmd->state >= AS_ASYNC_STATE_CONNECT && cmd->state <= AS_ASYNC_STATE_AUTH_READ_BODY) {
		// The connection was still opening.
		return;
	}
	as_node_add_attempt_failure(metrics, status, server_timeout);
}

//---------------------------------
// Common Functions
//---------------------------------

/**
 * @private
 * as_event_add_attempt_failure() for an error. A timeout with an empty message,
 * or a message that starts with "Client timeout" or "Pipeline timeout", is a
 * client timeout. Any other timeout came from the server.
 */
void
as_event_add_attempt_error(as_event_command* cmd, as_error* err);

as_status
as_event_command_execute(as_event_command* cmd, as_error* err);

void
as_event_command_schedule(as_event_command* cmd);

void
as_event_set_timeout(as_event_command* cmd);

bool
as_event_connection_complete(as_event_command* cmd);

bool
as_event_proto_parse(as_event_command* cmd, as_proto* proto);

bool
as_event_proto_parse_auth(as_event_command* cmd, as_proto* proto);

bool
as_event_decompress(as_event_command* cmd);

void
as_event_process_timer(as_event_command* cmd);

void
as_event_socket_timeout(as_event_command* cmd);

void
as_event_total_timeout(as_event_command* cmd);

bool
as_event_socket_retry(as_event_command* cmd);

#if defined(AS_USE_LIBEV) || defined(AS_USE_LIBEVENT)
/**
 * @private
 * Return whether the TCP connect of a clear text command connection succeeded. If it failed, retry
 * the command or make its callback. Do not use cmd after this returns false.
 */
bool
as_event_connect_succeeded(as_event_command* cmd);
#endif

/**
 * @private
 * Count an async connection.open.failure, connection.tls.handshake.failure, or
 * connection.auth.failure from the command state. TLS and auth also count as open.
 * Other states are ignored.
 */
void
as_event_add_conn_failure(as_event_command* cmd);

/**
 * @private
 * A TLS read failed on a command connection. Retry like as_event_socket_retry() and, when the
 * command cannot be retried, make the callback with an error built from status and msg. The
 * message names the TLS alert when the server rejected the client certificate. The file descriptor
 * is passed in because the connection is freed by the retry.
 */
void
as_event_tls_read_failed(as_event_command* cmd, as_status status, const char* msg, int rv, as_socket_fd fd);

bool
as_event_command_retry(as_event_command* cmd, bool timeout);
	
void
as_event_execute_retry(as_event_command* cmd);

void
as_event_query_complete(as_event_command* cmd);

void
as_event_batch_complete(as_event_command* cmd);

void
as_event_response_complete(as_event_command* cmd);

void
as_event_executor_error(as_event_executor* executor, as_error* err, uint32_t command_count);

void
as_event_executor_cancel(as_event_executor* executor, uint32_t queued_count);

void
as_event_executor_complete(as_event_executor* executor);

void
as_event_error_callback(as_event_command* cmd, as_error* err);

void
as_event_notify_error(as_event_command* cmd, as_error* err);

void
as_event_parse_error(as_event_command* cmd, as_error* err);

void
as_event_socket_error(as_event_command* cmd, as_error* err);

void
as_event_response_error(as_event_command* cmd, as_error* err);

bool
as_event_command_parse_result(as_event_command* cmd);
	
bool
as_event_command_parse_header(as_event_command* cmd);

bool
as_event_command_parse_success_failure(as_event_command* cmd);

bool
as_event_command_parse_deadline(as_event_command* cmd);

bool
as_event_command_parse_info(as_event_command* cmd);

void
as_event_command_free(as_event_command* cmd);

// Free the row bytes by namespace of cmd if cmd is an async batch node command.
// Defined in aerospike_batch.c.
void
as_batch_async_ns_bytes_destroy(as_event_command* cmd);

void
as_event_connector_success(as_event_command* cmd);

void
as_event_create_connections(as_node* node, as_async_conn_pool* pools);

void
as_event_recover_auth(as_event_command* cmd);

//----------------------------------
// Implementation Specific Functions
//----------------------------------

bool
as_event_create_loop(as_event_loop* event_loop);

void
as_event_register_external_loop(as_event_loop* event_loop);

/**
 * Schedule execution of function on specified event loop.
 * Command is placed on event loop queue and is never executed directly.
 */
bool
as_event_execute(as_event_loop* event_loop, as_event_executable executable, void* udata);

void
as_event_command_write_start(as_event_command* cmd);

void
as_event_connect(as_event_command* cmd, as_async_conn_pool* pool);

void
as_event_node_destroy(as_node* node);

//----------------------------------
// Libev Inline Functions
//----------------------------------

#if defined(AS_USE_LIBEV)

void as_ev_timer_cb(struct ev_loop* loop, ev_timer* timer, int revents);
void as_ev_repeat_cb(struct ev_loop* loop, ev_timer* timer, int revents);

static inline bool
as_event_conn_current_trim(as_event_connection* conn, uint64_t max_socket_idle_ns)
{
	return as_socket_current_trim(conn->socket.last_used, max_socket_idle_ns);
}

static inline bool
as_event_conn_current_tran(as_event_connection* conn, uint64_t max_socket_idle_ns)
{
	return as_socket_current_tran(conn->socket.last_used, max_socket_idle_ns);
}

static inline int
as_event_conn_validate(as_event_connection* conn)
{
	// A pipeline connection can have responses pending for its readers. Bytes waiting are valid
	// for it, so TLS records must not be processed here.
	if (conn->pipeline) {
		return as_socket_validate_fd(conn->socket.fd);
	}
	return as_socket_validate(&conn->socket);
}

static inline uint8_t
as_event_conn_tls_alert(as_event_connection* conn)
{
	return conn->socket.tls_alert;
}

static inline void
as_event_close_connection(as_event_connection* conn)
{
	as_socket_close(&conn->socket);
	cf_free(conn);
}

static inline void
as_event_set_conn_last_used(as_event_connection* conn)
{
	conn->socket.last_used = cf_getns();
}

static inline void
as_event_timer_once(as_event_command* cmd, uint64_t timeout)
{
	ev_timer_init(&cmd->timer, as_ev_timer_cb, (double)timeout / 1000.0, 0.0);
	cmd->timer.data = cmd;
	ev_timer_start(cmd->event_loop->loop, &cmd->timer);
	cmd->flags |= AS_ASYNC_FLAGS_HAS_TIMER;
}

static inline void
as_event_timer_repeat(as_event_command* cmd, uint64_t repeat)
{
	ev_init(&cmd->timer, as_ev_repeat_cb);
	cmd->timer.repeat = (double)repeat / 1000.0;
	cmd->timer.data = cmd;
	ev_timer_again(cmd->event_loop->loop, &cmd->timer);
	cmd->flags |= AS_ASYNC_FLAGS_HAS_TIMER | AS_ASYNC_FLAGS_USING_SOCKET_TIMER;
}

static inline void
as_event_timer_again(as_event_command* cmd)
{
	ev_timer_again(cmd->event_loop->loop, &cmd->timer);
}

static inline void
as_event_timer_stop(as_event_command* cmd)
{
	if (cmd->flags & AS_ASYNC_FLAGS_HAS_TIMER) {
		ev_timer_stop(cmd->event_loop->loop, &cmd->timer);
	}
}

static inline void
as_event_stop_watcher(as_event_command* cmd, as_event_connection* conn)
{
	ev_io_stop(cmd->event_loop->loop, &conn->watcher);
	conn->watching = 0;
}

static inline void
as_event_stop_read(as_event_connection* conn)
{
	// This method only needed for libuv pipelined connections.
}

static inline void
as_event_command_release(as_event_command* cmd)
{
	as_event_command_free(cmd);
}

//----------------------------------
// Libuv Inline Functions
//----------------------------------

#elif defined(AS_USE_LIBUV)

void as_uv_timer_cb(uv_timer_t* timer);
void as_uv_repeat_cb(uv_timer_t* timer);
void as_event_close_connection(as_event_connection* conn);

// struct as_uv_tls is private to as_event_uv.c, so these are not inline.
int as_uv_tls_validate(as_event_connection* conn);
uint8_t as_event_conn_tls_alert(as_event_connection* conn);

static inline bool
as_event_conn_current_trim(as_event_connection* conn, uint64_t max_socket_idle_ns)
{
	return as_socket_current_trim(conn->last_used, max_socket_idle_ns);
}

static inline bool
as_event_conn_current_tran(as_event_connection* conn, uint64_t max_socket_idle_ns)
{
	return as_socket_current_tran(conn->last_used, max_socket_idle_ns);
}

static inline int
as_event_conn_validate(as_event_connection* conn)
{
	// Libuv does not have a peek function, so use fd directly.
	uv_os_fd_t fd;
	
	if (uv_fileno((uv_handle_t*)&conn->socket, &fd) == 0) {
		// A pipeline connection can have responses pending for its readers. Bytes waiting are
		// valid for it, so TLS records must not be processed here.
		if (conn->tls && !conn->pipeline) {
			return as_uv_tls_validate(conn);
		}
		return as_socket_validate_fd((as_socket_fd)fd);
	}
	return -1;
}

static inline void
as_event_set_conn_last_used(as_event_connection* conn)
{
	conn->last_used = cf_getns();
}

static inline void
as_event_timer_once(as_event_command* cmd, uint64_t timeout)
{
	if (!(cmd->flags & AS_ASYNC_FLAGS_HAS_TIMER)) {
		uv_timer_init(cmd->event_loop->loop, &cmd->timer);
		cmd->timer.data = cmd;
	}
	uv_timer_start(&cmd->timer, as_uv_timer_cb, timeout, 0);
	cmd->flags |= AS_ASYNC_FLAGS_HAS_TIMER;
}

static inline void
as_event_timer_repeat(as_event_command* cmd, uint64_t repeat)
{
	if (!(cmd->flags & AS_ASYNC_FLAGS_HAS_TIMER)) {
		uv_timer_init(cmd->event_loop->loop, &cmd->timer);
		cmd->timer.data = cmd;
	}
	uv_timer_start(&cmd->timer, as_uv_repeat_cb, repeat, repeat);
	cmd->flags |= AS_ASYNC_FLAGS_HAS_TIMER | AS_ASYNC_FLAGS_USING_SOCKET_TIMER;
}

static inline void
as_event_timer_again(as_event_command* cmd)
{
	// libuv socket timers automatically repeat.
}

static inline void
as_event_timer_stop(as_event_command* cmd)
{
	if (cmd->flags & AS_ASYNC_FLAGS_HAS_TIMER) {
		uv_timer_stop(&cmd->timer);
	}
}

static inline void
as_event_stop_watcher(as_event_command* cmd, as_event_connection* conn)
{
	// uv_read_stop() will handle case where read is already stopped.
	// Do not set watching to zero because conn is still initialized and active.
	// libuv works differently here.
	uv_read_stop((uv_stream_t*)conn);
}

static inline void
as_event_stop_read(as_event_connection* conn)
{
	uv_read_stop((uv_stream_t*)conn);
}

void
as_uv_timer_closed(uv_handle_t* handle);

static inline void
as_event_command_release(as_event_command* cmd)
{
	if (cmd->flags & AS_ASYNC_FLAGS_HAS_TIMER) {
		// libuv requires that cmd can't be freed until timer is closed.
		uv_close((uv_handle_t*)&cmd->timer, as_uv_timer_closed);
	}
	else {
		as_event_command_free(cmd);
	}
}

//----------------------------------
// Libevent Inline Functions
//----------------------------------

#elif defined(AS_USE_LIBEVENT)

void as_libevent_timer_cb(evutil_socket_t sock, short events, void* udata);
void as_libevent_repeat_cb(evutil_socket_t sock, short events, void* udata);

static inline bool
as_event_conn_current_trim(as_event_connection* conn, uint64_t max_socket_idle_ns)
{
	return as_socket_current_trim(conn->socket.last_used, max_socket_idle_ns);
}

static inline bool
as_event_conn_current_tran(as_event_connection* conn, uint64_t max_socket_idle_ns)
{
	return as_socket_current_tran(conn->socket.last_used, max_socket_idle_ns);
}

static inline int
as_event_conn_validate(as_event_connection* conn)
{
	// A pipeline connection can have responses pending for its readers. Bytes waiting are valid
	// for it, so TLS records must not be processed here.
	if (conn->pipeline) {
		return as_socket_validate_fd(conn->socket.fd);
	}
	return as_socket_validate(&conn->socket);
}

static inline uint8_t
as_event_conn_tls_alert(as_event_connection* conn)
{
	return conn->socket.tls_alert;
}

static inline void
as_event_close_connection(as_event_connection* conn)
{
	as_socket_close(&conn->socket);
	cf_free(conn);
}

static inline void
as_event_set_conn_last_used(as_event_connection* conn)
{
	conn->socket.last_used = cf_getns();
}

static inline void
as_event_timer_once(as_event_command* cmd, uint64_t timeout)
{
	evtimer_assign(&cmd->timer, cmd->event_loop->loop, as_libevent_timer_cb, cmd);
	struct timeval tv;
	tv.tv_sec = (uint32_t)timeout / 1000;
	tv.tv_usec = ((uint32_t)timeout % 1000) * 1000;
	evtimer_add(&cmd->timer, &tv);
	cmd->flags |= AS_ASYNC_FLAGS_HAS_TIMER;
}

static inline void
as_event_timer_repeat(as_event_command* cmd, uint64_t repeat)
{
	event_assign(&cmd->timer, cmd->event_loop->loop, -1, EV_PERSIST, as_libevent_repeat_cb, cmd);
	struct timeval tv;
	tv.tv_sec = (uint32_t)repeat / 1000;
	tv.tv_usec = ((uint32_t)repeat % 1000) * 1000;
	evtimer_add(&cmd->timer, &tv);
	cmd->flags |= AS_ASYNC_FLAGS_HAS_TIMER | AS_ASYNC_FLAGS_USING_SOCKET_TIMER;
}

static inline void
as_event_timer_again(as_event_command* cmd)
{
	// libevent socket timers automatically repeat.
}

static inline void
as_event_timer_stop(as_event_command* cmd)
{
	if (cmd->flags & AS_ASYNC_FLAGS_HAS_TIMER) {
		evtimer_del(&cmd->timer);
	}
}

static inline void
as_event_stop_watcher(as_event_command* cmd, as_event_connection* conn)
{
	event_del(&conn->watcher);
	conn->watching = 0;
}

static inline void
as_event_stop_read(as_event_connection* conn)
{
	// This method only needed for libuv pipelined connections.
}

static inline void
as_event_command_release(as_event_command* cmd)
{
	as_event_command_free(cmd);
}

//---------------------------------------
// EVENT_LIB Not Defined Inline Functions
//---------------------------------------

#else

static inline bool
as_event_conn_current_trim(as_event_connection* conn, uint64_t max_socket_idle_ns)
{
	return false;
}

static inline bool
as_event_conn_current_tran(as_event_connection* conn, uint64_t max_socket_idle_ns)
{
	return false;
}

static inline int
as_event_conn_validate(as_event_connection* conn)
{
	return -1;
}

static inline uint8_t
as_event_conn_tls_alert(as_event_connection* conn)
{
	return 0;
}

static inline void
as_event_close_connection(as_event_connection* conn)
{
}

static inline void
as_event_set_conn_last_used(as_event_connection* conn)
{
}

static inline void
as_event_timer_once(as_event_command* cmd, uint64_t timeout)
{
}

static inline void
as_event_timer_repeat(as_event_command* cmd, uint64_t repeat)
{
}

static inline void
as_event_timer_again(as_event_command* cmd)
{
}

static inline void
as_event_timer_stop(as_event_command* cmd)
{
}

static inline void
as_event_stop_watcher(as_event_command* cmd, as_event_connection* conn)
{
}

static inline void
as_event_stop_read(as_event_connection* conn)
{
}

static inline void
as_event_command_release(as_event_command* cmd)
{
}

#endif
	
//---------------------------------------
// Common Inline Functions
//---------------------------------------

static inline as_event_loop*
as_event_assign(as_event_loop* event_loop)
{
	// Assign event loop using round robin distribution if not specified.
	return event_loop ? event_loop : as_event_loop_get();
}

static inline void
as_event_set_auth_write(as_event_command* cmd, as_session* session)
{
	// Authentication write buffer is always located after command write buffer.
	uint8_t* buf = (uint8_t*)cmd + cmd->write_offset + cmd->write_len;
	uint32_t len = as_authenticate_set(cmd->cluster, session, buf);
	cmd->len = cmd->write_len + len;
	cmd->pos = cmd->write_len;
}

static inline void
as_event_set_auth_read_header(as_event_command* cmd)
{
	// Authenticate read buffer uses the standard read buffer (buf).
	cmd->len = sizeof(as_proto);
	cmd->pos = 0;
	cmd->state = AS_ASYNC_STATE_AUTH_READ_HEADER;
}
	
static inline bool
as_event_set_auth_parse_header(as_event_command* cmd)
{
	// Authenticate read buffer uses the standard read buffer (buf).
	as_proto* proto = (as_proto*)cmd->buf;

	if (! as_event_proto_parse_auth(cmd, proto)) {
		return false;
	}

	cmd->len = (uint32_t)proto->sz;
	cmd->pos = 0;
	cmd->state = AS_ASYNC_STATE_AUTH_READ_BODY;
	return true;
}

static inline void
as_event_set_write(as_event_command* cmd)
{
	cmd->len = cmd->write_len;
	cmd->pos = 0;
}

static inline void
as_async_conn_pool_init(as_async_conn_pool* pool, uint32_t min_size, uint32_t max_size)
{
	as_queue_init(&pool->queue, sizeof(void*), max_size);
	pool->min_size = min_size;
	pool->limit = max_size;
	pool->opened = 0;
	pool->closed = 0;
	pool->recovered = 0;
	pool->aborted = 0;
}

static inline bool
as_async_conn_pool_incr_total(as_async_conn_pool* pool)
{
	if (pool->queue.total >= pool->limit) {
		return false;
	}
	pool->queue.total++;
	return true;
}

static inline bool
as_async_conn_pool_push_head(as_async_conn_pool* pool, as_event_connection* conn)
{
	if (pool->queue.total > pool->limit) {
		return false;
	}
	return as_queue_push_head(&pool->queue, &conn);
}

static inline bool
as_async_conn_pool_push(as_async_conn_pool* pool, as_event_connection* conn)
{
	if (pool->queue.total > pool->limit) {
		return false;
	}
	return as_queue_push(&pool->queue, &conn);
}

static inline void
as_event_release_connection(as_event_connection* conn, as_async_conn_pool* pool)
{
	as_event_close_connection(conn);
	as_queue_decr_total(&pool->queue);
	pool->closed++;
}

static inline void
as_event_release_async_connection(as_async_connection* conn, as_async_conn_pool* pool)
{
	conn->cmd = NULL;
	as_event_release_connection(&conn->base, pool);
}

static inline void
as_event_release_command_connection(as_event_command* cmd)
{
	as_async_conn_pool* pool = &cmd->node->async_conn_pools[cmd->event_loop->index];
	as_event_release_async_connection((as_async_connection*)cmd->conn, pool);
	as_node_incr_error_rate(cmd->node);
}

static inline void
as_event_decr_conn(as_event_command* cmd)
{
	as_async_conn_pool* pool = cmd->pipe_listener != NULL ?
		&cmd->node->pipe_conn_pools[cmd->event_loop->index] :
		&cmd->node->async_conn_pools[cmd->event_loop->index];

	as_queue_decr_total(&pool->queue);
}

static inline void
as_event_connection_timeout(as_event_command* cmd, as_async_conn_pool* pool)
{
	as_event_connection* conn = cmd->conn;

	if (conn) {
		if (conn->watching > 0) {
			as_event_stop_watcher(cmd, conn);
			as_event_release_async_connection((as_async_connection*)conn, pool);
			as_node_incr_error_rate(cmd->node);
		}
		else {
			cf_free(conn);
			as_queue_decr_total(&pool->queue);
			pool->closed++;
		}
	}
}

static inline uint8_t*
as_event_get_ubuf(as_event_command* cmd)
{
	// Return saved uncompressed buffer when compression is enabled.
	// Return command buffer when compression is not enabled.
	return cmd->ubuf ? cmd->ubuf : (uint8_t*)cmd + cmd->write_offset;
}

static inline void
as_event_command_destroy(as_event_command* cmd)
{
	// Use this function to free async commands that were never started.
	if (cmd->node) {
		as_node_release(cmd->node);
	}

	as_batch_async_ns_bytes_destroy(cmd);

	if (cmd->ubuf) {
		cf_free(cmd->ubuf);
	}

	cf_free(cmd);
}

static inline void
as_event_loop_destroy(as_event_loop* event_loop)
{
	as_queue_destroy(&event_loop->queue);
	as_queue_destroy(&event_loop->delay_queue);
	as_queue_destroy(&event_loop->pipe_cb_queue);
	pthread_mutex_destroy(&event_loop->lock);
}

#ifdef __cplusplus
} // end extern "C"
#endif
