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

#include <aerospike/as_address.h>
#include <aerospike/as_error.h>
#include <citrusleaf/cf_clock.h>
#include <pthread.h>
#include <stddef.h>

#if !defined(_MSC_VER)
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <errno.h>

#define as_socket_fd int
#define as_socket_data_t void
#define as_socket_size_t size_t
#define AS_CONNECTING EINPROGRESS
#define AS_WOULDBLOCK EWOULDBLOCK
#define as_close(_fd) close((_fd))
#define as_last_error() errno

#if defined(__APPLE__)
#define SOL_TCP IPPROTO_TCP
#endif

#else // _MSC_VER
#define as_socket_fd SOCKET
#define AS_CONNECTING WSAEWOULDBLOCK
#define AS_WOULDBLOCK WSAEWOULDBLOCK
#define SHUT_RDWR SD_BOTH
#define as_close(_fd) closesocket((_fd))
#define as_last_error() WSAGetLastError()
#endif

#ifdef __cplusplus
extern "C" {
#endif

struct ssl_ctx_st;
struct evp_pkey_st;
struct as_cluster_s;

/**
 * @private
 * The socket state when a read timeout occurs.
 */
typedef enum as_read_state_e {
	AS_READ_STATE_NONE,
	AS_READ_STATE_PROTO,
	AS_READ_STATE_DETAIL,
	AS_READ_STATE_AUTH_HEADER,
	AS_READ_STATE_COMPLETE,
} as_read_state;

/**
 * When a socket read timeout occurs, this structure records
 * the context in which it happened.
 */
typedef struct as_socket_context_s {
	struct as_cluster_s* cluster;
	size_t offset;
	uint32_t timeout_delay;
	as_read_state state;
	bool is_single;
	bool in_recovery;
} as_socket_context;

/**
 * This structure holds TLS context which can be shared (read-only)
 * by all the connections to a specific cluster.
 */
typedef struct as_tls_context_s {
	pthread_mutex_t lock;
	struct ssl_ctx_st* ssl_ctx;
	struct evp_pkey_st* pkey;
	void* cert_blacklist;
	bool log_session_info;
	bool for_login_only;
} as_tls_context;

struct as_conn_pool_s;
struct as_node_s;

/**
 * Socket fields for both regular and TLS sockets.
 */
typedef struct as_socket_s {
#if !defined(_MSC_VER)
	int fd;
	int family;
#else
	SOCKET fd;
#endif
	union {
		struct as_conn_pool_s* pool; // Used when sync socket is active.
		uint64_t last_used; // Last used nano timestamp. Used when socket in pool.
	};
	as_tls_context* tls;
	const char* tls_name;
	struct ssl_st* ssl;

	/**
	 * Set when as_socket_start_connect() fails in the TLS handshake
	 * after the TCP connection succeeded.
	 */
	bool tls_handshake_failed;

	/**
	 * Set when a TLS read returned application data on this connection. A TLS 1.3 server verifies
	 * the client certificate after the client handshake completed, so an alert that arrives
	 * before any data was received means the server rejected the connection.
	 */
	bool tls_received;

	/**
	 * TLS alert number (RFC 8446) when a read failed because the server rejected the client
	 * certificate and no data was received yet, otherwise zero.
	 */
	uint8_t tls_alert;
} as_socket;

/**
 * @private
 * Return true if TLS context exists and not TLS login only.
 */
static inline bool
as_socket_use_tls(as_tls_context* tls)
{
	return (tls && !tls->for_login_only);
}
	
/**
 * @private
 * Return TLS context only if exists and not for login only.
 */
static inline as_tls_context*
as_socket_get_tls_context(as_tls_context* tls)
{
	return (tls && !tls->for_login_only) ? tls : NULL;
}
	
/**
 * @private
 * Initialize an as_socket structure.
 */
void
as_socket_init(as_socket* sock);
	
/**
 * @private
 * Create non-blocking socket.  Family should be AF_INET or AF_INET6.
 * Return zero on success.
 */
AS_EXTERN int
as_socket_create_fd(int family, as_socket_fd* fdp);

/**
 * @private
 * Create non-blocking socket.
 * Family should be AF_INET or AF_INET6.
 * Return zero on success.
 */
int
as_socket_create(as_socket* sock, int family, as_tls_context* tls, const char* tls_name);

/**
 * @private
 * Wrap existing fd in a socket.
 * Family should be AF_INET or AF_INET6.
 */
bool
as_socket_wrap(
	as_socket* sock, int family, as_socket_fd fd, as_tls_context* tls, const char* tls_name
	);

/**
 * @private
 * Connect to non-blocking socket.
 */
static inline bool
as_socket_connect_fd(as_socket_fd fd, struct sockaddr* addr, socklen_t size)
{
	return connect(fd, addr, size) == 0 || as_last_error() == AS_CONNECTING;
}

/**
 * @private
 * Return zero if the connect started on a non-blocking socket succeeded, or its error code. Call
 * when the socket is writable. Writable does not mean connected, because a failed connect is
 * writable too.
 */
int
as_socket_connect_error(as_socket_fd fd);

/**
 * @private
 * Result of as_socket_start_connect().
 */
typedef enum as_socket_connect_result_e {
	/**
	 * Connect or TLS handshake failed. sock->tls_handshake_failed tells a handshake failure.
	 */
	AS_SOCKET_CONNECT_FAILED = 0,

	/**
	 * Connected: clear text TCP connect completed, or TLS handshake completed.
	 */
	AS_SOCKET_CONNECT_OK = 1,

	/**
	 * Clear text connect did not complete by the deadline. A connect is still in progress on the
	 * fd, so the socket cannot try another address and must be closed.
	 */
	AS_SOCKET_CONNECT_TIMEOUT = 2
} as_socket_connect_result;

/**
 * @private
 * Connect to non-blocking socket. Clear text: wait for the TCP connect to complete, or until
 * deadline_ms (zero is no deadline). TLS: perform sync TLS handshake.
 */
as_socket_connect_result
as_socket_start_connect(as_socket* sock, struct sockaddr* addr, uint64_t deadline_ms);

/**
 * @private
 * Create non-blocking socket and connect.
 */
AS_EXTERN as_status
as_socket_create_and_connect(
	as_socket* sock, as_error* err, struct sockaddr* addr, as_tls_context* tls, const char* tls_name,
	uint64_t deadline_ms
	);

/**
 * @private
 * Close and release resources associated with a as_socket.
 */
AS_EXTERN void
as_socket_close(as_socket* sock);

/**
 * @private
 * Create error message for socket error.
 */
as_status
as_socket_error(
	as_socket_fd fd, struct as_node_s* node, as_error* err, as_status status, const char* msg, int code
	);

/**
 * @private
 * Append address to error message.
 */
void
as_socket_error_append(as_error* err, struct sockaddr* addr);

/**
 * @private
 * Is socket idle within limit for commands.
 */
static inline bool
as_socket_current_tran(uint64_t last_used, uint64_t max_socket_idle_ns)
{
	return max_socket_idle_ns == 0 || (cf_getns() - last_used) <= max_socket_idle_ns;
}

/**
 * @private
 * Is socket idle within limit for trimming idle sockets in cluster tend thread.
 */
static inline bool
as_socket_current_trim(uint64_t last_used, uint64_t max_socket_idle_ns)
{
	return (cf_getns() - last_used) <= max_socket_idle_ns;
}

/**
 * @private
 * Peek for socket connection status using underlying fd.
 * Needed to support libuv.
 *
 * @return `0 : socket is connected, but no data available.`
 * 		`> 0 : socket buffer contains available bytes.`
 * 		`< 0 : socket is invalid.`
 */
int
as_socket_validate_fd(as_socket_fd fd);

/**
 * @private
 * Like as_socket_validate_fd(), but for a TLS socket bytes waiting in the socket buffer are TLS
 * records and are processed without consuming application data. Protocol records, such as TLS 1.3
 * session tickets, keep the socket valid.
 *
 * @return `0 : socket is connected, but no application data available.`
 * 		`> 0 : socket buffer contains available bytes (clear text sockets only).`
 * 		`< 0 : socket is invalid.`
 */
AS_EXTERN int
as_socket_validate(as_socket* sock);

/**
 * @private
 * Calculate future deadline given timeout.
 */
static inline uint64_t
as_socket_deadline(uint32_t timeout_ms)
{
	return (timeout_ms && timeout_ms <= INT32_MAX)? cf_getms() + timeout_ms : 0;
}

/**
 * @private
 * Write socket data with future deadline in milliseconds.
 * If deadline is zero, do not set deadline.
 */
as_status
as_socket_write_deadline(
	as_error* err, as_socket* sock, struct as_node_s* node, uint8_t* buf, size_t buf_len,
	uint32_t socket_timeout, uint64_t deadline
	);

/**
 * @private
 * Read socket data with future deadline in milliseconds.
 * If deadline is zero, do not set deadline.
 */
as_status
as_socket_read_deadline(
	as_error* err, as_socket* sock, struct as_node_s* node, uint8_t* buf, size_t buf_len,
	uint32_t socket_timeout, uint64_t deadline, as_socket_context* ctx
	);

/**
 * @private
 * Non-blocking socket read.
 *
 * @return Number of bytes read. If the socket is invalid, return -1.
 */
int
as_socket_read_non_blocking(as_socket* sock, uint8_t* buf, size_t buf_len);

#ifdef __cplusplus
} // end extern "C"
#endif
