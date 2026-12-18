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

#include <aerospike/as_atomic.h>
#include <aerospike/as_config.h>
#include <aerospike/as_conn_pool.h>
#include <aerospike/as_error.h>
#include <aerospike/as_event.h>
#include <aerospike/as_latency.h>
#include <aerospike/as_partition.h>
#include <aerospike/as_queue.h>
#include <aerospike/as_socket.h>
#include <aerospike/as_vector.h>
#include <aerospike/as_version.h>

#if !defined(_MSC_VER)
#include <netinet/in.h>
#include <sys/uio.h>
#endif

#ifdef __cplusplus
extern "C" {
#endif
	
//---------------------------------
// Macros
//---------------------------------

/**
 * Maximum size (including NULL byte) of a hostname.
 */
#define AS_HOSTNAME_SIZE 256

/**
 * Maximum size of node name
 */
#define AS_NODE_NAME_SIZE 20

// Leave this is in for backwards compatibility.
#define AS_NODE_NAME_MAX_SIZE AS_NODE_NAME_SIZE

#define AS_FEATURES_PARTITION_SCAN (1 << 0)
#define AS_FEATURES_QUERY_SHOW (1 << 1)
#define AS_FEATURES_BATCH_ANY (1 << 2)
#define AS_FEATURES_PARTITION_QUERY (1 << 3)
#define AS_FEATURES_HAS_QUERY_OPS_PROJECTION_EXT (1 << 4)
#define AS_FEATURES_ORDER_BY (1 << 5)

#define AS_ADDRESS4_MAX 4
#define AS_ADDRESS6_MAX 8

/**
 * @private
 * Consecutive failed tends after which a node moves to another address of its hostname.
 */
#define AS_NODE_MOVE_FAILED_TENDS 3

//---------------------------------
// Types
//---------------------------------

/**
 * Socket address information.
 */
typedef struct as_address_s {
	/**
	 * Socket IP address.
	 */
	struct sockaddr_storage addr;
	
	/**
	 * Socket IP address string representation including port.
	 */
	char name[AS_IP_ADDRESS_SIZE];
	
} as_address;

/**
 * @private
 * Rack.
 */
typedef struct as_rack_s {
	/**
	 * Namespace
	 */
	char ns[AS_MAX_NAMESPACE_SIZE];

	/**
	 * Rack ID
	 */
	int rack_id;

} as_rack;

/**
 * @private
 * Racks.
 */
typedef struct as_racks_s {
	/**
	 * Reference count of racks array.
	 */
	uint32_t ref_count;

	/**
	 * Rack ID when all namespaces use same rack.
	 */
	int rack_id;

	/**
	 * Length of racks array.
	 */
	uint32_t size;

	/**
	 * Pad to 8 byte boundary.
	 */
	uint32_t pad;

	/**
	 * Racks array.
	 */
	as_rack racks[];

} as_racks;

/**
 * @private
 * Session info.
 */
typedef struct as_session_s {
	/**
	 * Reference count of session.
	 */
	uint32_t ref_count;

	/**
	 * Session token length.
	 */
	uint32_t token_length;

	/**
	 * Session expiration for this node.
	 */
	uint64_t expiration;

	/**
	 * Session token for this node.
	 */
	uint8_t token[];

} as_session;

/**
 * @private
 * Async connection pool.
 */
typedef struct as_async_conn_pool_s {
	/**
	 * Async connection queue.
	 */
	as_queue queue;

	/**
	 * Min connections allowed for this pool.
	 */
	uint32_t min_size;

	/**
	 * Max connections allowed for this pool.
	 */
	uint32_t limit;

	/**
	 * Total async connections opened.
	 */
	uint32_t opened;

	/**
	 * Total async connections closed.
	 */
	uint32_t closed;

	/**
	 * Total async connections recovered by draining connections when a socket read timeout occurs.
	 */
	uint32_t recovered;

	/**
	 * Total async connections aborted after connection drain failed when a socket read timeout occurs.
	 */
	uint32_t aborted;

} as_async_conn_pool;

/**
 * Namespace metrics.
 */
typedef struct {
	/**
	 * Namespace.
	 */
	const char* ns;

	/**
	 * Bytes received from the server by sampled commands, added only when the
	 * RPC succeeds. See as_metrics_namespace_snapshot.bytes_in.
	 */
	uint64_t bytes_in;

	/**
	 * Bytes sent to the server by sampled commands, added only when the RPC
	 * succeeds. See as_metrics_namespace_snapshot.bytes_out.
	 */
	uint64_t bytes_out;

	/**
	 * Command error count for this namespace since the node was initialized.
	 * If the error is retryable, multiple errors per command may occur.
	 */
	uint64_t error_count;

	/**
	 * Command timeout count for this namespace since the node was initialized.
	 * If the timeout is retryable (ie socketTimeout), multiple timeouts per
	 * command may occur.
	 */
	uint64_t timeout_count;

	/**
	 * Command key busy error count for this namespace since the node was initialized.
	 * A retryable key-busy error can be counted more than once for one command.
	 */
	uint64_t key_busy_count;

	/**
	 * Latency histograms. Read, write, batch, and query buckets record one
	 * sample per successful RPC, only when operational metrics are on and the
	 * command was sampled. A retry is a new RPC, so the sample starts at the
	 * attempt that succeeded. A batch sub-batch re-sent to its node is one RPC
	 * that includes the re-sends. latency[AS_LATENCY_TYPE_CONN] is deprecated
	 * and not recorded. See AS_LATENCY_TYPE_CONN. Connection-open latency is per
	 * node in as_node.conn_latency.
	 * Same rules as as_metrics_namespace_snapshot.latencies.
	 */
	as_latency* latency[AS_LATENCY_TYPE_MAX];

	/**
	 * @private
	 * Client timeouts copied into the metrics snapshot.
	 * Recorded on each failed attempt of a sampled command.
	 * Not included in timeout_count. See as_node_add_attempt_failure().
	 */
	uint64_t client_timeout_count;

	/**
	 * @private
	 * Server timeouts copied into the metrics snapshot.
	 * Recorded on each failed attempt of a sampled command.
	 * Not included in timeout_count. See as_node_add_attempt_failure().
	 */
	uint64_t server_timeout_count;

	/**
	 * @private
	 * Record too big errors copied into the metrics snapshot.
	 * Recorded on each failed attempt of a sampled command.
	 * Not included in error_count. See as_node_add_attempt_failure().
	 */
	uint64_t record_too_big_count;

	/**
	 * @private
	 * Device overload errors copied into the metrics snapshot.
	 * Recorded on each failed attempt of a sampled command.
	 * Not included in error_count. See as_node_add_attempt_failure().
	 */
	uint64_t device_overload_count;

	/**
	 * @private
	 * Remaining command errors copied into the metrics snapshot.
	 * Recorded on each failed attempt of a sampled command.
	 * Not included in error_count. See as_node_add_attempt_failure().
	 */
	uint64_t snapshot_error_count;

	/**
	 * @private
	 * Key-busy errors copied into the metrics snapshot.
	 * Recorded on each failed attempt of a sampled command.
	 * Not included in key_busy_count. See as_node_add_attempt_failure().
	 */
	uint64_t snapshot_key_busy_count;

} as_ns_metrics;

struct as_cluster_s;

/**
 * Server node representation.
 */
/**
 * @private
 * Cumulative connection counts. See as_node.metrics_sync_base.
 */
typedef struct as_node_conn_counts_s {
	uint32_t opened;
	uint32_t closed;
	uint32_t recovered;
	uint32_t aborted;
} as_node_conn_counts;

typedef struct as_node_s {
	/**
	 * Reference count of node.
	 */
	uint32_t ref_count;
	
	/**
	 * Reference count of node in partition maps.
	 */
	uint32_t partition_ref_count;

	/**
	 * Server's generation count for partition management.
	 */
	uint32_t partition_generation;
	
	/**
	 * Features supported by server.  Stored in bitmap.
	 */
	uint32_t features;

	/**
	 * Node version.
	 */
	as_version version;

	/**
	 * TLS certificate name (needed for TLS only, NULL otherwise).
	 */
	char* tls_name;
	
	/**
	 * The name of the node.
	 */
	char name[AS_NODE_NAME_SIZE];
	
	/**
	 * Primary address index into addresses array.
	 */
	uint32_t address_index;
		
	/**
	 * Number of IPv4 addresses.
	 */
	uint32_t address4_size;

	/**
	 * Number of IPv6 addresses.
	 */
	uint32_t address6_size;

	/**
	 * Array of IP addresses. Not thread-safe.
	 */
	as_address* addresses;
	
	/**
	 * Optional hostname. Not thread-safe.
	 */
	char* hostname;

	/**
	 * @private
	 * Last advertised host list from peers, kept only when the translator wants view change
	 * notifications. Tend thread only.
	 */
	char* advertised_hosts;

	/**
	 * Cluster from which this node resides.
	 */
	struct as_cluster_s* cluster;
	
	/**
	 * Pools of current, cached sockets.
	 */
	as_conn_pool* sync_conn_pools;
	
	/**
	 * Array of connection pools used in async commands.  There is one pool per node/event loop.
	 * Only used by event loop threads. Not thread-safe.
	 */
	as_async_conn_pool* async_conn_pools;
	
	/**
	 * Pool of connections used in pipelined async commands.  Also not thread-safe.
	 */
	as_async_conn_pool* pipe_conn_pools;

	/**
	 * Authentication session.
	 */
	as_session* session;

	/**
	 * Racks data.
	 */
	as_racks* racks;

	/**
	 * Socket used exclusively for cluster tend thread info requests.
	 */
	as_socket info_socket;

	/**
	 * Connection queue iterator.  Not atomic by design.
	 */
	uint32_t conn_iter;

	/**
	 * Total sync connections opened.
	 */
	uint32_t sync_conns_opened;

	/**
	 * Total sync connections closed.
	 */
	uint32_t sync_conns_closed;

	/**
	 * Total sync connections recovered by draining connections when a socket read timeout occurs.
	 */
	uint32_t sync_conns_recovered;

	/**
	 * Total sync connections aborted after connection drain failed when a socket read timeout occurs.
	 */
	uint32_t sync_conns_aborted;

	/**
	 * TCP connect failures plus TLS and auth failures on this node.
	 * Operational metric connection.open.failure. TLS and auth each increment this too.
	 * Not recorded unless operational metrics are enabled.
	 */
	uint32_t conn_open_failures;

	/**
	 * TLS handshake failures after TCP connect succeeded.
	 * Operational metric connection.tls.handshake.failure.
	 * Also included in conn_open_failures.
	 */
	uint32_t conn_tls_handshake_failures;

	/**
	 * Authentication or login failures. Operational metric connection.auth.failure.
	 * Also included in conn_open_failures.
	 */
	uint32_t conn_auth_failures;

	/**
	 * @private
	 * Sync and async connection counts when metrics were last turned on. Legacy stats
	 * read the same counts, so a metrics snapshot subtracts these instead of resetting
	 * them. See as_metrics_counters_reset().
	 */
	as_node_conn_counts metrics_sync_base;
	as_node_conn_counts metrics_async_base;

	/**
	 * Error count for this node's error_rate_window.
	 */
	uint32_t error_rate;

	/**
	 * Max errors per node per error_rate_window.
	 */
	uint32_t max_error_rate;

	/**
	 * Server's generation count for peers.
	 */
	uint32_t peers_generation;

	/**
	 * Number of peers returned by server node.
	 */
	uint32_t peers_count;

	/**
	 * Server's generation count for partition rebalancing.
	 */
	uint32_t rebalance_generation;

	/**
	 * Number of other nodes that consider this node a member of the cluster.
	 */
	uint32_t friends;
	
	/**
	 * Number of consecutive info request failures.
	 */
	uint32_t failures;

	/**
	 * Shared memory node array index.
	 */
	uint32_t index;
	
	/**
	 * Node/Namespace metrics.
	 */
	as_ns_metrics** metrics;

	/**
	 * Number of metrics namespace entries.
	 */
	uint8_t metrics_size;

	/**
	 * Should user login to avoid session expiration.
	 */
	uint8_t perform_login;

	/**
	 * Is node currently active.
	 */
	uint8_t active;

	/**
	 * Did partition change in current cluster tend.
	 */
	bool partition_changed;

	/**
	 * Did rebalance generation change in current cluster tend.
	 */
	bool rebalance_changed;

	/**
	 * Should user-agent-set info command be retried.
	 */
	bool retry_user_agent;

	/**
	 * @private
	 * Successful connection-open latency for this node.
	 * Recorded when operational metrics are enabled. Not sampler-gated.
	 * See as_metrics_node_snapshot.conn_latency.
	 */
	as_latency* conn_latency;

	/**
	 * @private
	 * Final metrics from earlier stints of this node, moved out of
	 * as_metrics_snapshot.nodes_departed when the node rejoined. Added into each
	 * snapshot of this node. Guarded by as_cluster.metrics_lock.
	 */
	struct as_metrics_node_snapshot_s* metrics_prior;

	/**
	 * @private
	 * Number of consecutive tends whose refresh of this node failed. Tend thread only.
	 */
	uint32_t failed_tends;

	/**
	 * @private
	 * Number of addresses of the hostname tried to move this node to since its last successful
	 * refresh. Tend thread only.
	 */
	uint32_t move_tries;

	/**
	 * @private
	 * Address of the hostname last tried to move this node to. Valid when has_move_address is
	 * true. Tend thread only.
	 */
	struct sockaddr_storage move_address;

	/**
	 * @private
	 * Is move_address valid.
	 */
	bool has_move_address;

	/**
	 * @private
	 * Is the node's address one of the addresses its hostname resolved to. Only such a node moves
	 * to another address of its hostname. Tend thread only.
	 */
	bool hostname_resolved;

} as_node;

/**
 * @private
 * Node discovery information.
 */
typedef struct as_node_info_s {
	/**
	 * Node name.
	 */
	char name[AS_NODE_NAME_SIZE];

	/**
	 * Features supported by server.  Stored in bitmap.
	 */
	uint32_t features;

	/**
	 * Host.
	 */
	as_host host;

	/**
	 * Validated socket.
	 */
	as_socket socket;

	/**
	 * Socket address.
	 */
	struct sockaddr_storage addr;

	/**
	 * Authentication session.
	 */
	as_session* session;

	/**
	 * Node version.
	 */
	as_version version;

} as_node_info;

struct as_command_s;

//---------------------------------
// Functions
//---------------------------------

/**
 * @private
 * Create new cluster node.
 */
as_node*
as_node_create(struct as_cluster_s* cluster, as_node_info* node_info);

/**
 * @private
 * Close all connections in pool and free resources.
 */
AS_EXTERN void
as_node_destroy(as_node* node);

/**
 * @private
 * Create configured minimum number of connections.
 */
void
as_node_create_min_connections(as_node* node);

/**
 * @private
 * Check if node is active from a command thread.
 */
static inline bool
as_node_is_active(const as_node* node)
{
	return (bool)as_load_uint8_acq(&node->active);
}

/**
 * @private
 * Set node to inactive.
 */
static inline void
as_node_deactivate(as_node* node)
{
	// Make volatile write so changes are reflected in other threads.
	as_store_uint8_rls(&node->active, false);
}

/**
 * @private
 * Read volatile node.
 */
static inline as_node*
as_node_load(as_node** node)
{
	return (as_node*)as_load_ptr((void* const*)node);
}

/**
 * @private
 * Reserve existing cluster node.
 */
static inline void
as_node_reserve(as_node* node)
{
	as_incr_uint32(&node->ref_count);
}

/**
 * @private
 * Set volatile node.
 */
static inline void
as_node_store(as_node** trg, as_node* src)
{
	as_store_ptr_rls((void**)trg, src);
}

/**
 * @private
 * Release existing cluster node.
 */
static inline void
as_node_release(as_node* node)
{
	if (as_aaf_uint32_rls(&node->ref_count, -1) == 0) {
		as_fence_acq();
		as_node_destroy(node);
	}
}

/**
 * @private
 * Release node on next cluster tend iteration.
 */
void
as_node_release_delayed(as_node* node);

/**
 * @private
 * Add socket address to node addresses.
 */
void
as_node_add_address(as_node* node, struct sockaddr* addr);

/**
 * @private
 * Set hostname.
 */
void
as_node_set_hostname(as_node* node, const char* hostname);

/**
 * Get primary socket address.
 */
static inline as_address*
as_node_get_address(as_node* node)
{
	return &node->addresses[node->address_index];
}

/**
 * Get socket address as a string.
 */
static inline const char*
as_node_get_address_string(as_node* node)
{
	return node->addresses[node->address_index].name;
}

/**
 * @private
 * Attempt to authenticate given current cluster's user and password.
 */
as_status
as_node_authenticate_connection(struct as_cluster_s* cluster, uint64_t deadline_ms);

/**
 * @private
 * Get a connection to the given node from pool and validate.  Return 0 on success.
 */
as_status
as_node_get_connection(
	as_error* err, as_node* node, struct as_command_s* cmd, uint64_t deadline_ms, as_socket* sock,
	as_socket_context* ctx
	);

/**
 * @private
 * Close a node's connection and update node/pool statistics.
 */
static inline void
as_node_close_connection(as_node* node, as_socket* sock, as_conn_pool* pool)
{
	as_socket_close(sock);
	as_incr_uint32(&node->sync_conns_closed);
	as_conn_pool_decr(pool);
}

/**
 * @private
 * Close a node's connection and update node statistics.
 */
static inline void
as_node_close_socket(as_node* node, as_socket* sock)
{
	as_socket_close(sock);
	as_incr_uint32(&node->sync_conns_closed);
}

/**
 * @private
 * Return `sync_conns_opened`.
 */
static inline uint32_t
as_node_get_sync_conns_opened(const as_node* node)
{
	return as_load_uint32(&node->sync_conns_opened);
}

/**
 * @private
 * Return `sync_conns_closed`.
 */
static inline uint32_t
as_node_get_sync_conns_closed(const as_node* node)
{
	return as_load_uint32(&node->sync_conns_closed);
}

/**
 * @private
 * Return `sync_conns_recovered`.
 */
static inline uint32_t
as_node_get_sync_conns_recovered(const as_node* node)
{
	return as_load_uint32(&node->sync_conns_recovered);
}

/**
 * @private
 * Increment `sync_conns_recovered`.
 */
static inline void
as_node_incr_sync_conns_recovered(as_node* node)
{
	as_incr_uint32(&node->sync_conns_recovered);
}

/**
 * @private
 * Return `sync_conns_aborted`.
 */
static inline uint32_t
as_node_get_sync_conns_aborted(const as_node* node)
{
	return as_load_uint32(&node->sync_conns_aborted);
}

/**
 * @private
 * Increment `sync_conns_aborted`.
 */
static inline void
as_node_incr_sync_conns_aborted(as_node* node)
{
	as_incr_uint32(&node->sync_conns_aborted);
}

/**
 * @private
 * Record connection.open.failure when operational metrics are enabled.
 * Exported for the Windows test link.
 */
AS_EXTERN void
as_node_add_conn_open_failure(as_node* node);

/**
 * @private
 * Record connection.tls.handshake.failure when operational metrics are enabled.
 * Also records connection.open.failure.
 */
void
as_node_add_conn_tls_handshake_failure(as_node* node);

/**
 * @private
 * Record connection.auth.failure when operational metrics are enabled.
 * Also records connection.open.failure.
 */
void
as_node_add_conn_auth_failure(as_node* node);

/**
 * @private
 * Put connection back into pool.
 *
 * Answers true if successful; false if not.
 */
static inline bool
as_node_put_connection(as_node* node, as_socket* sock)
{
	// Save pool.
	as_conn_pool* pool = sock->pool;

	// Update last used timestamp.
	sock->last_used = cf_getns();

	// Put into pool.
	if (! as_conn_pool_push_head(pool, sock)) {
		as_node_close_connection(node, sock, pool);
		return false;
	}

	return true;
}

/**
 * @private
 * Balance sync connections.
 */
void
as_node_balance_connections(as_node* node);

/**
 * @private
 * Are hosts equal.
 */
static inline bool
as_host_equals(as_host* h1, as_host* h2)
{
	return strcmp(h1->name, h2->name) == 0 && h1->port == h2->port;
}

/**
 * @private
 * Destroy node_info contents.
 */
static inline void
as_node_info_destroy(as_node_info* node_info)
{
	as_socket_close(&node_info->socket);
	cf_free(node_info->session);
}

/**
 * @private
 * Tell tend thread to perform another node login.
 */
void
as_node_signal_login(as_node* node);

/**
 * @private
 * Does node contain rack.
 */
bool
as_node_has_rack(as_node* node, const char* ns, int rack_id);

/**
 * @private
 * Return as_ns_metrics for specified node and namespace.
 */
as_ns_metrics*
as_node_prepare_metrics(as_node* node, const char* ns);

/**
 * @private
 * Record one latency sample for a successful RPC in the namespace histogram.
 * The sample starts at the first attempt on the node that succeeded, so it
 * includes retries on that node. A retry on another node starts a new sample.
 * Connection-open latency is as_node_add_conn_latency().
 * See as_metrics_namespace_snapshot.latencies.
 */
void
as_node_add_attempt_latency(as_ns_metrics* metrics, as_latency_type latency_type, uint64_t elapsed_nanos);

/**
 * @private
 * Record one successful connection open on the node.
 * Operational and not sampler-gated.
 * See as_node.conn_latency.
 */
void
as_node_add_conn_latency(as_node* node, uint64_t elapsed_nanos);

struct as_metrics_policy_s;

/**
 * @private
 * Enable metrics at the node level
 */
void
as_node_enable_metrics(as_node* node, const struct as_metrics_policy_s* policy);

/**
 * Add bytes received metrics to node/namespace.
 */
static inline void
as_node_add_bytes_in(as_ns_metrics* metrics, uint64_t bytes_in)
{
	as_add_uint64(&metrics->bytes_in, bytes_in);
}

/**
 * Return bytes received from the server. The value is cumulative and not reset per metrics interval.
 */
static inline uint64_t
as_node_get_bytes_in(as_ns_metrics* metrics)
{
	return as_load_uint64(&metrics->bytes_in);
}

/**
 * Add bytes sent metrics to node/namespace.
 */
static inline void
as_node_add_bytes_out(as_ns_metrics* metrics, uint64_t bytes_out)
{
	as_add_uint64(&metrics->bytes_out, bytes_out);
}

/**
 * Return bytes sent to the server. The value is cumulative and not reset per metrics interval.
 */
static inline uint64_t
as_node_get_bytes_out(as_ns_metrics* metrics)
{
	return as_load_uint64(&metrics->bytes_out);
}

/**
 * Return command error count. The value is cumulative and not reset per metrics interval.
 */
static inline uint64_t
as_node_get_error_count(as_ns_metrics* metrics)
{
	return as_load_uint64(&metrics->error_count);
}

/**
 * Increment this namespace's command error count. If the error is retryable,
 * multiple errors per command may occur. aerospike_node_stats() adds this
 * count into as_node_stats.error_count. See as_ns_metrics.error_count.
 */
void
as_node_add_error(as_node* node, const char* ns, as_ns_metrics* metrics);

/**
 * @private
 * Record one failed attempt of a sampled command in the namespace snapshot
 * counters. Each failed attempt increments one counter, including an attempt
 * that a later retry recovers. metrics is NULL when the command was not
 * sampled, and nothing is recorded. Record not found and failures that never
 * reached the node (no more connections, max error rate, invalid node) are not
 * counted. A full connection pool is counted once per command by
 * as_node_add_pool_refusal() instead. server_timeout applies only to
 * AEROSPIKE_ERR_TIMEOUT. These counters do not change as_node_stats.error_count,
 * timeout_count, or key_busy_count. See as_metrics_namespace_snapshot.
 */
AS_EXTERN void
as_node_add_attempt_failure(as_ns_metrics* metrics, as_status status, bool server_timeout);

/**
 * @private
 * Record a node connection pool's refusal at its connection limit as one failed
 * attempt in the namespace errors of a sampled command. Call it once per
 * command, however many times the pool refuses that command. metrics is NULL
 * when the command was not sampled, and nothing is recorded.
 * See as_metrics_namespace_snapshot.errors.
 */
void
as_node_add_pool_refusal(as_ns_metrics* metrics);

/**
 * Return command timeout count. The value is cumulative and not reset per metrics interval.
 */
static inline uint64_t
as_node_get_timeout_count(as_ns_metrics* metrics)
{
	return as_load_uint64(&metrics->timeout_count);
}

/**
 * Increment this namespace's command timeout count. If the timeout is retryable
 * (ie socketTimeout), multiple timeouts per command may occur.
 * aerospike_node_stats() adds this count into as_node_stats.timeout_count.
 * See as_ns_metrics.timeout_count.
 */
void
as_node_add_timeout(as_node* node, const char* ns, as_ns_metrics* metrics);

/**
 * Return command key busy error count. The value is cumulative and not reset per metrics interval.
 */
static inline uint64_t
as_node_get_key_busy_count(as_ns_metrics* metrics)
{
	return as_load_uint64(&metrics->key_busy_count);
}

/**
 * Increment command key busy error count.
 */
void
as_node_add_key_busy(as_node* node, const char* ns, as_ns_metrics* metrics);

/**
 * @private
 * Validate node's error rate.
 */
bool
as_node_valid_error_rate(as_node* node);

/**
 * @private
 * Reset node's error count.
 */
void
as_node_reset_error_rate(as_node* node);

/**
 * @private
 * Get node's error count.
 */
static inline uint32_t
as_node_get_error_rate(as_node* node)
{
	return as_load_uint32(&node->error_rate);
}

/**
 * @private
 * Volatile read session pointer.
 */
static inline as_session*
as_session_load(as_session** session)
{
	return (as_session*)as_load_ptr((void* const*)session);
}

/**
 * @private
 * Release existing session.
 */
static inline void
as_session_release(as_session* session)
{
	if (as_aaf_uint32_rls(&session->ref_count, -1) == 0) {
		cf_free(session);
	}
}

/**
 * @private
 * Answer true if the node supports the query ops projection extension.
 */
static inline bool
as_node_has_query_operations_projection_ext(as_node* node)
{
	return node->features & AS_FEATURES_HAS_QUERY_OPS_PROJECTION_EXT;
}

#ifdef __cplusplus
} // end extern "C"
#endif
