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
#include <aerospike/as_node.h>
#include <aerospike/as_address.h>
#include <aerospike/as_admin.h>
#include <aerospike/as_atomic.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_command.h>
#include <aerospike/as_event_internal.h>
#include <aerospike/as_info.h>
#include <aerospike/as_log_macros.h>
#include <aerospike/as_metrics.h>
#include <aerospike/as_peers.h>
#include <aerospike/as_queue_mt.h>
#include <aerospike/as_queue.h>
#include <aerospike/as_shm_cluster.h>
#include <aerospike/as_socket.h>
#include <aerospike/as_string.h>
#include <aerospike/as_tls.h>
#include <citrusleaf/cf_b64.h>
#include <citrusleaf/cf_byte_order.h>

//---------------------------------
// Macros
//---------------------------------

// Replicas take ~2K per namespace, so this will cover most deployments:
#define INFO_STACK_BUF_SIZE (16 * 1024)

//---------------------------------
// Globals
//---------------------------------

// Client language
AS_EXTERN char* aerospike_client_language = "c";

// Client version.
AS_EXTERN extern char* aerospike_client_version;

// Empty string namespace for latency metrics without a namespace.
static const char* as_ns_empty = "";

//---------------------------------
// Function declarations
//---------------------------------

bool
as_partition_tables_update_all(as_cluster* cluster, as_node* node, char* buf);

static as_status
as_node_get_tend_connection(as_error* err, as_node* node);

static void
as_node_create_connections(as_node* node, as_conn_pool* pool, uint32_t timeout_ms, int count);

void
as_event_node_balance_connections(as_cluster* cluster, as_node* node);

extern uint32_t as_event_loop_capacity;

//---------------------------------
// Functions
//---------------------------------

static inline as_racks*
as_racks_load(as_racks** racks)
{
	return (as_racks*)as_load_ptr((void* const*)racks);
}

static inline void
as_racks_release(as_racks* racks)
{
	if (as_aaf_uint32_rls(&racks->ref_count, -1) == 0) {
		cf_free(racks);
	}
}

static as_async_conn_pool*
as_node_create_async_pools(uint32_t min_conns_per_node, uint32_t max_conns_per_node)
{
	// Create one queue per event manager.
	as_async_conn_pool* pools = cf_malloc(sizeof(as_async_conn_pool) * as_event_loop_capacity);
	
	// Distribute connections over event loops taking remainder into account.
	uint32_t min = min_conns_per_node / as_event_loop_capacity;
	uint32_t rem_min = min_conns_per_node - (min * as_event_loop_capacity);
	uint32_t max = max_conns_per_node / as_event_loop_capacity;
	uint32_t rem_max = max_conns_per_node - (max * as_event_loop_capacity);

	for (uint32_t i = 0; i < as_event_loop_capacity; i++) {
		as_async_conn_pool* pool = &pools[i];
		uint32_t min_size = i < rem_min ? min + 1 : min;
		uint32_t max_size = i < rem_max ? max + 1 : max;
		as_async_conn_pool_init(pool, min_size, max_size);
	}
	return pools;
}

static bool
as_node_send_user_agent(as_node* node)
{
	if (as_version_compare(&node->version, &as_server_version_8_1) < 0) {
		node->retry_user_agent = false;
		return true;
	}

	as_cluster* cluster = node->cluster;

	char agent[512];
	snprintf(agent, sizeof(agent), "1,%s-%s,%s", aerospike_client_language, aerospike_client_version, cluster->app_id);

	uint32_t len = (uint32_t)strlen(agent);
	uint32_t encoded_len = cf_b64_encoded_len(len);
	char* b64 = alloca(encoded_len + 1);

	cf_b64_encode((uint8_t*)agent, len, b64);
	b64[encoded_len] = 0;

	size_t size = encoded_len + 64;
	char* cmd = alloca(size);
	snprintf(cmd, size, "user-agent-set:value=%s", b64);

	as_error err;
	uint64_t deadline_ms = as_socket_deadline(cluster->conn_timeout_ms);
	char* response;
	as_status status = as_info_command(&err, &node->info_socket, node, cmd, true, deadline_ms, 0, &response);

	if (status != AEROSPIKE_OK) {
		node->retry_user_agent = true;
		as_log_warn("user-agent-set failed: %d - %s", err.code, err.message)
		return false;
	}

	node->retry_user_agent = false;
	cf_free(response);
	return true;
}

as_node*
as_node_create(as_cluster* cluster, as_node_info* node_info)
{
	as_node* node = cf_malloc(sizeof(as_node));

	if (!node) {
		return NULL;
	}
	
	node->ref_count = 1;
	node->partition_ref_count = 0;
	node->peers_generation = 0xFFFFFFFF;
	node->partition_generation = 0xFFFFFFFF;
	node->rebalance_generation = 0xFFFFFFFF;
	node->cluster = cluster;

	strcpy(node->name, node_info->name);
	node->session = node_info->session;
	node->features = node_info->features;
	node->version = node_info->version;
	node->address_index = (node_info->addr.ss_family == AF_INET) ? 0 : AS_ADDRESS4_MAX;
	node->address4_size = 0;
	node->address6_size = 0;
	node->addresses = cf_malloc(sizeof(as_address) * (AS_ADDRESS6_MAX));
	as_node_add_address(node, (struct sockaddr*)&node_info->addr);
	node->hostname = NULL;
	node->advertised_hosts = NULL;

	memcpy(&node->info_socket, &node_info->socket, sizeof(as_socket));
	node->tls_name = node_info->host.tls_name ? cf_strdup(node_info->host.tls_name) : NULL;

	if (node->info_socket.ssl) {
		// Required to keep as_socket tls_name in scope.
		as_tls_set_name(&node->info_socket, node->tls_name);
	}

	node->racks = NULL;
	node->peers_count = 0;
	node->friends = 0;
	node->failures = 0;
	node->index = 0;
	node->perform_login = 0;
	node->active = true;
	node->partition_changed = true;
	node->rebalance_changed = cluster->rack_aware;
	node->error_rate = 0;
	node->max_error_rate = cluster->max_error_rate;
	node->metrics_size = 0;
	node->metrics = cf_calloc(AS_MAX_METRICS_NAMESPACES, sizeof(as_ns_metrics*));

	// Create sync connection pools.
	node->sync_conn_pools = cf_malloc(sizeof(as_conn_pool) * cluster->conn_pools_per_node);
	node->sync_conns_opened = 1;
	node->sync_conns_closed = 0;
	node->sync_conns_recovered = 0;
	node->sync_conns_aborted = 0;
	node->conn_open_failures = 0;
	node->conn_tls_handshake_failures = 0;
	node->conn_auth_failures = 0;
	node->conn_latency = NULL;
	node->conn_iter = 0;
	node->failed_tends = 0;
	node->move_tries = 0;
	memset(&node->move_address, 0, sizeof(node->move_address));
	node->has_move_address = false;
	node->hostname_resolved = false;

	uint32_t min = cluster->min_conns_per_node / cluster->conn_pools_per_node;
	uint32_t rem_min = cluster->min_conns_per_node - (min * cluster->conn_pools_per_node);
	uint32_t max = cluster->max_conns_per_node / cluster->conn_pools_per_node;
	uint32_t rem_max = cluster->max_conns_per_node - (max * cluster->conn_pools_per_node);

	for (uint32_t i = 0; i < cluster->conn_pools_per_node; i++) {
		as_conn_pool* pool = &node->sync_conn_pools[i];
		uint32_t min_size = i < rem_min ? min + 1 : min;
		uint32_t max_size = i < rem_max ? max + 1 : max;
		as_conn_pool_init(pool, sizeof(as_socket), min_size, max_size);
	}

	if (as_event_loop_capacity == 0) {
		node->async_conn_pools = NULL;
		node->pipe_conn_pools = NULL;
	}
	else {
		// Create async connection pools.
		node->async_conn_pools = as_node_create_async_pools(cluster->async_min_conns_per_node,
			cluster->async_max_conns_per_node);

		node->pipe_conn_pools = as_node_create_async_pools(0, cluster->pipe_max_conns_per_node);
	}

	node->retry_user_agent = true;

	if (cluster->shm_info && ! cluster->shm_info->is_tend_master) {
		// Shared memory followers do not tend, so do not create a tend connection here. Only the
		// shared memory tend master sends the user agent. If this process later becomes the tend
		// master, as_node_refresh() will create the tend connection and send the user agent.
		return node;
	}

	// Send the user agent on the tend connection (normally the node_info socket). The combination
	// of enabling retry_user_agent and calling as_node_get_tend_connection() will force
	// as_node_send_user_agent() to be called. The tend connection is created if it does not exist.
	as_error err;
	as_status status = as_node_get_tend_connection(&err, node);

	if (status != AEROSPIKE_OK) {
		// Log error, but still allow node to be added to the cluster.
		// The tend connection creation will be retried later and retry_user_agent remains true.
		as_log_error("Failed to get tend connection: %d %s", err.code, err.message);
	}
	return node;
}

static void
as_node_destroy_metrics(as_node* node)
{
	as_ns_metrics** array = node->metrics;
	uint8_t max = node->metrics_size;

	for (uint8_t i = 0; i < max; i++) {
		as_ns_metrics* metrics = array[i];

		for (uint8_t j = 0; j < AS_LATENCY_TYPE_MAX; j++) {
			cf_free(metrics->latency[j]);
		}
		cf_free(metrics);
	}
	cf_free(array);
}

void
as_node_destroy(as_node* node)
{
	// Close tend connection.
	if (node->info_socket.fd >= 0) {
		as_socket_close(&node->info_socket);
	}

	// Drain sync connection pools.
	uint32_t max = node->cluster->conn_pools_per_node;

	for (uint32_t i = 0; i < max; i++) {
		as_conn_pool_destroy(&node->sync_conn_pools[i]);
	}
	cf_free(node->sync_conn_pools);

	// Drain async connection pools.
	if (as_event_loop_capacity > 0) {
		// Close async and pipeline connections.
		as_event_node_destroy(node);
	}

	// Release memory.
	cf_free(node->addresses);

	if (node->hostname) {
		cf_free(node->hostname);
	}

	if (node->tls_name) {
		cf_free(node->tls_name);
	}

	cf_free(node->advertised_hosts);

	as_session* session = as_session_load(&node->session);

	if (session) {
		as_session_release(session);
	}

	as_racks* racks = as_racks_load(&node->racks);

	if (racks) {
		as_racks_release(racks);
	}
	
	as_node_destroy_metrics(node);

	as_latency* conn_latency = node->conn_latency;

	if (conn_latency) {
		as_latency_release(conn_latency);
	}
	cf_free(node);
}

void
as_node_create_min_connections(as_node* node)
{
	// Create sync connections.
	uint32_t max = node->cluster->conn_pools_per_node;

	for (uint32_t i = 0; i < max; i++) {
		as_conn_pool* pool = &node->sync_conn_pools[i];

		if (pool->min_size > 0) {
			as_node_create_connections(node, pool, node->cluster->conn_timeout_ms, pool->min_size);
		}
	}

	// Create async connections.
	if (as_event_loop_capacity > 0 && as_event_loop_size > 0 && !as_event_single_thread &&
		node->cluster->async_min_conns_per_node > 0) {
		as_event_create_connections(node, node->async_conn_pools);
	}
}

/**
 * Use non-inline function for garbarge collector function pointer reference.
 * Forward to inlined release.
 */
static void
release_node(as_node* node)
{
	as_node_release(node);
}

/**
 * Delay node release to avoid the following race condition:
 *
 * Command thread gets old node from partition map.
 * Tend thread frees old node that is no longer referenced in the cluster.
 * Command thread tries to reserve the node that has been freed.
 *
 * The gap between the command thread node retrieval and node reserve
 * is just a few instructions, but the race condition could happen.
 *
 * Solve by delaying the tend thread node release until the next tend
 * iteration. This minimum 1 second delay is enough time close the race 
 * condition loophole.
 */
void
as_node_release_delayed(as_node* node)
{
	as_gc_item item;
	item.data = node;
	item.release_fn = (as_release_fn)release_node;
	as_vector_append(node->cluster->gc, &item);
}

void
as_node_add_address(as_node* node, struct sockaddr* addr)
{
	// Add IP address
	as_address address;
	as_address_copy_storage(addr, &address.addr);
	as_address_name(addr, address.name, sizeof(address.name));

	// Address array is currently a fixed size.
	// Do not resize because multiple threads are accessing the array.
	if (addr->sa_family == AF_INET) {
		if (node->address4_size < AS_ADDRESS4_MAX) {
			node->addresses[node->address4_size] = address;
			node->address4_size++;
		}
		else {
			as_log_info("Failed to add node %s ipv4 address %s. Max size = %d", node->name, address.name, AS_ADDRESS4_MAX);
		}
	}
	else {
		uint32_t offset = AS_ADDRESS4_MAX + node->address6_size;
		
		if (offset < AS_ADDRESS6_MAX) {
			node->addresses[offset] = address;
			node->address6_size++;
		}
		else {
			as_log_info("Failed to add node %s ipv6 address %s. Max size = %d", node->name, address.name, AS_ADDRESS6_MAX - AS_ADDRESS4_MAX);
		}
	}
}

void
as_node_set_hostname(as_node* node, const char* hostname)
{
	if (node->hostname) {
		cf_free(node->hostname);
	}

	node->hostname = cf_strndup(hostname, AS_HOSTNAME_SIZE);
}

void
as_node_add_conn_open_failure(as_node* node)
{
	if (node->cluster->metrics_operational_enabled) {
		as_incr_uint32(&node->conn_open_failures);
	}
}

void
as_node_add_conn_tls_handshake_failure(as_node* node)
{
	if (node->cluster->metrics_operational_enabled) {
		as_incr_uint32(&node->conn_tls_handshake_failures);
		as_incr_uint32(&node->conn_open_failures);
	}
}

void
as_node_add_conn_auth_failure(as_node* node)
{
	if (node->cluster->metrics_operational_enabled) {
		as_incr_uint32(&node->conn_auth_failures);
		as_incr_uint32(&node->conn_open_failures);
	}
}

static void
as_node_record_connect_failure(as_node* node, as_socket* sock)
{
	if (sock->tls_handshake_failed) {
		as_node_add_conn_tls_handshake_failure(node);
	}
	else {
		as_node_add_conn_open_failure(node);
	}
}

// Returned when the socket was closed and could not be replaced. It is already closed.
#define AS_NODE_SOCKET_CLOSED -6

// A socket cannot connect again after a failed connect: Linux fails the next connect once with
// ECONNABORTED, other systems reject it, and a TLS socket is already connected. Replace it with a
// new socket before the next address. Return zero, or AS_NODE_SOCKET_CLOSED when the new socket
// cannot be created, which leaves the old one closed.
static int
as_node_renew_socket(as_node* node, int family, as_tls_context* ctx, as_socket* sock)
{
	as_socket_close(sock);

	if (as_socket_create(sock, family, ctx, node->tls_name) < 0) {
		// Nothing may free the closed socket again.
		sock->tls = NULL;
		sock->ssl = NULL;
		as_node_add_conn_open_failure(node);
		return AS_NODE_SOCKET_CLOSED;
	}
	return 0;
}

// Try addresses i to max - 1. used is set when an attempt was made on the socket, so a later
// attempt replaces it first. When a clear text connect does not complete by the deadline, timed_out
// is set to the address and no other address is tried: the deadline is spent and the connect is
// still in progress on the socket.
static int
as_node_try_connections(as_node* node, int family, as_tls_context* ctx, as_socket* sock, as_address* addresses, int i, int max, uint64_t deadline_ms, as_address** timed_out, bool* used)
{
	while (i < max) {
		if (*used) {
			int rv = as_node_renew_socket(node, family, ctx, sock);

			if (rv < 0) {
				return rv;
			}
		}

		as_socket_connect_result result = as_socket_start_connect(sock, (struct sockaddr*)&addresses[i].addr, deadline_ms);

		if (result == AS_SOCKET_CONNECT_OK) {
			return i;
		}
		*used = true;
		as_node_record_connect_failure(node, sock);

		if (result == AS_SOCKET_CONNECT_TIMEOUT) {
			*timed_out = &addresses[i];
			return -1;
		}
		i++;
	}
	return -1;
}

// When every address of the family fails, rejected is set to the TLS name the certificate of the
// last address was rejected for, or NULL. It is not changed when no address was tried.
// When a connect times out, timed_out is set to the address and the remaining addresses are not tried.
static int
as_node_try_family_connections(as_node* node, int family, int begin, int end, int index, as_address* primary, as_socket* sock, uint64_t deadline_ms, const char** rejected, as_address** timed_out)
{
	// Create a non-blocking socket.
	as_tls_context* ctx = as_socket_get_tls_context(node->cluster->tls_ctx);
	int rv = as_socket_create(sock, family, ctx, node->tls_name);
	
	if (rv < 0) {
		as_node_add_conn_open_failure(node);
		return rv;
	}
	
	// Try addresses.
	as_address* addresses = node->addresses;
	bool used = false;
	
	if (index >= 0) {
		// Try primary address.
		as_socket_connect_result result = as_socket_start_connect(sock, (struct sockaddr*)&primary->addr, deadline_ms);

		if (result == AS_SOCKET_CONNECT_OK) {
			return index;
		}
		used = true;
		as_node_record_connect_failure(node, sock);

		if (result == AS_SOCKET_CONNECT_TIMEOUT) {
			*timed_out = primary;
			rv = -1;
		}
		else {
			// Start from current index + 1 to end.
			rv = as_node_try_connections(node, family, ctx, sock, addresses, index + 1, end, deadline_ms, timed_out, &used);

			if (rv == -1 && !*timed_out) {
				// Start from begin to index.
				rv = as_node_try_connections(node, family, ctx, sock, addresses, begin, index, deadline_ms, timed_out, &used);
			}
		}
	}
	else {
		rv = as_node_try_connections(node, family, ctx, sock, addresses, begin, end, deadline_ms, timed_out, &used);
	}

	if (rv == AS_NODE_SOCKET_CLOSED) {
		// The socket is closed and was not replaced. Nothing is left to read or close.
		return rv;
	}
	
	if (rv < 0) {
		if (index >= 0 || begin < end) {
			// Read before the close, which frees the SSL.
			*rejected = sock->tls_handshake_failed ? as_tls_rejected_name(sock->ssl) : NULL;
		}

		// Couldn't start a connection on any socket address - close the socket.
		as_socket_close(sock);
		return -5;
	}
	return rv;
}

static as_status
as_node_create_socket(
	as_error* err, as_node* node, as_conn_pool* pool, as_socket* sock, uint64_t deadline_ms
	)
{
	// Try addresses.
	uint32_t index = node->address_index;
	as_address* primary = &node->addresses[index];
	const char* rejected = NULL;
	as_address* timed_out = NULL;
	int rv;
	
	if (primary->addr.ss_family == AF_INET) {
		// Try IPv4 addresses first.
		rv = as_node_try_family_connections(node, AF_INET, 0, node->address4_size, index, primary, sock, deadline_ms, &rejected, &timed_out);
		
		if (rv < 0 && !timed_out) {
			// Try IPv6 addresses.
			rv = as_node_try_family_connections(node, AF_INET6, AS_ADDRESS4_MAX, AS_ADDRESS4_MAX + node->address6_size, -1, NULL, sock, deadline_ms, &rejected, &timed_out);
		}
	}
	else {
		// Try IPv6 addresses first.
		rv = as_node_try_family_connections(node, AF_INET6, AS_ADDRESS4_MAX, AS_ADDRESS4_MAX + node->address6_size, index, primary, sock, deadline_ms, &rejected, &timed_out);
		
		if (rv < 0 && !timed_out) {
			// Try IPv4 addresses.
			rv = as_node_try_family_connections(node, AF_INET, 0, node->address4_size, -1, NULL, sock, deadline_ms, &rejected, &timed_out);
		}
	}
	
	if (rv < 0) {
		if (timed_out) {
			// A node that does not complete a connect is failing, as a node that times out a request.
			as_node_incr_error_rate(node);
			return as_error_update(err, AEROSPIKE_ERR_TIMEOUT, "Connect timed out: %s %s", node->name, timed_out->name);
		}

		// A node with no address that connects is failing too. Count it once per failed
		// create, not once per address.
		as_node_incr_error_rate(node);

		if (rejected) {
			return as_error_update(err, AEROSPIKE_ERR_CONNECTION,
				"Failed to connect: %s %s: Invalid TLS name: %s", node->name, primary->name, rejected);
		}
		return as_error_update(err, AEROSPIKE_ERR_CONNECTION, "Failed to connect: %s %s", node->name, primary->name);
	}
	sock->pool = pool;

	if (rv != index) {
		// Replace invalid primary address with valid alias.
		// Other threads may not see this change immediately.
		// It's just a hint, not a requirement to try this new address first.
		as_store_uint32(&node->address_index, rv);
		as_log_debug("Change node address %s %s", node->name, as_node_get_address_string(node));
	}
	as_incr_uint32(&node->sync_conns_opened);
	return AEROSPIKE_OK;
}

// Documented as the connect timeout of a command with no timeouts (see as_policy_base.connect_timeout)
// and of a sync info command to a node with timeout zero (see as_policy_info.timeout).
#define AS_CONNECT_DEFAULT_TIMEOUT_MS 2000

// Return the deadline of the clear text TCP connect of a new connection: the earlier of deadline_ms
// and now + socket_timeout. A connection with neither gets AS_CONNECT_DEFAULT_TIMEOUT_MS, so a clear
// text connect always has a deadline. Commands with no timeouts and sync info commands with timeout
// zero get here with neither. Min connections, connection balancing, the shared memory rack reset and
// admin commands do only with a timeout above INT32_MAX, because conn_timeout_ms and the admin
// timeout map zero to a default. A TLS socket keeps deadline_ms, because it is also the deadline of
// the TLS handshake.
static uint64_t
as_node_connect_deadline(as_cluster* cluster, uint32_t socket_timeout, uint64_t deadline_ms)
{
	if (as_socket_get_tls_context(cluster->tls_ctx)) {
		return deadline_ms;
	}

	uint64_t deadline = deadline_ms;

	if (socket_timeout > 0) {
		uint64_t socket_deadline = cf_getms() + socket_timeout;

		if (deadline == 0 || socket_deadline < deadline) {
			deadline = socket_deadline;
		}
	}

	if (deadline == 0) {
		deadline = cf_getms() + AS_CONNECT_DEFAULT_TIMEOUT_MS;
	}
	return deadline;
}

static as_status
as_node_create_connection(
	as_error* err, as_node* node, uint32_t socket_timeout, uint64_t deadline_ms, bool is_command,
	as_conn_pool* pool, as_socket* sock, as_socket_context* ctx
	)
{
	// Snapshot the flag so the begin timestamp and the recording below use one
	// view. Re-reading the flag could leave begin at 0 if operational metrics
	// are turned on during connection setup. See as_node_add_conn_latency().
	// The async path is as_event_add_conn_latency().
	bool record_conn_open = node->cluster->metrics_operational_enabled;
	uint64_t begin = 0;

	if (record_conn_open) {
		begin = cf_getns();
	}
	
	uint64_t connect_deadline = as_node_connect_deadline(node->cluster, socket_timeout, deadline_ms);
	as_status status = as_node_create_socket(err, node, pool, sock, connect_deadline);

	if (status) {
		if (is_command && status == AEROSPIKE_ERR_TIMEOUT) {
			// Keep the message of a command timeout empty, so that it is reported and counted as a
			// client timeout. A message would make it a server timeout.
			as_log_debug("%s", err->message);
			err->message[0] = 0;
		}
		return status;
	}

	// Authenticate connection.
	as_cluster* cluster = node->cluster;

	if (cluster->auth_enabled) {
		// Must reserve session because not called from cluster tend thread.
		as_session* session = as_session_load(&node->session);

		if (session) {
			as_incr_uint32(&session->ref_count);

			bool rejected = false;
			status = as_authenticate(cluster, err, sock, node, session, socket_timeout, deadline_ms, ctx,
									 &rejected);
			as_session_release(session);

			if (status) {
				if (sock->tls_alert) {
					// The server rejected the client certificate. This is not an authentication
					// failure.
					as_node_add_conn_tls_handshake_failure(node);
				}
				else {
					as_node_add_conn_auth_failure(node);
				}

				// A timeout or network error does not mean the token is bad.
				if (rejected) {
					as_node_signal_login(node);
				}

				if (!(ctx && ctx->in_recovery)) {
					as_node_close_socket(node, sock);
				}
				return status;
			}
		}
	}

	if (record_conn_open) {
		uint64_t elapsed = cf_getns() - begin;
		as_node_add_conn_latency(node, elapsed);
	}
	return AEROSPIKE_OK;
}

static void
as_node_create_connections(as_node* node, as_conn_pool* pool, uint32_t timeout_ms, int count)
{
	as_error err;
	as_status status;
	as_socket sock;

	// Create sync connections.
	while (count > 0) {
		uint64_t deadline_ms = as_socket_deadline(timeout_ms);
		status = as_node_create_connection(&err, node, 0, deadline_ms, false, pool, &sock, NULL);

		if (status != AEROSPIKE_OK) {
			as_log_debug("Failed to create min connections: %d %s", err.code, err.message);
			return;
		}

		// Update last used timestamp.
		sock.last_used = cf_getns();

		// Put into pool.
		if (as_conn_pool_push_head(pool, &sock)) {
			as_conn_pool_incr(pool);
		}
		else {
			as_node_close_socket(node, &sock);
			break;
		}
		count--;
	}
}

as_status
as_node_authenticate_connection(as_cluster* cluster, uint64_t deadline_ms)
{
	as_node* node = as_node_get_random(cluster);

	if (! node) {
		return AEROSPIKE_ERR_INVALID_NODE;
	}

	as_socket sock;
	as_error err;
	as_status status = as_node_create_connection(&err, node, 0, deadline_ms, false, NULL, &sock, NULL);

	if (status == AEROSPIKE_OK) {
		as_node_close_socket(node, &sock);
	}
	as_node_release(node);
	return status;
}

as_status
as_node_get_connection(
	as_error* err, as_node* node, as_command* cmd, uint64_t deadline_ms, as_socket* sock,
	as_socket_context* ctx
	)
{
	as_conn_pool* pools = node->sync_conn_pools;
	as_cluster* cluster = node->cluster;
	uint32_t max = cluster->conn_pools_per_node;
	uint32_t initial_index;
	bool backward;

	if (max == 1) {
		initial_index = 0;
		backward = false;
	}
	else {
		uint32_t iter = node->conn_iter++; // not atomic by design
		initial_index = iter % max;
		backward = true;
	}

	as_socket s;
	as_conn_pool* pool = &pools[initial_index];
	uint32_t pool_index = initial_index;

	while (true) {
		if (as_conn_pool_pop_head(pool, &s)) {
			// Found socket. Verify that socket is active.
			if (! as_socket_current_tran(s.last_used, cluster->max_socket_idle_ns_tran)) {
				as_node_close_connection(node, &s, pool);
				continue;
			}

			// Verify that socket receive buffer is empty.
			int len = as_socket_validate(&s);

			if (len != 0) {
				as_log_debug("Invalid socket %d from pool: %d", s.fd, len);

				if (s.tls_alert) {
					// The server rejected the pooled connection. Nothing was sent on it.
					as_node_add_conn_tls_handshake_failure(node);
				}
				as_node_close_conn_error(node, &s, pool);
				continue;
			}

			*sock = s;
			sock->pool = pool;
			return AEROSPIKE_OK;
		}
		else if (as_conn_pool_incr(pool)) {
			// Socket not found and queue has available slot.
			// Create new connection.
			as_status status;

			if (cmd) {
				uint32_t connect_timeout = cmd->policy->connect_timeout;

				if (connect_timeout > 0) {
					uint64_t start = cf_getms();
					uint64_t deadline = start + connect_timeout;

					status = as_node_create_connection(err, node, connect_timeout, deadline, true, pool, sock, ctx);

					// Add connection creation time to command deadline, only when the connection was
					// created: a failed connect must not give its time back to the command. Not when
					// the command has no deadline (zero): that would create a deadline in the past.
					if (status == AEROSPIKE_OK && cmd->deadline_ms > 0) {
						cmd->deadline_ms += (cf_getms() - start);
					}
				}
				else {
					status = as_node_create_connection(err, node, cmd->socket_timeout, deadline_ms, true, pool,
						sock, ctx);
				}
			}
			else {
				status = as_node_create_connection(err, node, 0, deadline_ms, false, pool, sock, ctx);
			}

			// If authentication timed out and the socket was handed to the recover queue,
			// the recover entry now owns this pool slot. It releases the slot itself, either
			// by returning the socket to the pool or by closing it (as_node_close_connection).
			// Decrementing here too would release the slot twice.
			if (status != AEROSPIKE_OK && !(ctx && ctx->in_recovery)) {
				as_conn_pool_decr(pool);
			}
			return status;
		}
		else {
			// Socket not found and queue is full. Try another queue.
			as_conn_pool_decr(pool);

			if (backward) {
				if (pool_index > 0) {
					pool_index--;
				}
				else {
					pool_index = initial_index;

					if (++pool_index >= max) {
						break;
					}
					backward = false;
				}
			}
			else if (++pool_index >= max) {
				break;
			}
			pool = &pools[pool_index];
		}
	}
	// All queues full.
	return as_error_update(err, AEROSPIKE_ERR_NO_MORE_CONNECTIONS,
						   "Max node %s connections would be exceeded: %u",
						   node->name, cluster->max_conns_per_node);
}

static void
as_node_close_idle_connections(as_node* node, as_conn_pool* pool, int count)
{
	uint64_t max_socket_idle_ns = as_load_uint64(&node->cluster->max_socket_idle_ns_trim);
	as_socket s;

	while (count > 0) {
		if (! as_conn_pool_pop_tail(pool, &s)) {
			break;
		}

		if (as_socket_current_trim(s.last_used, max_socket_idle_ns)) {
			if (! as_conn_pool_push_tail(pool, &s)) {
				as_node_close_connection(node, &s, pool);
			}
			break;
		}
		as_node_close_connection(node, &s, pool);
		count--;
	}
}

void
as_node_balance_connections(as_node* node)
{
	as_conn_pool* pools = node->sync_conn_pools;
	as_cluster* cluster = node->cluster;
	uint32_t max = cluster->conn_pools_per_node;
	uint32_t timeout_ms = cluster->conn_timeout_ms;

	for (uint32_t i = 0; i < max; i++) {
		as_conn_pool* pool = &pools[i];
		int excess = as_conn_pool_excess(pool);

		if (excess > 0) {
			as_node_close_idle_connections(node, pool, excess);
		}
		else if (excess < 0 && as_node_valid_error_rate(node)) {
			as_node_create_connections(node, pool, timeout_ms, -excess);
		}
	}
}

void
as_node_signal_login(as_node* node)
{
	// Only login when login not already been requested.
	if (as_cas_uint8(&node->perform_login, 0, 1)) {
		// Signal tend thread to wake up from sleep, so node tend will occur faster.
		as_cluster* cluster = node->cluster;

		pthread_mutex_lock(&cluster->tend_lock);
		pthread_cond_signal(&cluster->tend_cond);
		pthread_mutex_unlock(&cluster->tend_lock);
	}
}

/**
 * Use non-inline function for garbarge collector function pointer reference.
 * Forward to inlined release.
 */
static void
release_session(as_session* session)
{
	as_session_release(session);
}

static as_status
as_node_login(as_error* err, as_node* node, as_socket* sock)
{
	as_node_info node_info;
	as_cluster* cluster = node->cluster;
	uint64_t deadline_ms = as_socket_deadline(cluster->login_timeout_ms);
	as_status status = as_cluster_login(cluster, err, sock, deadline_ms, &node_info);

	if (status) {
		as_node_add_conn_auth_failure(node);
		as_store_uint8(&node->perform_login, 1);
		as_error_append(err, as_node_get_address_string(node));
		return status;
	}

	as_session* old = node->session;

	as_store_ptr_rls((void**)&node->session, node_info.session);
	as_store_uint8(&node->perform_login, 0);

	if (old) {
		// Put old session on garbage collector stack.
		as_gc_item item;
		item.data = old;
		item.release_fn = (as_release_fn)release_session;
		as_vector_append(cluster->gc, &item);
	}
	return AEROSPIKE_OK;
}

as_status
as_node_ensure_login_shm(as_error* err, as_node* node)
{
	if (as_load_uint8(&node->perform_login) ||
		(node->session && node->session->expiration > 0 && cf_getns() >= node->session->expiration)) {
		as_socket sock;
		uint64_t deadline_ms = as_socket_deadline(node->cluster->conn_timeout_ms);
		as_status status = as_node_create_socket(err, node, NULL, &sock, deadline_ms);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		status = as_node_login(err, node, &sock);

		if (status != AEROSPIKE_OK) {
			as_node_close_socket(node, &sock);
			return status;
		}

		// Shared memory prole tender only needs updated session token and not the socket.
		// Close socket immediately.
		as_node_close_socket(node, &sock);
	}
	return AEROSPIKE_OK;
}

static bool
as_node_should_login(as_node* node)
{
	// Return true if previous user authentication failed or session token expired.
	return as_load_uint8(&node->perform_login) ||
		(node->session && node->session->expiration > 0 && cf_getns() >= node->session->expiration);
}

bool
as_node_has_rack(as_node* node, const char* ns, int rack_id)
{
	as_racks* racks = as_racks_load(&node->racks);

	if (! racks) {
		return false;
	}

	// Reserve racks.
	as_incr_uint32(&racks->ref_count);

	// Try optimized check.
	if (racks->size == 0) {
		bool result = (racks->rack_id == rack_id);
		as_racks_release(racks);
		return result;
	}

	// Must search through namespaces.
	as_rack* r = racks->racks;

	for (uint32_t i = 0; i < racks->size; i++) {
		if (strcmp(r->ns, ns) == 0) {
			bool result = (r->rack_id == rack_id);
			as_racks_release(racks);
			return result;
		}
		r++;
	}
	as_racks_release(racks);
	return false;
}

static as_status
as_node_get_tend_connection(as_error* err, as_node* node)
{
	as_cluster* cluster = node->cluster;
	as_status status = AEROSPIKE_OK;

	if (node->info_socket.fd < 0) {
		// Try to open a new socket.
		as_socket sock;
		uint64_t deadline_ms = as_socket_deadline(cluster->conn_timeout_ms);
		status = as_node_create_socket(err, node, NULL, &sock, deadline_ms);

		if (status) {
			return status;
		}

		if (cluster->auth_enabled) {
			if (!node->session || as_node_should_login(node)) {
				status = as_node_login(err, node, &sock);

				if (status != AEROSPIKE_OK) {
					as_node_close_socket(node, &sock);
					return status;
				}
			}
			else {
				bool rejected = false;
				status = as_authenticate(cluster, err, &sock, node, node->session, 0, deadline_ms, NULL,
										 &rejected);

				if (status != AEROSPIKE_OK) {
					as_node_add_conn_auth_failure(node);

					if (!rejected) {
						// Timeout or network error. Fail the refresh instead of a login that
						// would also wait on this socket. A timeout leaves the message empty.
						if (err->message[0] == 0) {
							as_error_update(err, status, "Token authentication failed: %s",
								as_node_get_address_string(node));
						}
						as_node_close_socket(node, &sock);
						return status;
					}

					// Server rejected the token. Login again for a new session token.
					status = as_node_login(err, node, &sock);

					if (status != AEROSPIKE_OK) {
						as_node_close_socket(node, &sock);
						return status;
					}
				}
			}
		}
		node->info_socket = sock;
		as_node_send_user_agent(node);
	}
	else {
		if (cluster->auth_enabled && as_node_should_login(node)) {
			status = as_node_login(err, node, &node->info_socket);

			if (status != AEROSPIKE_OK) {
				as_node_close_socket(node, &node->info_socket);
				return status;
			}
		}

		if (node->retry_user_agent) {
			as_node_send_user_agent(node);
		}
	}
	return status;
}

static uint8_t*
as_node_get_info(as_error* err, as_node* node, const char* names, size_t names_len, uint64_t deadline_ms, uint8_t* stack_buf)
{
	as_socket* sock = &node->info_socket;
	
	// Prepare the write request buffer.
	size_t write_size = sizeof(as_proto) + names_len;
	as_proto* proto = (as_proto*)stack_buf;
	
	proto->sz = names_len;
	proto->version = AS_PROTO_VERSION;
	proto->type = AS_INFO_MESSAGE_TYPE;
	as_proto_swap_to_be(proto);
	
	memcpy((void*)(stack_buf + sizeof(as_proto)), (const void*)names, names_len);

	// Write the request. Note that timeout_ms is never 0.
	if (as_socket_write_deadline(err, sock, node, stack_buf, write_size, 0, deadline_ms) != AEROSPIKE_OK) {
		return 0;
	}
	
	as_ns_metrics* metrics = NULL;

	if (as_cluster_sample_operational(node->cluster)) {
		metrics = as_node_prepare_metrics(node, NULL);
	}

	if (metrics) {
		as_node_add_bytes_out(metrics, write_size);
	}

	// Reuse the buffer, read the response - first 8 bytes contains body size.
	if (as_socket_read_deadline(err, sock, node, stack_buf, sizeof(as_proto), 0, deadline_ms, NULL) != AEROSPIKE_OK) {
		return 0;
	}

	proto = (as_proto*)stack_buf;

	uint64_t bytes_in = sizeof(as_proto);
	as_status status = as_proto_parse_type(err, proto, AS_INFO_MESSAGE_TYPE);

	if (status) {
		return 0;
	}

	// Sanity check body size.
	if (proto->sz == 0 || proto->sz > 512 * 1024) {
		as_error_update(err, AEROSPIKE_ERR_CLIENT, "Invalid info response size %lu", proto->sz);
		return 0;
	}
	
	// Allocate a buffer if the response is bigger than the stack buffer -
	// caller must free it if this call succeeds. Note that proto is overwritten
	// if stack_buf is used, so we save the sz field here.
	size_t proto_sz = proto->sz;
	uint8_t* rbuf = proto_sz >= INFO_STACK_BUF_SIZE ? (uint8_t*)cf_malloc(proto_sz + 1) : stack_buf;
	
	if (! rbuf) {
		as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "Allocation failed for info response");
		return 0;
	}
	
	// Read the response body.
	if (as_socket_read_deadline(err, sock, node, rbuf, proto_sz, 0, deadline_ms, NULL) != AEROSPIKE_OK) {
		if (rbuf != stack_buf) {
			cf_free(rbuf);
		}
		return 0;
	}
	
	if (metrics) {
		bytes_in += proto_sz;
		as_node_add_bytes_in(metrics, bytes_in);
	}

	// Null-terminate the response body and return it.
	rbuf[proto_sz] = 0;
	return rbuf;
}

static as_status
as_node_verify_name(as_error* err, as_node* node, const char* name)
{
	if (name == 0 || *name == 0) {
		return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "Node name not returned from info request.");
	}
	
	if (strcmp(node->name, name) != 0) {
		// Set node to inactive immediately.
		// Make volatile write so changes are reflected in other threads.
		as_store_uint8_rls(&node->active, false);
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Node name has changed. Old=%s New=%s", node->name, name);
	}
	return AEROSPIKE_OK;
}

static void
as_node_restart(as_cluster* cluster, as_node* node)
{
	as_node_reset_error_rate(node);

	// Balance sync connections.
	as_node_balance_connections(node);

	if (as_event_loop_capacity > 0 && !as_event_single_thread) {
		as_event_node_balance_connections(cluster, node);
	}
}

bool
as_node_valid_error_rate(as_node* node)
{
	return as_load_uint32(&node->error_rate) <= node->max_error_rate;
}

void
as_node_reset_error_rate(as_node* node)
{
	if (as_node_valid_error_rate(node)) {
		as_store_uint32(&node->error_rate, 0);

		// Double max_error_rate until cluster max_error_rate is reached.
		if (node->max_error_rate != node->cluster->max_error_rate) {
			uint32_t max = node->max_error_rate * 2;
			node->max_error_rate = (max <= node->cluster->max_error_rate)?
				max : node->cluster->max_error_rate;
		}
	}
	else {
		// Error rate was breached. Next error rate trigger is half.
		as_store_uint32(&node->error_rate, 0);
		node->max_error_rate = (node->max_error_rate >= 4)?
			node->max_error_rate / 2 : 1;
	}
}

static const char INFO_STR_CHECK_RACK[] = "node\npeers-generation\npartition-generation\nrebalance-generation\n";
static const char INFO_STR_CHECK_PEERS[] = "node\npeers-generation\npartition-generation\n";

static as_status
as_node_process_response(as_cluster* cluster, as_error* err, as_node* node, as_vector* values,
						 as_peers* peers)
{
	as_status status;

	for (uint32_t i = 0; i < values->size; i++) {
		as_name_value* nv = as_vector_get(values, i);
		
		status = as_info_validate_item(err, nv->value);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		if (strcmp(nv->name, "node") == 0) {
			status = as_node_verify_name(err, node, nv->value);
			
			if (status != AEROSPIKE_OK) {
				return status;
			}
		}
		else if (strcmp(nv->name, "peers-generation") == 0) {
			uint32_t gen = (uint32_t)strtoul(nv->value, NULL, 10);
			if (node->peers_generation != gen) {
				peers->gen_changed = true;

				if (node->peers_generation > gen && node->peers_generation != 0xFFFFFFFF) {
					as_log_info("Quick node restart detected: node=%s oldgen=%u newgen=%u",
						as_node_get_address_string(node), node->peers_generation, gen);

					as_node_restart(cluster, node);
				}
			}
		}
		else if (strcmp(nv->name, "partition-generation") == 0) {
			uint32_t gen = (uint32_t)strtoul(nv->value, NULL, 10);
			if (node->partition_generation != gen) {
				node->partition_changed = true;
			}
		}
		else if (strcmp(nv->name, "rebalance-generation") == 0) {
			uint32_t gen = (uint32_t)strtoul(nv->value, NULL, 10);
			if (node->rebalance_generation != gen) {
				node->rebalance_changed = true;
			}
		}
		else {
			return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Did not request info '%s'",
				nv->name);
		}
	}
	return AEROSPIKE_OK;
}

/**
 * Request current status from server node.
 */
as_status
as_node_refresh(as_cluster* cluster, as_error* err, as_node* node, as_peers* peers)
{
	as_status status = as_node_get_tend_connection(err, node);
	
	if (status != AEROSPIKE_OK) {
		return status;
	}

	// Set new deadline because login may have occurred which can take a long time.
	uint64_t deadline_ms = as_socket_deadline(cluster->conn_timeout_ms);

	const char* command;
	size_t command_len;
	
	if (cluster->rack_aware) {
		command = INFO_STR_CHECK_RACK;
		command_len = sizeof(INFO_STR_CHECK_RACK) - 1;
	}
	else {
		command = INFO_STR_CHECK_PEERS;
		command_len = sizeof(INFO_STR_CHECK_PEERS) - 1;
	}

	uint8_t stack_buf[INFO_STACK_BUF_SIZE];
	uint8_t* buf = as_node_get_info(err, node, command, command_len, deadline_ms, stack_buf);
	
	if (! buf) {
		as_node_close_socket(node, &node->info_socket);
		return err->code;
	}
	
	as_vector values;
	as_vector_inita(&values, sizeof(as_name_value), 4);
	
	as_info_parse_multi_response((char*)buf, &values);

	status = as_node_process_response(cluster, err, node, &values, peers);

	if (status == AEROSPIKE_ERR_CLIENT) {
		as_node_close_socket(node, &node->info_socket);
	}
		
	if (buf != stack_buf) {
		cf_free(buf);
	}

	as_vector_destroy(&values);

	if (status == AEROSPIKE_OK) {
		peers->refresh_count++;

		// Reload peers, partitions and racks if there were failures on previous tend.
		if (node->failures > 0) {
			peers->gen_changed = true;
			node->partition_changed = true;
			node->rebalance_changed = cluster->rack_aware;
		}
		node->failures = 0;
		node->failed_tends = 0;
		node->move_tries = 0;
		node->has_move_address = false;
	}
	return status;
}

static const char INFO_STR_PEERS_TLS_STD[] = "peers-tls-std\n";
static const char INFO_STR_PEERS_CLEAR_STD[] = "peers-clear-std\n";

// Alternate peers are requested together with the standard peers in one round trip. The standard
// list is only the completeness baseline.
static const char INFO_STR_PEERS_TLS_ALT_STD[] = "peers-tls-std\npeers-tls-alt\n";
static const char INFO_STR_PEERS_CLEAR_ALT_STD[] = "peers-clear-std\npeers-clear-alt\n";

static as_status
as_node_process_peers(as_cluster* cluster, as_error* err, as_node* node, as_vector* values, as_peers* peers)
{
	char* selected = NULL;
	char* std = NULL;
	bool alt = cluster->use_services_alternate;

	for (uint32_t i = 0; i < values->size; i++) {
		as_name_value* nv = as_vector_get(values, i);
		
		if (strcmp(nv->name, "peers-tls-alt") == 0 ||
			strcmp(nv->name, "peers-clear-alt") == 0) {
			selected = nv->value;
		}
		else if (strcmp(nv->name, "peers-tls-std") == 0 ||
			strcmp(nv->name, "peers-clear-std") == 0) {
			if (alt) {
				std = nv->value;
			}
			else {
				selected = nv->value;
			}
		}
		else {
			return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Node %s did not request info '%s'", node->name, nv->name);
		}
	}

	if (! selected) {
		return AEROSPIKE_OK;
	}

	if (alt && ! std) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT,
			"Node %s did not return standard peers needed to verify alternate peers", node->name);
	}
	return as_peers_parse_peers(peers, err, cluster, node, selected, alt ? std : NULL);
}

as_status
as_node_refresh_peers(as_cluster* cluster, as_error* err, as_node* node, as_peers* peers)
{
	as_log_debug("Update peers for node %s", as_node_get_address_string(node));

	uint64_t deadline_ms = as_socket_deadline(cluster->conn_timeout_ms);
	const char* command;
	size_t command_len;

	if (cluster->tls_ctx) {
		if (cluster->use_services_alternate) {
			command = INFO_STR_PEERS_TLS_ALT_STD;
			command_len = sizeof(INFO_STR_PEERS_TLS_ALT_STD) - 1;
		}
		else {
			command = INFO_STR_PEERS_TLS_STD;
			command_len = sizeof(INFO_STR_PEERS_TLS_STD) - 1;
		}
	}
	else {
		if (cluster->use_services_alternate) {
			command = INFO_STR_PEERS_CLEAR_ALT_STD;
			command_len = sizeof(INFO_STR_PEERS_CLEAR_ALT_STD) - 1;
		}
		else {
			command = INFO_STR_PEERS_CLEAR_STD;
			command_len = sizeof(INFO_STR_PEERS_CLEAR_STD) - 1;
		}
	}
	
	uint8_t stack_buf[INFO_STACK_BUF_SIZE];
	uint8_t* buf = as_node_get_info(err, node, command, command_len, deadline_ms, stack_buf);
	
	if (! buf) {
		as_node_close_socket(node, &node->info_socket);
		return err->code;
	}
	
	as_vector values;
	as_vector_inita(&values, sizeof(as_name_value), 4);
	
	as_info_parse_multi_response((char*)buf, &values);
	as_status status = as_node_process_peers(cluster, err, node, &values, peers);
	
	if (buf != stack_buf) {
		cf_free(buf);
	}
	
	as_vector_destroy(&values);

	if (status == AEROSPIKE_OK) {
		peers->refresh_count++;
	}
	return status;
}

static const char INFO_STR_GET_REPLICAS_REGIME[] = "partition-generation\nreplicas\n";

static as_status
as_node_process_partitions(as_cluster* cluster, as_error* err, as_node* node, as_vector* values)
{
	for (uint32_t i = 0; i < values->size; i++) {
		as_name_value* nv = as_vector_get(values, i);
		
		if (strcmp(nv->name, "partition-generation") == 0) {
			node->partition_generation = (uint32_t)strtoul(nv->value, NULL, 10);
		}
		else if (strcmp(nv->name, "replicas") == 0) {
			as_partition_tables_update_all(cluster, node, nv->value);
		}
		else {
			return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Node %s did not request info '%s'", node->name, nv->name);
		}
	}
	return AEROSPIKE_OK;
}

as_status
as_node_refresh_partitions(as_cluster* cluster, as_error* err, as_node* node)
{
	as_log_debug("Update partition map for node %s", as_node_get_address_string(node));

	uint64_t deadline_ms = as_socket_deadline(cluster->conn_timeout_ms);
	const char* command = INFO_STR_GET_REPLICAS_REGIME;
	size_t command_len = sizeof(INFO_STR_GET_REPLICAS_REGIME) - 1;

	uint8_t stack_buf[INFO_STACK_BUF_SIZE];
	uint8_t* buf = as_node_get_info(err, node, command, command_len, deadline_ms, stack_buf);

	if (! buf) {
		as_node_close_socket(node, &node->info_socket);
		return err->code;
	}

	as_vector values;
	as_vector_inita(&values, sizeof(as_name_value), 4);

	as_info_parse_multi_response((char*)buf, &values);
	as_status status = as_node_process_partitions(cluster, err, node, &values);

	if (buf != stack_buf) {
		cf_free(buf);
	}

	as_vector_destroy(&values);
	return status;
}

/**
 * Use non-inline function for garbarge collector function pointer reference.
 * Forward to inlined release.
 */
static void
release_racks(as_racks* racks)
{
	as_racks_release(racks);
}

static void
as_node_replace_racks(as_cluster* cluster, as_node* node, as_racks* racks)
{
	racks->ref_count = 1;
	racks->pad = 0;

	if (cluster->shm_info) {
		as_shm_node_replace_racks(cluster->shm_info->cluster_shm, node, racks);
	}

	as_racks* old = node->racks;

	as_store_ptr_rls((void**)&node->racks, racks);

	if (old) {
		// Put old racks on garbage collector stack.
		as_gc_item item;
		item.data = old;
		item.release_fn = (as_release_fn)release_racks;
		as_vector_append(cluster->gc, &item);
	}
}

static as_status
as_node_parse_racks(as_cluster* cluster, as_error* err, as_node* node, char* buf)
{
	// Use destructive parsing (ie modifying input buffer with null termination) for performance.
	// Receive format: <ns1>:<rack1>;<ns2>:<rack2>...\n

	// First, check if rack_ids are the same and get size of racks array.
	int rack_id = 0;
	bool first = true;
	bool same = true;
	char* p = buf;
	uint32_t size = 0;

	while (*p) {
		if (*p == ':') {
			p++;
			size++;

			if (same) {
				int r = (int)strtol(p, NULL, 10);

				if (first) {
					rack_id = r;
					first = false;
				}
				else if (rack_id != r) {
					same = false;
				}
			}
		}
		else {
			p++;
		}
	}

	if (same) {
		// Create optimized version of racks structure.
		as_racks* racks = cf_malloc(sizeof(as_racks));
		racks->rack_id = rack_id;
		racks->size = 0;
		as_node_replace_racks(cluster, node, racks);
		return AEROSPIKE_OK;
	}

	// Parse unoptimized version of racks structure.
	as_racks* racks = cf_malloc(sizeof(as_racks) + (sizeof(as_rack) * size));
	racks->rack_id = 0;
	racks->size = size;

	p = buf;
	char* begin = 0;
	char* ns = p;
	int64_t len;
	int current = 0;

	while (*p) {
		if (*p == ':') {
			// Parse namespace.
			*p = 0;
			len = p - ns;

			if (len <= 0 || len >= 32) {
				return as_error_update(err, AEROSPIKE_ERR_CLIENT,
									   "Racks update. Invalid rack namespace %s", ns);
			}
			begin = ++p;

			// Parse rack.
			while (*p) {
				if (*p == ';' || *p == '\n') {
					*p = 0;
					break;
				}
				p++;
			}

			int r = (int)strtol(begin, NULL, 10);
			as_rack* rack = &racks->racks[current++];

			strcpy(rack->ns, ns);
			rack->rack_id = r;
			ns = ++p;
		}
		else {
			p++;
		}
	}

	as_node_replace_racks(cluster, node, racks);
	return AEROSPIKE_OK;
}

void
as_node_enable_metrics(as_node* node, const as_metrics_policy* policy)
{
	// This function is always called under cluster->metrics_lock.
	as_ns_metrics** array = node->metrics;
	uint8_t max = node->metrics_size;

	for (uint8_t i = 0; i < max; i++) {
		as_ns_metrics* metrics = array[i];

		for (uint8_t j = 0; j < AS_LATENCY_TYPE_MAX; j++) {
			as_latency_gc_init(node->cluster, &metrics->latency[j], policy);
		}
	}

	// See as_node.conn_latency. Cleared when operational metrics are off so a
	// later enable starts a new histogram.
	if (policy->operational_enabled) {
		as_latency_gc_init(node->cluster, &node->conn_latency, policy);
	}
	else {
		as_latency_gc_publish(node->cluster, &node->conn_latency, NULL);
	}
}

static inline as_ns_metrics*
as_node_find_namespace(as_node* node, const char* ns)
{
	as_ns_metrics** array = node->metrics;
	uint8_t max = node->metrics_size;

	for (uint8_t i = 0; i < max; i++) {
		as_ns_metrics* metrics = array[i];

		// Use reference equality for performance. The passed in namespace comes from the cluster
		// partition_tables which only allows new namespaces to be added and never modifies or
		// removes existing namespaces.
		if (metrics->ns == ns) {
			return metrics;
		}
	}
	return NULL;
}

static as_ns_metrics*
as_node_append_metrics(as_node* node, const char* ns)
{
	as_cluster* cluster = node->cluster;

	// Must create new namespace metrics under lock.
	pthread_mutex_lock(&cluster->metrics_lock);

	if (node->metrics_size >= AS_MAX_METRICS_NAMESPACES) {
		as_log_error("Metric discarded. Max namespaces reached: %u", AS_MAX_METRICS_NAMESPACES);
		pthread_mutex_unlock(&cluster->metrics_lock);
		return NULL;
	}

	// Lookup again under lock.
	as_ns_metrics* metrics = as_node_find_namespace(node, ns);

	if (!metrics) {
		metrics = cf_calloc(1, sizeof(as_ns_metrics));
		metrics->ns = ns;

		uint8_t latency_columns;
		uint8_t latency_shift;
		as_metrics_latency_unit latency_unit;

		if (cluster->metrics_enabled) {
			latency_columns = cluster->metrics_latency_columns;
			latency_shift = cluster->metrics_latency_shift;
			latency_unit = cluster->metrics_latency_unit;
		}
		else {
			latency_columns = 1;
			latency_shift = 1;
			latency_unit = AS_METRICS_LATENCY_MILLISECONDS;
		}

		for (uint8_t i = 0; i < AS_LATENCY_TYPE_MAX; i++) {
			metrics->latency[i] = as_latency_create(latency_columns, latency_shift, latency_unit);
		}
		node->metrics[node->metrics_size++] = metrics;
	}
	pthread_mutex_unlock(&cluster->metrics_lock);
	return metrics;
}

as_ns_metrics*
as_node_prepare_metrics(as_node* node, const char* ns)
{
	// Namespace will be NULL for batch and creating min connections.
	if (!ns) {
		ns = as_ns_empty;
	}

	as_ns_metrics* metrics = as_node_find_namespace(node, ns);

	if (!metrics) {
		metrics = as_node_append_metrics(node, ns);
	}
	return metrics;
}

void
as_node_add_attempt_latency(as_ns_metrics* metrics, as_latency_type latency_type, uint64_t elapsed_nanos)
{
	if (!metrics) {
		return;
	}

	as_latency_add(metrics->latency[latency_type], elapsed_nanos);
}

static as_latency*
as_node_prepare_conn_latency(as_node* node)
{
	as_cluster* cluster = node->cluster;

	// as_node_enable_metrics() also publishes this slot and holds the same lock.
	pthread_mutex_lock(&cluster->metrics_lock);
	as_latency* latency = node->conn_latency;

	if (!latency) {
		uint8_t columns = cluster->metrics_latency_columns;
		uint8_t shift = cluster->metrics_latency_shift;
		as_metrics_latency_unit unit = cluster->metrics_latency_unit;

		if (columns == 0) {
			columns = 1;
			shift = 1;
			unit = AS_METRICS_LATENCY_MILLISECONDS;
		}

		latency = as_latency_create(columns, shift, unit);
		as_store_ptr_rls((void**)&node->conn_latency, latency);
	}
	pthread_mutex_unlock(&cluster->metrics_lock);
	return latency;
}

void
as_node_add_conn_latency(as_node* node, uint64_t elapsed_nanos)
{
	as_latency* latency = node->conn_latency;

	if (!latency) {
		latency = as_node_prepare_conn_latency(node);
	}

	as_latency_add(latency, elapsed_nanos);
}

void
as_node_add_error(as_node* node, const char* ns, as_ns_metrics* metrics)
{
	// Error counts are always on. If metrics not enabled, still increment count.
	if (!metrics) {
		metrics = as_node_prepare_metrics(node, ns);

		if (!metrics) {
			return;
		}
	}
	as_incr_uint64(&metrics->error_count);
}

static bool
as_node_message_is_client_timeout(const char* message)
{
	if (!message) {
		return false;
	}

	// See as_event_retry_timeout(), as_event_total_timeout(), and as_pipe_timeout().
	if (strncmp(message, "Client timeout", sizeof("Client timeout") - 1) == 0) {
		return true;
	}
	return strncmp(message, "Pipeline timeout", sizeof("Pipeline timeout") - 1) == 0;
}

void
as_node_add_terminal_result(as_node* node, const char* ns, as_ns_metrics* metrics, as_error* err)
{
	bool server_timeout;

	if (!node || !err) {
		return;
	}

	// Return before the lookup below, which can create namespace metrics.
	switch (err->code) {
	case AEROSPIKE_OK:
	case AEROSPIKE_ERR_RECORD_NOT_FOUND:
	case AEROSPIKE_ERR_NO_MORE_CONNECTIONS:
	case AEROSPIKE_MAX_ERROR_RATE:
	case AEROSPIKE_ERR_INVALID_NODE:
		return;

	default:
		break;
	}

	if (!metrics) {
		metrics = as_node_prepare_metrics(node, ns);

		if (!metrics) {
			return;
		}
	}

	switch (err->code) {
	case AEROSPIKE_ERR_TIMEOUT:
		// Sync client timeouts leave the message empty. Async client timeouts
		// start with "Client timeout", or "Pipeline timeout" for a pipelined
		// command. Any other timeout text came from the server.
		// These snapshot counters do not change as_node_stats.timeout_count.
		server_timeout = err->message[0] != '\0' &&
			!as_node_message_is_client_timeout(err->message);

		if (server_timeout) {
			as_incr_uint64(&metrics->server_timeout_count);
		}
		else {
			as_incr_uint64(&metrics->client_timeout_count);
		}
		break;

	case AEROSPIKE_ERR_DEVICE_OVERLOAD:
		as_incr_uint64(&metrics->device_overload_count);
		break;

	case AEROSPIKE_ERR_RECORD_BUSY:
		as_incr_uint64(&metrics->snapshot_key_busy_count);
		break;

	case AEROSPIKE_ERR_RECORD_TOO_BIG:
		as_incr_uint64(&metrics->record_too_big_count);
		break;

	default:
		as_incr_uint64(&metrics->snapshot_error_count);
		break;
	}
}

void
as_node_add_timeout(as_node* node, const char* ns, as_ns_metrics* metrics)
{
	// Timeout counts are always on. If metrics not enabled, still increment count.
	if (!metrics) {
		metrics = as_node_prepare_metrics(node, ns);

		if (!metrics) {
			return;
		}
	}
	as_incr_uint64(&metrics->timeout_count);
}

void
as_node_add_key_busy(as_node* node, const char* ns, as_ns_metrics* metrics)
{
	// Key busy counts are always on. If metrics not enabled, still increment count.
	if (!metrics) {
		metrics = as_node_prepare_metrics(node, ns);

		if (!metrics) {
			return;
		}
	}
	as_incr_uint64(&metrics->key_busy_count);
}

static as_status
as_node_process_racks(as_cluster* cluster, as_error* err, as_node* node, as_vector* values)
{
	for (uint32_t i = 0; i < values->size; i++) {
		as_name_value* nv = as_vector_get(values, i);

		as_status status = as_info_validate_item(err, nv->value);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		if (strcmp(nv->name, "rebalance-generation") == 0) {
			node->rebalance_generation = (uint32_t)strtoul(nv->value, NULL, 10);
		}
		else if (strcmp(nv->name, "rack-ids") == 0) {
			return as_node_parse_racks(cluster, err, node, nv->value);
		}
		else {
			return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Did not request info '%s'",
				nv->name);
		}
	}
	return AEROSPIKE_OK;
}

static const char INFO_STR_GET_RACKS[] = "rebalance-generation\nrack-ids\n";

as_status
as_node_refresh_racks(as_cluster* cluster, as_error* err, as_node* node)
{
	as_log_debug("Update racks for node %s", as_node_get_address_string(node));

	uint64_t deadline_ms = as_socket_deadline(cluster->conn_timeout_ms);

	uint8_t stack_buf[INFO_STACK_BUF_SIZE];
	uint8_t* buf = as_node_get_info(err, node, INFO_STR_GET_RACKS, sizeof(INFO_STR_GET_RACKS) - 1, deadline_ms, stack_buf);

	if (! buf) {
		as_node_close_socket(node, &node->info_socket);
		return err->code;
	}

	as_vector values;
	as_vector_inita(&values, sizeof(as_name_value), 4);

	as_info_parse_multi_response((char*)buf, &values);
	as_status status = as_node_process_racks(cluster, err, node, &values);

	if (buf != stack_buf) {
		cf_free(buf);
	}

	as_vector_destroy(&values);
	return status;
}
