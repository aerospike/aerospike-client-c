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
#include <aerospike/as_cluster.h>
#include <aerospike/as_address.h>
#include <aerospike/as_admin.h>
#include <aerospike/as_command.h>
#include <aerospike/as_config_file.h>
#include <aerospike/as_conn_recover.h>
#include <aerospike/as_cpu.h>
#include <aerospike/as_info.h>
#include <aerospike/as_log_macros.h>
#include <aerospike/as_lookup.h>
#include <aerospike/as_lookup_internal.h>
#include <aerospike/as_password.h>
#include <aerospike/as_peers.h>
#include <aerospike/as_random.h>
#include <aerospike/as_shm_cluster.h>
#include <aerospike/as_socket.h>
#include <aerospike/as_string.h>
#include <aerospike/as_string_builder.h>
#include <aerospike/as_thread.h>
#include <aerospike/as_tls.h>
#include <aerospike/as_vector.h>

#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_byte_order.h>
#include <citrusleaf/cf_clock.h>

#include "as_discovery_internal.h"

//---------------------------------
// Globals
//---------------------------------

extern uint32_t as_event_loop_capacity;
extern bool as_event_single_thread;
uint32_t as_cluster_count = 0;

//---------------------------------
// Function Declarations
//---------------------------------

as_status
as_node_refresh(as_cluster* cluster, as_error* err, as_node* node, as_peers* peers);

as_status
as_node_refresh_peers(as_cluster* cluster, as_error* err, as_node* node, as_peers* peers);

as_status
as_node_refresh_partitions(as_cluster* cluster, as_error* err, as_node* node);

as_status
as_node_refresh_racks(as_cluster* cluster, as_error* err, as_node* node);

void
as_event_balance_connections(as_cluster* cluster);

//---------------------------------
// Functions
//---------------------------------

static inline void
set_nodes(as_cluster* cluster, as_nodes* nodes)
{
	as_store_ptr_rls((void**)&cluster->nodes, nodes);
}

static as_nodes*
as_nodes_create(uint32_t capacity)
{
	size_t size = sizeof(as_nodes) + (sizeof(as_node*) * capacity);
	as_nodes* nodes = cf_malloc(size);
	memset(nodes, 0, size);
	nodes->ref_count = 1;
	nodes->size = capacity;
	return nodes;
}

void
as_nodes_destroy(as_nodes* nodes)
{
	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];
		as_node_release(node);
	}
	cf_free(nodes);
}

/**
 * Use non-inline function for garbarge collector function pointer reference.
 * Forward to inlined release.
 */
static void
release_nodes(as_nodes* nodes)
{
	as_nodes_release(nodes);
}

static inline void
as_cluster_node_failure(as_node* node)
{
	node->failures++;
}

static void
as_cluster_event_notify(as_cluster* cluster, as_node* node, as_cluster_event_type type)
{
	if (! cluster->event_callback) {
		return;
	}

	if (node != NULL) {
		as_cluster_event event = {
			.node_name = node->name,
			.node_address = as_node_get_address_string(node),
			.udata = cluster->event_callback_udata,
			.type = type
		};
		cluster->event_callback(&event);
	}
	else {
		as_cluster_event event = {
			.node_name = "",
			.node_address = "",
			.udata = cluster->event_callback_udata,
			.type = type
		};
		cluster->event_callback(&event);
	}
}

static bool
as_cluster_has_partition_query(as_nodes* nodes)
{
	if (nodes->size == 0) {
		return false;
	}

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];

		if ((node->features & AS_FEATURES_PARTITION_QUERY) == 0) {
			return false;
		}
	}
	return true;
}

static bool
as_cluster_has_order_by(as_nodes* nodes)
{
	if (nodes->size == 0) {
		return false;
	}

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];

		if ((node->features & AS_FEATURES_ORDER_BY) == 0) {
			return false;
		}
	}
	return true;
}

static bool
as_cluster_has_query_ops_projection_ext(as_nodes* nodes)
{
	if (nodes->size == 0) {
		return false;
	}

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];

		if ((node->features & AS_FEATURES_HAS_QUERY_OPS_PROJECTION_EXT) == 0) {
			return false;
		}
	}

	return true;
}

as_status
as_cluster_reserve_all_nodes(as_cluster* cluster, as_error* err, as_nodes** nodes)
{
	as_nodes* nds = as_nodes_reserve(cluster);

	if (nds->size == 0) {
		as_nodes_release(nds);
		return as_error_set_message(err, AEROSPIKE_ERR_SERVER,
									"Command failed because cluster is empty.");
	}

	*nodes = nds;
	return AEROSPIKE_OK;
}

as_status
as_cluster_validate_size(as_cluster* cluster, as_error* err, uint32_t* size)
{
	as_nodes* nodes = as_nodes_reserve(cluster);
	*size = nodes->size;
	as_nodes_release(nodes);

	if (*size == 0) {
		return as_error_set_message(err, AEROSPIKE_ERR_SERVER,
									"Command failed because cluster is empty.");
	}
	return AEROSPIKE_OK;
}

/**
 * Add nodes using copy on write semantics.
 */
static void
as_cluster_add_nodes_copy(as_cluster* cluster, as_vector* /* <as_node*> */ nodes_to_add)
{
	// Log node additions.
	for (uint32_t i = 0; i < nodes_to_add->size; i++) {
		as_node* node = as_vector_get_ptr(nodes_to_add, i);
		as_log_info("Add node %s %s", node->name, as_node_get_address_string(node));
		as_cluster_event_notify(cluster, node, AS_CLUSTER_ADD_NODE);
	}

	pthread_mutex_lock(&cluster->metrics_lock);

	for (uint32_t i = 0; i < nodes_to_add->size; i++) {
		as_node* node = as_vector_get_ptr(nodes_to_add, i);
		as_metrics_departed_move_to_prior(cluster, node);
	}
	pthread_mutex_unlock(&cluster->metrics_lock);
	
	// Create temporary nodes array.
	as_nodes* nodes_old = cluster->nodes;
	as_nodes* nodes_new = as_nodes_create(nodes_old->size + nodes_to_add->size);

	// Add existing nodes. Reserve each node because when nodes_old is destroyed, these nodes
	// will be released.
	for (uint32_t i = 0; i < nodes_old->size; i++) {
		as_node* node = nodes_old->array[i];
		as_node_reserve(node);
		nodes_new->array[i] = node;
	}

	// Add new nodes. New nodes already have ref_count set to 1, so no need to reserve.
	memcpy(&nodes_new->array[nodes_old->size], nodes_to_add->list, sizeof(as_node*) * nodes_to_add->size);

	// Replace nodes with copy.
	set_nodes(cluster, nodes_new);

	cluster->has_partition_query = as_cluster_has_partition_query(nodes_new);
	cluster->has_order_by = as_cluster_has_order_by(nodes_new);
	cluster->has_query_ops_projection_ext = as_cluster_has_query_ops_projection_ext(nodes_new);

	// Put old nodes on garbage collector stack.
	as_gc_item item;
	item.data = nodes_old;
	item.release_fn = (as_release_fn)release_nodes;
	as_vector_append(cluster->gc, &item);
}

static void
as_cluster_add_nodes(as_cluster* cluster, as_vector* /* <as_node*> */ nodes_to_add)
{
	as_cluster_add_nodes_copy(cluster, nodes_to_add);

	// Update shared memory nodes.
	if (cluster->shm_info) {
		as_shm_add_nodes(cluster, nodes_to_add);
	}
}

const char*
as_cluster_get_alternate_host(as_cluster* cluster, const char* hostname)
{
	// Configured seeds are only rewritten by the implicit static map over ip_map.
	// A registered translator never rewrites configured seeds, and ip_map is then NULL.
	// Useful when there are both internal and external addresses for the same node.
	const char* alt = hostname;

	if (cluster->translator_registered) {
		return alt;
	}

	if (cluster->ip_map) {
		as_vector* ip_map = cluster->ip_map;
		
		for (uint32_t i = 0; i < ip_map->size; i++) {
			as_addr_map* entry = as_vector_get(ip_map, i);
			if (strcmp(entry->orig, hostname) == 0) {
				// Found mapping for this address.  Use alternate.
				as_log_debug("Using %s instead of %s", entry->alt, hostname);
				alt = entry->alt;
				break;
			}
		}
	}
	return alt;
}

as_status
as_cluster_translate_address(
	as_cluster* cluster, as_error* err, const char* node_name, const char* tls_name,
	const char* host, uint16_t port, as_endpoint_source source, as_host* out
	)
{
	as_endpoint endpoint = {
		.node_name = node_name,
		.tls_name = tls_name,
		.host = host,
		.port = port,
		.source = source
	};

	as_host mapped = {.name = NULL, .tls_name = NULL, .port = 0};
	const char* name;
	bool found;

	if (cluster->translator_registered) {
		name = cluster->translator.name;
		found = cluster->translator.translate(&endpoint, &mapped, cluster->translator.udata);
	}
	else {
		as_vector* ip_map = cluster->ip_map;
		name = "static-map";
		found = ip_map ?
			as_discovery_static_map_translate((as_addr_map*)ip_map->list, ip_map->size, &endpoint, &mapped) :
			false;
	}
	return as_discovery_complete_translation(err, name, cluster->translation_on_miss, &endpoint,
		found, &mapped, out);
}

static bool
as_cluster_find_node_by_reference(as_vector* /* <as_node*> */ nodes_to_remove, as_node* filter);

// Return true if a node of the array other than the nodes being removed has the name.
static bool
as_cluster_has_live_name(as_nodes* nodes, as_vector* /* <as_node*> */ remove, const char* name)
{
	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];

		if (strcmp(node->name, name) == 0 && ! as_cluster_find_node_by_reference(remove, node)) {
			return true;
		}
	}
	return false;
}

static void
as_cluster_close_node(as_cluster* cluster, as_node* node)
{
	// There is no need to delete nodes from partition tables because the nodes
	// have already been set to inactive. Further connection requests will result
	// in an exception and a different node will be tried.
	as_error err;
	as_status status = AEROSPIKE_OK;

	pthread_mutex_lock(&cluster->metrics_lock);

	if (cluster->metrics_enabled) {
		status = as_metrics_runtime_node_close(&err, cluster, node);
	}
	pthread_mutex_unlock(&cluster->metrics_lock);

	if (status != AEROSPIKE_OK) {
		// Metrics failures should not interrupt cluster tend.
		// Log warning and continue processing.
		as_log_warn("Metrics error: %s %s", as_error_string(status), err.message);
	}
	as_node_deactivate(node);
}

/**
 * Remove and add nodes in one copy on write swap: log and notify each change, update the feature
 * flags and put the old array on the garbage collector stack. Removed nodes are released with the
 * old array, and are neither closed nor removed from shared memory here.
 */
void
as_cluster_replace_nodes_copy(
	as_cluster* cluster, as_vector* /* <as_node*> */ add, as_vector* /* <as_node*> */ remove
	)
{
	as_nodes* nodes_old = cluster->nodes;
	uint32_t keep = 0;

	for (uint32_t i = 0; i < nodes_old->size; i++) {
		if (! as_cluster_find_node_by_reference(remove, nodes_old->array[i])) {
			keep++;
		}
	}

	as_nodes* nodes_new = as_nodes_create(keep + add->size);
	uint32_t count = 0;

	for (uint32_t i = 0; i < nodes_old->size; i++) {
		as_node* node = nodes_old->array[i];

		if (as_cluster_find_node_by_reference(remove, node)) {
			as_log_info("Remove node %s %s", node->name, as_node_get_address_string(node));
			as_cluster_event_notify(cluster, node, AS_CLUSTER_REMOVE_NODE);
			// Released when nodes_old is destroyed.
		}
		else {
			// Reserve because nodes_old releases its nodes when destroyed.
			as_node_reserve(node);
			nodes_new->array[count++] = node;
		}
	}

	for (uint32_t i = 0; i < add->size; i++) {
		// New nodes already have ref_count set to 1, so no need to reserve.
		as_node* node = as_vector_get_ptr(add, i);
		as_log_info("Add node %s %s", node->name, as_node_get_address_string(node));
		as_cluster_event_notify(cluster, node, AS_CLUSTER_ADD_NODE);
		nodes_new->array[count++] = node;
	}

	set_nodes(cluster, nodes_new);

	cluster->has_partition_query = as_cluster_has_partition_query(nodes_new);
	cluster->has_order_by = as_cluster_has_order_by(nodes_new);
	cluster->has_query_ops_projection_ext = as_cluster_has_query_ops_projection_ext(nodes_new);

	if (nodes_new->size == 0) {
		as_cluster_event_notify(cluster, NULL, AS_CLUSTER_DISCONNECTED);
	}

	// Put old nodes on garbage collector stack.
	as_gc_item item;
	item.data = nodes_old;
	item.release_fn = (as_release_fn)release_nodes;
	as_vector_append(cluster->gc, &item);
}

/**
 * Add and remove nodes in one copy on write swap, so readers never see two nodes with one name
 * and the name of a replaced node is never missing. A node is registered under its name only
 * when no node added after it has the same name, so an older node of that name is removed too.
 * A newcomer whose name is still held is dropped. Removed nodes are deactivated only after the
 * swap is published. On return add holds the added nodes and remove is cleared. Return true if
 * any node was added.
 */
static bool
as_cluster_swap_nodes(
	as_cluster* cluster, as_vector* /* <as_node*> */ add, as_vector* /* <as_node*> */ remove
	)
{
	as_nodes* nodes_old = cluster->nodes;

	for (uint32_t i = 0; i < nodes_old->size; i++) {
		as_node* node = nodes_old->array[i];

		for (uint32_t j = i + 1; j < nodes_old->size; j++) {
			if (strcmp(nodes_old->array[j]->name, node->name) == 0) {
				as_peers_append_unique_node(remove, node);
				break;
			}
		}
	}

	uint32_t add_size = 0;

	for (uint32_t i = 0; i < add->size; i++) {
		as_node* node = as_vector_get_ptr(add, i);
		bool duplicate = as_cluster_has_live_name(nodes_old, remove, node->name);

		for (uint32_t j = 0; j < add_size && ! duplicate; j++) {
			duplicate = strcmp(((as_node*)as_vector_get_ptr(add, j))->name, node->name) == 0;
		}

		if (duplicate) {
			// The newcomer has no connections other than its tend socket yet.
			as_log_warn("Drop duplicate node %s %s", node->name, as_node_get_address_string(node));
			as_node_release(node);
			continue;
		}
		as_vector_set(add, add_size++, &node);
	}
	add->size = add_size;

	if (add->size == 0 && remove->size == 0) {
		return false;
	}

	// A collision can still drop a validated peer until it is added, so its connections are
	// created only now. The published array still holds only active nodes meanwhile.
	for (uint32_t i = 0; i < add->size; i++) {
		as_node_create_min_connections(as_vector_get_ptr(add, i));
	}

	as_cluster_replace_nodes_copy(cluster, add, remove);
	as_lookup_prune_valid_addresses(cluster, cluster->nodes);

	for (uint32_t i = 0; i < remove->size; i++) {
		as_cluster_close_node(cluster, as_vector_get_ptr(remove, i));
	}

	if (cluster->shm_info) {
		if (remove->size > 0) {
			// Shared memory keeps one slot per node name. A slot whose name is added again
			// keeps its active flag, and as_shm_add_nodes() changes its address in place, so
			// other processes never see the name missing.
			as_vector cleared;
			as_vector_inita(&cleared, sizeof(as_node*), remove->size);

			for (uint32_t i = 0; i < remove->size; i++) {
				as_node* node = as_vector_get_ptr(remove, i);

				if (! as_peers_find_local_node(add, node->name)) {
					as_vector_append(&cleared, &node);
				}
			}

			if (cleared.size > 0) {
				as_shm_remove_nodes(cluster, &cleared);
			}
			as_vector_destroy(&cleared);
		}

		if (add->size > 0) {
			as_shm_add_nodes(cluster, add);
		}
	}
	as_vector_clear(remove);
	return add->size > 0;
}

static void
as_cluster_refresh_peers(as_cluster* cluster, as_peers* peers)
{
	as_error error_local;
	as_vector* peer_nodes = &peers->nodes;

	as_vector nodes;
	as_vector_inita(&nodes, sizeof(as_node*), peer_nodes->size);

	// Iterate until peers have been refreshed and all new peers added.
	while (true) {
		// Copy peer node references.
		for (uint32_t i = 0; i < peer_nodes->size; i++) {
			as_node* node = as_vector_get_ptr(peer_nodes, i);
			as_vector_append(&nodes, &node);
		}

		// Reset peer nodes.
		as_vector_clear(peer_nodes);

		// Refresh peers of peers in order retrieve the node's peers_count which is
		// used in as_node_refresh_partitions(). This call might add even more peers.
		for (uint32_t i = 0; i < nodes.size; i++) {
			as_node* node = as_vector_get_ptr(&nodes, i);
			as_status status = as_node_refresh_peers(cluster, &error_local, node, peers);

			if (status != AEROSPIKE_OK) {
				as_log_warn("Node %s peers refresh failed: %s %s",
					node->name, as_error_string(status), error_local.message);
				as_cluster_node_failure(node);
			}
		}

		// Add new peer nodes and remove the nodes they replace in one swap.
		if (! as_cluster_swap_nodes(cluster, peer_nodes, &peers->nodes_to_remove)) {
			break;
		}
		as_vector_clear(&nodes);
	}
	as_vector_destroy(&nodes);
}

// Return true if addr is one of the addresses of iter.
static bool
as_cluster_is_resolved(as_address_iterator* iter, struct sockaddr* addr)
{
	for (struct addrinfo* ai = iter->addresses; ai; ai = ai->ai_next) {
		if (as_address_equals(ai->ai_addr, addr)) {
			return true;
		}
	}
	return false;
}

// Room kept for "; and N more" until the last seed is listed.
#define AS_SEED_FAILURES_TAIL 24

// The init error when no seed connects: each seed with the first error it failed with.
typedef struct as_seed_failures_s {
	char message[AS_ERROR_MESSAGE_MAX_SIZE];
	uint32_t len;
	uint32_t count;
	uint32_t added;
	uint32_t omitted;
} as_seed_failures;

static void
as_seed_failures_init(as_seed_failures* f, uint32_t count)
{
	int len = snprintf(f->message, sizeof(f->message), "Failed to connect to [%u] host(s): ", count);
	f->len = len > 0 ? (uint32_t)len : 0;
	f->count = count;
	f->added = 0;
	f->omitted = 0;
}

// List the next seed, with no message when it is NULL. A seed that does not fit, and every seed
// after it, is counted in "; and N more". The first seed is cut to fit instead.
static void
as_seed_failures_add(as_seed_failures* f, const as_host* host, const char* message)
{
	uint32_t index = f->added++;

	if (f->omitted > 0) {
		f->omitted++;
		return;
	}

	char entry[AS_ERROR_MESSAGE_MAX_SIZE];
	int n = snprintf(entry, sizeof(entry), "%s%s %u%s%s", index > 0 ? "; " : "", host->name,
		host->port, message ? " " : "", message ? message : "");
	size_t len = n < 0 ? 0 : ((size_t)n < sizeof(entry) ? (size_t)n : sizeof(entry) - 1);
	size_t reserve = index + 1 < f->count ? AS_SEED_FAILURES_TAIL : 0;
	size_t room = sizeof(f->message) - 1 - f->len - reserve;

	if (len > room) {
		if (index > 0) {
			f->omitted++;
			return;
		}
		len = room;
	}
	memcpy(f->message + f->len, entry, len);
	f->len += (uint32_t)len;
	f->message[f->len] = 0;
}

static const char*
as_seed_failures_end(as_seed_failures* f)
{
	if (f->omitted > 0) {
		snprintf(f->message + f->len, sizeof(f->message) - f->len, "; and %u more", f->omitted);
	}
	return f->message;
}

// A seed is rejected, not unreachable, when it answers but its own advertised addresses cannot be
// used: a strict translation miss, or a missing alternate address.
bool
as_cluster_is_seed_rejected(as_status status)
{
	return status == AEROSPIKE_ERR_TRANSLATION_MISS ||
		status == AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING;
}

static as_status
as_cluster_seed_node(
	as_cluster* cluster, as_error* err, as_peers* peers, as_seed_snapshot* seeds,
	bool enable_warnings
	)
{
	const as_vector* hosts = as_seed_snapshot_hosts(seeds);
	as_node* node = NULL;
	as_node* fallback = NULL;
	as_node_info node_info;
	as_error error_local;
	as_error_init(&error_local);
	as_status conn_status = AEROSPIKE_ERR_CLIENT;

	// Keep the first translation, collision or alternate address error so initialization reports
	// it instead of a generic connection failure.
	as_error topology_error;
	bool has_topology_error = false;

	if (hosts->size == 0) {
		return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "No seed host to connect to");
	}

	as_seed_failures failures;
	as_seed_failures_init(&failures, hosts->size);

	for (uint32_t i = 0; i < hosts->size && node == NULL; i++) {
		as_host* seed = as_vector_get((as_vector*)hosts, i);

		as_host host;
		host.name = as_seed_snapshot_uses_ip_map(seeds, i) ?
			(char*)as_cluster_get_alternate_host(cluster, seed->name) : seed->name;
		host.tls_name = seed->tls_name;
		host.port = seed->port;

		if (as_peers_find_invalid_host(peers, &host)) {
			as_seed_failures_add(&failures, &host, NULL);
			continue;
		}

		as_address_iterator iter;
		as_status status = as_lookup_host(&iter, &error_local, host.name, host.port);
		
		if (status != AEROSPIKE_OK) {
			as_peers_add_invalid_host(peers, &host);

			if (enable_warnings) {
				as_log_warn("Failed to lookup %s %d. %s %s", host.name, host.port, as_error_string(status), error_local.message);
			}
			as_seed_failures_add(&failures, &host, error_local.message);
			continue;
		}

		bool found_node = false;
		bool listed = false;
		bool rejected = false;
		as_error rejection;
		bool alternate_missing;
		as_lookup_seed* addresses = as_lookup_seed_start(cluster, &host, &iter);

		while (as_lookup_seed_next(addresses, &error_local, &status, &node_info,
			&alternate_missing)) {
			
			if (status == AEROSPIKE_OK) {
				node = as_node_create(cluster, &node_info);

				if (iter.hostname_is_alias) {
					as_node_set_hostname(node, host.name);

					// Load balancer detection may have replaced the address.
					node->hostname_resolved = as_cluster_is_resolved(&iter,
						(struct sockaddr*)&node_info.addr);
				}

				peers->refresh_count = 0;
				status = as_node_refresh_peers(cluster, &error_local, node, peers);

				if (status != AEROSPIKE_OK) {
					if (enable_warnings) {
						as_log_warn("Failed to refresh seed node peers %s %d. %s %s",
							host.name, host.port, as_error_string(status), error_local.message);
					}
					conn_status = status;
					as_node_destroy(node);
					node = NULL;

					if (! listed) {
						as_seed_failures_add(&failures, &host, error_local.message);
						listed = true;
					}
					continue;
				}
				found_node = true;

				if (node->peers_count == 0) {
					// Node is suspect because it does not have any peers.
					if (! fallback) {
						fallback = node;
					}
					else {
						as_node_destroy(node);
					}
					node = NULL;
					continue;
				}

				// Node is valid. Drop fallback if it exists.
				if (fallback) {
					as_log_info("Skip orphan node: %s", as_node_get_address_string(fallback));
					as_node_destroy(fallback);
					fallback = NULL;
				}
				break;
			}
			else {
				bool is_rejection = as_cluster_is_seed_rejected(status);

				if (enable_warnings && ! is_rejection) {
					as_log_warn("Failed to connect to seed %s %d. %s %s", host.name, host.port, as_error_string(status), error_local.message);
				}
				conn_status = status;

				if (is_rejection && ! rejected) {
					rejection = error_local;
					rejected = true;
				}

				if (! has_topology_error &&
					(alternate_missing || as_peers_is_topology_error(status))) {
					topology_error = error_local;
					has_topology_error = true;
				}

				if (! listed) {
					as_seed_failures_add(&failures, &host, error_local.message);
					listed = true;
				}
			}
		}
		as_lookup_seed_end(addresses);
		as_lookup_end(&iter);

		if (! found_node) {
			as_peers_add_invalid_host(peers, &host);

			if (rejected) {
				as_log_warn("Seed %s %d failed: %s", host.name, host.port, rejection.message);
			}

			if (! listed) {
				as_seed_failures_add(&failures, &host, NULL);
			}
		}
	}

	if (! node && fallback) {
		node = fallback;
		// When a fallback is used, refresh_count is reset to zero.
		// refresh_count should always be one at this point.
		peers->refresh_count = 1;
	}

	if (! node) {
		if (has_topology_error) {
			*err = topology_error;
			return err->code;
		}

		if (peers->has_topology_error) {
			*err = peers->topology_error;
			return err->code;
		}
		return as_error_set_message(err, conn_status, as_seed_failures_end(&failures));
	}

	as_node_create_min_connections(node);

	// Add seed and peer nodes to cluster.
	as_vector nodes_to_add;
	as_vector_inita(&nodes_to_add, sizeof(as_node*), peers->nodes.size + 1);
	as_vector_append(&nodes_to_add, &node);

	as_vector* peer_nodes = &peers->nodes;

	for (uint32_t i = 0; i < peer_nodes->size; i++) {
		as_node* n = as_vector_get_ptr(peer_nodes, i);
		as_node_create_min_connections(n);
		as_vector_append(&nodes_to_add, &n);
	}

	as_cluster_add_nodes(cluster, &nodes_to_add);
	as_vector_destroy(&nodes_to_add);

	if (peer_nodes->size > 0) {
		as_cluster_refresh_peers(cluster, peers);
	}
	return AEROSPIKE_OK;
}

static void
as_cluster_find_nodes_to_remove(as_cluster* cluster, as_peers* peers)
{
    uint32_t refresh_count = peers->refresh_count;
	as_nodes* nodes = cluster->nodes;
	
	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];
		
		if (! node->active) {
			// Inactive nodes must be removed.
			as_peers_append_unique_node(&peers->nodes_to_remove, node);
			continue;
		}

		if (refresh_count == 0 && node->failures >= 5) {
			// All node info requests failed and this node had 5 consecutive failures.
			// Remove node.  If no nodes are left, seeds will be tried in next cluster
			// tend iteration.
			as_peers_append_unique_node(&peers->nodes_to_remove, node);
			continue;
		}

		if (nodes->size > 1 && refresh_count >= 1 && node->friends == 0) {
			// Node is not referenced by other nodes.
			// Check if node responded to info request.
			if (node->failures == 0) {
				// Node is alive, but not referenced by other nodes.
				// Check if referenced in partition map.
				if (node->partition_ref_count == 0) {
					// Node doesn't have any partitions mapped to it.
					// There is no point in keeping it in the cluster.
					as_peers_append_unique_node(&peers->nodes_to_remove, node);
				}
			}
			else if (! as_peers_has_move_candidate(node)) {
				// Node not responding and has no other address of its hostname to move to.
				// Remove it.
				as_peers_append_unique_node(&peers->nodes_to_remove, node);
			}
		}
	}
}

static bool
as_cluster_find_node_by_reference(as_vector* /* <as_node*> */ nodes_to_remove, as_node* filter)
{
	as_node* node;
	
	for (uint32_t i = 0; i < nodes_to_remove->size; i++) {
		node = as_vector_get_ptr(nodes_to_remove, i);
		
		// Duplicate nodes can exist because single node clusters may be reseeded.  Then, a seeded
		// node with the same name can exist with the unresponsive node.  Therefore, check pointer
		// equality only and not name.
		if (node == filter) {
			return true;
		}
	}
	return false;
}

bool
as_cluster_sample_operational(as_cluster* cluster)
{
	if (!cluster->metrics_enabled || !cluster->metrics_operational_enabled) {
		return false;
	}

	uint32_t threshold = as_load_uint32(&cluster->metrics_sampler_threshold);

	if (threshold == 0) {
		return false;
	}

	uint32_t range = as_load_uint32(&cluster->metrics_sampler_range);

	// range 1 and threshold 1, the default, records every command.
	if (range <= 1 || threshold >= range) {
		return true;
	}

	uint32_t draw = as_random_get_uint32();
	return (draw % range) < threshold;
}

as_status
as_cluster_enable_metrics(as_error* err, as_cluster* cluster, const as_metrics_policy* policy)
{
	return as_metrics_runtime_enable(err, cluster, policy);
}

as_status
as_cluster_disable_metrics(as_error* err, as_cluster* cluster)
{
	return as_metrics_runtime_disable(err, cluster);
}

void
as_cluster_enable_command_latency(as_cluster* cluster, const as_metrics_policy* policy)
{
	for (uint8_t i = 0; i < AS_LATENCY_TYPE_MAX; i++) {
		if (policy->operational_enabled) {
			as_latency_gc_init(cluster, &cluster->command_latency[i], policy);
		}
		else {
			as_latency_gc_publish(cluster, &cluster->command_latency[i], NULL);
		}
	}
}

void
as_cluster_disable_command_latency(as_cluster* cluster)
{
	for (uint8_t i = 0; i < AS_LATENCY_TYPE_MAX; i++) {
		as_latency_gc_publish(cluster, &cluster->command_latency[i], NULL);
	}
}

void
as_cluster_add_command_latency(as_cluster* cluster, as_latency_type latency_type, uint64_t elapsed_nanos)
{
	if (!cluster) {
		return;
	}

	as_latency_add(cluster->command_latency[latency_type], elapsed_nanos);
}

static as_status
as_cluster_set_partition_size(as_cluster* cluster, as_error* err)
{
	cluster->n_partitions = 4096;
	return AEROSPIKE_OK;
#if 0
	as_nodes* nodes = cluster->nodes;
	as_status status = AEROSPIKE_OK;
	
	for (uint32_t i = 0; i < nodes->size && cluster->n_partitions == 0; i++) {
		as_node* node = nodes->array[i];

		char* response = 0;
		uint64_t deadline = as_socket_deadline(cluster->conn_timeout_ms);
		status = as_info_command_node(err, node, "partitions", true, deadline, &response);

		if (status != AEROSPIKE_OK) {
			continue;
		}

		char *value = 0;
		status = as_info_parse_single_response(response, &value);
			
		if (status == AEROSPIKE_OK) {
			cluster->n_partitions = atoi(value);
		}
		else {
			as_error_update(err, status, "Invalid partitions info response from node %s: %s", node->name, response);
		}
		cf_free(response);
	}
	
	if (cluster->n_partitions > 0) {
		// Must reset error if previous nodes had failed.
		if (status != AEROSPIKE_OK) {
			as_error_reset(err);
		}
		return AEROSPIKE_OK;
	}
	
	// Return error code if no nodes are currently in cluster.
	if (status == AEROSPIKE_OK) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Failed to retrieve partition size from empty cluster");
	}
	return status;
#endif
}

static void
as_cluster_balance_connections(as_cluster* cluster)
{
	as_nodes* nodes = cluster->nodes;

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node_balance_connections(nodes->array[i]);
	}

	if (as_event_loop_capacity > 0 && !as_event_single_thread) {
		as_event_balance_connections(cluster);
	}
}

static void
as_cluster_reset_error_rate(as_cluster* cluster)
{
	as_nodes* nodes = cluster->nodes;

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node_reset_error_rate(nodes->array[i]);
	}
}

static void
as_cluster_tend_recover_queue(as_cluster* cluster)
{
	// Note that we cannot use a while (as_queue_mt_pop(...)) construct here,
	// because if we did, and we have a socket which doesn't fully drain this
	// tend cycle, then when we go to push it back onto the queue's tail, we'll
	// just re- pop it if the queue would otherwise be empty.  This creates an
	// infinite loop.
	//
	// For this reason, we must query the size, and just iterate for that many
	// pops.  Anything else that comes up in the meantime, or if we end up
	// having to re-queue a socket, won't hurt us.  Plus, it guarantees that we
	// process each socket at most once.
	uint32_t queue_size = as_queue_mt_size(&cluster->recover_queue);

	while (queue_size > 0) {
		as_conn_recover* cr;

		if (as_queue_mt_pop(&cluster->recover_queue, &cr, AS_QUEUE_NOWAIT)) {
			if (as_conn_recover_drain(cr)) {
				// Connection has either been drained or aborted and closed.
				as_conn_recover_destroy(cr);
			}
			else {
				// connection needs to be re-queued for later draining
				as_queue_mt_push(&cluster->recover_queue, &cr);
			}
		}

		--queue_size;
	}
}

void
as_cluster_manage(as_cluster* cluster)
{
	cluster->tend_count++;

	// Balance connections every AS_CLUSTER_BALANCE_TENDS tend intervals.
	if (cluster->tend_count % AS_CLUSTER_BALANCE_TENDS == 0) {
		as_cluster_balance_connections(cluster);
	}

	// Reset connection error window for all nodes every error_rate_window tend iterations.
	if (cluster->tend_count % cluster->error_rate_window == 0) {
		as_cluster_reset_error_rate(cluster);
	}

	as_cluster_tend_recover_queue(cluster);

	// Periodic metrics export runs on the metrics thread, not during tend.
	as_status status = AEROSPIKE_OK;
	as_error err;

	const char* path = cluster->as->config.config_provider.path;
	uint32_t config_interval = cluster->config_interval / cluster->tend_interval;

	if (path && cluster->tend_count % config_interval == 0) {
		if (as_file_has_changed(path, &cluster->config_file_status)) {
			status = as_config_file_update(cluster->as, &err);

			if (status != AEROSPIKE_OK) {
				as_log_warn("Dynamic configuration error: %s", err.message);
			}
		}
	}
}

/**
 * Release data structures schuleduled for removal in previous cluster tend.
 */
static void
as_cluster_gc(as_vector* /* <as_gc_item> */ vector)
{
	for (uint32_t i = 0; i < vector->size; i++) {
		as_gc_item* item = as_vector_get(vector, i);
		item->release_fn(item->data);
	}
	as_vector_clear(vector);
}

static void
as_cluster_destroy_peers(as_peers* peers)
{
	as_vector_destroy(&peers->nodes);
	as_vector_destroy(&peers->nodes_to_remove);

	as_vector* invalid_hosts = &peers->invalid_hosts;
	
	for (uint32_t i = 0; i < invalid_hosts->size; i++) {
		as_host* host = as_vector_get(invalid_hosts, i);
		as_host_destroy(host);
	}
	as_vector_destroy(invalid_hosts);
}

static as_status
as_cluster_init_error(as_vector* invalid_hosts, as_error* err)
{
	as_string_builder sb;
	as_string_builder_inita(&sb, 512, true);

	as_string_builder_append(&sb, "Peers not reachable: ");

	for (uint32_t i = 0; i < invalid_hosts->size; i++) {
		as_host* h = as_vector_get(invalid_hosts, i);

		if (i > 0) {
			as_string_builder_append(&sb, ", ");
		}
		as_string_builder_append(&sb, h->name);
		as_string_builder_append_char(&sb, ':');
		as_string_builder_append_uint(&sb, h->port);
	}
	as_error_update(err, AEROSPIKE_ERR_CLIENT, sb.data);
	as_string_builder_destroy(&sb);
	return err->code;
}

static as_status
as_cluster_tend_nodes(as_cluster* cluster, as_error* err, bool is_init)
{
	// All node additions/deletions are performed in tend thread.
	// Garbage collect data structures released in previous tend.
	// This tend interval delay substantially reduces the chance of
	// deleting a ref counted data structure when other threads
	// are stuck between assignment and incrementing the ref count.
	as_cluster_gc(cluster->gc);

	// Initialize tend iteration node statistics.
	as_error error_local;
	as_peers peers;
	as_vector_inita(&peers.nodes, sizeof(as_node*), 16);
	as_vector_inita(&peers.nodes_to_remove, sizeof(as_node*), 8);
	as_vector_inita(&peers.invalid_hosts, sizeof(as_host), 4);
	peers.refresh_count = 0;
	peers.gen_changed = false;
	peers.view_changed = false;
	peers.has_topology_error = false;
	peers.alternate_missing = false;

	as_nodes* nodes = cluster->nodes;
	as_nodes* initial_nodes = nodes;
	bool rebalance = false;
	
	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];
		node->friends = 0;
		node->partition_changed = false;
		node->rebalance_changed = false;
	}
	
	// If active nodes don't exist, seed cluster.
	if (nodes->size == 0) {
		// Reseed now from the seeds in hand. A refresh woken here, or one already running, only
		// affects later attempts.
		as_seed_snapshot* seeds = as_seed_manager_reserve(cluster->seed_manager);

		if (! is_init) {
			as_seed_manager_request_urgent(cluster->seed_manager);
		}

		as_status status = as_cluster_seed_node(cluster, err, &peers, seeds, is_init);
		as_seed_snapshot_release(seeds);
		
		if (status != AEROSPIKE_OK) {
			as_cluster_destroy_peers(&peers);
			return status;
		}

		nodes = cluster->nodes;

		// Abort cluster init if all peers of the seed are not reachable and fail_if_not_connected
		// is true. A peer that is only missing from the alternate list, a collision and a
		// translation miss are not invalid hosts: they are logged and retried on the next tend.
		if (is_init && cluster->fail_if_not_connected && nodes->size == 1 &&
			peers.invalid_hosts.size > 0) {
			if (peers.has_topology_error) {
				*err = peers.topology_error;
				status = err->code;
			}
			else {
				status = as_cluster_init_error(&peers.invalid_hosts, err);
			}
			as_cluster_destroy_peers(&peers);
			return status;
		}

		// Retrieve fixed number of partitions only once from any node.
		if (cluster->n_partitions == 0) {
			as_status status = as_cluster_set_partition_size(cluster, err);
			
			if (status != AEROSPIKE_OK) {
				as_cluster_destroy_peers(&peers);
				return status;
			}
		}
	}
	else {
		// Retrieve fixed number of partitions only once from any node.
		if (cluster->n_partitions == 0) {
			as_status status = as_cluster_set_partition_size(cluster, err);
			
			if (status != AEROSPIKE_OK) {
				as_cluster_destroy_peers(&peers);
				return status;
			}
		}

		// Refresh all known nodes.
		for (uint32_t i = 0; i < nodes->size; i++) {
			as_node* node = nodes->array[i];

			if (node->active) {
				as_status status = as_node_refresh(cluster, &error_local, node, &peers);

				if (status != AEROSPIKE_OK) {
					// Use info level so aql doesn't see message by default.
					as_log_info("Node %s refresh failed: %s %s",
						node->name, as_error_string(status), error_local.message);
					peers.gen_changed = true;
					node->failed_tends++;
					as_cluster_node_failure(node);
				}
			}
		}

		// Move nodes that failed their last tends to another address of their hostname. The
		// swap below adds each moved node and removes the node it replaces.
		for (uint32_t i = 0; i < nodes->size; i++) {
			as_peers_move_node(&peers, cluster, nodes->array[i]);
		}

		// Refresh peers when necessary.
		if (peers.gen_changed) {
			// Refresh peers for all nodes that responded the first time even if only one node's
			// peers changed.
			peers.refresh_count = 0;

			for (uint32_t i = 0; i < nodes->size; i++) {
				as_node* node = nodes->array[i];

				if (node->failures == 0 && node->active) {
					as_status status = as_node_refresh_peers(cluster, &error_local, node, &peers);
	
					if (status != AEROSPIKE_OK) {
						as_log_warn("Node %s peers refresh failed: %s %s",
							node->name, as_error_string(status), error_local.message);
						as_cluster_node_failure(node);
					}
				}
			}

			// Remove nodes determined by refreshed peers.
			as_cluster_find_nodes_to_remove(cluster, &peers);
		}

		// Add peer nodes and remove the nodes they replace in one swap. The swap also runs
		// without peer changes, so a node that no longer holds its name is removed on every tend.
		if (as_cluster_swap_nodes(cluster, &peers.nodes, &peers.nodes_to_remove)) {
			as_cluster_refresh_peers(cluster, &peers);
		}
		nodes = cluster->nodes;
	}

	cluster->invalid_node_count += as_peers_invalid_count(&peers);

	// Refresh partition map when necessary.
	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];
		
		// Avoid "split cluster" case where this node thinks it's a 1-node cluster.
		// Unchecked, such a node can dominate the partition map and cause all other
		// nodes to be dropped.
		if (node->partition_changed && node->failures == 0 && node->active &&
		   (node->peers_count > 0 || peers.refresh_count == 1)) {
			as_status status = as_node_refresh_partitions(cluster, &error_local, node);
			
			if (status != AEROSPIKE_OK) {
				as_log_warn("Node %s partition refresh failed: %s %s",
							node->name, as_error_string(status), error_local.message);
				as_cluster_node_failure(node);
			}
		}

		if (node->rebalance_changed && node->failures == 0 && node->active) {
			as_status status = as_node_refresh_racks(cluster, &error_local, node);

			if (status == AEROSPIKE_OK) {
				if (cluster->shm_info && node->racks && node->racks->size > 0) {
					rebalance = true;
				}
			}
			else {
				as_log_warn("Node %s rack refresh failed: %s %s",
							node->name, as_error_string(status), error_local.message);
				as_cluster_node_failure(node);
			}
		}
	}

	if (rebalance && cluster->shm_info) {
		// Update shared memory to notify prole tenders to rebalance (retrieve racks info).
		as_incr_uint32(&cluster->shm_info->cluster_shm->rebalance_gen);
	}

	// Notify the translator once per tend when the node set or an advertised address changed.
	// The initial view is never reported.
	bool view_changed = peers.view_changed || cluster->nodes != initial_nodes;

	as_cluster_destroy_peers(&peers);

	if (cluster->translation_view_callback && ! is_init && view_changed) {
		uint32_t generation = ++cluster->translation_view_generation;
		cluster->translator.on_cluster_view_changed(generation, cluster->translator.udata);
	}

	as_cluster_manage(cluster);
	return AEROSPIKE_OK;
}

/**
 * Check health of all nodes in the cluster.
 */
as_status
as_cluster_tend(as_cluster* cluster, as_error* err, bool is_init)
{
	as_status status = as_cluster_tend_nodes(cluster, err, is_init);

	// Seed refresh runs after the reseed attempt and also when that attempt failed, so discovery
	// can recover the cluster on a later tend.
	if (! is_init) {
		as_seed_manager_tend(cluster->seed_manager);
	}
	return status;
}

/**
 * Tend the cluster until it has stabilized and return control.
 * This helps avoid initial database request timeout issues when
 * a large number of threads are initiated at client startup.
 */
static as_status
as_wait_till_stabilized(as_cluster* cluster, as_error* err)
{
	// Tend now requests partition maps in same iteration as the nodes
	// are added, so there is no need to call tend twice anymore.
	as_status status = as_cluster_tend(cluster, err, true);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	if (cluster->nodes->size == 0) {
		return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "Cluster seed(s) failed");
	}
	return AEROSPIKE_OK;
}

static void*
as_cluster_tender(void* data)
{
	as_thread_set_name("tend");

	as_cluster* cluster = (as_cluster*)data;

	if (cluster->tend_thread_cpu >= 0) {
		if (as_cpu_assign_thread(pthread_self(), cluster->tend_thread_cpu) != 0) {
			as_log_warn("Failed to assign tend thread to cpu %d", cluster->tend_thread_cpu);
		}
	}

	struct timespec delta;
	cf_clock_set_timespec_ms(cluster->tend_interval, &delta);
	
	struct timespec abstime;
	
	as_status status;
	as_error err;
	
	pthread_mutex_lock(&cluster->tend_lock);

	while (cluster->valid) {
		status = as_cluster_tend(cluster, &err, false);

		// A rejected seed was already logged in full by as_cluster_seed_node().
		if (status != AEROSPIKE_OK && ! as_cluster_is_seed_rejected(status)) {
			as_log_warn("Tend error: %s %s", as_error_string(status), err.message);
		}

		// Convert tend interval into absolute timeout.
		cf_clock_current_add(&delta, &abstime);
		
		// Sleep for tend interval and exit early if condition is signaled.
		pthread_cond_timedwait(&cluster->tend_cond, &cluster->tend_lock, &abstime);
	}
	pthread_mutex_unlock(&cluster->tend_lock);

	as_tls_thread_cleanup();
	
	return NULL;
}

void
as_cluster_add_seed(as_cluster* cluster, const char* hostname, const char* tls_name, uint16_t port)
{
	as_host host = {.name = (char*)hostname, .tls_name = (char*)tls_name, .port = port};
	as_vector hosts;
	as_vector_inita(&hosts, sizeof(as_host), 1);
	as_vector_append(&hosts, &host);
	as_seed_manager_add_hosts(cluster->seed_manager, &hosts);
	as_vector_destroy(&hosts);
}

void
as_cluster_remove_seed(as_cluster* cluster, const char* hostname, uint16_t port)
{
	as_seed_manager_remove_host(cluster->seed_manager, hostname, port);
}

static void
as_cluster_add_seed_address(as_vector* hosts, as_node* node, as_address* address)
{
	struct sockaddr* addr = (struct sockaddr*)&address->addr;
	char address_name[AS_IP_ADDRESS_SIZE];

	as_address_short_name(addr, address_name, sizeof(address_name));
	uint16_t port = as_address_port(addr);

	as_host_copy_fields(as_vector_reserve(hosts), address_name, node->tls_name, port);
}

void
as_cluster_add_seeds(as_cluster* cluster)
{
	// Add other nodes as seeds, if they don't already exist. Publish them as one snapshot.
	as_nodes* nodes = cluster->nodes;
	as_vector* hosts = as_vector_create(sizeof(as_host), 16);

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];
		as_address* addresses = node->addresses;

		for (uint32_t j = 0; j < node->address4_size; j++) {
			as_cluster_add_seed_address(hosts, node, &addresses[j]);
		}
		
		uint32_t max = AS_ADDRESS4_MAX + node->address6_size;
		
		for (uint32_t j = AS_ADDRESS4_MAX; j < max; j++) {
			as_cluster_add_seed_address(hosts, node, &addresses[j]);
		}
	}

	as_seed_manager_add_hosts(cluster->seed_manager, hosts);

	for (uint32_t i = 0; i < hosts->size; i++) {
		as_host_destroy(as_vector_get(hosts, i));
	}
	as_vector_destroy(hosts);
}

as_status
as_cluster_init(as_cluster* cluster, as_error* err)
{
	// Tend cluster until all nodes identified.
	as_status status = as_wait_till_stabilized(cluster, err);
	
	if (status != AEROSPIKE_OK) {
		if (cluster->fail_if_not_connected) {
			return status;
		}
		else {
			if (as_cluster_is_seed_rejected(status)) {
				// The rejected seed was already logged in full by as_cluster_seed_node().
				as_log_warn("Cluster seed(s) failed");
			}
			else {
				as_log_warn("%s", err->message);
			}
			as_error_reset(err);
		}
	}
	as_cluster_add_seeds(cluster);
	cluster->valid = true;
	return AEROSPIKE_OK;
}

as_node*
as_node_get_random(as_cluster* cluster)
{
	// Must handle concurrency with other threads.
	as_nodes* nodes = as_nodes_reserve(cluster);
	uint32_t size = nodes->size;

	if (size > 0) {
		uint32_t index = as_faa_uint32(&cluster->node_index, 1);

		for (uint32_t i = 0; i < size; i++) {
			as_node* node = nodes->array[index % size];

			if (as_node_is_active(node)) {
				as_node_reserve(node);
				as_nodes_release(nodes);
				return node;
			}
			index++;
		}
	}
	as_nodes_release(nodes);
	return NULL;
}

as_node*
as_node_get_by_name(as_cluster* cluster, const char* name)
{
	as_nodes* nodes = as_nodes_reserve(cluster);
	
	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];
		
		if (strcmp(node->name, name) == 0) {
			as_node_reserve(node);
			as_nodes_release(nodes);
			return node;
		}
	}
	as_nodes_release(nodes);
	return(0);
}

void
as_cluster_get_node_names(as_cluster* cluster, int* n_nodes, char** node_names)
{
	as_nodes* nodes = as_nodes_reserve(cluster);
	uint32_t size = nodes->size;
	*n_nodes = size;
	
	if (size == 0) {
		*node_names = 0;
		as_nodes_release(nodes);
		return;
	}
	
	*node_names = cf_malloc(AS_NODE_NAME_SIZE * size);
	if (*node_names == 0) {
		as_nodes_release(nodes);
		return;
	}
	
	char* nptr = *node_names;
	for (uint32_t i = 0; i < size; i++) {
		as_node* node = nodes->array[i];
		memcpy(nptr, node->name, AS_NODE_NAME_SIZE);
		nptr += AS_NODE_NAME_SIZE;
	}
	as_nodes_release(nodes);
}

bool
as_cluster_is_connected(as_cluster* cluster)
{
	if (! cluster) {
		return false;
	}
	
	as_nodes* nodes = as_nodes_reserve(cluster);
	bool connected = false;
	
	if (nodes->size > 0 && cluster->valid) {
		// Even though nodes exist, they may not be currently responding.  Check further.
		for (uint32_t i = 0; i < nodes->size; i++) {
			as_node* node = nodes->array[i];

			// Mark connected if any node is active and cluster tend consecutive info request 
			// failures are less than 5.
			if (node->active && node->failures < 5) {
				connected = true;
				break;
			}
		}
	}
	as_nodes_release(nodes);
	return connected;
}

bool
as_cluster_has_preferred_node(as_cluster* cluster) {
	return cluster->preferred_nodes != NULL && cluster->preferred_nodes->size > 0;
}

bool
as_cluster_is_preferred_node(as_cluster* cluster, const char *node_id) {
	as_vector* nodes = cluster->preferred_nodes;
	for (int i = 0; i < nodes->size; ++i) {
		const char** node_ptr = as_vector_get(nodes, i);
		if (strcmp(*node_ptr, node_id) == 0) {
			return true;
		}
	}
	return false;
}

void
as_cluster_change_password(as_cluster* cluster, const char* user, const char* password, const char* password_hash)
{
	if (user && *user) {
		if (cluster->user) {
			if (strcmp(cluster->user, user) == 0) {
				cf_free(cluster->password_hash);
				cluster->password_hash = cf_strdup(password_hash);

				// Only store clear text password if external authentication is used.
				if (cluster->auth_mode != AS_AUTH_INTERNAL) {
					cf_free(cluster->password);
					cluster->password = cf_strdup(password);
				}
			}
		}
		else {
			cluster->user = cf_strdup(user);

			cf_free(cluster->password_hash);
			cluster->password_hash = cf_strdup(password_hash);

			// Only store clear text password if external authentication is used.
			if (cluster->auth_mode != AS_AUTH_INTERNAL) {
				cf_free(cluster->password);
				cluster->password = cf_strdup(password);
			}
		}
	}
}

void
as_cluster_set_max_socket_idle(as_cluster* cluster, uint32_t max_socket_idle_sec)
{
	if (max_socket_idle_sec == 0) {
		cluster->max_socket_idle_ns_tran = 0;
		cluster->max_socket_idle_ns_trim = (uint64_t)AS_CLUSTER_IDLE_TRIM_DEFAULT_SEC * 1000 * 1000 * 1000;
	}
	else {
		cluster->max_socket_idle_ns_tran = (uint64_t)max_socket_idle_sec * 1000 * 1000 * 1000;
		cluster->max_socket_idle_ns_trim = cluster->max_socket_idle_ns_tran;
	}
}

static as_status
as_cluster_force_single_node(as_cluster* cluster, as_error* err)
{
	as_seed_snapshot* seeds = as_seed_manager_reserve(cluster->seed_manager);
	const as_vector* hosts = as_seed_snapshot_hosts(seeds);

	if (hosts->size == 0) {
		as_seed_snapshot_release(seeds);
		return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "Cluster seed(s) failed");
	}

	// Validate first seed.
	as_host* host = as_vector_get((as_vector*)hosts, 0);

	as_address_iterator iter;
	as_status status = as_lookup_host(&iter, err, host->name, host->port);

	if (status != AEROSPIKE_OK) {
		as_seed_snapshot_release(seeds);
		return status;
	}

	as_node_info node_info;
	as_node* node = NULL;
	as_error first;
	as_status first_status = AEROSPIKE_OK;
	as_lookup_seed* addresses = as_lookup_seed_start(cluster, host, &iter);

	as_error_reset(err);

	while (as_lookup_seed_next(addresses, err, &status, &node_info, NULL)) {
		if (status == AEROSPIKE_OK) {
			node = as_node_create(cluster, &node_info);
			break;
		}

		if (first_status == AEROSPIKE_OK) {
			as_error_copy(&first, err);
			first_status = status;
		}
	}
	as_lookup_seed_end(addresses);
	as_lookup_end(&iter);
	as_seed_snapshot_release(seeds);

	if (! node) {
		// Return first error.
		if (first_status != AEROSPIKE_OK) {
			as_error_copy(err, &first);
		}
		return first_status;
	}

	cluster->n_partitions = 4096;

	as_node_create_min_connections(node);

	// Add seed and peer nodes to cluster.
	as_vector nodes_to_add;
	as_vector_inita(&nodes_to_add, sizeof(as_node*), 1);
	as_vector_append(&nodes_to_add, &node);

	as_cluster_add_nodes(cluster, &nodes_to_add);
	as_vector_destroy(&nodes_to_add);

	as_error_reset(err);
	status = as_node_refresh_partitions(cluster, err, node);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	// Set partition maps for all namespaces to point to same node.
	for (uint32_t i = 0; i < cluster->partition_tables.size; i++) {
		as_partition_table* table = cluster->partition_tables.tables[i];

		for (uint32_t j = 0; j < table->size; j++) {
			as_partition* part = &table->partitions[j];

			for (uint32_t k = 0; k < AS_MAX_REPLICATION_FACTOR; k++) {
				part->nodes[k] = node;
			}
		}
	}

	cluster->valid = false;
	return AEROSPIKE_OK;
}

static as_status
as_validate_timeout_delay(as_error* err, uint32_t timeout_delay, const char* id)
{
	if (timeout_delay == 0 || timeout_delay >= 3000) {
		return AEROSPIKE_OK;
	}

	return as_error_update(err, AEROSPIKE_ERR_CLIENT,
		"Invalid %s timeout_delay: %u valid values are 0 or >= 3000",
			id, timeout_delay);
}

static as_status
as_cluster_validate_timeout_delay(as_error* err, as_policies* p)
{
	if (as_validate_timeout_delay(err, p->read.base.timeout_delay, "read") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->write.base.timeout_delay, "write") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->operate.base.timeout_delay, "operate") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->apply.base.timeout_delay, "apply") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->remove.base.timeout_delay, "remove") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->scan.base.timeout_delay, "scan") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->query.base.timeout_delay, "query") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->batch.base.timeout_delay, "batch_read") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->batch_parent_write.base.timeout_delay, "batch_write") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->txn_verify.base.timeout_delay, "txn_verify") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->txn_roll.base.timeout_delay, "txn_roll") != AEROSPIKE_OK) {
		return err->code;
	}

	if (as_validate_timeout_delay(err, p->info.timeout_delay, "info") != AEROSPIKE_OK) {
		return err->code;
	}

	return AEROSPIKE_OK;
}

as_status
as_cluster_create(aerospike* as, as_error* err)
{
	as_config* config = &as->config;

	if (config->tender_interval < AS_TEND_INTERVAL_MIN) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT,
			"Invalid tend interval: %u. min value: %u", config->tender_interval, AS_TEND_INTERVAL_MIN);
	}

	if (config->config_provider.path && config->config_provider.interval < config->tender_interval) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT,
			"Dynamic config interval %u must be greater or equal to the tend interval %u",
			config->config_provider.interval, config->tender_interval);
	}

	if (config->min_conns_per_node > config->max_conns_per_node) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Invalid connection range: %u - %u",
			config->min_conns_per_node, config->max_conns_per_node);
	}

	if (config->async_min_conns_per_node > config->async_max_conns_per_node) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Invalid async connection range: %u - %u",
			config->async_min_conns_per_node, config->async_max_conns_per_node);
	}

	if (as_cluster_validate_timeout_delay(err, &config->policies) != AEROSPIKE_OK) {
		return err->code;
	}

	if (config->auth_mode == AS_AUTH_PKI && *(config->password)) {
		return as_error_set_message(err, AEROSPIKE_FORBIDDEN_PASSWORD,
			"Password authentication is disabled for PKI-only users. Please authenticate using your certificate.");
	}

	if (config->translation.on_miss != AS_TRANSLATION_PASS_THROUGH &&
		config->translation.on_miss != AS_TRANSLATION_STRICT) {
		return as_error_update(err, AEROSPIKE_ERR_PARAM, "Invalid translation on_miss: %d",
			(int)config->translation.on_miss);
	}

	// Validates the discovery settings. The provider is not refreshed yet.
	as_seed_manager* seed_manager;

	if (as_seed_manager_create(err, config, &seed_manager) != AEROSPIKE_OK) {
		return err->code;
	}

	as_config_massage_error_rate(config);

	char* pass_hash = NULL;

	if (config->auth_mode != AS_AUTH_PKI && *(config->user)) {
		pass_hash = cf_malloc(AS_PASSWORD_HASH_SIZE);

		if (! as_password_get_constant_hash(config->password, pass_hash)) {
			cf_free(pass_hash);
			as_seed_manager_destroy(seed_manager);
			return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "Failed to hash password");
		}
	}

#if defined(_MSC_VER)
	// Call WSAStartup() for every cluster instance on windows.
	WORD version = MAKEWORD(2, 2);
	WSADATA data;
	if (WSAStartup(version, &data) != 0) {
		cf_free(pass_hash);
		as_seed_manager_destroy(seed_manager);
		return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "WSAStartup failed")
	}
#endif

	as_incr_uint32(&as_cluster_count);
	
	as_cluster* cluster = cf_malloc(sizeof(as_cluster));
	memset(cluster, 0, sizeof(as_cluster));
	cluster->auth_mode = config->auth_mode;

	if (config->auth_mode == AS_AUTH_PKI) {
		cluster->auth_enabled = true;
	}
	else if (*(config->user)) {
		// Initialize user/password.
		cluster->auth_enabled = true;
		cluster->user = cf_strdup(config->user);
		cluster->password_hash = pass_hash;

		if (config->auth_mode != AS_AUTH_INTERNAL) {
			cluster->password = cf_strdup(config->password);
		}
	}

	// Heap allocated cluster_name/app_id continue to be owned by as->config.
	// Make a reference copy here.
	cluster->cluster_name = config->cluster_name;
	cluster->app_id = config->app_id;

	if (!cluster->app_id) {
		cluster->app_id = cluster->user;

		if (!cluster->app_id) {
			cluster->app_id = "not-set";
		}
	}

	cluster->event_callback = config->event_callback;
	cluster->event_callback_udata = config->event_callback_udata;

	// Initialize cluster tend and node parameters
	cluster->max_error_rate = config->max_error_rate;
	cluster->error_rate_window = config->error_rate_window;
	cluster->tend_interval = config->tender_interval;
	cluster->min_conns_per_node = config->min_conns_per_node;
	cluster->max_conns_per_node = config->max_conns_per_node;
	cluster->async_min_conns_per_node = config->async_min_conns_per_node;
	cluster->async_max_conns_per_node = config->async_max_conns_per_node;
	cluster->pipe_max_conns_per_node = config->pipe_max_conns_per_node;
	cluster->conn_timeout_ms = (config->conn_timeout_ms == 0) ? 1000 : config->conn_timeout_ms;
	cluster->login_timeout_ms = (config->login_timeout_ms == 0) ? 5000 : config->login_timeout_ms;
	cluster->tend_thread_cpu = config->tend_thread_cpu;
	cluster->conn_pools_per_node = config->conn_pools_per_node;
	cluster->use_services_alternate = config->use_services_alternate;
	cluster->rack_aware = config->rack_aware;
	cluster->fail_if_not_connected = config->fail_if_not_connected;
	cluster->translation_on_miss = config->translation.on_miss;
	cluster->translation_view_generation = 0;
	cluster->translator_registered = config->translation.provider.translate != NULL;
	cluster->translation_view_callback = false;
	memset(&cluster->translator, 0, sizeof(cluster->translator));

	if (cluster->translator_registered) {
		cluster->translator = config->translation.provider;
		cluster->translation_view_callback = cluster->translator.on_cluster_view_changed != NULL;
	}

	if (config->rack_ids) {
		uint32_t max = config->rack_ids->size;
		cluster->rack_ids = as_vector_create(sizeof(int), max);

		for (uint32_t i = 0; i < max; i++) {
			int id = *(int*)as_vector_get(config->rack_ids, i);
			as_vector_append(cluster->rack_ids, &id);
		}
	}
	else {
		cluster->rack_ids = as_vector_create(sizeof(int), 1);
		as_vector_append(cluster->rack_ids, &config->rack_id);
	}

	as_cluster_set_max_socket_idle(cluster, config->max_socket_idle);

	cluster->seed_manager = seed_manager;
	pthread_mutex_init(&cluster->metrics_lock, NULL);

	// Initialize IP map translation if provided. ip_map is ignored while a translator is
	// registered, configured seeds included.
	if (config->ip_map && config->ip_map_size > 0) {
		if (cluster->translator_registered) {
			char label[AS_DISCOVERY_TRANSLATOR_LABEL_SIZE];
			as_log_warn("ip_map is ignored while address translator %s is registered, configured "
				"seeds included. Move the mappings into the translator (for example port-map "
				"entries) and configure seeds with reachable addresses",
				as_discovery_translator_label(label, cluster->translator.name));
		}
		else {
			cluster->ip_map = as_vector_create(sizeof(as_addr_map), config->ip_map_size);

			for (uint32_t i = 0; i < config->ip_map_size; i++) {
				as_addr_map* src_addr = &config->ip_map[i];
				as_addr_map* trg_addr = as_vector_reserve(cluster->ip_map);

				trg_addr->orig = cf_strdup(src_addr->orig);
				trg_addr->alt = cf_strdup(src_addr->alt);
			}
		}
	}

	if (as_event_loop_capacity > 0) {
		// Create one event_state for each event loop.
		cluster->event_state = cf_calloc(as_event_loop_capacity, sizeof(as_event_state));
	}

	// Initialize tend lock and condition.
	pthread_mutex_init(&cluster->tend_lock, NULL);
	pthread_cond_init(&cluster->tend_cond, NULL);

	// Initialize empty nodes.
	cluster->nodes = as_nodes_create(0);

	// Initialize garbage collection array.
	cluster->gc = as_vector_create(sizeof(as_gc_item), 8);

	// Initialize the timeout delay recovery queue.
	// 
	// The +1 avoids a divide-by-zero fault when config->min_conns_per_node =
	// 0.  This guarantees that the queue always has at least one empty slot,
	// even if no minimum connections setting currently exists.
	if (! as_queue_mt_init(&cluster->recover_queue, sizeof(as_conn_recover*),
		config->min_conns_per_node + 1)) {
		as_cluster_destroy(cluster);
		return as_error_update(err, AEROSPIKE_ERR_CLIENT,
			"Unable to initialize socket timeout recovery queue");
	}

	// Initialize thread pool.
	int rc = as_thread_pool_init(&cluster->thread_pool, config->thread_pool_size);

	// Setup per-thread TLS cleanup function.
	cluster->thread_pool.fini_fn = as_tls_thread_cleanup;
	
	if (rc) {
		as_status status = as_error_update(err, AEROSPIKE_ERR_CLIENT, "Failed to initialize thread pool of size %u: %d",
				config->thread_pool_size, rc);
		as_cluster_destroy(cluster);
		return status;
	}

	if (config->tls.enable) {
		// Initialize TLS parameters.
		cluster->tls_ctx = cf_malloc(sizeof(as_tls_context));

		as_status status = as_tls_context_setup(&config->tls, cluster->tls_ctx, err);

		if (status != AEROSPIKE_OK) {
			as_cluster_destroy(cluster);
			return status;
		}
	}
	else {
		if (cluster->auth_mode == AS_AUTH_EXTERNAL || cluster->auth_mode == AS_AUTH_PKI) {
			as_status status = as_error_set_message(err, AEROSPIKE_ERR_CLIENT,
				"TLS is required for external or PKI authentication");
			as_cluster_destroy(cluster);
			return status;
		}
	}

	// Initialize metrics fields
	cluster->metrics_enabled = false;
	cluster->metrics_operational_enabled = false;
	cluster->metrics_usage_enabled = false;
	cluster->metrics_file_writer = false;
	cluster->metrics_nodes_departed = NULL;
	cluster->metrics_departed_seq = 0;

	for (uint8_t i = 0; i < AS_LATENCY_TYPE_MAX; i++) {
		cluster->command_latency[i] = NULL;
	}
	cluster->metrics_latency_unit = AS_METRICS_LATENCY_MILLISECONDS;
	cluster->metrics_interval = 0;
	cluster->metrics_latency_columns = 0;
	cluster->metrics_latency_shift = 0;
	cluster->metrics_sampler_range = 1;
	cluster->metrics_sampler_threshold = 1;
	cluster->command_count = 0;
	cluster->metrics_api_blocking = 0;
	cluster->metrics_api_deferred = 0;
	cluster->metrics_api_background = 0;
	cluster->retry_count = 0;
	cluster->delay_queue_timeout_count = 0;
	cluster->metrics_validation_open_failures = 0;
	cluster->metrics_validation_tls_handshake_failures = 0;
	cluster->metrics_validation_auth_failures = 0;

	cluster->as = as;

	if (config->config_provider.path) {
		// Heap allocated path continues to be owned by as->config.config_provider
		// Make a reference copy here.
		cluster->config_interval = config->config_provider.interval;

		if (!as_file_get_status(config->config_provider.path, &cluster->config_file_status)) {
			as_log_warn("Failed to read: %s", config->config_provider.path);
		}
	}

	// Dynamic configuration allows metrics to be enabled from a file. Enable
	// before the first tend so a failure can still destroy the cluster here.
	if (config->policies.metrics.enable) {
		as_log_info("Enable metrics");
		// Call as_cluster_enable_metrics() instead of aerospike_enable_metrics() to avoid
		// the unnecessary policy merge with the default metrics policy.
		pthread_mutex_lock(&cluster->metrics_lock);
		as_status status = as_cluster_enable_metrics(err, cluster, &config->policies.metrics);
		pthread_mutex_unlock(&cluster->metrics_lock);

		if (status != AEROSPIKE_OK) {
			as_cluster_destroy(cluster);
			return status;
		}
	}

	if (config->force_single_node && config->use_shm) {
		as_cluster_destroy(cluster);
		return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "force_single_node does not support shared memory tending");
	}

	// Every bootstrap path reads the seeds published here.
	if (as_seed_manager_start(cluster->seed_manager, err) != AEROSPIKE_OK) {
		as_cluster_destroy(cluster);
		return err->code;
	}

	if (config->force_single_node) {
		as_status status = as_cluster_force_single_node(cluster, err);

		if (status != AEROSPIKE_OK) {
			as_cluster_destroy(cluster);
			return status;
		}

		// The forced node is never reseeded, so later seed refreshes would have no effect.
		as_seed_manager_stop(cluster->seed_manager);
		as_seed_manager_connected(cluster->seed_manager);
		as->cluster = cluster;
		return status;
	}

	if (config->use_shm) {
		// Create shared memory cluster.
		as_status status = as_shm_create(cluster, err, config);
		
		if (status != AEROSPIKE_OK) {
			as_cluster_destroy(cluster);
			return status;
		}
	}
	else {
		// Initialize normal cluster.
		as_status status = as_cluster_init(cluster, err);
		
		if (status != AEROSPIKE_OK) {
			as_cluster_destroy(cluster);
			return status;
		}
		// Run cluster tend thread.
		pthread_attr_t attr;
		pthread_attr_init(&attr);

		if (cluster->tend_thread_cpu >= 0) {
			as_cpu_assign_thread_attr(&attr, cluster->tend_thread_cpu);
		}

		if (pthread_create(&cluster->tend_thread, &attr, as_cluster_tender, cluster) != 0) {
			status = as_error_update(err, AEROSPIKE_ERR_CLIENT, "Failed to create tend thread: %s", strerror(errno));
			pthread_attr_destroy(&attr);
			as_cluster_destroy(cluster);
			return status;
		}
		pthread_attr_destroy(&attr);
	}

	as_seed_manager_connected(cluster->seed_manager);
	cluster->preferred_nodes = as->config.preferred_nodes;
	as->cluster = cluster;
	return AEROSPIKE_OK;
}

void
as_cluster_destroy(as_cluster* cluster)
{
	// Stop seed refreshes first so that none starts while tend is joined. Wait at most
	// refresh_timeout_ms (the remaining connect budget when connect failed) for an in-progress
	// refresh. A refresh still running then finishes on the discovery thread, which owns the seed
	// manager and runs any deferred provider destroy. Tend may still read seeds; urgent requests
	// are ignored from now on.
	if (cluster->seed_manager) {
		as_seed_manager_stop(cluster->seed_manager);
	}

	// Stop tend thread and wait till finished.
	pthread_mutex_lock(&cluster->tend_lock);

	if (cluster->valid) {
		cluster->valid = false;
		
		// Signal tend thread to wake up from sleep and stop.
		pthread_cond_signal(&cluster->tend_cond);
		pthread_mutex_unlock(&cluster->tend_lock);
		
		// Wait for tend thread to finish.
		pthread_join(cluster->tend_thread, NULL);
		
		if (cluster->shm_info) {
			as_shm_destroy(cluster);
		}
	}
	else {
		pthread_mutex_unlock(&cluster->tend_lock);
	}

	if (cluster->metrics_runtime || cluster->metrics_enabled) {
		as_error metrics_err;
		pthread_mutex_lock(&cluster->metrics_lock);
		as_metrics_runtime_disable(&metrics_err, cluster);
		pthread_mutex_unlock(&cluster->metrics_lock);
	}
	as_cluster_disable_command_latency(cluster);
	as_metrics_departed_destroy(cluster);

	// Shutdown thread pool.
	int rc = as_thread_pool_destroy(&cluster->thread_pool);
	
	if (rc) {
		as_log_warn("Failed to destroy thread pool: %d", rc);
	}

	// Release everything in garbage collector.
	as_cluster_gc(cluster->gc);
	as_vector_destroy(cluster->gc);
	as_lookup_destroy_valid_addresses(cluster);
		
	// Flush and destroy the timeout recovery queue.
	// Pending recover entries still own their sockets; abort closes them
	// (SSL_free) before freeing the recover record. Destroy alone would
	// orphan the SSL object.
	as_conn_recover* cr;
	while (as_queue_mt_pop(&cluster->recover_queue, &cr, AS_QUEUE_NOWAIT)) {
		as_conn_recover_abort(cr);
		as_conn_recover_destroy(cr);
	}
	as_queue_mt_destroy(&cluster->recover_queue);

	// Destroy partition tables.
	as_partition_tables_destroy(&cluster->partition_tables);

	// Release nodes.
	as_nodes* nodes = cluster->nodes;
	as_nodes_release(nodes);
	
	// Destroy IP map.
	if (cluster->ip_map) {
		as_vector* ip_map = cluster->ip_map;
		for (uint32_t i = 0; i < ip_map->size; i++) {
			as_addr_map* addr = as_vector_get(ip_map, i);
			cf_free(addr->orig);
			cf_free(addr->alt);
		}
		as_vector_destroy(ip_map);
	}

	// Destroy racks.
	as_vector_destroy(cluster->rack_ids);

	// Destroy seeds.
	if (cluster->seed_manager) {
		as_seed_manager_destroy(cluster->seed_manager);
	}
	pthread_mutex_destroy(&cluster->metrics_lock);

	// Destroy tend lock and condition.
	pthread_mutex_destroy(&cluster->tend_lock);
	pthread_cond_destroy(&cluster->tend_cond);

	cf_free(cluster->event_state);
	cf_free(cluster->user);
	cf_free(cluster->password);
	cf_free(cluster->password_hash);

	// Do not free cluster name because as->config owns it.
	// cf_free(cluster->cluster_name);

	// Do not free app_id because as->config owns it.
	// cf_free(cluster->app_id);

	// Do not free config_file_path name because as->config owns it.
	// cf_free(cluster->config_file_path);

	if (cluster->tls_ctx) {
		as_tls_context_destroy(cluster->tls_ctx);
		cf_free(cluster->tls_ctx);
	}

#if defined(_MSC_VER)
	// Call WSACleanup() for every cluster instance shutdown on windows.
	WSACleanup();
#endif

	// Destroy cluster.
	cf_free(cluster);
	as_decr_uint32(&as_cluster_count);
}
