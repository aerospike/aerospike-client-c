/*
 * Copyright 2008-2025 Aerospike, Inc.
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

#include <aerospike/as_std.h>
#include <aerospike/as_status.h>
#include <aerospike/as_error.h>
#include <aerospike/as_host.h>
#include <aerospike/as_node.h>
#include <aerospike/as_vector.h>

#ifdef __cplusplus
extern "C" {
#endif

/******************************************************************************
 * TYPES
 *****************************************************************************/

typedef struct as_peers_s {
	as_vector /* as_node* */ nodes;
	as_vector /* as_node */ nodes_to_remove;
	as_vector /* as_host */ invalid_hosts;
	uint32_t refresh_count;
	bool gen_changed;

	// An advertised host list of a known node changed (only tracked for view change callbacks).
	bool view_changed;

	// First translation, collision or alternate address error of this tend, replaced once by the
	// first alternate address error of a peer that failed its own validation (a peer missing from
	// the alternate list is only logged). Valid when has_topology_error is true.
	bool has_topology_error;
	bool alternate_missing;
	as_error topology_error;
} as_peers;

struct as_cluster_s;
struct as_node_s;

/******************************************************************************
 * FUNCTIONS
 *****************************************************************************/

struct as_node_s*
as_peers_find_local_node(as_vector* nodes, const char* name);

/**
 * Append node unless the same node, not only a node with the same name, is already in nodes.
 */
void
as_peers_append_unique_node(as_vector* nodes, struct as_node_s* node);

/**
 * Parse peers. Nodes are created only after the whole reply is parsed and translated.
 * std_buf is the standard peers response when alternate peers are in buf, otherwise NULL. It is only
 * used to verify that every standard node also has alternate addresses.
 */
as_status
as_peers_parse_peers(
	as_peers* peers, as_error* err, struct as_cluster_s* cluster, struct as_node_s* node, char* buf,
	char* std_buf
	);

/**
 * Move a node whose refresh failed in AS_NODE_MOVE_FAILED_TENDS consecutive tends, and whose
 * address came from its hostname, to another address of that hostname. One address is tried per
 * tend, the one after the address tried last. Its connect, login and info requests end together
 * within half the tend interval, or conn_timeout_ms when that is set and smaller. The hostname
 * lookup has no time bound. The move runs on the tend thread, one node after another, so each
 * failing node can delay the tend by one bound plus its lookup.
 *
 * A candidate that is another node is skipped, and one that collides with another node is
 * skipped with a warning. Otherwise
 * the new node is added to peers->nodes, the node is queued in peers->nodes_to_remove and the
 * new address becomes the preferred address of the hostname and port.
 */
void
as_peers_move_node(as_peers* peers, struct as_cluster_s* cluster, struct as_node_s* node);

/**
 * Return true if the node could still move to another address of its hostname: its last refresh
 * failed, it meets the other conditions of as_peers_move_node(), and the number of addresses of
 * its hostname other than the node's own is greater than the number of addresses it has tried
 * since its last successful refresh (each as_peers_move_node() try counts). A failed lookup
 * returns false. The lookup runs on the tend thread, like the move's.
 */
bool
as_peers_has_move_candidate(struct as_node_s* node);

/**
 * Return true if the status is a translation, collision or missing alternate address error that
 * initialization should report instead of a generic connection failure.
 */
static inline bool
as_peers_is_topology_error(as_status status)
{
	return status == AEROSPIKE_ERR_TRANSLATION_MISS ||
		status == AEROSPIKE_ERR_TRANSLATION_COLLISION ||
		status == AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING;
}

bool
as_peers_find_invalid_host(as_peers* peers, as_host* host);

static inline void
as_peers_add_invalid_host(as_peers* peers, as_host* host)
{
	as_host* trg = as_vector_reserve(&peers->invalid_hosts);
	as_host_copy(host, trg);
}

static inline uint32_t
as_peers_invalid_count(as_peers* peers)
{
	return peers->invalid_hosts.size;
}

#ifdef __cplusplus
} // end extern "C"
#endif
