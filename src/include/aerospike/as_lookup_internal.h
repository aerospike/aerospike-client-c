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

// Private to the client library and its tests. Not installed.

#include <aerospike/as_lookup.h>
#include <aerospike/as_node.h>

#ifdef __cplusplus
extern "C" {
#endif

//---------------------------------
// Types
//---------------------------------

struct as_nodes_s;

/**
 * @private
 * Verdict of an as_lookup_accept_fn on a validated node.
 */
typedef enum as_lookup_verdict_e {
	/**
	 * Use this node.
	 */
	AS_LOOKUP_ACCEPT,

	/**
	 * Wrong node: drop it and keep trying the other addresses of the host.
	 */
	AS_LOOKUP_NEXT,

	/**
	 * Drop the node and stop: the answer is final for this host, for example a collision.
	 */
	AS_LOOKUP_STOP
} as_lookup_verdict;

/**
 * @private
 * Check of a node that validated at one address of a host.
 */
typedef as_lookup_verdict (*as_lookup_accept_fn)(struct as_node_info_s* info, void* udata);

/**
 * @private
 * Address last accepted for a host name and port that resolved to several addresses, and the
 * name of the node accepted there.
 */
typedef struct as_lookup_valid_address_s {
	char name[AS_HOSTNAME_SIZE];
	char node_name[AS_NODE_NAME_SIZE];
	uint16_t port;
	struct sockaddr_storage addr;
} as_lookup_valid_address;

/**
 * @private
 * Resolver with the getaddrinfo() signature.
 */
typedef int (*as_lookup_getaddrinfo_fn)(
	const char* node, const char* service, const struct addrinfo* hints, struct addrinfo** res
	);

/**
 * @private
 * Release a list returned by the matching as_lookup_getaddrinfo_fn.
 */
typedef void (*as_lookup_freeaddrinfo_fn)(struct addrinfo* res);

//---------------------------------
// Functions
//---------------------------------

/**
 * @private
 * Replace the resolver of as_lookup_host() and the function as_lookup_end() frees its list with.
 * NULL restores getaddrinfo() and freeaddrinfo(). Not thread-safe: set it while no lookup runs.
 */
void
as_lookup_set_resolver(
	as_lookup_getaddrinfo_fn getaddrinfo_fn, as_lookup_freeaddrinfo_fn freeaddrinfo_fn
	);

/**
 * @private
 * Milliseconds between the connect starts to the n addresses of one host. For a seed,
 * max(100, conn_timeout_ms / n), 250 when conn_timeout_ms is zero. Otherwise
 * min(250, max(100, budget / n)), budget being the smaller of conn_timeout_ms and tend_interval,
 * or tend_interval when conn_timeout_ms is zero. An n of zero counts as one.
 */
uint32_t
as_lookup_stagger_delay(bool seed, uint32_t conn_timeout_ms, uint32_t tend_interval, uint32_t n);

/**
 * @private
 * as_lookup_node() whose connect, and info requests without authentication, end at deadline in
 * milliseconds, zero for none. With a user, login and the info requests after it end at
 * login_timeout_ms instead, or at deadline too when login_until_deadline is true.
 */
as_status
as_lookup_node_until(
	struct as_cluster_s* cluster, as_error* err, struct as_host_s* host, struct sockaddr* addr,
	bool detect_load_balancer, struct as_node_info_s* node_info, bool* alternate_missing,
	uint64_t deadline, bool login_until_deadline
	);

/**
 * @private
 * Validate the node at one of the remaining addresses of iter, which as_lookup_host() returned
 * for host, and run accept on each node that validates. NULL accept accepts every node. A node
 * that is not accepted is destroyed.
 *
 * The whole validation, login included, ends at the latest when tend_interval has passed since the
 * call. A single address is validated as as_lookup_node() does, with that limit: its connect, TLS
 * handshake and info requests end after conn_timeout_ms, or with a user, together with the login,
 * after login_timeout_ms. With several addresses, connects start one at a time, the address last
 * accepted for host first, then in resolver order, the next one after
 * min(250 ms, max(100 ms, budget / n)) since the previous start, with n the addresses of host and
 * budget the smaller of conn_timeout_ms and tend_interval, tend_interval when conn_timeout_ms is
 * zero, or as soon as a connect fails or times out. The delay only spaces the starts. Every connect
 * has the full connect timeout, conn_timeout_ms or tend_interval when that is zero, and ends at the
 * latest with tend_interval; no connect starts after that. The first address whose TCP connect
 * completes is validated on that socket. Its TLS handshake ends after the connect timeout, then
 * its info requests after conn_timeout_ms, or with a user, its login and the info requests after
 * it after login_timeout_ms, each at the latest with tend_interval. So no address, silent or not,
 * holds the call longer than tend_interval, and a peer whose login takes longer than that cannot
 * be validated.
 * When the winner fails or is not accepted, the other addresses race again, their connects
 * restarted, until tend_interval has passed; addresses whose connect failed or timed out are not
 * tried again. AS_LOOKUP_STOP ends the race at once.
 *
 * When no node is accepted, the first validation error is returned with its alternate_missing
 * flag. A missing alternate address is AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING, also flagged by
 * alternate_missing. Without a validation error, AEROSPIKE_ERR_INVALID_NODE is returned after
 * AS_LOOKUP_STOP, or when every validated node got AS_LOOKUP_NEXT, and otherwise
 * AEROSPIKE_ERR_CONNECTION, naming the host, the number of addresses, the connect timeout, the
 * tend interval and the first connect or TLS failure. An accepted address of a host with several
 * addresses is recorded as the last accepted one of host. Tend thread only.
 */
as_status
as_lookup_validate_any(
	struct as_cluster_s* cluster, as_error* err, struct as_host_s* host, as_address_iterator* iter,
	as_lookup_accept_fn accept, void* udata, struct as_node_info_s* node_info,
	bool* alternate_missing
	);

/**
 * @private
 * Addresses of a seed host, validated one after the other.
 */
typedef struct as_lookup_seed_s as_lookup_seed;

/**
 * @private
 * Start validating the addresses of host that as_lookup_host() returned in iter. The iterator
 * stays owned by the caller and must outlive the result, which as_lookup_seed_end() frees.
 */
as_lookup_seed*
as_lookup_seed_start(
	struct as_cluster_s* cluster, struct as_host_s* host, as_address_iterator* iter
	);

/**
 * @private
 * Validate the next address of the seed host as a seed, with load balancer detection, and return
 * true with the result of that one validation in status, as as_lookup_node() returns it. On
 * success node_info holds the node. Return false when no address is left.
 *
 * A single address is validated as as_lookup_node() does. With several addresses, connects start
 * one at a time in resolver order, the next one after max(100 ms, conn_timeout_ms / n) since the
 * previous start, with n the addresses of host, 250 ms when conn_timeout_ms is zero, or as soon as
 * a connect fails or times out. The delay only spaces the starts. Every connect has the full
 * connect timeout, conn_timeout_ms or tend_interval when that is zero, and the race has no overall
 * deadline. The first address whose TCP connect completes is validated on that socket. Its TLS
 * handshake ends after the connect timeout. Login keeps login_timeout_ms and info requests
 * conn_timeout_ms, so a winner that goes silent after its TCP connect costs the connect timeout
 * with TLS, login_timeout_ms with a user, or otherwise conn_timeout_ms. The next call races the
 * addresses that remain, their connects restarted.
 *
 * When no address connects and no earlier address got as far as validation, the status is
 * AEROSPIKE_ERR_CONNECTION, "No connection to <host> <port> completed for <n> addresses with
 * connect timeout <t>ms", n being all addresses of the host, with the first connect failure
 * appended. Otherwise false is returned and the caller keeps the error of the first validation.
 */
bool
as_lookup_seed_next(
	as_lookup_seed* seed, as_error* err, as_status* status, struct as_node_info_s* node_info,
	bool* alternate_missing
	);

/**
 * @private
 * Release the result of as_lookup_seed_start().
 */
void
as_lookup_seed_end(as_lookup_seed* seed);

/**
 * @private
 * Record addr as the address last accepted for host name and port, at the node node_name.
 * Tend thread only.
 */
void
as_lookup_set_valid_address(
	struct as_cluster_s* cluster, struct as_host_s* host, struct sockaddr* addr,
	const char* node_name
	);

/**
 * @private
 * Forget the last accepted addresses of node names that no node of nodes has. Tend thread only.
 */
void
as_lookup_prune_valid_addresses(struct as_cluster_s* cluster, struct as_nodes_s* nodes);

/**
 * @private
 * Release the last accepted addresses of the cluster.
 */
void
as_lookup_destroy_valid_addresses(struct as_cluster_s* cluster);

#ifdef __cplusplus
} // end extern "C"
#endif
