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
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <aerospike/aerospike.h>
#include <aerospike/aerospike_info.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/aerospike_stats.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_command.h>
#include <aerospike/as_config.h>
#include <aerospike/as_event.h>
#include <aerospike/as_lookup.h>
#include <aerospike/as_lookup_internal.h>
#include <aerospike/as_node.h>
#include <aerospike/as_shm_cluster.h>
#include <aerospike/as_sleep.h>
#include <aerospike/as_tls.h>
#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_clock.h>

#include "test.h"
#include "aerospike_test.h"

#if !defined(_WIN32)
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/socket.h>
#include <unistd.h>

#include "discovery_fake_node.h"
#endif

// Node lifecycle on the tend path (Testing Strategy U-18). The tests drive each tend from the
// test thread, as the Java tests do with TendDriver, so every step sees exactly one tend.

#ifdef DISCOVERY_FAKE_SERVERS

//---------------------------------
// Static Functions: tend control
//---------------------------------

// The tend thread runs its first tend after connect and then waits for this interval, which no
// test reaches. Each later tend is run by the test.
#define NODES_TEND_INTERVAL 600000

as_status
as_cluster_tend(as_cluster* cluster, as_error* err, bool is_init);

void
aerospike_destroy_internal(aerospike* as);

static uint32_t
tend_count(as_cluster* cluster)
{
	pthread_mutex_lock(&cluster->tend_lock);
	uint32_t count = cluster->tend_count;
	pthread_mutex_unlock(&cluster->tend_lock);
	return count;
}

// The tend thread holds tend_lock for each whole tend, so a tend run under the lock never
// overlaps one of the tend thread.
static as_status
tend(as_cluster* cluster)
{
	as_error err;
	pthread_mutex_lock(&cluster->tend_lock);
	as_status status = as_cluster_tend(cluster, &err, false);
	pthread_mutex_unlock(&cluster->tend_lock);
	return status;
}

static void
nodes_config(as_config* config, const fnode* seed)
{
	as_config_init(config);
	as_config_add_host(config, seed->host, seed->port);
	config->tender_interval = NODES_TEND_INTERVAL;
	config->conn_timeout_ms = 1000;
	config->fail_if_not_connected = true;
}

// Connect and wait for the first tend of the tend thread. Init tends once, so the count is 2.
static as_status
nodes_connect(aerospike** client, as_config* config)
{
	as_error err;
	*client = aerospike_new(config);
	as_status status = aerospike_connect(*client, &err);

	if (status != AEROSPIKE_OK) {
		info("connect failed: %d %s", err.code, err.message);
		return status;
	}

	uint64_t end = cf_getms() + 5000;

	while (tend_count((*client)->cluster) < 2) {
		if (cf_getms() >= end) {
			return AEROSPIKE_ERR_TIMEOUT;
		}
		as_sleep(10);
	}
	return AEROSPIKE_OK;
}

static void
nodes_close(aerospike* client)
{
	as_error err;

	if (client->cluster) {
		aerospike_close(client, &err);

		if (as_event_loop_size == 0 || as_event_single_thread) {
			aerospike_destroy(client);
		}
	}
	else {
		aerospike_destroy_internal(client);
	}
}

//---------------------------------
// Static Functions: nodes
//---------------------------------

static uint32_t
node_count(as_cluster* cluster)
{
	as_nodes* nodes = as_nodes_reserve(cluster);
	uint32_t size = nodes->size;
	as_nodes_release(nodes);
	return size;
}

// Return the last node of the name, reserved, or NULL. as_node_release() it before the client
// is closed.
static as_node*
get_node(as_cluster* cluster, const char* name)
{
	as_nodes* nodes = as_nodes_reserve(cluster);
	as_node* found = NULL;

	for (uint32_t i = nodes->size; i > 0; i--) {
		if (strcmp(nodes->array[i - 1]->name, name) == 0) {
			found = nodes->array[i - 1];
			as_node_reserve(found);
			break;
		}
	}
	as_nodes_release(nodes);
	return found;
}

static bool
node_at(as_node* node, const fnode* n)
{
	char addr[64];
	fnode_addr(n, addr, sizeof(addr));
	return node && strcmp(as_node_get_address_string(node), addr) == 0;
}

// Validate the server n and create a node for it that is not in the cluster.
static as_node*
create_node(as_cluster* cluster, const fnode* n)
{
	struct sockaddr_in addr;
	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = htons(n->port);
	inet_pton(AF_INET, n->host, &addr.sin_addr);

	as_host host = {.name = (char*)n->host, .tls_name = NULL, .port = n->port};
	as_node_info info;
	as_error err;
	as_node* node = NULL;

	pthread_mutex_lock(&cluster->tend_lock);

	if (as_lookup_node(cluster, &err, &host, (struct sockaddr*)&addr, false, &info, NULL) ==
		AEROSPIKE_OK) {
		node = as_node_create(cluster, &info);
	}
	else {
		info("validate %s:%u failed: %s", n->host, n->port, err.message);
	}
	pthread_mutex_unlock(&cluster->tend_lock);
	return node;
}

// Replace the node array with the given nodes, in order, like a node array that already holds
// two nodes with one name.
static void
set_nodes(as_cluster* cluster, as_node** list, uint32_t size)
{
	as_nodes* nodes = cf_malloc(sizeof(as_nodes) + sizeof(as_node*) * size);
	nodes->ref_count = 1;
	nodes->size = size;

	for (uint32_t i = 0; i < size; i++) {
		as_node_reserve(list[i]);
		nodes->array[i] = list[i];
	}

	pthread_mutex_lock(&cluster->tend_lock);
	as_nodes* old = cluster->nodes;
	as_store_ptr_rls((void**)&cluster->nodes, nodes);
	pthread_mutex_unlock(&cluster->tend_lock);
	as_nodes_release(old);
}

#define assert_one_node_per_name(cluster) \
	do { \
		char __dup[AS_NODE_NAME_SIZE]; \
		if (!discovery_one_node_per_name(cluster, __dup, sizeof(__dup))) { \
			assert_log(true, "two nodes named %s", __dup); \
		} \
	} while (0)

// Fail with the message unless cond holds. assert_log() fails when its expression holds.
#define assert_that(cond, fmt, ...) assert_log(!(cond), fmt, ##__VA_ARGS__)

// Return the first up, non-loopback IPv4 address of this machine, or false. The cluster never
// replaces a node on a loopback address.
static bool
local_address(char* buf, size_t size)
{
	struct ifaddrs* list = NULL;

	if (getifaddrs(&list) != 0) {
		return false;
	}

	bool found = false;

	for (struct ifaddrs* ifa = list; ifa && !found; ifa = ifa->ifa_next) {
		if (!ifa->ifa_addr || ifa->ifa_addr->sa_family != AF_INET ||
			(ifa->ifa_flags & IFF_LOOPBACK) || !(ifa->ifa_flags & IFF_UP)) {
			continue;
		}

		struct sockaddr_in* sin = (struct sockaddr_in*)ifa->ifa_addr;
		found = inet_ntop(AF_INET, &sin->sin_addr, buf, (socklen_t)size) != NULL;
	}
	freeifaddrs(list);
	return found;
}

static bool
start_on(fnode* n, const char* name, const char* host)
{
	fnode_init(n, name);
	return fnode_listen_on(n, host, 0);
}

static void
set_peers(fnode* n, const char* fmt, ...)
{
	char list[240];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(list, sizeof(list), fmt, ap);
	va_end(ap);

	char reply[sizeof(list) + 16];
	snprintf(reply, sizeof(reply), "1,3000,%s", list);
	fnode_set_peers(n, reply);
}

// Make n drop every connection and refuse new ones, and give its serving loop time to close the
// tend connection.
static void
fail_node(fnode* n)
{
	fnode_set_reject(n, true);
	as_sleep(100);
}

//---------------------------------
// Static Functions: log count
//---------------------------------

#define LOG_COUNT_MAX 4

static pthread_mutex_t g_count_lock = PTHREAD_MUTEX_INITIALIZER;
static as_log_callback g_count_saved;
static const char* g_count_needles[LOG_COUNT_MAX];
static uint32_t g_counts[LOG_COUNT_MAX];

static bool
log_count_cb(as_log_level level, const char* func, const char* file, uint32_t line,
	const char* fmt, ...)
{
	char text[512];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(text, sizeof(text), fmt, ap);
	va_end(ap);

	pthread_mutex_lock(&g_count_lock);

	for (uint32_t i = 0; i < LOG_COUNT_MAX; i++) {
		if (g_count_needles[i] && strstr(text, g_count_needles[i])) {
			g_counts[i]++;
		}
	}
	as_log_callback saved = g_count_saved;
	pthread_mutex_unlock(&g_count_lock);

	if (saved) {
		saved(level, func, file, line, "%s", text);
	}
	return true;
}

// Count the log messages that contain each needle, up to LOG_COUNT_MAX of them, until
// log_count_stop(). The list ends with NULL.
static void
log_count_start_many(const char* needle, ...)
{
	pthread_mutex_lock(&g_count_lock);
	g_count_saved = g_as_log.callback;

	va_list ap;
	va_start(ap, needle);

	for (uint32_t i = 0; i < LOG_COUNT_MAX; i++) {
		g_count_needles[i] = needle;
		g_counts[i] = 0;

		if (needle) {
			needle = va_arg(ap, const char*);
		}
	}
	va_end(ap);
	pthread_mutex_unlock(&g_count_lock);
	as_log_set_callback(log_count_cb);
}

static void
log_count_start(const char* needle)
{
	log_count_start_many(needle, NULL);
}

// Stop counting, copy the count of each needle to counts, when not NULL, and return the count of
// the first.
static uint32_t
log_count_stop_many(uint32_t* counts)
{
	pthread_mutex_lock(&g_count_lock);
	as_log_callback saved = g_count_saved;
	uint32_t count = g_counts[0];

	for (uint32_t i = 0; i < LOG_COUNT_MAX; i++) {
		if (counts) {
			counts[i] = g_counts[i];
		}
		g_count_needles[i] = NULL;
	}
	pthread_mutex_unlock(&g_count_lock);
	as_log_set_callback(saved);
	return count;
}

static uint32_t
log_count_stop(void)
{
	return log_count_stop_many(NULL);
}

//---------------------------------
// Tests: one node per name (U-18)
//---------------------------------

// Seed S owns every partition, so it is kept while nobody lists it. S lists X at X1 on a local
// non-loopback address, which the cluster may replace. Then X1 fails, and S also lists Z. Z joins
// in the tend's first phase, and its peers in the second phase list X at X2, the same node on
// another port, so X is replaced in the second phase of that tend. A non-zero shm_key enables
// shared memory. Returns NULL before that tend, or the reason the setup failed.
static const char*
second_phase_replace(
	fnode* s, fnode* z, fnode* x1, fnode* x2, int shm_key, aerospike** client
	)
{
	char local[32];

	if (!local_address(local, sizeof(local))) {
		return "no non-loopback IPv4 address";
	}

	if (!start_on(s, "S", "127.0.0.1") || !start_on(z, "Z", "127.0.0.1") ||
		!start_on(x1, "X", local) || !start_on(x2, "X", local)) {
		return "cannot start fake nodes";
	}
	fnode_set_partitions(s, true);
	set_peers(s, "[[X,,[%s:%u]]]", local, x1->port);
	set_peers(x1, "[[S,,[127.0.0.1:%u]]]", s->port);
	set_peers(x2, "[[S,,[127.0.0.1:%u]]]", s->port);
	set_peers(z, "[[S,,[127.0.0.1:%u]],[X,,[%s:%u]]]", s->port, local, x2->port);

	as_config config;
	nodes_config(&config, s);

	if (shm_key != 0) {
		config.use_shm = true;
		config.shm_key = shm_key;
	}

	if (nodes_connect(client, &config) != AEROSPIKE_OK) {
		return "connect failed";
	}

	as_cluster* cluster = (*client)->cluster;
	as_node* x = get_node(cluster, "X");
	bool at_x1 = node_at(x, x1);

	if (x) {
		as_node_release(x);
	}

	if (node_count(cluster) != 2 || !at_x1) {
		return "X did not join at X1";
	}

	if (tend(cluster) != AEROSPIKE_OK || node_count(cluster) != 2) {
		return "the cluster is not stable";
	}

	set_peers(s, "[[X,,[%s:%u]],[Z,,[127.0.0.1:%u]]]", local, x1->port, z->port);
	fail_node(x1);
	return NULL;
}

TEST(nodes_one_per_name_after_second_phase_replace,
	"U-18 oneNodePerNameAfterSecondPhaseReplace: tends after a second-phase replace keep one node per name")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, z, fnode_stop);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	aerospike* client = NULL;
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	const char* failure = second_phase_replace(&s, &z, &x1, &x2, 0, &client);
	assert_log(failure != NULL, "%s", failure ? failure : "");

	for (int i = 0; i < 3; i++) {
		assert_int_eq(tend(client->cluster), AEROSPIKE_OK);
		assert_one_node_per_name(client->cluster);
	}
	assert_int_eq(node_count(client->cluster), 3);
	nodes_close(client);
}

TEST(nodes_second_phase_replace_same_tend,
	"U-18 secondPhaseReplaceRemovesNodeInSameTend: a second-phase replacement removes the old node in that tend")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, z, fnode_stop);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	aerospike* client = NULL;
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	const char* failure = second_phase_replace(&s, &z, &x1, &x2, 0, &client);
	assert_log(failure != NULL, "%s", failure ? failure : "");

	as_cluster* cluster = client->cluster;
	as_node* old_x = get_node(cluster, "X");
	assert_not_null(old_x);

	log_count_start("Replace node X");
	as_status status = tend(cluster);
	uint32_t replaced = log_count_stop();
	assert_int_eq(status, AEROSPIKE_OK);

	assert_one_node_per_name(cluster);
	assert_int_eq(node_count(cluster), 3);
	assert_false(as_node_is_active(old_x));

	as_node* new_x = get_node(cluster, "X");
	as_node* z_node = get_node(cluster, "Z");
	bool same = new_x == old_x;
	bool active = new_x && as_node_is_active(new_x);
	bool at_x2 = node_at(new_x, &x2);
	bool z_joined = z_node != NULL;

	if (new_x) {
		as_node_release(new_x);
	}

	if (z_node) {
		as_node_release(z_node);
	}
	as_node_release(old_x);

	assert_false(same);
	assert_true(active);
	assert_true(at_x2);
	assert_true(z_joined);
	assert_int_eq(replaced, 1);
	nodes_close(client);
}

TEST(nodes_not_name_holder_removed,
	"U-18 nodeNotInMapIsRemovedWithoutMove: a node that no longer holds its name is removed")
{
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	assert_true(start_on(&x1, "X", "127.0.0.1"));
	assert_true(start_on(&x2, "X", "127.0.0.1"));

	// X1 owns every partition, so only the name rule can remove a node of this cluster.
	fnode_set_partitions(&x1, true);

	as_config config;
	nodes_config(&config, &x1);
	aerospike* client = NULL;
	assert_int_eq(nodes_connect(&client, &config), AEROSPIKE_OK);

	as_cluster* cluster = client->cluster;
	as_node* current = get_node(cluster, "X");
	assert_not_null(current);
	assert_int_eq(node_count(cluster), 1);

	// The stale node is first, so the current node holds the name. The stale server keeps
	// answering, and its peers generation is already known, so the stale node neither fails nor
	// makes the tend refresh peers.
	as_node* stale = create_node(cluster, &x2);
	assert_not_null(stale);
	stale->peers_generation = 1;
	set_nodes(cluster, (as_node*[]){stale, current}, 2);
	assert_int_eq(node_count(cluster), 2);

	log_count_start("Replace node");
	as_status status = tend(cluster);
	uint32_t replaced = log_count_stop();
	assert_int_eq(status, AEROSPIKE_OK);

	assert_one_node_per_name(cluster);
	assert_int_eq(node_count(cluster), 1);

	as_node* holder = get_node(cluster, "X");
	bool same = holder == current;
	bool stale_active = as_node_is_active(stale);
	bool current_active = as_node_is_active(current);

	if (holder) {
		as_node_release(holder);
	}
	as_node_release(stale);
	as_node_release(current);

	assert_true(same);
	assert_false(stale_active);
	assert_true(current_active);
	assert_int_eq(replaced, 0);
	nodes_close(client);
}

TEST(nodes_same_name_removals_applied,
	"U-18 sameNameRemovalsBothApplied: two nodes with one name are both removed in one tend")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x3, fnode_stop);
	DISCOVERY_SCOPED(fnode, xs, fnode_stop);
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}
	assert_true(start_on(&s, "S", "127.0.0.1"));
	assert_true(start_on(&x1, "X", local));
	assert_true(start_on(&x3, "X", local));
	assert_true(start_on(&xs, "X", "127.0.0.1"));
	fnode_set_partitions(&s, true);
	set_peers(&s, "[[X,,[%s:%u]]]", local, x1.port);
	set_peers(&x1, "[[S,,[127.0.0.1:%u]]]", s.port);
	set_peers(&x3, "[[S,,[127.0.0.1:%u]]]", s.port);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	assert_int_eq(nodes_connect(&client, &config), AEROSPIKE_OK);

	as_cluster* cluster = client->cluster;
	as_node* seed = get_node(cluster, "S");
	as_node* current = get_node(cluster, "X");
	assert_not_null(seed);
	assert_not_null(current);
	assert_true(node_at(current, &x1));

	// Current X fails and S lists X at X3, so the tend replaces current X. A stale X before it
	// no longer holds the name, so the same tend removes it too.
	as_node* stale = create_node(cluster, &xs);
	assert_not_null(stale);
	stale->peers_generation = 1;
	set_peers(&s, "[[X,,[%s:%u]]]", local, x3.port);
	fail_node(&x1);
	set_nodes(cluster, (as_node*[]){seed, stale, current}, 3);
	as_node_release(seed);

	log_count_start("Replace node X");
	as_status status = tend(cluster);
	uint32_t replaced = log_count_stop();
	assert_int_eq(status, AEROSPIKE_OK);

	assert_one_node_per_name(cluster);
	assert_int_eq(node_count(cluster), 2);

	as_node* moved = get_node(cluster, "X");
	bool current_active = as_node_is_active(current);
	bool stale_active = as_node_is_active(stale);
	bool moved_active = moved && as_node_is_active(moved);
	bool at_x3 = node_at(moved, &x3);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(stale);
	as_node_release(current);

	assert_false(current_active);
	assert_false(stale_active);
	assert_true(moved_active);
	assert_true(at_x3);
	assert_int_eq(replaced, 1);
	nodes_close(client);
}

#if !defined(__APPLE__)
// Return a shared memory key of this process that no segment uses, or zero.
static int
shm_test_key(void)
{
	int key = (int)(0xA5D10000 | ((uint32_t)getpid() & 0xFFFF));
	int probe = shmget(key, 4096, IPC_CREAT | IPC_EXCL | 0666);

	if (probe < 0) {
		info("skipped: shared memory unavailable: %s", strerror(errno));
		return 0;
	}
	shmctl(probe, IPC_RMID, 0);
	return key;
}

TEST(nodes_shm_replace_keeps_slot_active,
	"U-18 a node replaced in one tend leaves its shared memory slot active for the replacement")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, z, fnode_stop);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	int key = shm_test_key();

	if (key == 0) {
		return;
	}

	// Shared memory partition maps hold node indexes, not node references, so S may leave in
	// the same tend and join again through Z. Only X is checked.
	aerospike* client = NULL;
	const char* failure = second_phase_replace(&s, &z, &x1, &x2, key, &client);
	assert_log(failure != NULL, "%s", failure ? failure : "");

	as_cluster* cluster = client->cluster;
	assert_true(cluster->shm_info->is_tend_master);

	as_node* old_x = get_node(cluster, "X");
	assert_not_null(old_x);
	uint32_t old_index = old_x->index;

	assert_int_eq(tend(cluster), AEROSPIKE_OK);
	assert_one_node_per_name(cluster);

	as_node* new_x = get_node(cluster, "X");
	assert_not_null(new_x);

	as_shm_info* shm_info = cluster->shm_info;
	as_node_shm* node_shm = &shm_info->cluster_shm->nodes[new_x->index];
	as_swlock_read_lock(&node_shm->lock);
	bool active = node_shm->active;
	bool named = strcmp(node_shm->name, "X") == 0;
	as_swlock_read_unlock(&node_shm->lock);

	bool replaced = new_x != old_x;
	bool same_slot = new_x->index == old_index;
	bool local_node = shm_info->local_nodes[new_x->index] == new_x;
	as_node_release(new_x);
	as_node_release(old_x);

	assert_true(replaced);
	assert_true(same_slot);
	assert_true(active);
	assert_true(named);
	assert_true(local_node);
	nodes_close(client);
}

// Samples the node array of a cluster for the nodes named X.
typedef struct {
	as_cluster* cluster;
	pthread_t thread;
	uint8_t stop;
	uint32_t samples;
	uint32_t missing;
	uint32_t duplicates;
} name_watch;

static void*
name_watch_run(void* arg)
{
	name_watch* w = arg;

	while (!as_load_uint8(&w->stop)) {
		as_nodes* nodes = as_nodes_reserve(w->cluster);
		uint32_t count = 0;

		for (uint32_t i = 0; i < nodes->size; i++) {
			if (strcmp(nodes->array[i]->name, "X") == 0) {
				count++;
			}
		}
		as_nodes_release(nodes);

		if (count == 0) {
			w->missing++;
		}
		else if (count > 1) {
			w->duplicates++;
		}
		w->samples++;
		as_sleep(1);
	}
	return NULL;
}

TEST(nodes_shm_follower_replaces_node,
	"U-18 a shared memory process that is not the tend master swaps a replaced node in one step")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, z, fnode_stop);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	int key = shm_test_key();

	if (key == 0) {
		return;
	}

	aerospike* client = NULL;
	const char* failure = second_phase_replace(&s, &z, &x1, &x2, key, &client);
	assert_log(failure != NULL, "%s", failure ? failure : "");
	assert_true(client->cluster->shm_info->is_tend_master);

	// The follower attaches to the same segment. Its process, which is the master's too, stays
	// alive, so it never takes over tending.
	as_config config;
	nodes_config(&config, &s);
	config.use_shm = true;
	config.shm_key = key;
	config.tender_interval = 250;

	as_error err;
	aerospike* follower = aerospike_new(&config);

	if (aerospike_connect(follower, &err) != AEROSPIKE_OK) {
		nodes_close(follower);
		nodes_close(client);
		assert_log(true, "follower connect failed: %d %s", err.code, err.message);
	}

	as_cluster* cluster = follower->cluster;
	bool master = cluster->shm_info->is_tend_master;
	as_node* old_x = get_node(cluster, "X");
	bool at_x1 = node_at(old_x, &x1);

	name_watch w = {.cluster = cluster};
	bool watching = !master && at_x1 &&
		pthread_create(&w.thread, NULL, name_watch_run, &w) == 0;

	as_status status = watching ? tend(client->cluster) : AEROSPIKE_ERR_CLIENT;

	// The follower syncs at its next tend interval after the master's swap.
	as_node* new_x = NULL;
	uint64_t end = cf_getms() + 2000;

	while (watching && cf_getms() < end) {
		new_x = get_node(cluster, "X");

		if (new_x && new_x != old_x && node_at(new_x, &x2)) {
			break;
		}

		if (new_x) {
			as_node_release(new_x);
			new_x = NULL;
		}
		as_sleep(10);
	}

	if (watching) {
		as_store_uint8(&w.stop, 1);
		pthread_join(w.thread, NULL);
	}

	char dup[AS_NODE_NAME_SIZE];
	bool unique = discovery_one_node_per_name(cluster, dup, sizeof(dup));
	bool moved = new_x != NULL;
	bool old_active = old_x && as_node_is_active(old_x);

	if (new_x) {
		as_node_release(new_x);
	}

	if (old_x) {
		as_node_release(old_x);
	}

	nodes_close(follower);
	nodes_close(client);

	assert_false(master);
	assert_true(at_x1);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(moved);
	assert_false(old_active);
	assert_log(!unique, "two nodes named %s", dup);
	assert_that(w.missing == 0, "X was missing in %u of %u samples", w.missing, w.samples);
	assert_that(w.duplicates == 0, "X was duplicated in %u of %u samples", w.duplicates,
		w.samples);
}
#endif

//---------------------------------
// Resolver
//---------------------------------

#define RESOLVER_MAX_NAMES 8
#define RESOLVER_MAX_ADDRS 20

// Marks the lists the test resolver builds, so its free function tells them from system lists.
#define RESOLVER_MARK 0x10000000

typedef struct {
	char name[64];
	char addrs[RESOLVER_MAX_ADDRS][16];
	uint32_t count;
	uint32_t lookups;
	uint64_t first_lookup_us;

	// Each lookup sleeps delay_ms, and the thread of the last delayed lookup is recorded.
	uint32_t delay_ms;
	pthread_t delay_thread;
	bool delayed;
} resolver_entry;

static pthread_mutex_t g_resolver_lock = PTHREAD_MUTEX_INITIALIZER;
static resolver_entry g_resolver[RESOLVER_MAX_NAMES];
static uint32_t g_resolver_size;
static uint32_t g_resolver_dns;

static resolver_entry*
resolver_find(const char* name)
{
	for (uint32_t i = 0; i < g_resolver_size; i++) {
		if (strcmp(g_resolver[i].name, name) == 0) {
			return &g_resolver[i];
		}
	}
	return NULL;
}

// Registered names resolve to their addresses, other names through the system. Lookups that are
// not of an IP literal are counted.
static int
resolver_getaddrinfo(
	const char* node, const char* service, const struct addrinfo* hints, struct addrinfo** res
	)
{
	pthread_mutex_lock(&g_resolver_lock);

	if (!hints || !(hints->ai_flags & AI_NUMERICHOST)) {
		g_resolver_dns++;
	}

	resolver_entry* e = resolver_find(node);

	if (!e) {
		pthread_mutex_unlock(&g_resolver_lock);
		return getaddrinfo(node, service, hints, res);
	}
	if (e->lookups++ == 0) {
		e->first_lookup_us = cf_getus();
	}

	uint32_t delay_ms = e->delay_ms;

	if (delay_ms > 0) {
		e->delay_thread = pthread_self();
		e->delayed = true;
	}

	struct addrinfo* head = NULL;
	struct addrinfo** tail = &head;

	for (uint32_t i = 0; i < e->count; i++) {
		struct addrinfo* ai = calloc(1, sizeof(struct addrinfo) + sizeof(struct sockaddr_in));
		struct sockaddr_in* sin = (struct sockaddr_in*)(ai + 1);
		sin->sin_family = AF_INET;
		inet_pton(AF_INET, e->addrs[i], &sin->sin_addr);
		ai->ai_flags = RESOLVER_MARK;
		ai->ai_family = AF_INET;
		ai->ai_socktype = SOCK_STREAM;
		ai->ai_protocol = IPPROTO_TCP;
		ai->ai_addrlen = sizeof(struct sockaddr_in);
		ai->ai_addr = (struct sockaddr*)sin;
		*tail = ai;
		tail = &ai->ai_next;
	}
	pthread_mutex_unlock(&g_resolver_lock);

	if (delay_ms > 0) {
		as_sleep(delay_ms);
	}
	*res = head;
	return head ? 0 : EAI_NONAME;
}

static void
resolver_freeaddrinfo(struct addrinfo* res)
{
	if (res && !(res->ai_flags & RESOLVER_MARK)) {
		freeaddrinfo(res);
		return;
	}

	while (res) {
		struct addrinfo* next = res->ai_next;
		free(res);
		res = next;
	}
}

void
discovery_nodes_resolver_install(void)
{
	as_lookup_set_resolver(resolver_getaddrinfo, resolver_freeaddrinfo);
}

#if defined(__linux__)

//---------------------------------
// Static Functions: resolver
//---------------------------------

// Linux accepts on all of 127/8 and drops SYNs to a full accept backlog, which the staggered
// connect tests need.

#define STAGGER_NODE "BB9D000000000001"
#define STAGGER_OTHER "BB9D000000000002"
// The cap of the peer stagger delay.
#define STAGGER_DELAY 250
#define STAGGER_MARGIN 400

// Start a test with no registered names and zeroed counters. The resolver itself stays
// installed from before the shared client connected.
static void
resolver_install(void)
{
	pthread_mutex_lock(&g_resolver_lock);
	g_resolver_size = 0;
	g_resolver_dns = 0;
	pthread_mutex_unlock(&g_resolver_lock);
}

static void
resolver_remove(void)
{
	pthread_mutex_lock(&g_resolver_lock);
	g_resolver_size = 0;
	pthread_mutex_unlock(&g_resolver_lock);
}

// Register name with count addresses, or replace its addresses and reset its lookup count.
static void
resolver_register_list(const char* name, const char* const* addrs, uint32_t count)
{
	pthread_mutex_lock(&g_resolver_lock);
	resolver_entry* e = resolver_find(name);

	if (!e && g_resolver_size < RESOLVER_MAX_NAMES) {
		e = &g_resolver[g_resolver_size++];
		snprintf(e->name, sizeof(e->name), "%s", name);
	}

	if (e) {
		e->count = 0;
		e->lookups = 0;
		e->first_lookup_us = 0;
		e->delay_ms = 0;
		e->delayed = false;

		while (e->count < count && e->count < RESOLVER_MAX_ADDRS) {
			snprintf(e->addrs[e->count], sizeof(e->addrs[0]), "%s", addrs[e->count]);
			e->count++;
		}
	}
	pthread_mutex_unlock(&g_resolver_lock);
}

// Register name, or replace its addresses and reset its lookup count. The address list ends
// with NULL.
static void
resolver_register(const char* name, ...)
{
	const char* addrs[RESOLVER_MAX_ADDRS];
	uint32_t count = 0;
	va_list ap;
	va_start(ap, name);
	const char* addr;

	while ((addr = va_arg(ap, const char*)) != NULL && count < RESOLVER_MAX_ADDRS) {
		addrs[count++] = addr;
	}
	va_end(ap);
	resolver_register_list(name, addrs, count);
}

static uint32_t
resolver_lookups(const char* name)
{
	pthread_mutex_lock(&g_resolver_lock);
	resolver_entry* e = resolver_find(name);
	uint32_t lookups = e ? e->lookups : 0;
	pthread_mutex_unlock(&g_resolver_lock);
	return lookups;
}

// Time of the first lookup of the registered name since it was registered, 0 before it.
static uint64_t
resolver_first_lookup_us(const char* name)
{
	pthread_mutex_lock(&g_resolver_lock);
	resolver_entry* e = resolver_find(name);
	uint64_t us = e ? e->first_lookup_us : 0;
	pthread_mutex_unlock(&g_resolver_lock);
	return us;
}

// Make each later lookup of the registered name sleep delay_ms.
static void
resolver_set_delay(const char* name, uint32_t delay_ms)
{
	pthread_mutex_lock(&g_resolver_lock);
	resolver_entry* e = resolver_find(name);

	if (e) {
		e->delay_ms = delay_ms;
	}
	pthread_mutex_unlock(&g_resolver_lock);
}

// Copy the thread of the last delayed lookup of name to thread, or return false.
static bool
resolver_delay_thread(const char* name, pthread_t* thread)
{
	pthread_mutex_lock(&g_resolver_lock);
	resolver_entry* e = resolver_find(name);
	bool delayed = e && e->delayed;

	if (delayed) {
		*thread = e->delay_thread;
	}
	pthread_mutex_unlock(&g_resolver_lock);
	return delayed;
}

static uint32_t
resolver_dns_lookups(void)
{
	pthread_mutex_lock(&g_resolver_lock);
	uint32_t lookups = g_resolver_dns;
	pthread_mutex_unlock(&g_resolver_lock);
	return lookups;
}

//---------------------------------
// Static Functions: staggered connect
//---------------------------------

typedef struct {
	fnode seed;
	aerospike* client;
} stagger_env;

// Client whose cluster has the connect timeout and tend interval of a test, and logs in as user
// when not NULL.
static bool
stagger_cluster(stagger_env* env, uint32_t timeout_ms, uint32_t tend_interval, const char* user)
{
	if (!start_on(&env->seed, "SEED", "127.0.0.1")) {
		return false;
	}

	as_config config;
	as_config_init(&config);
	as_config_add_host(&config, env->seed.host, env->seed.port);
	config.conn_timeout_ms = timeout_ms;
	config.tender_interval = tend_interval;
	config.fail_if_not_connected = true;

	if (user) {
		as_config_set_user(&config, user, "password");
	}
	resolver_install();

	as_error err;
	env->client = aerospike_new(&config);

	if (aerospike_connect(env->client, &err) != AEROSPIKE_OK) {
		info("connect failed: %d %s", err.code, err.message);
		return false;
	}
	return true;
}

static void
stagger_close(stagger_env* env)
{
	if (env->client) {
		nodes_close(env->client);
		env->client = NULL;
	}
	resolver_remove();
	fnode_stop(&env->seed);
}

// A port free on 127.0.0.1 to 127.0.0.4, or zero.
static uint16_t
free_port(void)
{
	const char* hosts[] = {"127.0.0.2", "127.0.0.1", "127.0.0.3", "127.0.0.4"};

	for (int attempt = 0; attempt < 100; attempt++) {
		uint16_t port = 0;
		bool bound = true;

		for (int i = 0; i < 4 && bound; i++) {
			int fd = socket(AF_INET, SOCK_STREAM, 0);
			struct sockaddr_in addr;
			memset(&addr, 0, sizeof(addr));
			addr.sin_family = AF_INET;
			addr.sin_port = htons(port);
			inet_pton(AF_INET, hosts[i], &addr.sin_addr);
			socklen_t len = sizeof(addr);

			bound = fd >= 0 && bind(fd, (struct sockaddr*)&addr, sizeof(addr)) == 0 &&
				getsockname(fd, (struct sockaddr*)&addr, &len) == 0;
			port = ntohs(addr.sin_port);

			if (fd >= 0) {
				close(fd);
			}
		}

		if (bound) {
			return port;
		}
	}
	return 0;
}

static bool
serve(fnode* n, const char* ip, uint16_t port)
{
	fnode_init(n, STAGGER_NODE);
	return fnode_listen_on(n, ip, port);
}

// Listener at ip and port whose connects hang.
static bool
hung(fnode* n, const char* ip, uint16_t port)
{
	return serve(n, ip, port) && fnode_set_silent(n, true);
}

// Unique host name, registered with the given addresses, ending with NULL.
#define stagger_hostname(buf, prefix, ...) \
	do { \
		snprintf(buf, sizeof(buf), "%s-%llu.connect.test", prefix, \
			(unsigned long long)cf_getns()); \
		resolver_register(buf, __VA_ARGS__, NULL); \
	} while (0)

typedef struct {
	as_status status;
	as_error err;
	as_node_info info;
	bool alias;
	bool alternate_missing;
	uint64_t begin_us;
	uint64_t elapsed_ms;
} stagger_result;

// Settings of one validation. The cluster's TLS context and use_services_alternate are replaced
// for its duration.
typedef struct {
	as_lookup_accept_fn accept;
	void* udata;
	as_tls_context* tls;
	bool alternate;
} validate_opts;

// Validate host name and port as a new peer is validated, on the tend thread's lock. On
// success the node's socket is closed.
static void
validate_with(
	as_cluster* cluster, const char* name, uint16_t port, const validate_opts* opts,
	stagger_result* r
	)
{
	static const validate_opts none = {0};

	if (!opts) {
		opts = &none;
	}

	as_host host = {.name = (char*)name, .tls_name = opts->tls ? (char*)"fake" : NULL,
		.port = port};
	as_address_iterator iter;
	as_error_init(&r->err);
	r->alternate_missing = false;

	pthread_mutex_lock(&cluster->tend_lock);
	as_tls_context* tls = cluster->tls_ctx;
	bool alternate = cluster->use_services_alternate;
	cluster->tls_ctx = opts->tls;
	cluster->use_services_alternate = opts->alternate;
	r->begin_us = cf_getus();
	r->status = as_lookup_host(&iter, &r->err, name, port);

	if (r->status == AEROSPIKE_OK) {
		r->alias = iter.hostname_is_alias;
		r->status = as_lookup_validate_any(cluster, &r->err, &host, &iter, opts->accept,
			opts->udata, &r->info, &r->alternate_missing);
		as_lookup_end(&iter);
	}
	r->elapsed_ms = (cf_getus() - r->begin_us) / 1000;
	cluster->tls_ctx = tls;
	cluster->use_services_alternate = alternate;
	pthread_mutex_unlock(&cluster->tend_lock);

	if (r->status == AEROSPIKE_OK) {
		as_node_info_destroy(&r->info);
	}
}

static void
validate(as_cluster* cluster, const char* name, uint16_t port, stagger_result* r)
{
	validate_with(cluster, name, port, NULL, r);
}

// Accept only the node named udata.
static as_lookup_verdict
accept_name(as_node_info* info, void* udata)
{
	return strcmp(info->name, (const char*)udata) == 0 ? AS_LOOKUP_ACCEPT : AS_LOOKUP_NEXT;
}

static as_lookup_verdict
reject_all(as_node_info* info, void* udata)
{
	(void)info;
	(void)udata;
	return AS_LOOKUP_NEXT;
}

// Number of last accepted addresses of the cluster.
static uint32_t
valid_count(as_cluster* cluster)
{
	pthread_mutex_lock(&cluster->tend_lock);
	uint32_t count = cluster->valid_addresses ? cluster->valid_addresses->size : 0;
	pthread_mutex_unlock(&cluster->tend_lock);
	return count;
}

// Copy the node name of the last accepted address of name to node, or return false.
static bool
valid_node(as_cluster* cluster, const char* name, char* node, size_t size)
{
	bool found = false;
	pthread_mutex_lock(&cluster->tend_lock);
	as_vector* list = cluster->valid_addresses;

	for (uint32_t i = 0; list && i < list->size && !found; i++) {
		as_lookup_valid_address* va = as_vector_get(list, i);

		if (strcmp(va->name, name) == 0) {
			snprintf(node, size, "%s", va->node_name);
			found = true;
		}
	}
	pthread_mutex_unlock(&cluster->tend_lock);
	return found;
}

static bool
validated_at(const stagger_result* r, const char* ip)
{
	char name[INET_ADDRSTRLEN];
	const struct sockaddr_in* sin = (const struct sockaddr_in*)&r->info.addr;
	return r->status == AEROSPIKE_OK && sin->sin_family == AF_INET &&
		inet_ntop(AF_INET, &sin->sin_addr, name, sizeof(name)) && strcmp(name, ip) == 0;
}

// Milliseconds from the start of the validation to the first accept of n.
static int64_t
started_ms(fnode* n, const stagger_result* r)
{
	uint64_t accepted = fnode_first_accept_us(n);
	return accepted ? ((int64_t)accepted - (int64_t)r->begin_us) / 1000 : -1;
}

#define FIRST "127.0.0.1"
#define SECOND "127.0.0.2"
#define THIRD "127.0.0.3"
#define FOURTH "127.0.0.4"

#define stagger_setup_user(env, timeout_ms, tend_interval, user, port) \
	DISCOVERY_SCOPED(stagger_env, env, stagger_close); \
	assert_true(stagger_cluster(&env, timeout_ms, tend_interval, user)); \
	uint16_t port = free_port(); \
	assert_int_ne(port, 0)

#define stagger_setup(env, timeout_ms, tend_interval, port) \
	stagger_setup_user(env, timeout_ms, tend_interval, NULL, port)

#define assert_hung(n, ip, port) \
	do { \
		if (!hung(n, ip, port)) { \
			info("skipped: a connect to %s:%u does not hang", ip, port); \
			return; \
		} \
	} while (0)

// Mute a node and unmute it later, so that its first request, such as a login, is answered that
// late. unmute_wait() before the node is stopped.
typedef struct {
	fnode* node;
	uint32_t delay_ms;
	pthread_t thread;
} unmute_timer;

static void*
unmute_run(void* arg)
{
	unmute_timer* t = arg;
	as_sleep(t->delay_ms);
	fnode_set_mute(t->node, false);
	return NULL;
}

static bool
unmute_after(unmute_timer* t, fnode* n, uint32_t delay_ms)
{
	t->node = n;
	t->delay_ms = delay_ms;
	fnode_set_mute(n, true);
	return pthread_create(&t->thread, NULL, unmute_run, t) == 0;
}

static void
unmute_wait(unmute_timer* t)
{
	pthread_join(t->thread, NULL);
}

// Silent addresses are hung() listeners on loopback, so their connects hang without leaving the
// host.
#define SILENT_NET "127.0.2."

typedef struct {
	fnode nodes[RESOLVER_MAX_ADDRS];
	uint32_t n;
} silent_set;

static void
silent_stop(silent_set* s)
{
	for (uint32_t i = 0; i < s->n; i++) {
		fnode_stop(&s->nodes[i]);
	}
	s->n = 0;
}

// Listen at the silent addresses of indexes 0 to n - 1 and port. Return false when a connect to
// one does not hang.
static bool
silent_start(silent_set* s, uint32_t n, uint16_t port)
{
	char ip[16];

	while (s->n < n && s->n < RESOLVER_MAX_ADDRS) {
		snprintf(ip, sizeof(ip), SILENT_NET "%u", s->n + 1);

		if (!hung(&s->nodes[s->n++], ip, port)) {
			return false;
		}
	}
	return true;
}

// Register a unique host name of n addresses: ip at index at and a silent address at every other
// index.
static void
silent_hostname(char* buf, size_t size, const char* prefix, uint32_t n, const char* ip,
	uint32_t at)
{
	char addrs[RESOLVER_MAX_ADDRS][16];
	const char* list[RESOLVER_MAX_ADDRS];

	if (n > RESOLVER_MAX_ADDRS) {
		n = RESOLVER_MAX_ADDRS;
	}

	for (uint32_t i = 0; i < n; i++) {
		snprintf(addrs[i], sizeof(addrs[i]), SILENT_NET "%u", i + 1);
		list[i] = i == at ? ip : addrs[i];
	}
	snprintf(buf, size, "%s-%llu.connect.test", prefix, (unsigned long long)cf_getns());
	resolver_register_list(buf, list, n);
}

// Declare silent set s of n addresses at port. Skip the test when a connect to one does not hang,
// but fail it on CI, where it must.
#define silent_setup(s, n, port) \
	DISCOVERY_SCOPED(silent_set, s, silent_stop); \
	do { \
		if (!silent_start(&s, n, port)) { \
			assert_that(getenv("CI") == NULL, "a connect to a silent address does not hang on CI"); \
			info("skipped: a connect to a silent address does not hang"); \
			return; \
		} \
	} while (0)

// Validate a peer host of n addresses: a node served at FIRST and port at index at, muted when
// mute is set, and silent addresses elsewhere. Return when its connect started, in milliseconds
// from the start of the validation, or -1 when it never started.
static int64_t
silent_start_ms(
	as_cluster* cluster, uint16_t port, uint32_t n, uint32_t at, bool mute, stagger_result* r
	)
{
	DISCOVERY_SCOPED(fnode, node, fnode_stop);

	if (!serve(&node, FIRST, port)) {
		r->status = AEROSPIKE_ERR_CLIENT;
		return -1;
	}
	fnode_set_mute(&node, mute);

	char hostname[64];
	silent_hostname(hostname, sizeof(hostname), "silent", n, FIRST, at);
	validate(cluster, hostname, port, r);
	return started_ms(&node, r);
}

//---------------------------------
// Tests: staggered connect (U-17)
//---------------------------------

TEST(nodes_stagger_delay_formula,
	"U-17 the stagger delay is the connect timeout or tend interval divided by the addresses, within bounds")
{
	// Seed: max(100, ct / n), 250 without a connect timeout.
	assert_int_eq(as_lookup_stagger_delay(true, 1000, 0, 2), 500);
	assert_int_eq(as_lookup_stagger_delay(true, 1000, 0, 3), 333);
	assert_int_eq(as_lookup_stagger_delay(true, 1000, 0, 10), 100);
	assert_int_eq(as_lookup_stagger_delay(true, 1000, 0, 20), 100);
	assert_int_eq(as_lookup_stagger_delay(true, 150, 0, 2), 100);
	assert_int_eq(as_lookup_stagger_delay(true, 200, 0, 2), 100);
	assert_int_eq(as_lookup_stagger_delay(true, 1000, 0, 4), 250);
	assert_int_eq(as_lookup_stagger_delay(true, 3000, 0, 2), 1500);
	assert_int_eq(as_lookup_stagger_delay(true, 4294967295U, 0, 2), 2147483647U);
	assert_int_eq(as_lookup_stagger_delay(true, 0, 600000, 2), 250);
	assert_int_eq(as_lookup_stagger_delay(true, 0, 600000, 8), 250);
	assert_int_eq(as_lookup_stagger_delay(true, 1000, 0, 0), 1000);

	// Peer: min(250, max(100, budget / n)), the budget being the smaller of ct and tend.
	assert_int_eq(as_lookup_stagger_delay(false, 3000, 1000, 2), 250);
	assert_int_eq(as_lookup_stagger_delay(false, 1000, 1000, 3), 250);
	assert_int_eq(as_lookup_stagger_delay(false, 400, 1000, 2), 200);
	assert_int_eq(as_lookup_stagger_delay(false, 400, 400, 2), 200);
	assert_int_eq(as_lookup_stagger_delay(false, 3000, 450, 3), 150);
	assert_int_eq(as_lookup_stagger_delay(false, 3000, 250, 4), 100);
	assert_int_eq(as_lookup_stagger_delay(false, 3000, 250, 2), 125);
	assert_int_eq(as_lookup_stagger_delay(false, 50, 1000, 2), 100);
	assert_int_eq(as_lookup_stagger_delay(false, 0, 400, 2), 200);
	assert_int_eq(as_lookup_stagger_delay(false, 0, 3000, 2), 250);
	assert_int_eq(as_lookup_stagger_delay(false, 0, 250, 4), 100);
	assert_int_eq(as_lookup_stagger_delay(false, 1000, 0, 2), 100);
}

TEST(nodes_stagger_first_address_one_connect,
	"U-17 firstAddressAnswersWithOneConnect: an answering first address is validated, the next never starts")
{
	stagger_setup(env, 1000, 250, port);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	DISCOVERY_SCOPED(fnode, other, fnode_stop);
	assert_true(serve(&live, FIRST, port));
	assert_true(serve(&other, SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "first", FIRST, SECOND);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(validated_at(&r, FIRST));

	// The validation runs on the connect of the staggered attempt.
	assert_int_eq(fnode_get(&live, &live.accepts), 1);
	assert_int_eq(fnode_get(&other, &other.accepts), 0);
}

TEST(nodes_stagger_hung_address_delays_next,
	"U-17 hungAddressDelaysNextByStagger: a hung first address starts the next one after the stagger delay, capped at 250 ms")
{
	stagger_setup(env, 3000, 3000, port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_hung(&silent, SECOND, port);
	assert_true(serve(&live, FIRST, port));
	char hostname[64];
	stagger_hostname(hostname, "hung", SECOND, FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	int64_t started = started_ms(&live, &r);

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(started >= STAGGER_DELAY && started < STAGGER_DELAY + STAGGER_MARGIN,
		"second address started at %lld ms", (long long)started);
	assert_that(r.elapsed_ms < STAGGER_DELAY + STAGGER_MARGIN, "validation took %llu ms",
		(unsigned long long)r.elapsed_ms);
	assert_string_eq(r.info.name, STAGGER_NODE);
	assert_true(validated_at(&r, FIRST));
}

TEST(nodes_stagger_delay_capped,
	"U-17 delayIsCapped: the delay is capped at 250 ms")
{
	stagger_setup(env, 3000, 3000, port);
	DISCOVERY_SCOPED(fnode, hung1, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung2, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_hung(&hung1, SECOND, port);
	assert_hung(&hung2, THIRD, port);
	assert_true(serve(&live, FIRST, port));
	char hostname[64];
	stagger_hostname(hostname, "three", SECOND, THIRD, FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	int64_t started = started_ms(&live, &r);

	// The third address starts after two delays, before the tend interval ends at 3000 ms.
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(started >= 2 * STAGGER_DELAY && started < 2 * STAGGER_DELAY + STAGGER_MARGIN,
		"third address started at %lld ms", (long long)started);
	assert_true(validated_at(&r, FIRST));
}

TEST(nodes_stagger_refused_address_starts_next,
	"U-17 refusedAddressStartsNextAtOnce: a refused connect starts the next address at once")
{
	stagger_setup(env, 1000, 250, port);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_true(serve(&live, SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "refused", FIRST, SECOND);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	int64_t started = started_ms(&live, &r);

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(started >= 0 && started < STAGGER_DELAY / 2, "second address started at %lld ms",
		(long long)started);
	assert_true(validated_at(&r, SECOND));
}

TEST(nodes_stagger_every_address_hung_fails,
	"U-17 everyAddressHungFailsAtTendInterval: hung addresses fail at the tend interval, naming the host, count, connect timeout and tend interval")
{
	stagger_setup(env, 3000, 500, port);
	DISCOVERY_SCOPED(fnode, hung1, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung2, fnode_stop);
	assert_hung(&hung1, FIRST, port);
	assert_hung(&hung2, SECOND, port);
	char hostname[64];
	stagger_hostname(hostname, "dead", FIRST, SECOND);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);

	char host_port[80];
	snprintf(host_port, sizeof(host_port), "%s %u", hostname, port);
	assert_int_eq(r.status, AEROSPIKE_ERR_CONNECTION);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_that(strstr(r.err.message, host_port), "%s", r.err.message);
	assert_that(strstr(r.err.message, "2 addresses"), "%s", r.err.message);
	assert_that(strstr(r.err.message, "with connect timeout 3000ms within tend interval 500ms"),
		"%s", r.err.message);
}

TEST(nodes_stagger_no_start_after_tend_interval,
	"U-17 connectsEndByTheTendInterval: running connects end with the tend interval and no address starts after it")
{
	stagger_setup(env, 3000, 250, port);
	DISCOVERY_SCOPED(fnode, hung1, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung2, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung3, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_hung(&hung1, SECOND, port);
	assert_hung(&hung2, THIRD, port);
	assert_hung(&hung3, FOURTH, port);
	assert_true(serve(&live, FIRST, port));
	char hostname[64];
	stagger_hostname(hostname, "late", SECOND, THIRD, FOURTH, FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);

	// The delay is 100 ms, floored from 62, so the fourth address would start at 300 ms, after
	// the tend interval ends at 250 ms.
	assert_int_eq(r.status, AEROSPIKE_ERR_CONNECTION);
	assert_that(r.elapsed_ms >= 250 - 50 && r.elapsed_ms < 250 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_int_eq(fnode_get(&live, &live.accepts), 0);
	assert_that(strstr(r.err.message,
		"4 addresses with connect timeout 3000ms within tend interval 250ms"), "%s", r.err.message);
}

TEST(nodes_stagger_last_valid_preferred,
	"U-17 lastValidAddressIsPreferred: the address last validated for the host is tried first")
{
	stagger_setup(env, 1000, 250, port);
	DISCOVERY_SCOPED(fnode, a, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(serve(&a, FIRST, port));
	assert_true(serve(&b, SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "prefer", FIRST, SECOND);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	assert_int_eq(r.status, AEROSPIKE_OK);

	const char* chosen = validated_at(&r, FIRST) ? FIRST : SECOND;
	const char* other = strcmp(chosen, FIRST) == 0 ? SECOND : FIRST;
	assert_true(validated_at(&r, chosen));
	resolver_register(hostname, other, chosen, NULL);

	for (int i = 0; i < 10; i++) {
		validate(env.client->cluster, hostname, port, &r);
		assert_that(validated_at(&r, chosen), "call %d validated another address", i);
	}
	assert_int_eq(resolver_lookups(hostname), 10);
}

TEST(nodes_stagger_single_address_as_before,
	"U-17 singleAddressConnectsAsBefore: a host with one address is not staggered and waits the full connect timeout when that is below the tend interval")
{
	stagger_setup(env, 600, 1000, port);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_true(serve(&live, FIRST, port));
	char hostname[64];
	stagger_hostname(hostname, "single", FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(validated_at(&r, FIRST));
	assert_true(r.alias);
	assert_int_eq(resolver_lookups(hostname), 1);

	uint16_t hung_port = free_port();
	assert_int_ne(hung_port, 0);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_hung(&silent, FIRST, hung_port);
	char hung_name[64];
	stagger_hostname(hung_name, "single-hung", FIRST);

	validate(env.client->cluster, hung_name, hung_port, &r);
	assert_int_ne(r.status, AEROSPIKE_OK);
	assert_that(r.elapsed_ms >= 600 - 50 && r.elapsed_ms < 600 + STAGGER_MARGIN,
		"validation took %llu ms, not the connect timeout", (unsigned long long)r.elapsed_ms);
	assert_int_eq(resolver_lookups(hung_name), 1);
}

TEST(nodes_stagger_ip_literal_as_before,
	"U-17 ipLiteralConnectsAsBefore: an IP literal is not resolved and waits the full connect timeout when that is below the tend interval")
{
	stagger_setup(env, 600, 1000, port);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_true(serve(&live, FIRST, port));
	uint32_t lookups = resolver_dns_lookups();

	stagger_result r;
	validate(env.client->cluster, FIRST, port, &r);
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(validated_at(&r, FIRST));
	assert_false(r.alias);

	uint16_t hung_port = free_port();
	assert_int_ne(hung_port, 0);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_hung(&silent, FIRST, hung_port);

	validate(env.client->cluster, FIRST, hung_port, &r);
	assert_int_ne(r.status, AEROSPIKE_OK);
	assert_that(r.elapsed_ms >= 600 - 50 && r.elapsed_ms < 600 + STAGGER_MARGIN,
		"validation took %llu ms, not the connect timeout", (unsigned long long)r.elapsed_ms);
	assert_int_eq(resolver_dns_lookups(), lookups);
}

TEST(nodes_stagger_timeout_below_tend_interval,
	"U-17 connectTimeoutIsNotSplitBetweenAddresses: a connect timeout below the tend interval is the time each address gets, not split between them")
{
	stagger_setup(env, 400, 1000, port);
	DISCOVERY_SCOPED(fnode, hung1, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung2, fnode_stop);
	assert_hung(&hung1, FIRST, port);
	assert_hung(&hung2, SECOND, port);
	char hostname[64];
	stagger_hostname(hostname, "timeout", FIRST, SECOND);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);

	assert_int_eq(r.status, AEROSPIKE_ERR_CONNECTION);

	// The second address starts at 200 ms and has its own 400 ms, so the call ends at 600 ms.
	assert_that(r.elapsed_ms >= 200 + 400 - 50 && r.elapsed_ms < 200 + 400 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_that(strstr(r.err.message, "with connect timeout 400ms within tend interval 1000ms"),
		"%s", r.err.message);
}

TEST(nodes_stagger_short_timeout_starts_next_on_expiry,
	"U-17 a connect timeout below the stagger delay starts the next address when the first expires")
{
	stagger_setup(env, 50, 1000, port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_hung(&silent, SECOND, port);
	assert_true(serve(&live, FIRST, port));
	char hostname[64];
	stagger_hostname(hostname, "expiry", SECOND, FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	int64_t started = started_ms(&live, &r);

	// A start after the stagger delay could not be earlier than 100 ms. The info requests of the
	// winner have only 50 ms, so its validation is not asserted.
	assert_that(started >= 50 && started < 100,
		"second address started at %lld ms", (long long)started);
}

TEST(nodes_stagger_peer_budget_divided,
	"U-17 the tend interval is divided between the addresses of a peer when below the connect timeout")
{
	stagger_setup(env, 3000, 450, port);
	DISCOVERY_SCOPED(fnode, hung1, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung2, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_hung(&hung1, SECOND, port);
	assert_hung(&hung2, THIRD, port);
	assert_true(serve(&live, FIRST, port));
	char hostname[64];
	stagger_hostname(hostname, "budget", SECOND, THIRD, FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	int64_t started = started_ms(&live, &r);

	// The delay is 150 ms, so the third address starts at 300 ms. A delay of 250 ms would start
	// it at 500 ms, after the tend interval ends at 450 ms.
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(started >= 300 && started < 450, "third address started at %lld ms",
		(long long)started);
	assert_true(validated_at(&r, FIRST));
}

TEST(nodes_stagger_peer_budget_connect_timeout,
	"U-17 the connect timeout is the stagger budget of a peer when below the tend interval")
{
	stagger_setup(env, 450, 3000, port);
	DISCOVERY_SCOPED(fnode, hung1, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung2, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_hung(&hung1, SECOND, port);
	assert_hung(&hung2, THIRD, port);
	assert_true(serve(&live, FIRST, port));
	char hostname[64];
	stagger_hostname(hostname, "budget-ct", SECOND, THIRD, FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	int64_t started = started_ms(&live, &r);

	// The delay is 150 ms, so the third address starts at 300 ms. A delay of 250 ms would start
	// it at 500 ms, but the first connect expires at 450 ms and starts it then.
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(started >= 300 && started < 450, "third address started at %lld ms",
		(long long)started);
	assert_true(validated_at(&r, FIRST));
}

TEST(nodes_stagger_twenty_addresses_floor,
	"U-17 a peer with 20 addresses, a connect timeout and tend interval of 1000 ms starts one every 100 ms, the floor of the delay, 10 in all, and none after the tend interval")
{
	stagger_setup(env, 1000, 1000, port);
	silent_setup(silent, 20, port);
	as_cluster* cluster = env.client->cluster;
	stagger_result r;

	// 1000 / 20 is 50 ms, floored to 100 ms. A delay of 250 ms would start the second address at
	// 250 ms and the tenth after the tend interval.
	int64_t second = silent_start_ms(cluster, port, 20, 1, false, &r);
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(second >= 100 && second < 200, "second address started at %lld ms",
		(long long)second);

	// The tenth is muted, as little is left of the tend interval to answer its info requests.
	int64_t tenth = silent_start_ms(cluster, port, 20, 9, true, &r);
	assert_that(tenth >= 900 && tenth < 1000, "tenth address started at %lld ms",
		(long long)tenth);
	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);

	// The eleventh would start at 1000 ms, when the tend interval ends.
	int64_t eleventh = silent_start_ms(cluster, port, 20, 10, false, &r);
	assert_that(eleventh < 0, "eleventh address started at %lld ms", (long long)eleventh);
	assert_int_eq(r.status, AEROSPIKE_ERR_CONNECTION);
	assert_that(r.elapsed_ms >= 1000 - 50 && r.elapsed_ms < 1000 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_that(strstr(r.err.message,
		"20 addresses with connect timeout 1000ms within tend interval 1000ms"), "%s",
		r.err.message);
}

TEST(nodes_stagger_ten_addresses_all_start,
	"U-17 with a user, a peer with 10 addresses, a connect timeout and tend interval of 1000 ms starts all 10, and when the last never answers its login the validation ends with the tend interval")
{
	stagger_setup_user(env, 1000, 1000, "user", port);
	silent_setup(silent, 9, port);
	DISCOVERY_SCOPED(fnode, quiet, fnode_stop);
	assert_true(serve(&quiet, FIRST, port));
	fnode_set_mute(&quiet, true);
	char hostname[64];
	silent_hostname(hostname, sizeof(hostname), "ten", 10, FIRST, 9);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	int64_t started = started_ms(&quiet, &r);

	// 1000 / 10 is 100 ms, so the tenth address starts at 900 ms. Its login ends with the tend
	// interval, not after login_timeout_ms, and no address starts after it.
	assert_that(started >= 900 && started < 1000, "tenth address started at %lld ms",
		(long long)started);
	assert_int_eq(fnode_get(&quiet, &quiet.accepts), 1);
	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(r.elapsed_ms >= 1000 - 50 && r.elapsed_ms < 1000 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
}

TEST(nodes_stagger_wrong_node_tries_next,
	"U-17 wrongNodeTriesNextAddress: an address that is another node goes on to the next, which is then preferred")
{
	stagger_setup(env, 1000, 250, port);
	DISCOVERY_SCOPED(fnode, wrong, fnode_stop);
	DISCOVERY_SCOPED(fnode, right, fnode_stop);
	fnode_init(&wrong, STAGGER_OTHER);
	assert_true(fnode_listen_on(&wrong, FIRST, port));
	assert_true(serve(&right, SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "wrong", FIRST, SECOND);

	as_cluster* cluster = env.client->cluster;
	validate_opts opts = {.accept = accept_name, .udata = (void*)STAGGER_NODE};
	stagger_result r;
	validate_with(cluster, hostname, port, &opts, &r);
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(validated_at(&r, SECOND));
	assert_int_eq(fnode_get(&wrong, &wrong.accepts), 1);

	char node[AS_NODE_NAME_SIZE];
	assert_true(valid_node(cluster, hostname, node, sizeof(node)));
	assert_string_eq(node, STAGGER_NODE);

	for (int i = 0; i < 5; i++) {
		validate_with(cluster, hostname, port, &opts, &r);
		assert_that(validated_at(&r, SECOND), "call %d validated another address", i);
	}
	assert_int_eq(fnode_get(&wrong, &wrong.accepts), 1);

	// When no address is accepted, the error says so.
	opts.accept = reject_all;
	validate_with(cluster, hostname, port, &opts, &r);

	char expected[128];
	snprintf(expected, sizeof(expected), "No address of %s %u was accepted", hostname, port);
	assert_int_eq(r.status, AEROSPIKE_ERR_INVALID_NODE);
	assert_that(strstr(r.err.message, expected), "%s", r.err.message);
}

TEST(nodes_stagger_login_skips_hung_address,
	"U-17 loginSkipsHungAddress: with a user, a hung address neither delays nor fails the login at the next")
{
	stagger_setup_user(env, 3000, 500, "user", port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_hung(&silent, SECOND, port);
	assert_true(serve(&live, FIRST, port));
	char hostname[64];
	stagger_hostname(hostname, "login", SECOND, FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(validated_at(&r, FIRST));
	assert_that(r.elapsed_ms < STAGGER_DELAY + STAGGER_MARGIN, "validation took %llu ms",
		(unsigned long long)r.elapsed_ms);
	assert_that(fnode_get(&live, &live.logins) >= 1, "no login reached the live address");

	// Hung addresses fail at the tend interval, not the login timeout.
	uint16_t dead_port = free_port();
	assert_int_ne(dead_port, 0);
	DISCOVERY_SCOPED(fnode, hung1, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung2, fnode_stop);
	assert_hung(&hung1, FIRST, dead_port);
	assert_hung(&hung2, SECOND, dead_port);
	char dead[64];
	stagger_hostname(dead, "login-dead", FIRST, SECOND);

	validate(env.client->cluster, dead, dead_port, &r);
	assert_int_eq(r.status, AEROSPIKE_ERR_CONNECTION);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
}

// Wait up to two seconds for the descriptor count to return to expected, and return it.
static int
settle_fds(int expected)
{
	int value = discovery_fd_count();

	for (int i = 0; i < 200 && value != expected; i++) {
		as_sleep(10);
		value = discovery_fd_count();
	}
	return value;
}

TEST(nodes_stagger_no_descriptor_leak,
	"U-17 staggered validations that succeed, fail or reject every node leave no descriptor open")
{
	stagger_setup(env, 300, 500, port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_hung(&silent, SECOND, port);
	assert_true(serve(&live, FIRST, port));
	char found[64];
	char dead[64];
	stagger_hostname(found, "fd-found", SECOND, FIRST);
	stagger_hostname(dead, "fd-dead", SECOND, THIRD);

	as_sleep(100);
	int before = discovery_fd_count();

	if (before < 0) {
		info("skipped: the descriptor count is unknown");
		return;
	}

	as_cluster* cluster = env.client->cluster;
	validate_opts reject = {.accept = reject_all};
	stagger_result r;

	for (int i = 0; i < 3; i++) {
		validate(cluster, found, port, &r);
		assert_int_eq(r.status, AEROSPIKE_OK);
		validate(cluster, dead, port, &r);
		assert_int_eq(r.status, AEROSPIKE_ERR_CONNECTION);
		validate_with(cluster, found, port, &reject, &r);
		assert_int_eq(r.status, AEROSPIKE_ERR_INVALID_NODE);
	}
	assert_int_eq(settle_fds(before), before);
}

// TLS context that verifies peers against the default locations. The fake nodes do not speak
// TLS, so every handshake fails.
static bool
tls_context(as_tls_context* ctx)
{
	as_config_tls config;
	memset(&config, 0, sizeof(config));
	config.enable = true;

	as_error err;

	if (as_tls_context_setup(&config, ctx, &err) != AEROSPIKE_OK) {
		info("skipped: TLS context setup failed: %s", err.message);
		as_tls_context_destroy(ctx);
		return false;
	}
	return true;
}

TEST(nodes_stagger_tls_failure_bounded,
	"U-17 tlsHandshakeWithinConnectTimeout: a failed or silent TLS handshake ends after the connect timeout and goes on to the next address")
{
	stagger_setup(env, 400, 1000, port);
	as_tls_context tls;

	if (!tls_context(&tls)) {
		return;
	}

	DISCOVERY_SCOPED(fnode, plain, fnode_stop);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_true(serve(&plain, FIRST, port));
	assert_true(serve(&silent, SECOND, port));
	fnode_set_mute(&silent, true);

	// The plain server closes on the client hello, then the next address never answers it.
	char first[64];
	stagger_hostname(first, "tls-plain", FIRST, SECOND);
	validate_opts opts = {.tls = &tls};
	stagger_result r1;
	validate_with(env.client->cluster, first, port, &opts, &r1);

	// The silent address holds the handshake for the connect timeout, then the next is tried.
	char second[64];
	stagger_hostname(second, "tls-silent", SECOND, FIRST);
	uint32_t plain_accepts = fnode_get(&plain, &plain.accepts);
	stagger_result r2;
	validate_with(env.client->cluster, second, port, &opts, &r2);
	uint32_t plain_after = fnode_get(&plain, &plain.accepts);
	as_tls_context_destroy(&tls);

	char detail[96];
	snprintf(detail, sizeof(detail), "; first failure: %s %u TLS handshake failed", FIRST, port);
	assert_int_eq(r1.status, AEROSPIKE_ERR_CONNECTION);
	assert_that(strstr(r1.err.message, detail), "%s", r1.err.message);
	assert_that(r1.elapsed_ms >= 400 - 50 && r1.elapsed_ms < 400 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r1.elapsed_ms);
	assert_that(strstr(r1.err.message, "with connect timeout 400ms within tend interval 1000ms"),
		"%s", r1.err.message);

	snprintf(detail, sizeof(detail), "; first failure: %s %u TLS handshake failed", SECOND, port);
	assert_int_eq(r2.status, AEROSPIKE_ERR_CONNECTION);
	assert_that(strstr(r2.err.message, detail), "%s", r2.err.message);
	assert_that(r2.elapsed_ms >= 400 - 50 && r2.elapsed_ms < 400 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r2.elapsed_ms);
	assert_that(strstr(r2.err.message, "with connect timeout 400ms within tend interval 1000ms"),
		"%s", r2.err.message);
	assert_int_eq(plain_after, plain_accepts + 1);
}

TEST(nodes_stagger_tls_handshake_ends_with_tend_interval,
	"U-17 a silent TLS handshake ends with the tend interval when the connect timeout is longer, and no address starts after it")
{
	stagger_setup(env, 3000, 500, port);
	as_tls_context tls;

	if (!tls_context(&tls)) {
		return;
	}

	DISCOVERY_SCOPED(fnode, plain, fnode_stop);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_true(serve(&plain, FIRST, port));
	assert_true(serve(&silent, SECOND, port));
	fnode_set_mute(&silent, true);
	char hostname[64];
	stagger_hostname(hostname, "tls-tend", SECOND, FIRST);
	validate_opts opts = {.tls = &tls};
	stagger_result r;
	validate_with(env.client->cluster, hostname, port, &opts, &r);
	as_tls_context_destroy(&tls);

	char detail[160];
	snprintf(detail, sizeof(detail),
		"with connect timeout 3000ms within tend interval 500ms; first failure: %s %u TLS handshake failed",
		SECOND, port);
	assert_int_eq(r.status, AEROSPIKE_ERR_CONNECTION);
	assert_that(strstr(r.err.message, detail), "%s", r.err.message);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_int_eq(fnode_get(&plain, &plain.accepts), 0);
}

TEST(nodes_stagger_refused_names_first_failure,
	"U-17 every refused address fails at once, naming the first failed address")
{
	stagger_setup(env, 1000, 250, port);
	char hostname[64];
	stagger_hostname(hostname, "refused-all", FIRST, SECOND);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);

	char detail[160];
	snprintf(detail, sizeof(detail),
		"with connect timeout 1000ms within tend interval 250ms; first failure: %s %u connect error",
		FIRST, port);
	assert_int_eq(r.status, AEROSPIKE_ERR_CONNECTION);
	assert_that(strstr(r.err.message, detail), "%s", r.err.message);
	assert_that(r.elapsed_ms < STAGGER_DELAY / 2, "validation took %llu ms",
		(unsigned long long)r.elapsed_ms);
}

TEST(nodes_stagger_alternate_missing,
	"U-17 a node without alternate addresses reports alternate_missing through the staggered path")
{
	stagger_setup(env, 1000, 250, port);
	DISCOVERY_SCOPED(fnode, a, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(serve(&a, FIRST, port));
	assert_true(serve(&b, SECOND, port));
	fnode_set_empty_alt(&a, true);
	fnode_set_empty_alt(&b, true);
	char hostname[64];
	stagger_hostname(hostname, "no-alt", FIRST, SECOND);

	validate_opts opts = {.alternate = true};
	stagger_result r;
	validate_with(env.client->cluster, hostname, port, &opts, &r);
	assert_int_eq(r.status, AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING);
	assert_true(r.alternate_missing);
	assert_that(strstr(r.err.message, "no alternate-access-address"), "%s", r.err.message);
}

TEST(nodes_stagger_silent_login_ends_with_tend_interval,
	"U-17 with a user, a winner that accepts and never answers its login ends with the tend interval, not login_timeout_ms")
{
	stagger_setup_user(env, 3000, 500, "user", port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_true(serve(&silent, FIRST, port));
	fnode_set_mute(&silent, true);
	assert_true(serve(&live, SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "silent-login", FIRST, SECOND);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);

	// The login of the winner ends at the tend deadline, after which no address starts.
	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_int_eq(fnode_get(&silent, &silent.accepts), 1);
	assert_int_eq(fnode_get(&live, &live.accepts), 0);
}

TEST(nodes_stagger_silent_login_keeps_login_timeout,
	"U-17 with a user, a silent login ends after login_timeout_ms when that is shorter than the tend interval, and the next address is validated in the time left")
{
	stagger_setup_user(env, 3000, 1000, "user", port);
	as_cluster* cluster = env.client->cluster;
	pthread_mutex_lock(&cluster->tend_lock);
	cluster->login_timeout_ms = 300;
	pthread_mutex_unlock(&cluster->tend_lock);

	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_true(serve(&silent, FIRST, port));
	fnode_set_mute(&silent, true);
	assert_true(serve(&live, SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "login-timeout", FIRST, SECOND);

	stagger_result r;
	validate(cluster, hostname, port, &r);
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(validated_at(&r, SECOND));
	assert_that(r.elapsed_ms >= 300 - 50 && r.elapsed_ms < 300 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_that(fnode_get(&live, &live.logins) >= 1, "no login reached the live address");
}

TEST(nodes_stagger_silent_info_ends_with_tend_interval,
	"U-17 without a user, a winner that never answers its info requests ends with the tend interval when the connect timeout is longer")
{
	stagger_setup(env, 3000, 500, port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_true(serve(&silent, FIRST, port));
	fnode_set_mute(&silent, true);
	assert_true(serve(&live, SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "silent-info", FIRST, SECOND);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_int_eq(fnode_get(&live, &live.accepts), 0);
}

TEST(nodes_stagger_silent_info_keeps_connect_timeout,
	"U-17 without a user, the info requests of a silent winner end after the connect timeout when that is shorter, and the next address is validated")
{
	stagger_setup(env, 300, 1000, port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_true(serve(&silent, FIRST, port));
	fnode_set_mute(&silent, true);
	assert_true(serve(&live, SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "info-timeout", FIRST, SECOND);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(validated_at(&r, SECOND));
	assert_that(r.elapsed_ms >= 300 - 50 && r.elapsed_ms < 300 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
}

TEST(nodes_stagger_slow_login_within_tend_interval,
	"U-17 with a user, a login slower than the connect timeout but within the tend interval validates, at several addresses, one address and an IP literal")
{
	stagger_setup_user(env, 200, 2000, "user", port);
	DISCOVERY_SCOPED(fnode, slow, fnode_stop);
	assert_true(serve(&slow, FIRST, port));
	char multi[64];
	char one[64];
	stagger_hostname(multi, "slow-multi", FIRST, SECOND);
	stagger_hostname(one, "slow-one", FIRST);
	const char* names[] = {multi, one, FIRST};

	for (int i = 0; i < 3; i++) {
		uint32_t logins = fnode_get(&slow, &slow.logins);
		unmute_timer timer;
		assert_true(unmute_after(&timer, &slow, 500));

		stagger_result r;
		validate(env.client->cluster, names[i], port, &r);
		unmute_wait(&timer);

		assert_that(r.status == AEROSPIKE_OK, "%s: %d %s", names[i], r.status, r.err.message);
		assert_true(validated_at(&r, FIRST));
		assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 2000, "%s took %llu ms", names[i],
			(unsigned long long)r.elapsed_ms);
		assert_that(fnode_get(&slow, &slow.logins) > logins, "%s: no login", names[i]);
	}
}

TEST(nodes_stagger_single_address_silent_login_ends_with_tend_interval,
	"U-17 with a user, a peer with one address, or an IP literal, that never answers its login or never completes its connect ends with the tend interval, not login_timeout_ms")
{
	stagger_setup_user(env, 3000, 500, "user", port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_true(serve(&silent, FIRST, port));
	fnode_set_mute(&silent, true);
	char hostname[64];
	stagger_hostname(hostname, "one-silent-login", FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);

	validate(env.client->cluster, FIRST, port, &r);
	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation of the IP literal took %llu ms", (unsigned long long)r.elapsed_ms);

	uint16_t hung_port = free_port();
	assert_int_ne(hung_port, 0);
	DISCOVERY_SCOPED(fnode, blocked, fnode_stop);
	assert_hung(&blocked, FIRST, hung_port);
	char hung_name[64];
	stagger_hostname(hung_name, "one-hung-login", FIRST);

	validate(env.client->cluster, hung_name, hung_port, &r);
	assert_int_ne(r.status, AEROSPIKE_OK);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation of the hung address took %llu ms", (unsigned long long)r.elapsed_ms);
}

TEST(nodes_stagger_single_address_ends_with_tend_interval,
	"U-17 without a user, a peer with one address, or an IP literal, whose connect hangs ends with the tend interval when the connect timeout is longer")
{
	stagger_setup(env, 3000, 500, port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_hung(&silent, FIRST, port);
	char hostname[64];
	stagger_hostname(hostname, "one-tend", FIRST);

	stagger_result r;
	validate(env.client->cluster, hostname, port, &r);
	assert_int_ne(r.status, AEROSPIKE_OK);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_int_eq(resolver_lookups(hostname), 1);

	validate(env.client->cluster, FIRST, port, &r);
	assert_int_ne(r.status, AEROSPIKE_OK);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation of the IP literal took %llu ms", (unsigned long long)r.elapsed_ms);
}

TEST(nodes_stagger_rejected_then_silent_ends_with_tend_interval,
	"U-17 with a user, a rejected winner followed by a silent one still ends with the tend interval")
{
	stagger_setup_user(env, 3000, 500, "user", port);
	DISCOVERY_SCOPED(fnode, wrong, fnode_stop);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	fnode_init(&wrong, STAGGER_OTHER);
	assert_true(fnode_listen_on(&wrong, FIRST, port));
	assert_true(serve(&silent, SECOND, port));
	fnode_set_mute(&silent, true);
	assert_true(serve(&live, THIRD, port));
	char hostname[64];
	stagger_hostname(hostname, "rejected-silent", FIRST, SECOND, THIRD);

	validate_opts opts = {.accept = accept_name, .udata = (void*)STAGGER_NODE};
	stagger_result r;
	validate_with(env.client->cluster, hostname, port, &opts, &r);

	// The second address starts as soon as the first is rejected, and its login ends at the tend
	// deadline, so the third never starts.
	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
	assert_int_eq(fnode_get(&wrong, &wrong.accepts), 1);
	assert_int_eq(fnode_get(&live, &live.accepts), 0);
}

//---------------------------------
// Tests: peers with several addresses (U-17)
//---------------------------------

// Seed S on 127.0.0.1, which owns every partition, with the resolver table reset.
static bool
peer_seed(fnode* s)
{
	resolver_install();

	if (!start_on(s, "S", "127.0.0.1")) {
		return false;
	}
	fnode_set_partitions(s, true);
	return true;
}

static bool
start_named(fnode* n, const char* name, const char* ip, uint16_t port)
{
	fnode_init(n, name);
	return fnode_listen_on(n, ip, port);
}

// Connect a client and close it, returning the status and error of the connect.
static as_status
connect_error(as_config* config, as_error* err)
{
	aerospike* client = aerospike_new(config);
	as_status status = aerospike_connect(client, err);
	nodes_close(client);
	return status;
}

#define PEER_MISMATCH "is different than actual node"
#define PEER_FAILED "Failed to connect to peer"
#define PEER_COLLISION "with no address of its own"

TEST(nodes_peer_wrong_node_tries_next,
	"U-17 a peer address that is another node goes on to the peer's next address")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, y, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_true(start_named(&y, "Y", SECOND, port));
	assert_true(start_named(&x, "X", THIRD, port));
	char hostname[64];
	stagger_hostname(hostname, "peer-next", SECOND, THIRD);
	set_peers(&s, "[[X,,[%s:%u]]]", hostname, port);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	log_count_start_many(PEER_MISMATCH, PEER_FAILED, NULL);
	as_status status = nodes_connect(&client, &config);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	as_cluster* cluster = client->cluster;
	uint32_t size = status == AEROSPIKE_OK ? node_count(cluster) : 0;
	as_node* node = status == AEROSPIKE_OK ? get_node(cluster, "X") : NULL;
	bool at_x = node_at(node, &x);
	char valid[AS_NODE_NAME_SIZE] = {0};
	bool recorded = status == AEROSPIKE_OK && valid_node(cluster, hostname, valid, sizeof(valid));

	if (node) {
		as_node_release(node);
	}
	nodes_close(client);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(size, 2);
	assert_true(at_x);
	assert_true(recorded);
	assert_string_eq(valid, "X");
	assert_int_eq(counts[0], 1);
	assert_int_eq(counts[1], 0);
}

TEST(nodes_peer_every_address_wrong_node,
	"U-17 a peer whose every address is another node is not reachable, with one warning per address")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, y, fnode_stop);
	DISCOVERY_SCOPED(fnode, w, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_true(start_named(&y, "Y", SECOND, port));
	assert_true(start_named(&w, "W", THIRD, port));
	char hostname[64];
	stagger_hostname(hostname, "peer-wrong", SECOND, THIRD);
	set_peers(&s, "[[X,,[%s:%u]]]", hostname, port);

	as_config config;
	nodes_config(&config, &s);
	as_error err;
	log_count_start_many(PEER_MISMATCH, PEER_FAILED, NULL);
	as_status status = connect_error(&config, &err);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	assert_int_ne(status, AEROSPIKE_OK);
	assert_that(strstr(err.message, "Peers not reachable"), "%s", err.message);
	assert_that(strstr(err.message, hostname), "%s", err.message);
	assert_int_eq(counts[0], 2);
	assert_int_eq(counts[1], 0);
}

TEST(nodes_peer_wrong_node_then_alternate_missing,
	"U-17 a missing alternate address at a later address still fails init after a wrong node")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, y, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_true(start_named(&y, "Y", SECOND, port));
	assert_true(start_named(&x, "X", THIRD, port));
	fnode_set_empty_alt(&x, true);
	char hostname[64];
	stagger_hostname(hostname, "peer-alt", SECOND, THIRD);
	set_peers(&s, "[[X,,[%s:%u]]]", hostname, port);

	as_config config;
	nodes_config(&config, &s);
	config.use_services_alternate = true;
	as_error err;
	log_count_start_many(PEER_MISMATCH, PEER_FAILED, NULL);
	as_status status = connect_error(&config, &err);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	assert_int_eq(status, AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING);
	assert_that(strstr(err.message, "Node X ") && strstr(err.message, "no alternate-access-address"),
		"%s", err.message);
	assert_int_eq(counts[0], 1);
	assert_int_eq(counts[1], 0);
}

TEST(nodes_peer_known_node_skipped,
	"U-17 FR-47 a peer address that answers as a cluster node is skipped for the peer's next address")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, impostor, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_true(start_named(&impostor, "S", FIRST, port));
	assert_true(start_named(&x, "X", SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "peer-known", FIRST, SECOND);
	set_peers(&s, "[[X,,[%s:%u]]]", hostname, port);

	char skip[160];
	snprintf(skip, sizeof(skip), "Peer X skips address %s:%u because it answers as node S",
		hostname, port);
	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	log_count_start_many(PEER_MISMATCH, skip, PEER_COLLISION, PEER_FAILED, NULL);
	as_status status = nodes_connect(&client, &config);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	as_cluster* cluster = client->cluster;
	uint32_t size = status == AEROSPIKE_OK ? node_count(cluster) : 0;
	as_node* node = status == AEROSPIKE_OK ? get_node(cluster, "X") : NULL;
	bool at_x = node_at(node, &x);
	char valid[AS_NODE_NAME_SIZE] = {0};
	bool recorded = status == AEROSPIKE_OK && valid_node(cluster, hostname, valid, sizeof(valid));

	if (node) {
		as_node_release(node);
	}
	nodes_close(client);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(size, 2);
	assert_true(at_x);
	assert_true(recorded);
	assert_string_eq(valid, "X");
	assert_int_eq(counts[0], 0);
	assert_that(counts[1] >= 1, "the skip was not logged");
	assert_int_eq(counts[2], 0);
	assert_int_eq(counts[3], 0);
}

typedef struct known_host_result_s {
	as_status connect;
	as_status tend;
	bool x_created;
	uint32_t counts[LOG_COUNT_MAX];
} known_host_result;

// Peer X is advertised at one hostname that resolves to FIRST, where a server answers as the seed
// S, and then SECOND, where a server answers as second_name. One tend refreshes the peers of S
// and counts mismatches, skips of the hostname, -26 reports and connect failures.
static void
run_known_host(const char* label, const char* second_name, known_host_result* r)
{
	memset(r, 0, sizeof(*r));
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, first, fnode_stop);
	DISCOVERY_SCOPED(fnode, second, fnode_stop);
	r->connect = AEROSPIKE_ERR_CLIENT;

	if (!peer_seed(&s)) {
		return;
	}
	uint16_t port = free_port();

	if (port == 0 || !start_named(&first, "S", FIRST, port) ||
		!start_named(&second, second_name, SECOND, port)) {
		return;
	}
	char hostname[64];
	stagger_hostname(hostname, label, FIRST, SECOND);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	r->connect = nodes_connect(&client, &config);

	if (r->connect != AEROSPIKE_OK) {
		nodes_close(client);
		return;
	}
	as_cluster* cluster = client->cluster;

	char skip[160];
	snprintf(skip, sizeof(skip), "Peer X skips address %s:%u because it answers as node S",
		hostname, port);
	set_peers(&s, "[[X,,[%s:%u]]]", hostname, port);
	fnode_bump_peers_generation(&s);
	log_count_start_many(PEER_MISMATCH, skip, PEER_COLLISION, PEER_FAILED, NULL);
	r->tend = tend(cluster);
	log_count_stop_many(r->counts);

	as_node* node = get_node(cluster, "X");
	r->x_created = node != NULL;

	if (node) {
		as_node_release(node);
	}
	nodes_close(client);
}

TEST(nodes_peer_known_host_logged_once,
	"U-17 FR-47 a hostname whose addresses all answer as a known node logs one skip and one -26")
{
	known_host_result r;
	run_known_host("peer-known-twice", "S", &r);

	assert_int_eq(r.connect, AEROSPIKE_OK);
	assert_int_eq(r.tend, AEROSPIKE_OK);
	assert_false(r.x_created);
	assert_int_eq(r.counts[0], 0);
	assert_int_eq(r.counts[1], 1);
	assert_int_eq(r.counts[2], 1);
	assert_int_eq(r.counts[3], 0);
}

TEST(nodes_peer_known_and_unknown_fails,
	"U-17 FR-47 a hostname with an address that answers as a known node and one that answers as an unknown node fails without -26")
{
	known_host_result r;
	run_known_host("peer-known-unknown", "Y", &r);

	assert_int_eq(r.connect, AEROSPIKE_OK);
	assert_int_eq(r.tend, AEROSPIKE_OK);
	assert_false(r.x_created);
	assert_int_eq(r.counts[0], 1);
	assert_int_eq(r.counts[1], 1);
	assert_int_eq(r.counts[2], 0);
	assert_int_eq(r.counts[3], 0);
}

TEST(nodes_peer_socket_collision_stops,
	"U-17 a peer address where a cluster node answers under another name stops the peer's other addresses")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, holder, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_true(start_named(&holder, "B", SECOND, port));
	assert_true(start_named(&x, "X", THIRD, port));
	char hostname[64];
	stagger_hostname(hostname, "peer-socket", SECOND, THIRD);
	set_peers(&s, "[[B,,[%s:%u]]]", SECOND, port);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	assert_int_eq(nodes_connect(&client, &config), AEROSPIKE_OK);
	as_cluster* cluster = client->cluster;
	uint32_t before = node_count(cluster);

	// B keeps its tend connection, so the client still sees B there, while a new connection to
	// the same socket answers X.
	fnode_set_new_name(&holder, "X");
	char collision[256];
	snprintf(collision, sizeof(collision), "Address translator static-map left node X with no "
		"address of its own: %s:%u is used by B. Give each node", hostname, port);
	log_count_start_many(PEER_MISMATCH, collision, "skips address", PEER_FAILED, NULL);
	set_peers(&s, "[[B,,[%s:%u]],[X,,[%s:%u]]]", SECOND, port, hostname, port);
	fnode_bump_peers_generation(&s);
	as_status status = tend(cluster);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	uint32_t size = node_count(cluster);
	as_node* b = get_node(cluster, "B");
	as_node* node = get_node(cluster, "X");

	if (b) {
		as_node_release(b);
	}

	if (node) {
		as_node_release(node);
	}
	nodes_close(client);

	assert_int_eq(before, 2);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(size, 2);
	assert_not_null(b);
	assert_null(node);
	assert_int_eq(fnode_get(&x, &x.accepts), 0);
	assert_int_eq(counts[0], 0);
	assert_that(counts[1] >= 1, "no collision was reported");
	assert_int_eq(counts[2], 0);
	assert_int_eq(counts[3], 0);
}

TEST(nodes_peer_hostname_socket_first_stops,
	"U-17 FR-47 the first connectable address of a peer hostname that is another node's socket stops the peer, as in Java; the hostname's later addresses are not tried")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, holder, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_true(start_named(&holder, "B", SECOND, port));
	assert_true(start_named(&x, "X", THIRD, port));
	char hostname[64];
	stagger_hostname(hostname, "hostname-socket", SECOND, THIRD);
	set_peers(&s, "[[B,,[%s:%u]]]", SECOND, port);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	assert_int_eq(nodes_connect(&client, &config), AEROSPIKE_OK);
	as_cluster* cluster = client->cluster;
	uint32_t before = node_count(cluster);

	// X's first address is B's socket, so the peer stops there. The peer has a single host, so
	// nothing follows "is used by B" but the advice.
	char collision[256];
	snprintf(collision, sizeof(collision), "Address translator static-map left node X with no "
		"address of its own: %s:%u is used by B. Give each node", hostname, port);
	set_peers(&s, "[[B,,[%s:%u]],[X,,[%s:%u]]]", SECOND, port, hostname, port);
	fnode_bump_peers_generation(&s);

	uint32_t first_counts[LOG_COUNT_MAX];
	uint32_t second_counts[LOG_COUNT_MAX];
	as_status first_status = AEROSPIKE_OK;
	as_status second_status = AEROSPIKE_OK;

	for (int round = 0; round < 2; round++) {
		log_count_start_many(PEER_MISMATCH, collision, "skips address", PEER_FAILED, NULL);
		as_status status = tend(cluster);
		log_count_stop_many(round == 0 ? first_counts : second_counts);

		if (round == 0) {
			first_status = status;
		}
		else {
			second_status = status;
		}
	}

	uint32_t size = node_count(cluster);
	as_node* b = get_node(cluster, "B");
	as_node* node = get_node(cluster, "X");
	bool x_absent = node == NULL;
	uint32_t x_accepts = fnode_get(&x, &x.accepts);

	if (b) {
		as_node_release(b);
	}

	if (node) {
		as_node_release(node);
	}

	// When the resolver lists X's own address first, the same peer joins: the result depends on
	// the resolver order.
	resolver_register(hostname, THIRD, SECOND, NULL);
	fnode_bump_peers_generation(&s);
	uint32_t joined_counts[LOG_COUNT_MAX];
	log_count_start_many(PEER_MISMATCH, collision, "skips address", PEER_FAILED, NULL);
	as_status joined_status = tend(cluster);
	log_count_stop_many(joined_counts);
	as_node* joined = get_node(cluster, "X");
	bool x_at_x = node_at(joined, &x);

	if (joined) {
		as_node_release(joined);
	}
	nodes_close(client);

	assert_int_eq(before, 2);
	assert_int_eq(first_status, AEROSPIKE_OK);
	assert_int_eq(second_status, AEROSPIKE_OK);
	assert_int_eq(size, 2);
	assert_not_null(b);
	assert_true(x_absent);
	assert_int_eq(x_accepts, 0);

	for (int i = 0; i < 2; i++) {
		const uint32_t* counts = i == 0 ? first_counts : second_counts;

		assert_int_eq(counts[0], 0);
		assert_that(counts[1] == 1, "tend %d: expected one -26 for X, got %u", i + 1, counts[1]);
		assert_int_eq(counts[2], 0);
		assert_int_eq(counts[3], 0);
	}
	assert_int_eq(joined_status, AEROSPIKE_OK);
	assert_true(x_at_x);

	for (int i = 0; i < 4; i++) {
		assert_that(joined_counts[i] == 0, "joining tend: needle %d logged %u times", i,
			joined_counts[i]);
	}
}

TEST(nodes_peer_newcomer_socket_kept,
	"U-17 FR-47 a peer that reaches the socket of a newcomer of the same tend, answering another name, stops and the newcomer is kept")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, holder, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_true(start_named(&holder, "B", SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "newcomer-socket", SECOND);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	assert_int_eq(nodes_connect(&client, &config), AEROSPIKE_OK);
	as_cluster* cluster = client->cluster;
	uint32_t before = node_count(cluster);

	// B validates first in the tend and becomes a newcomer on its socket. The next connection to
	// that socket, N's, answers the third name W, as behind a load balancer.
	fnode_set_name_after(&holder, 1, "W");
	uint32_t holder_before = fnode_get(&holder, &holder.accepts);
	char collision[256];
	snprintf(collision, sizeof(collision), "Address translator static-map left node N with no "
		"address of its own: %s:%u is used by B. Give each node", hostname, port);
	log_count_start_many(PEER_MISMATCH, collision, "skips address", PEER_FAILED, NULL);
	set_peers(&s, "[[B,,[%s:%u]],[N,,[%s:%u]]]", SECOND, port, hostname, port);
	fnode_bump_peers_generation(&s);
	as_status status = tend(cluster);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	uint32_t holder_accepts = fnode_get(&holder, &holder.accepts) - holder_before;
	uint32_t size = node_count(cluster);
	as_node* b = get_node(cluster, "B");
	bool b_at_holder = node_at(b, &holder);
	as_node* n = get_node(cluster, "N");
	as_node* w = get_node(cluster, "W");

	// B stays on later tends, and N keeps colliding.
	log_count_start(collision);
	as_status next_status = tend(cluster);
	uint32_t again = log_count_stop();
	as_node* b_now = get_node(cluster, "B");
	bool b_kept = b && b_now == b && as_node_is_active(b);

	if (b_now) {
		as_node_release(b_now);
	}

	if (b) {
		as_node_release(b);
	}

	if (n) {
		as_node_release(n);
	}

	if (w) {
		as_node_release(w);
	}
	nodes_close(client);

	assert_int_eq(before, 1);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(size, 2);

	// Exactly two connections reached the socket: B's validation, which B's node keeps, and N's,
	// which answered W. A third would mean another probe or an unexpected retry.
	assert_int_eq(holder_accepts, 2);
	assert_true(b_at_holder);
	assert_null(n);
	assert_null(w);
	assert_int_eq(counts[0], 0);
	assert_that(counts[1] >= 1, "N's -26 does not name its host and B");
	assert_int_eq(counts[2], 0);
	assert_int_eq(counts[3], 0);
	assert_int_eq(next_status, AEROSPIKE_OK);
	assert_true(b_kept);
	assert_that(again >= 1, "N's -26 is not reported on the next tend");
}

TEST(nodes_peer_collided_name_joins,
	"U-17 FR-47 a peer named as the node that answered at another node's socket joins at its own address in the same tend")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, holder, fnode_stop);
	DISCOVERY_SCOPED(fnode, w, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_true(start_named(&holder, "B", SECOND, port));
	assert_true(start_named(&w, "W", THIRD, port));
	char hostname[64];
	stagger_hostname(hostname, "collided-name", SECOND);
	set_peers(&s, "[[B,,[%s:%u]]]", SECOND, port);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	assert_int_eq(nodes_connect(&client, &config), AEROSPIKE_OK);
	as_cluster* cluster = client->cluster;
	uint32_t before = node_count(cluster);

	// B keeps its tend connection, while new connections to B's socket answer W. P reaches B's
	// socket and collides there, then W validates at its own address.
	fnode_set_new_name(&holder, "W");
	char collision[256];
	snprintf(collision, sizeof(collision), "Address translator static-map left node P with no "
		"address of its own: %s:%u is used by B. Give each node", hostname, port);
	log_count_start_many(PEER_MISMATCH, collision, "left node W ", PEER_FAILED, NULL);
	set_peers(&s, "[[B,,[%s:%u]],[P,,[%s:%u]],[W,,[%s:%u]]]", SECOND, port, hostname, port,
		THIRD, port);
	fnode_bump_peers_generation(&s);
	as_status status = tend(cluster);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	uint32_t size = node_count(cluster);
	as_node* b = get_node(cluster, "B");
	as_node* p = get_node(cluster, "P");
	as_node* node = get_node(cluster, "W");
	bool b_at_holder = node_at(b, &holder);
	bool w_at_own = node_at(node, &w);

	if (b) {
		as_node_release(b);
	}

	if (p) {
		as_node_release(p);
	}

	if (node) {
		as_node_release(node);
	}
	nodes_close(client);

	assert_int_eq(before, 2);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(size, 3);
	assert_true(b_at_holder);
	assert_null(p);
	assert_true(w_at_own);
	assert_int_eq(counts[0], 0);
	assert_that(counts[1] >= 1, "P's -26 does not name its host and B");
	assert_int_eq(counts[2], 0);
	assert_int_eq(counts[3], 0);
}

TEST(nodes_peer_known_then_socket_one_entry,
	"U-17 FR-47 a host whose first address answers as a known node and whose second is another node's socket is listed once in the -26, as used by that node")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, impostor, fnode_stop);
	DISCOVERY_SCOPED(fnode, holder, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_true(start_named(&impostor, "S", FIRST, port));
	assert_true(start_named(&holder, "B", SECOND, port));
	char hostname[64];
	stagger_hostname(hostname, "known-socket", FIRST, SECOND);
	set_peers(&s, "[[B,,[%s:%u]]]", SECOND, port);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	assert_int_eq(nodes_connect(&client, &config), AEROSPIKE_OK);
	as_cluster* cluster = client->cluster;
	uint32_t before = node_count(cluster);

	// FIRST answers as the seed S on another socket, so it is only skipped. SECOND is B's own
	// socket, which answers B, so X stops there and the host's entry names B instead of S.
	char collision[256];
	snprintf(collision, sizeof(collision), "Address translator static-map left node X with no "
		"address of its own: %s:%u is used by B. Give each node", hostname, port);
	log_count_start_many(PEER_MISMATCH, collision, "is used by S", PEER_FAILED, NULL);
	set_peers(&s, "[[B,,[%s:%u]],[X,,[%s:%u]]]", SECOND, port, hostname, port);
	fnode_bump_peers_generation(&s);
	as_status status = tend(cluster);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	uint32_t size = node_count(cluster);
	as_node* x = get_node(cluster, "X");
	uint32_t impostor_accepts = fnode_get(&impostor, &impostor.accepts);

	if (x) {
		as_node_release(x);
	}
	nodes_close(client);

	assert_int_eq(before, 2);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(size, 2);
	assert_null(x);
	assert_that(impostor_accepts >= 1, "the first address was not validated");
	assert_int_eq(counts[0], 0);
	assert_that(counts[1] >= 1, "the -26 does not list the host once, as used by B");
	assert_int_eq(counts[2], 0);
	assert_int_eq(counts[3], 0);
}

TEST(nodes_peer_hung_address_joins_in_one_tend,
	"U-17 W-3 shape: a peer whose first address hangs joins at the next address within one tend")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	assert_hung(&silent, SECOND, port);
	assert_true(start_named(&x, "X", THIRD, port));
	char hostname[64];
	stagger_hostname(hostname, "peer-hung", SECOND, THIRD);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	assert_int_eq(nodes_connect(&client, &config), AEROSPIKE_OK);
	as_cluster* cluster = client->cluster;
	uint32_t before = node_count(cluster);

	set_peers(&s, "[[X,,[%s:%u]]]", hostname, port);
	fnode_bump_peers_generation(&s);
	uint64_t begin = cf_getms();
	as_status status = tend(cluster);
	uint64_t elapsed = cf_getms() - begin;

	as_node* node = get_node(cluster, "X");
	bool at_x = node_at(node, &x);
	uint32_t size = node_count(cluster);

	if (node) {
		as_node_release(node);
	}
	nodes_close(client);

	assert_int_eq(before, 1);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(size, 2);
	assert_true(at_x);
	assert_that(elapsed < STAGGER_DELAY + STAGGER_MARGIN, "the tend took %llu ms",
		(unsigned long long)elapsed);
}

TEST(nodes_peer_with_user_joins,
	"U-17 with a user, healthy peers with one address and with several addresses log in and join")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, y, fnode_stop);
	assert_true(peer_seed(&s));
	uint16_t px = free_port();
	uint16_t py = free_port();
	assert_int_ne(px, 0);
	assert_int_ne(py, 0);
	assert_true(start_named(&x, "X", SECOND, px));
	assert_true(start_named(&y, "Y", THIRD, py));
	char hx[64];
	char hy[64];
	stagger_hostname(hx, "peer-user-x", SECOND, THIRD);
	stagger_hostname(hy, "peer-user-y", THIRD);
	set_peers(&s, "[[X,,[%s:%u]],[Y,,[%s:%u]]]", hx, px, hy, py);

	as_config config;
	nodes_config(&config, &s);
	config.tender_interval = 1000;
	as_config_set_user(&config, "user", "password");
	aerospike* client = NULL;
	as_status status = nodes_connect(&client, &config);
	as_cluster* cluster = client->cluster;
	uint32_t size = status == AEROSPIKE_OK ? node_count(cluster) : 0;
	uint32_t x_logins = fnode_get(&x, &x.logins);
	uint32_t y_logins = fnode_get(&y, &y.logins);
	char dup[AS_NODE_NAME_SIZE] = {0};
	bool unique = status == AEROSPIKE_OK && discovery_one_node_per_name(cluster, dup, sizeof(dup));
	nodes_close(client);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_that(unique, "two nodes named %s", dup);
	assert_int_eq(size, 3);
	assert_that(x_logins >= 1, "no login reached X");
	assert_that(y_logins >= 1, "no login reached Y");
}

TEST(nodes_valid_addresses_pruned,
	"U-17 the address accepted for a host is dropped with its node and kept when the node is replaced")
{
	DISCOVERY_SCOPED(fnode, s, fnode_stop);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	DISCOVERY_SCOPED(fnode, c, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	// X is on a non-loopback address, so the cluster may replace it.
	assert_true(peer_seed(&s));
	assert_true(start_on(&x1, "X", local));
	assert_true(start_on(&x2, "X", local));
	assert_true(start_on(&c, "C", FIRST));
	assert_true(start_on(&b, "B", FIRST));
	char hx[64];
	char hc[64];
	char hb[64];
	stagger_hostname(hx, "x", local, SECOND);
	stagger_hostname(hc, "c", FIRST, SECOND);
	stagger_hostname(hb, "b", FIRST);
	set_peers(&s, "[[X,,[%s:%u]],[C,,[%s:%u]],[B,,[%s:%u]]]", hx, x1.port, hc, c.port, hb,
		b.port);

	as_config config;
	nodes_config(&config, &s);
	aerospike* client = NULL;
	assert_int_eq(nodes_connect(&client, &config), AEROSPIKE_OK);
	as_cluster* cluster = client->cluster;
	uint32_t joined = node_count(cluster);
	uint32_t initial = valid_count(cluster);

	// C leaves the peers list and has no partitions, so the tend removes it.
	set_peers(&s, "[[X,,[%s:%u]],[B,,[%s:%u]]]", hx, x1.port, hb, b.port);
	fnode_bump_peers_generation(&s);
	as_status removed_status = tend(cluster);
	uint32_t after_remove = node_count(cluster);
	char node[AS_NODE_NAME_SIZE] = {0};
	bool c_kept = valid_node(cluster, hc, node, sizeof(node));
	uint32_t remaining = valid_count(cluster);

	// X fails and S lists X by IP at X2, so the tend replaces X under the same name.
	set_peers(&s, "[[X,,[%s:%u]],[B,,[%s:%u]]]", local, x2.port, hb, b.port);
	fnode_bump_peers_generation(&s);
	fail_node(&x1);
	as_status replaced_status = tend(cluster);
	as_node* x = get_node(cluster, "X");
	bool at_x2 = node_at(x, &x2);

	if (x) {
		as_node_release(x);
	}
	bool x_kept = valid_node(cluster, hx, node, sizeof(node));
	uint32_t after_replace = valid_count(cluster);
	nodes_close(client);

	assert_int_eq(joined, 4);
	assert_int_eq(initial, 2);
	assert_int_eq(removed_status, AEROSPIKE_OK);
	assert_int_eq(after_remove, 3);
	assert_false(c_kept);
	assert_int_eq(remaining, 1);
	assert_int_eq(replaced_status, AEROSPIKE_OK);
	assert_true(at_x2);
	assert_true(x_kept);
	assert_string_eq(node, "X");
	assert_int_eq(after_replace, 1);
}

//---------------------------------
// Static Functions: hostname address move
//---------------------------------

// name_watch counts the nodes named X.
#define MOVE_NODE "X"
#define MOVE_OTHER "B"

typedef struct {
	aerospike* client;
} move_env;

static void
move_close(move_env* env)
{
	if (env->client) {
		nodes_close(env->client);
		env->client = NULL;
	}
	resolver_remove();
}

// Connect to host and port, logging in as user when not NULL. Every tend after the first is run
// by the test, and the tend interval is never reached, so a move is bounded by timeout_ms.
static bool
move_connect_user(move_env* env, const char* host, uint16_t port, uint32_t timeout_ms,
	const char* user, uint32_t login_timeout_ms)
{
	as_config config;
	as_config_init(&config);
	as_config_add_host(&config, host, port);
	config.tender_interval = NODES_TEND_INTERVAL;
	config.conn_timeout_ms = timeout_ms;
	config.fail_if_not_connected = true;

	if (user) {
		as_config_set_user(&config, user, "password");
		config.login_timeout_ms = login_timeout_ms;
	}
	return nodes_connect(&env->client, &config) == AEROSPIKE_OK;
}

static bool
move_connect(move_env* env, const char* host, uint16_t port, uint32_t timeout_ms)
{
	return move_connect_user(env, host, port, timeout_ms, NULL, 0);
}

#define move_setup_env(env) \
	DISCOVERY_SCOPED(move_env, env, move_close); \
	resolver_install()

#define move_setup(env, port) \
	move_setup_env(env); \
	uint16_t port = free_port(); \
	assert_int_ne(port, 0)

// Servers named first_name on FIRST and second_name on SECOND, both on port.
static bool
move_pair(fnode* a, fnode* b, const char* first_name, const char* second_name, uint16_t port)
{
	return start_named(a, first_name, FIRST, port) && start_named(b, second_name, SECOND, port);
}

// Servers named name on ip1 and ip2, on one port that is free on both.
static bool
move_pair_on(fnode* a, fnode* b, const char* name, const char* ip1, const char* ip2)
{
	for (int i = 0; i < 20; i++) {
		if (start_on(a, name, ip1) && start_named(b, name, ip2, a->port)) {
			return true;
		}
		fnode_stop(a);
		fnode_stop(b);
	}
	return false;
}

static void
fnode_stop_three(fnode (*list)[3])
{
	for (int i = 0; i < 3; i++) {
		fnode_stop(&(*list)[i]);
	}
}

// Is node the node of its name in the cluster.
static bool
holds_name(as_cluster* cluster, as_node* node)
{
	as_node* current = get_node(cluster, node->name);

	if (current) {
		as_node_release(current);
	}
	return current == node;
}

// Is node the master of every partition of namespace test.
static bool
owns_partitions(as_cluster* cluster, as_node* node)
{
	pthread_mutex_lock(&cluster->tend_lock);
	as_partition_table* table = as_partition_tables_get(&cluster->partition_tables, "test");
	bool owns = table && table->size > 0;

	for (uint32_t i = 0; owns && i < table->size; i++) {
		owns = as_node_load(&table->partitions[i].nodes[0]) == node;
	}
	pthread_mutex_unlock(&cluster->tend_lock);
	return owns;
}

// Copy the IPv4 address last accepted for host name and port to ip, or return false.
static bool
valid_ip(as_cluster* cluster, const char* name, uint16_t port, char* ip, size_t size)
{
	bool found = false;
	pthread_mutex_lock(&cluster->tend_lock);
	as_vector* list = cluster->valid_addresses;

	for (uint32_t i = 0; list && i < list->size && !found; i++) {
		as_lookup_valid_address* va = as_vector_get(list, i);

		if (va->port == port && strcmp(va->name, name) == 0) {
			struct sockaddr_in* sin = (struct sockaddr_in*)&va->addr;
			found = inet_ntop(AF_INET, &sin->sin_addr, ip, (socklen_t)size) != NULL;
		}
	}
	pthread_mutex_unlock(&cluster->tend_lock);
	return found;
}

static uint64_t
timed_tend(as_cluster* cluster, as_status* status)
{
	uint64_t begin = cf_getms();
	*status = tend(cluster);
	return cf_getms() - begin;
}

// Run count tends. Return false when a tend fails or replaces node.
static bool
tends_keep(as_cluster* cluster, as_node* node, int count)
{
	bool kept = true;

	for (int i = 0; i < count; i++) {
		kept = tend(cluster) == AEROSPIKE_OK && holds_name(cluster, node) && kept;
	}
	return kept;
}

// The log message of a move of node MOVE_NODE of hostname from server from to server to.
static void
move_message(char* buf, size_t size, const char* hostname, const fnode* from, const fnode* to)
{
	char a[64];
	char b[64];
	snprintf(buf, size, "Move node %s %s from %s to %s", MOVE_NODE, hostname,
		fnode_addr(from, a, sizeof(a)), fnode_addr(to, b, sizeof(b)));
}

//---------------------------------
// Tests: hostname address move (U-16)
//---------------------------------

TEST(nodes_move_not_before_third_failed_tend,
	"U-16 noMoveBeforeThirdFailedTend: a failing node keeps its address, with no lookup, until its third failed tend")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, a1, fnode_stop);
	DISCOVERY_SCOPED(fnode, a2, fnode_stop);
	assert_true(move_pair(&a1, &a2, MOVE_NODE, MOVE_NODE, port));
	char hostname[64];
	stagger_hostname(hostname, "third", FIRST, SECOND);
	assert_true(move_connect(&env, hostname, port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &a1));
	uint32_t lookups = resolver_lookups(hostname);

	fail_node(&a1);
	log_count_start("Move node");
	bool kept = tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS - 1);
	uint32_t moves_before = log_count_stop();
	uint32_t lookups_before = resolver_lookups(hostname);

	log_count_start("Move node");
	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_a2 = node_at(moved, &a2);
	bool old_active = as_node_is_active(node);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(node);

	assert_true(kept);
	assert_int_eq(moves_before, 0);
	assert_int_eq(lookups_before, lookups);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(at_a2);
	assert_false(old_active);
	assert_int_eq(moves, 1);
}

TEST(nodes_move_failing_node_moves,
	"U-16 failingNodeMovesToOtherAddress: a failing node moves to the other address of its hostname in one swap")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, a1, fnode_stop);
	DISCOVERY_SCOPED(fnode, a2, fnode_stop);
	assert_true(move_pair(&a1, &a2, MOVE_NODE, MOVE_NODE, port));
	fnode_set_partitions(&a1, true);
	fnode_set_partitions(&a2, true);
	char hostname[64];
	stagger_hostname(hostname, "move", FIRST, SECOND);
	assert_true(move_connect(&env, hostname, port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &a1));
	assert_true(owns_partitions(cluster, node));

	fail_node(&a1);
	assert_true(tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS - 1));

	// The node array never misses the name or holds it twice while the node moves.
	name_watch w = {.cluster = cluster};
	assert_int_eq(pthread_create(&w.thread, NULL, name_watch_run, &w), 0);

	char expected[256];
	move_message(expected, sizeof(expected), hostname, &a1, &a2);
	log_count_start(expected);
	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();

	as_store_uint8(&w.stop, 1);
	pthread_join(w.thread, NULL);

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_a2 = node_at(moved, &a2);
	bool same_hostname = moved && moved->hostname && strcmp(moved->hostname, hostname) == 0;
	bool old_active = as_node_is_active(node);
	uint32_t size = node_count(cluster);
	char ip[INET_ADDRSTRLEN] = {0};
	bool preferred = valid_ip(cluster, hostname, port, ip, sizeof(ip));
	bool owns_now = moved && owns_partitions(cluster, moved);
	as_status next_status = tend(cluster);
	bool owns = moved && owns_partitions(cluster, moved);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(moves, 1);
	assert_true(at_a2);
	assert_true(same_hostname);
	assert_false(old_active);
	assert_int_eq(size, 1);
	assert_one_node_per_name(cluster);
	assert_that(w.missing == 0, "X was missing in %u of %u samples", w.missing, w.samples);
	assert_that(w.duplicates == 0, "X was duplicated in %u of %u samples", w.duplicates,
		w.samples);
	assert_true(preferred);
	assert_string_eq(ip, SECOND);
	assert_that(owns_now, "the moved node did not own the partitions in the tend that moved it");
	assert_int_eq(next_status, AEROSPIKE_OK);
	assert_true(owns);
}

TEST(nodes_move_recovered_node_counts_again,
	"U-16 nodeRecoveringOnSecondTendDoesNotMove: a node that recovers starts counting its failed tends again")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, a1, fnode_stop);
	DISCOVERY_SCOPED(fnode, a2, fnode_stop);
	assert_true(move_pair(&a1, &a2, MOVE_NODE, MOVE_NODE, port));
	char hostname[64];
	stagger_hostname(hostname, "recover", FIRST, SECOND);
	assert_true(move_connect(&env, hostname, port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &a1));

	log_count_start("Move node");
	fail_node(&a1);
	bool failed_kept = tends_keep(cluster, node, 1);
	fnode_set_reject(&a1, false);
	bool recovered_kept = tends_keep(cluster, node, 1);
	uint32_t failures = node->failures;
	fail_node(&a1);
	bool kept = tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS - 1);
	uint32_t moves_before = log_count_stop();

	log_count_start("Move node");
	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_a2 = node_at(moved, &a2);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(node);

	assert_true(failed_kept);
	assert_true(recovered_kept);
	assert_int_eq(failures, 0);
	assert_true(kept);
	assert_int_eq(moves_before, 0);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(at_a2);
	assert_int_eq(moves, 1);
}

TEST(nodes_move_every_node_on_dead_address,
	"U-16 everyNodeOnDeadAddressMoves: every node of a hostname whose first address dies moves")
{
	move_setup_env(env);
	const char* names[3] = {MOVE_NODE, MOVE_OTHER, "C"};
	fnode dead[3] __attribute__((cleanup(fnode_stop_three))) = {{0}};
	fnode live[3] __attribute__((cleanup(fnode_stop_three))) = {{0}};
	uint16_t ports[3];
	char hostname[64];
	stagger_hostname(hostname, "zone", FIRST, SECOND);

	for (int i = 0; i < 3; i++) {
		ports[i] = free_port();
		assert_int_ne(ports[i], 0);
		assert_true(move_pair(&dead[i], &live[i], names[i], names[i], ports[i]));
	}

	// Every node lists the others at the hostname, each on its own port.
	for (int i = 0; i < 3; i++) {
		int j = (i + 1) % 3;
		int k = (i + 2) % 3;
		char peers[240];
		snprintf(peers, sizeof(peers), "1,3000,[[%s,,[%s:%u]],[%s,,[%s:%u]]]", names[j],
			hostname, ports[j], names[k], hostname, ports[k]);
		fnode_set_peers(&dead[i], peers);
		fnode_set_peers(&live[i], peers);
	}
	assert_true(move_connect(&env, hostname, ports[0], 1000));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 3);

	for (int i = 0; i < 3; i++) {
		as_node* node = get_node(cluster, names[i]);
		bool at_first = node_at(node, &dead[i]);

		if (node) {
			as_node_release(node);
		}
		assert_that(at_first, "node %s is not on its first address", names[i]);
	}

	for (int i = 0; i < 3; i++) {
		fnode_set_reject(&dead[i], true);
	}
	as_sleep(100);

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		assert_int_eq(tend(cluster), AEROSPIKE_OK);
	}

	log_count_start("Move node");
	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(moves, 3);
	assert_int_eq(node_count(cluster), 3);
	assert_one_node_per_name(cluster);

	for (int i = 0; i < 3; i++) {
		as_node* node = get_node(cluster, names[i]);
		bool at_second = node_at(node, &live[i]);

		if (node) {
			as_node_release(node);
		}
		assert_that(at_second, "node %s did not move to its second address", names[i]);
	}
}

TEST(nodes_move_one_candidate_per_tend,
	"U-16 oneCandidatePerTend: a hung candidate costs one tend within the bound, and the next tend moves")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, dead, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_true(move_pair(&dead, &live, MOVE_NODE, MOVE_NODE, port));
	fnode_set_partitions(&dead, true);
	fnode_set_partitions(&live, true);
	assert_hung(&silent, THIRD, port);
	char hostname[64];
	stagger_hostname(hostname, "one", FIRST, THIRD, SECOND);
	assert_true(move_connect(&env, hostname, port, 250));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &dead));
	assert_true(owns_partitions(cluster, node));

	fail_node(&dead);
	assert_true(tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS - 1));

	char expected[256];
	move_message(expected, sizeof(expected), hostname, &dead, &live);
	log_count_start(expected);
	uint32_t connections = fnode_get(&live, &live.accepts);
	as_status hung_status;
	uint64_t elapsed = timed_tend(cluster, &hung_status);
	bool kept = holds_name(cluster, node);
	uint32_t live_after = fnode_get(&live, &live.accepts);

	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_live = node_at(moved, &live);
	bool old_active = as_node_is_active(node);
	bool owns_now = moved && owns_partitions(cluster, moved);
	as_status next_status = tend(cluster);
	bool owns = moved && owns_partitions(cluster, moved);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(node);

	assert_int_eq(hung_status, AEROSPIKE_OK);
	assert_true(kept);
	assert_that(live_after == connections,
		"the live address was tried in the tend that tried the hung address");
	assert_that(elapsed >= 250 - 10 && elapsed < 250 + STAGGER_MARGIN, "the tend took %llu ms",
		(unsigned long long)elapsed);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(at_live);
	assert_false(old_active);
	assert_that(owns_now, "the moved node did not own the partitions in the tend that moved it");
	assert_int_eq(next_status, AEROSPIKE_OK);
	assert_true(owns);
	assert_int_eq(moves, 1);
}

// The harness never reaches the tend interval, so only the conn_timeout_ms side of the bound,
// min(conn_timeout_ms, tend_interval / 2), is tested.
TEST(nodes_move_silent_candidate_within_bound,
	"U-16 silentCandidateEndsWithinBound: a candidate that accepts and never answers ends within the bound")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, dead, fnode_stop);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_true(start_named(&dead, MOVE_NODE, FIRST, port));
	assert_true(serve(&silent, SECOND, port));
	fnode_set_mute(&silent, true);
	char hostname[64];
	stagger_hostname(hostname, "silent", FIRST, SECOND);
	assert_true(move_connect(&env, hostname, port, 200));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &dead));

	fail_node(&dead);
	assert_true(tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS - 1));

	log_count_start("Move node");
	as_status status;
	uint64_t elapsed = timed_tend(cluster, &status);
	uint32_t moves = log_count_stop();
	bool kept = holds_name(cluster, node);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_that(elapsed >= 200 - 10 && elapsed < 200 + STAGGER_MARGIN, "the tend took %llu ms",
		(unsigned long long)elapsed);
	assert_true(kept);
	assert_int_eq(moves, 0);
}

TEST(nodes_move_other_name_skipped,
	"U-16 candidateWithOtherNameIsSkipped: a candidate that is another node is skipped and never joins")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, dead, fnode_stop);
	DISCOVERY_SCOPED(fnode, other, fnode_stop);
	assert_true(move_pair(&dead, &other, MOVE_NODE, MOVE_OTHER, port));
	char hostname[64];
	stagger_hostname(hostname, "other", FIRST, SECOND);
	assert_true(move_connect(&env, hostname, port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &dead));

	fail_node(&dead);
	log_count_start("Move node");
	bool kept[4];
	bool tried[4];

	for (int i = 0; i < 4; i++) {
		uint32_t connections = fnode_get(&other, &other.accepts);
		kept[i] = tends_keep(cluster, node, 1);
		tried[i] = fnode_get(&other, &other.accepts) > connections;
	}
	uint32_t moves = log_count_stop();
	as_node* b = get_node(cluster, MOVE_OTHER);

	if (b) {
		as_node_release(b);
	}
	as_node_release(node);

	for (int i = 0; i < 4; i++) {
		assert_that(kept[i], "tend %d replaced the node", i + 1);
		assert_that(tried[i] == (i + 1 >= AS_NODE_MOVE_FAILED_TENDS),
			"tend %d %s the other address", i + 1, tried[i] ? "tried" : "did not try");
	}
	assert_null(b);
	assert_int_eq(moves, 0);
}

// C refreshes every node before the move, so the holder of the candidate address must stay
// healthy on its tend socket while a new connection to that address answers the moving node's
// name. Java's test injects a holder that is never refreshed instead.
TEST(nodes_move_collision_skipped,
	"U-16 candidateRejectedByCollisionCheckIsSkipped: a candidate held by another node is skipped with a warning")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, dead, fnode_stop);
	DISCOVERY_SCOPED(fnode, holder, fnode_stop);
	assert_true(move_pair(&dead, &holder, MOVE_NODE, MOVE_OTHER, port));
	char hostname[64];
	stagger_hostname(hostname, "collide", FIRST, SECOND);

	// B joins from X's peers as an IP literal. B owns every partition, so it is kept while the
	// failing X does not list it.
	set_peers(&dead, "[[%s,,[%s:%u]]]", MOVE_OTHER, SECOND, port);
	set_peers(&holder, "[[%s,,[%s:%u]]]", MOVE_NODE, hostname, port);
	fnode_set_partitions(&holder, true);
	assert_true(move_connect(&env, hostname, port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	as_node* b = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(node, &dead));
	assert_true(node_at(b, &holder));

	fnode_set_new_name(&holder, MOVE_NODE);
	fail_node(&dead);

	char warning[256];
	snprintf(warning, sizeof(warning),
		"Address %s:%u of %s is also node %s, so node %s does not move to it", SECOND, port,
		hostname, MOVE_OTHER, MOVE_NODE);
	log_count_start_many("Move node", warning, PEER_COLLISION, NULL);
	bool kept[4];
	bool b_kept[4];

	for (int i = 0; i < 4; i++) {
		kept[i] = tends_keep(cluster, node, 1);
		b_kept[i] = holds_name(cluster, b) && as_node_is_active(b);
	}
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);
	as_node_release(b);
	as_node_release(node);

	for (int i = 0; i < 4; i++) {
		assert_that(kept[i], "tend %d replaced node X", i + 1);
		assert_that(b_kept[i], "tend %d replaced node B", i + 1);
	}
	assert_int_eq(counts[0], 0);
	assert_that(counts[1] >= 1, "no collision warning names X, B and %s:%u", SECOND, port);
	assert_that(counts[2] == 0, "a move collision was reported as a translation collision");
}

// Two failing nodes move in one tend onto one candidate socket. The first move takes it; the
// socket then answers the second node's name, so the second move is skipped with the move warning
// and the first moved node is kept (Java findCollidingName drops nothing).
TEST(nodes_move_newcomer_socket_kept,
	"U-16 a node moved earlier in the tend keeps the candidate socket that a second move collides with")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, y1, fnode_stop);
	DISCOVERY_SCOPED(fnode, c, fnode_stop);
	assert_true(start_named(&x1, MOVE_NODE, FIRST, port));
	assert_true(start_named(&y1, MOVE_OTHER, THIRD, port));
	assert_true(start_named(&c, MOVE_NODE, SECOND, port));
	char host_x[64];
	char host_y[64];
	stagger_hostname(host_x, "move-x", FIRST, SECOND);
	stagger_hostname(host_y, "move-y", THIRD, SECOND);

	// X and Y know each other by hostname, so both have a hostname to move with.
	set_peers(&x1, "[[%s,,[%s:%u]]]", MOVE_OTHER, host_y, port);
	set_peers(&y1, "[[%s,,[%s:%u]]]", MOVE_NODE, host_x, port);
	set_peers(&c, "[[%s,,[%s:%u]]]", MOVE_OTHER, host_y, port);
	assert_true(move_connect(&env, host_x, port, 1000));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* x = get_node(cluster, MOVE_NODE);
	as_node* y = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(x, &x1));
	assert_true(node_at(y, &y1));
	assert_true(x->hostname && y->hostname);

	fail_node(&x1);
	fail_node(&y1);
	bool kept = true;

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		kept = tend(cluster) == AEROSPIKE_OK && holds_name(cluster, x) && holds_name(cluster, y) &&
			kept;
	}

	// X moves first, on the first new connection to c. Y's move is the next one, which answers Y.
	fnode_set_name_after(&c, 1, MOVE_OTHER);
	uint32_t c_before = fnode_get(&c, &c.accepts);
	char moved_x[256];
	char warning[256];
	move_message(moved_x, sizeof(moved_x), host_x, &x1, &c);
	snprintf(warning, sizeof(warning),
		"Address %s:%u of %s is also node %s, so node %s does not move to it", SECOND, port,
		host_y, MOVE_NODE, MOVE_OTHER);
	log_count_start_many(moved_x, warning, "Move node " MOVE_OTHER " ", PEER_COLLISION, NULL);
	as_status status = tend(cluster);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	uint32_t c_accepts = fnode_get(&c, &c.accepts) - c_before;
	as_node* x_now = get_node(cluster, MOVE_NODE);
	as_node* y_now = get_node(cluster, MOVE_OTHER);
	bool x_at_c = node_at(x_now, &c);
	bool x_old_active = as_node_is_active(x);
	bool y_same = y_now == y;
	bool y_at_y1 = node_at(y_now, &y1);
	uint32_t size = node_count(cluster);

	if (x_now) {
		as_node_release(x_now);
	}

	if (y_now) {
		as_node_release(y_now);
	}
	as_node_release(y);
	as_node_release(x);

	assert_true(kept);
	assert_int_eq(status, AEROSPIKE_OK);

	// Exactly two connections reached c: X's move, which c answered as X, and Y's move, which c
	// answered as Y.
	assert_int_eq(c_accepts, 2);
	assert_int_eq(counts[0], 1);
	assert_that(counts[1] >= 1, "no move warning names %s:%u, %s and %s", SECOND, port, host_y,
		MOVE_NODE);
	assert_int_eq(counts[2], 0);
	assert_that(counts[3] == 0, "a move collision was reported as a translation collision");
	assert_that(x_at_c, "the node moved first was dropped");
	assert_false(x_old_active);
	assert_true(y_same);
	assert_true(y_at_y1);
	assert_int_eq(size, 2);
	assert_one_node_per_name(cluster);
}

TEST(nodes_move_ip_literal_no_move,
	"U-16 ipLiteralNodeDoesNotMove: a node seeded by an IP literal never moves and is never looked up")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, dead, fnode_stop);
	DISCOVERY_SCOPED(fnode, other, fnode_stop);
	assert_true(move_pair(&dead, &other, MOVE_NODE, MOVE_NODE, port));
	assert_true(move_connect(&env, FIRST, port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &dead));
	uint32_t lookups = resolver_dns_lookups();

	fail_node(&dead);
	log_count_start("Move node");
	bool kept = tends_keep(cluster, node, 4);
	uint32_t moves = log_count_stop();
	as_node_release(node);

	assert_true(kept);
	assert_int_eq(resolver_dns_lookups(), lookups);
	assert_int_eq(fnode_get(&other, &other.accepts), 0);
	assert_int_eq(moves, 0);
}

TEST(nodes_move_single_address_no_move,
	"U-16 singleAddressNodeDoesNotMove: a node whose hostname resolves only to the node's own address never moves")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, dead, fnode_stop);
	DISCOVERY_SCOPED(fnode, other, fnode_stop);
	assert_true(move_pair(&dead, &other, MOVE_NODE, MOVE_NODE, port));
	char hostname[64];
	stagger_hostname(hostname, "single", FIRST);
	assert_true(move_connect(&env, hostname, port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &dead));

	fail_node(&dead);
	log_count_start("Move node");
	bool kept = tends_keep(cluster, node, 4);
	uint32_t moves = log_count_stop();
	as_node_release(node);

	assert_true(kept);
	assert_int_eq(fnode_get(&other, &other.accepts), 0);
	assert_int_eq(moves, 0);
}

TEST(nodes_move_single_address_moves,
	"U-16 singleAddressHostnameMovesToNewAddress: a failing node whose hostname now resolves to one different address moves to it in its third failed tend")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port));
	fnode_set_partitions(&x1, true);
	fnode_set_partitions(&x2, true);
	char hostname[64];
	stagger_hostname(hostname, "renumbered", FIRST);
	assert_true(move_connect(&env, hostname, port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &x1));
	assert_true(owns_partitions(cluster, node));

	fail_node(&x1);
	resolver_register(hostname, SECOND, NULL);
	uint32_t lookups = resolver_lookups(hostname);
	uint32_t x2_accepts = fnode_get(&x2, &x2.accepts);

	log_count_start("Move node");
	bool kept = tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS - 1);
	uint32_t moves_before = log_count_stop();
	uint32_t lookups_before = resolver_lookups(hostname);
	uint32_t x2_tried = fnode_get(&x2, &x2.accepts) - x2_accepts;

	char expected[256];
	move_message(expected, sizeof(expected), hostname, &x1, &x2);
	log_count_start(expected);
	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_x2 = node_at(moved, &x2);
	bool old_active = as_node_is_active(node);
	uint32_t size = node_count(cluster);
	char ip[INET_ADDRSTRLEN] = {0};
	bool preferred = valid_ip(cluster, hostname, port, ip, sizeof(ip));
	bool owns_now = moved && owns_partitions(cluster, moved);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(node);

	assert_true(kept);
	assert_int_eq(moves_before, 0);
	assert_int_eq(lookups_before, lookups);
	assert_int_eq(x2_tried, 0);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(moves, 1);
	assert_true(at_x2);
	assert_false(old_active);
	assert_int_eq(size, 1);
	assert_one_node_per_name(cluster);
	assert_true(preferred);
	assert_string_eq(ip, SECOND);
	assert_that(owns_now, "the moved node did not own the partitions in the tend that moved it");
}

TEST(nodes_move_single_address_retries,
	"U-16 singleAddressRetriedAfterFailure: a failing node whose one different address fails tries it again in the next tend and moves once it answers")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port));
	fnode_set_reject(&x2, true);
	char hostname[64];
	stagger_hostname(hostname, "single-retry", FIRST);
	assert_true(move_connect(&env, hostname, port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &x1));

	fail_node(&x1);
	resolver_register(hostname, SECOND, NULL);
	bool kept = tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS - 1);

	log_count_start("Move node");
	bool failed_kept = tends_keep(cluster, node, 1);
	uint32_t failed_moves = log_count_stop();
	uint32_t failed_tries = node->move_tries;
	uint32_t rejects = fnode_get(&x2, &x2.rejects);

	fnode_set_reject(&x2, false);
	char expected[256];
	move_message(expected, sizeof(expected), hostname, &x1, &x2);
	log_count_start(expected);
	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_x2 = node_at(moved, &x2);
	bool old_active = as_node_is_active(node);
	uint32_t tries = node->move_tries;
	uint32_t size = node_count(cluster);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(node);

	assert_true(kept);
	assert_true(failed_kept);
	assert_int_eq(failed_moves, 0);
	assert_int_eq(failed_tries, 1);
	assert_that(rejects >= 1, "the third tend did not try the other address");
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(moves, 1);
	assert_true(at_x2);
	assert_false(old_active);
	assert_int_eq(tries, 2);
	assert_int_eq(size, 1);
	assert_one_node_per_name(cluster);
}

TEST(nodes_move_no_lookup_without_failures,
	"U-16 noLookupForNodeWithoutFailures: a healthy node of a hostname is not looked up while another node moves")
{
	move_setup(env, port_x);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b1, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port_x));
	uint16_t port_b = free_port();
	assert_int_ne(port_b, 0);
	assert_true(start_named(&b1, MOVE_OTHER, FIRST, port_b));
	char hx[64];
	char hb[64];
	stagger_hostname(hx, "x", FIRST, SECOND);
	stagger_hostname(hb, "b", FIRST, SECOND);

	// B owns every partition, so it is kept while the failing X does not list it.
	set_peers(&x1, "[[%s,,[%s:%u]]]", MOVE_OTHER, hb, port_b);
	set_peers(&x2, "[[%s,,[%s:%u]]]", MOVE_OTHER, hb, port_b);
	set_peers(&b1, "[[%s,,[%s:%u]]]", MOVE_NODE, hx, port_x);
	fnode_set_partitions(&b1, true);
	assert_true(move_connect(&env, hx, port_x, 1000));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* b = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(b, &b1));
	uint32_t lookups = resolver_lookups(hb);

	fail_node(&x1);
	log_count_start("Move node");
	bool ok = true;

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS + 2; i++) {
		ok = tend(cluster) == AEROSPIKE_OK && ok;
	}
	uint32_t moves = log_count_stop();

	as_node* x = get_node(cluster, MOVE_NODE);
	bool at_x2 = node_at(x, &x2);
	bool b_kept = holds_name(cluster, b) && as_node_is_active(b);

	if (x) {
		as_node_release(x);
	}
	as_node_release(b);

	assert_true(ok);
	assert_true(at_x2);
	assert_true(b_kept);
	assert_int_eq(resolver_lookups(hb), lookups);
	assert_int_eq(moves, 1);
}

// On loopback the cluster never replaces a node through peers, so this test would pass without
// the hostname rule. The node is on a non-loopback address instead.
TEST(nodes_move_peer_path_not_sooner,
	"U-16 peerPathDoesNotMoveSooner: a peer that lists a failing node by its hostname neither moves nor replaces it")
{
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, a1, fnode_stop);
	DISCOVERY_SCOPED(fnode, a2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair_on(&a1, &a2, MOVE_NODE, local, SECOND));
	assert_true(start_on(&b, MOVE_OTHER, FIRST));
	char hostname[64];
	stagger_hostname(hostname, "peer", local, SECOND);

	// B owns every partition, so it is kept while the failing X does not list it.
	set_peers(&a1, "[[%s,,[%s:%u]]]", MOVE_OTHER, FIRST, b.port);
	set_peers(&a2, "[[%s,,[%s:%u]]]", MOVE_OTHER, FIRST, b.port);
	set_peers(&b, "[[%s,,[%s:%u]]]", MOVE_NODE, hostname, a1.port);
	fnode_set_partitions(&b, true);
	assert_true(move_connect(&env, hostname, a1.port, 1000));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &a1));

	fail_node(&a1);
	log_count_start_many("Move node", "Replace node", NULL);
	bool kept[AS_NODE_MOVE_FAILED_TENDS - 1];
	bool untried[AS_NODE_MOVE_FAILED_TENDS - 1];

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		fnode_bump_peers_generation(&b);
		uint32_t connections = fnode_get(&a2, &a2.accepts);
		kept[i] = tends_keep(cluster, node, 1);
		untried[i] = fnode_get(&a2, &a2.accepts) == connections;
	}

	fnode_bump_peers_generation(&b);
	as_status status = tend(cluster);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_stop_many(counts);

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_a2 = node_at(moved, &a2);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(node);

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		assert_that(kept[i], "tend %d replaced the node", i + 1);
		assert_that(untried[i], "tend %d connected to the other address", i + 1);
	}
	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(at_a2);
	assert_int_eq(counts[0], 1);
	assert_int_eq(counts[1], 0);
}

TEST(nodes_move_slow_lookup_on_tend_thread,
	"U-16 slowLookupDelaysMoveOnTendThread: the hostname lookup of a move runs on the tend thread and delays the tend")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, a1, fnode_stop);
	DISCOVERY_SCOPED(fnode, a2, fnode_stop);
	assert_true(move_pair(&a1, &a2, MOVE_NODE, MOVE_NODE, port));
	char hostname[64];
	stagger_hostname(hostname, "slow", FIRST, SECOND);
	assert_true(move_connect(&env, hostname, port, 250));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &a1));

	fail_node(&a1);
	assert_true(tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS - 1));

	// Twice the move bound.
	uint32_t delay = 2 * 250;
	resolver_set_delay(hostname, delay);
	as_status status;
	uint64_t elapsed = timed_tend(cluster, &status);
	resolver_set_delay(hostname, 0);

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_a2 = node_at(moved, &a2);
	bool old_active = as_node_is_active(node);
	pthread_t thread;
	bool delayed = resolver_delay_thread(hostname, &thread);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_that(elapsed >= delay, "the tend took %llu ms", (unsigned long long)elapsed);
	assert_true(at_a2);
	assert_false(old_active);
	assert_true(delayed);
	assert_true(pthread_equal(thread, pthread_self()));
}

TEST(nodes_move_silent_login_within_bound,
	"U-16 silentLoginEndsWithinBound: with a user, a candidate that never answers its login ends within the bound, not login_timeout_ms")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, dead, fnode_stop);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_true(start_named(&dead, MOVE_NODE, FIRST, port));
	assert_true(serve(&silent, SECOND, port));
	fnode_set_mute(&silent, true);
	char hostname[64];
	stagger_hostname(hostname, "silent-login", FIRST, SECOND);
	assert_true(move_connect_user(&env, hostname, port, 200, "user", 3000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &dead));
	assert_that(fnode_get(&dead, &dead.logins) >= 1, "no login reached the node");

	fail_node(&dead);
	assert_true(tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS - 1));

	log_count_start("Move node");
	uint32_t accepts = fnode_get(&silent, &silent.accepts);
	as_status status;
	uint64_t elapsed = timed_tend(cluster, &status);
	uint32_t moves = log_count_stop();
	bool tried = fnode_get(&silent, &silent.accepts) > accepts;
	bool kept = holds_name(cluster, node);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_that(tried, "the move did not connect to the silent candidate");
	assert_that(elapsed >= 200 - 10 && elapsed < 200 + STAGGER_MARGIN, "the tend took %llu ms",
		(unsigned long long)elapsed);
	assert_true(kept);
	assert_int_eq(moves, 0);
}

//---------------------------------
// Static Functions: token authentication
//---------------------------------

// Connect as a user to the token mode server n, which is started and not yet connected to, and
// return its node, or NULL when the node holds no session.
static as_node*
auth_connect(move_env* env, fnode* n)
{
	fnode_set_tokens(n, true);

	// The connect timeout is far from the login timeout, so the two are told apart.
	if (!move_connect_user(env, n->host, n->port, 300, "user", 3000)) {
		return NULL;
	}

	as_node* node = get_node(env->client->cluster, MOVE_NODE);

	if (node && (!node->session || fnode_get(n, &n->logins) < 1)) {
		as_node_release(node);
		return NULL;
	}
	return node;
}

// Close the tend connection of node, so the next tend reconnects and authenticates with the token.
static bool
drop_tend_socket(as_cluster* cluster, as_node* node, fnode* n)
{
	fail_node(n);
	tend(cluster);
	fnode_set_reject(n, false);
	return node->info_socket.fd < 0 && holds_name(cluster, node);
}

TEST(nodes_tend_auth_timeout_no_login,
	"U-18 tendAuthTimeoutNoLogin: when the token authentication of the tend reconnect times out, the refresh fails within conn_timeout_ms and no login is made")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	assert_true(fnode_start(&n, MOVE_NODE));
	as_node* node = auth_connect(&env, &n);
	assert_not_null(node);
	as_cluster* cluster = env.client->cluster;
	bool dropped = drop_tend_socket(cluster, node, &n);

	fnode_set_mute(&n, true);
	as_status status;
	uint64_t elapsed = timed_tend(cluster, &status);
	uint8_t login = as_load_uint8(&node->perform_login);
	bool kept = holds_name(cluster, node);
	as_node_release(node);

	assert_true(dropped);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_that(elapsed >= 300 - 10 && elapsed < 300 + STAGGER_MARGIN, "the tend took %llu ms",
		(unsigned long long)elapsed);
	assert_int_eq(login, 0);
	assert_true(kept);
}

TEST(nodes_conn_auth_timeout_keeps_login_flag_clear,
	"U-18 connAuthTimeoutKeepsLoginFlagClear: a command connection whose token authentication times out does not request a login")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	assert_true(fnode_start(&n, MOVE_NODE));
	as_node* node = auth_connect(&env, &n);
	assert_not_null(node);

	fnode_set_mute(&n, true);
	as_status status = as_node_authenticate_connection(env.client->cluster, as_socket_deadline(300));
	uint8_t login = as_load_uint8(&node->perform_login);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_ERR_TIMEOUT);
	assert_int_eq(login, 0);
}

TEST(nodes_tend_auth_rejected_logs_in,
	"U-18 tendAuthRejectedLogsIn: when the server rejects the token of the tend reconnect, the tend logs in, for result codes 66 and 9")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	assert_true(fnode_start(&n, MOVE_NODE));
	as_node* node = auth_connect(&env, &n);
	assert_not_null(node);
	as_cluster* cluster = env.client->cluster;

	// A server result code of 9 is also AEROSPIKE_ERR_TIMEOUT, and must still count as a rejection.
	uint8_t results[] = {AEROSPIKE_EXPIRED_SESSION, AEROSPIKE_ERR_TIMEOUT};

	for (int i = 0; i < 2; i++) {
		fnode_set_auth_result(&n, results[i]);
		bool dropped = drop_tend_socket(cluster, node, &n);
		uint32_t auths = fnode_get(&n, &n.auths);
		uint32_t logins = fnode_get(&n, &n.logins);

		as_status status = tend(cluster);
		uint32_t auths_after = fnode_get(&n, &n.auths);
		uint32_t logins_after = fnode_get(&n, &n.logins);
		uint8_t login = as_load_uint8(&node->perform_login);
		bool kept = holds_name(cluster, node);

		assert_true(dropped);
		assert_int_eq(status, AEROSPIKE_OK);
		assert_int_eq(auths_after, auths + 1);
		assert_int_eq(logins_after, logins + 1);
		assert_int_eq(login, 0);
		assert_true(kept);
	}
	as_node_release(node);
}

TEST(nodes_conn_auth_rejected_signals_login,
	"U-18 connAuthRejectedSignalsLogin: a command connection whose token is rejected requests a login, which the tend thread makes")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	assert_true(fnode_start(&n, MOVE_NODE));
	as_node* node = auth_connect(&env, &n);
	assert_not_null(node);
	as_node_release(node);

	fnode_set_auth_result(&n, AEROSPIKE_EXPIRED_SESSION);
	uint32_t logins = fnode_get(&n, &n.logins);

	// Let the tend thread wait for the signal.
	as_sleep(100);
	as_status status = as_node_authenticate_connection(env.client->cluster, as_socket_deadline(1000));

	assert_int_eq(status, AEROSPIKE_EXPIRED_SESSION);
	assert_that(fnode_wait(&n, &n.logins, logins + 1, 3000), "the tend thread made no login");
}

TEST(nodes_tend_auth_security_not_enabled_ok,
	"U-18 tendAuthSecurityNotEnabledOk: a token authentication answered with SECURITY_NOT_ENABLED succeeds, with no login")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	assert_true(fnode_start(&n, MOVE_NODE));
	as_node* node = auth_connect(&env, &n);
	assert_not_null(node);
	as_cluster* cluster = env.client->cluster;

	fnode_set_auth_result(&n, AEROSPIKE_SECURITY_NOT_ENABLED);
	bool dropped = drop_tend_socket(cluster, node, &n);
	uint32_t auths = fnode_get(&n, &n.auths);
	uint32_t logins = fnode_get(&n, &n.logins);

	as_status status = tend(cluster);
	uint32_t auths_after = fnode_get(&n, &n.auths);
	uint32_t logins_after = fnode_get(&n, &n.logins);
	uint8_t login = as_load_uint8(&node->perform_login);
	bool kept = holds_name(cluster, node);
	as_status conn_status = as_node_authenticate_connection(cluster, as_socket_deadline(1000));
	as_node_release(node);

	assert_true(dropped);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(auths_after, auths + 1);
	assert_int_eq(logins_after, logins);
	assert_int_eq(login, 0);
	assert_true(kept);
	assert_int_eq(conn_status, AEROSPIKE_OK);
}

TEST(nodes_conn_auth_timeout_recovery_keeps_socket,
	"U-18 connAuthTimeoutRecoveryKeepsSocket: a token authentication timeout handed to the recover queue is recovered into the pool, which holds the pool slot once")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	assert_true(fnode_start(&n, MOVE_NODE));
	as_node* node = auth_connect(&env, &n);
	assert_not_null(node);
	as_cluster* cluster = env.client->cluster;

	fnode_set_mute(&n, true);
	as_socket_context ctx = {
		.cluster = cluster,
		.timeout_delay = 5000,
		.state = AS_READ_STATE_AUTH_HEADER,
		.is_single = true
	};
	as_conn_pool* pool = &node->sync_conn_pools[0];
	uint32_t total = as_load_uint32(&pool->queue.total);
	uint32_t closed = as_node_get_sync_conns_closed(node);
	uint32_t recovered = as_node_get_sync_conns_recovered(node);
	uint32_t auths = fnode_get(&n, &n.auths);

	as_error err;
	as_socket sock;
	as_status status = as_node_get_connection(&err, node, NULL, as_socket_deadline(300), &sock,
		&ctx);
	uint32_t held = as_load_uint32(&pool->queue.total);
	uint32_t closed_held = as_node_get_sync_conns_closed(node);

	// The server answers the authentication that is waiting in the socket, and the next tend
	// drains the reply.
	fnode_set_mute(&n, false);
	bool answered = fnode_wait(&n, &n.auths, auths + 1, 3000);
	as_sleep(50);
	uint32_t tends = tend_count(cluster);
	tend(cluster);
	bool ran = tend_count(cluster) > tends;
	uint32_t total_after = as_load_uint32(&pool->queue.total);
	uint32_t closed_after = as_node_get_sync_conns_closed(node);
	uint32_t recovered_after = as_node_get_sync_conns_recovered(node);

	// The recovered socket is in the pool, so it is closed once and frees the slot once.
	as_socket pooled;
	as_status pooled_status = as_node_get_connection(&err, node, NULL, as_socket_deadline(300),
		&pooled, NULL);
	uint32_t closed_pooled = as_node_get_sync_conns_closed(node);

	if (pooled_status == AEROSPIKE_OK) {
		as_node_close_connection(node, &pooled, pooled.pool);
	}
	uint32_t total_end = as_load_uint32(&pool->queue.total);
	uint32_t closed_end = as_node_get_sync_conns_closed(node);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_ERR_TIMEOUT);
	assert_true(ctx.in_recovery);
	assert_int_eq(held, total + 1);
	assert_int_eq(closed_held, closed);
	assert_true(answered);
	assert_true(ran);
	assert_int_eq(recovered_after, recovered + 1);
	assert_int_eq(closed_after, closed);
	assert_int_eq(total_after, total + 1);
	assert_int_eq(pooled_status, AEROSPIKE_OK);
	assert_int_eq(closed_pooled, closed);
	assert_int_eq(total_end, total);
	assert_int_eq(closed_end, closed + 1);
}

// The peer path matches only a failing node off loopback, so the node is on a non-loopback
// address and the hostname's addresses are loopback ones.
static bool
move_peer_listed(move_env* env, fnode* a1, fnode* a2, fnode* b, const char* local,
	const char* hostname)
{
	if (!start_on(b, MOVE_OTHER, FIRST)) {
		return false;
	}

	// X joins by its IP literal, and B lists it by hostname. B owns every partition, so it is
	// kept while the failing X does not list it.
	set_peers(a1, "[[%s,,[%s:%u]]]", MOVE_OTHER, FIRST, b->port);
	set_peers(a2, "[[%s,,[%s:%u]]]", MOVE_OTHER, FIRST, b->port);
	set_peers(b, "[[%s,,[%s:%u]]]", MOVE_NODE, hostname, a1->port);
	fnode_set_partitions(b, true);
	return move_connect(env, local, a1->port, 1000);
}

TEST(nodes_move_loopback_peer_match_no_move,
	"U-16 loopbackPeerMatchDoesNotMove: a node matched to a hostname only through loopback addresses never moves")
{
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, a1, fnode_stop);
	DISCOVERY_SCOPED(fnode, a2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair_on(&a1, &a2, MOVE_NODE, local, SECOND));
	char hostname[64];
	stagger_hostname(hostname, "loopback", SECOND, THIRD);
	assert_true(move_peer_listed(&env, &a1, &a2, &b, local, hostname));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &a1));
	assert_null(node->hostname);

	fail_node(&a1);
	log_count_start("Move node");
	bool kept = true;

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS + 1; i++) {
		fnode_bump_peers_generation(&b);
		kept = tends_keep(cluster, node, 1) && kept;
	}
	uint32_t moves = log_count_stop();
	bool named = node->hostname && strcmp(node->hostname, hostname) == 0;
	bool resolved = node->hostname_resolved;
	as_node_release(node);

	assert_true(kept);
	assert_that(named, "the peer path did not set the hostname");
	assert_false(resolved);
	assert_int_eq(fnode_get(&a2, &a2.accepts), 0);
	assert_int_eq(moves, 0);
}

TEST(nodes_move_loopback_before_address_moves,
	"U-16 loopbackBeforeAddressMoves: a hostname that resolves to a loopback address before the node's address still moves the node")
{
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, a1, fnode_stop);
	DISCOVERY_SCOPED(fnode, a2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair_on(&a1, &a2, MOVE_NODE, local, SECOND));
	char hostname[64];
	stagger_hostname(hostname, "loopback-first", SECOND, local);
	assert_true(move_peer_listed(&env, &a1, &a2, &b, local, hostname));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &a1));

	fail_node(&a1);
	char expected[256];
	move_message(expected, sizeof(expected), hostname, &a1, &a2);
	log_count_start(expected);
	bool ok = true;

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS; i++) {
		fnode_bump_peers_generation(&b);
		ok = tend(cluster) == AEROSPIKE_OK && ok;
	}
	uint32_t moves = log_count_stop();

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_a2 = node_at(moved, &a2);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(node);

	assert_true(ok);
	assert_true(at_a2);
	assert_int_eq(moves, 1);
}

// Load balancer detection skips a seed on loopback, so the seed is on a non-loopback address.
TEST(nodes_move_load_balancer_seed_no_move,
	"U-16 loadBalancerSeedDoesNotMove: a seed node whose address load balancer detection replaced never moves")
{
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, lb, fnode_stop);
	DISCOVERY_SCOPED(fnode, real, fnode_stop);
	assert_true(move_pair_on(&lb, &real, MOVE_NODE, local, THIRD));
	char service[64];
	fnode_set_service_std(&lb, fnode_addr(&real, service, sizeof(service)));
	char hostname[64];
	stagger_hostname(hostname, "lb", local, SECOND);
	assert_true(move_connect(&env, hostname, lb.port, 1000));

	as_cluster* cluster = env.client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &real));
	assert_true(node->hostname && strcmp(node->hostname, hostname) == 0);
	assert_false(node->hostname_resolved);

	uint32_t lb_accepts = fnode_get(&lb, &lb.accepts);
	fail_node(&real);
	log_count_start("Move node");
	bool kept = tends_keep(cluster, node, AS_NODE_MOVE_FAILED_TENDS + 1);
	uint32_t moves = log_count_stop();
	as_node_release(node);

	assert_true(kept);
	assert_int_eq(fnode_get(&lb, &lb.accepts), lb_accepts);
	assert_int_eq(moves, 0);
}

// X on hostname at port and B, a live node that X lists and that owns every partition. B lists X
// while the client connects, because the client takes the partitions of a node only when it
// lists a peer, and lists nobody afterwards. Once X fails, no live node lists it and B is kept.
static bool
move_unlisted_connect(
	move_env* env, fnode* x1, fnode* x2, fnode* b, const char* hostname, uint16_t port
	)
{
	uint16_t port_b = free_port();

	if (port_b == 0 || !start_named(b, MOVE_OTHER, FIRST, port_b)) {
		return false;
	}
	set_peers(x1, "[[%s,,[%s:%u]]]", MOVE_OTHER, FIRST, port_b);
	set_peers(x2, "[[%s,,[%s:%u]]]", MOVE_OTHER, FIRST, port_b);
	set_peers(b, "[[%s,,[%s:%u]]]", MOVE_NODE, hostname, port);
	fnode_set_partitions(b, true);

	if (!move_connect(env, hostname, port, 1000)) {
		return false;
	}
	set_peers(b, "[]");
	fnode_bump_peers_generation(b);
	return true;
}

TEST(nodes_move_unlisted_kept_then_moves,
	"U-16 unlistedNodeMovesBeforeRemoval: an unlisted failing node with another address is kept until its third failed tend, then moves")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port));
	char hostname[64];
	stagger_hostname(hostname, "unlisted", FIRST, SECOND);
	assert_true(move_unlisted_connect(&env, &x1, &x2, &b, hostname, port));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	as_node* bn = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(node, &x1));
	assert_true(node_at(bn, &b));
	assert_true(node->hostname && node->hostname_resolved);

	fail_node(&x1);
	uint32_t x2_accepts = fnode_get(&x2, &x2.accepts);
	bool kept[AS_NODE_MOVE_FAILED_TENDS - 1];
	bool b_kept[AS_NODE_MOVE_FAILED_TENDS - 1];
	uint32_t sizes[AS_NODE_MOVE_FAILED_TENDS - 1];
	uint32_t moves[AS_NODE_MOVE_FAILED_TENDS - 1];
	uint32_t x2_tried[AS_NODE_MOVE_FAILED_TENDS - 1];

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		log_count_start("Move node");
		kept[i] = tends_keep(cluster, node, 1);
		moves[i] = log_count_stop();
		sizes[i] = node_count(cluster);
		b_kept[i] = holds_name(cluster, bn) && as_node_is_active(bn);
		x2_tried[i] = fnode_get(&x2, &x2.accepts) - x2_accepts;
	}

	char expected[256];
	move_message(expected, sizeof(expected), hostname, &x1, &x2);
	log_count_start(expected);
	as_status status = tend(cluster);
	uint32_t third_moves = log_count_stop();

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_x2 = node_at(moved, &x2);
	bool old_active = as_node_is_active(node);
	bool b_same = holds_name(cluster, bn) && as_node_is_active(bn);
	uint32_t size = node_count(cluster);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(bn);
	as_node_release(node);

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		assert_that(kept[i], "tend %d removed or replaced node X", i + 1);
		assert_that(b_kept[i], "tend %d removed node B", i + 1);
		assert_that(sizes[i] == 2, "tend %d left %u nodes", i + 1, sizes[i]);
		assert_that(moves[i] == 0, "tend %d moved a node", i + 1);
		assert_that(x2_tried[i] == 0, "tend %d connected to the other address", i + 1);
	}
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(third_moves, 1);
	assert_true(at_x2);
	assert_false(old_active);
	assert_true(b_same);
	assert_int_eq(size, 2);
	assert_one_node_per_name(cluster);
}

TEST(nodes_move_unlisted_removed_when_candidates_exhausted,
	"U-16 unlistedNodeRemovedOnceCandidatesExhausted: an unlisted failing node whose every other address fails is removed once it has tried them all")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port));
	fnode_set_reject(&x2, true);

	// Nothing listens on the third address. The third tend tries it, the fourth tries the
	// second address.
	char hostname[64];
	stagger_hostname(hostname, "exhaust", FIRST, THIRD, SECOND);
	assert_true(move_unlisted_connect(&env, &x1, &x2, &b, hostname, port));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	as_node* bn = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(node, &x1));
	assert_true(node_at(bn, &b));

	fail_node(&x1);
	bool kept[AS_NODE_MOVE_FAILED_TENDS];
	uint32_t sizes[AS_NODE_MOVE_FAILED_TENDS];
	uint32_t tries[AS_NODE_MOVE_FAILED_TENDS];

	log_count_start("Move node");

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS; i++) {
		kept[i] = tends_keep(cluster, node, 1);
		sizes[i] = node_count(cluster);
		tries[i] = node->move_tries;
	}
	uint32_t moves_kept = log_count_stop();
	uint32_t rejects_kept = fnode_get(&x2, &x2.rejects);

	as_status status = tend(cluster);
	uint32_t tries_removed = node->move_tries;
	as_node* gone = get_node(cluster, MOVE_NODE);
	bool x_gone = gone == NULL;
	bool x_old_active = as_node_is_active(node);
	bool b_kept = holds_name(cluster, bn) && as_node_is_active(bn);
	uint32_t size = node_count(cluster);
	uint32_t rejects = fnode_get(&x2, &x2.rejects);

	if (gone) {
		as_node_release(gone);
	}
	log_count_start("Move node");
	as_status after_status = tend(cluster);
	uint32_t moves_after = log_count_stop();
	uint32_t size_after = node_count(cluster);
	as_node_release(bn);
	as_node_release(node);

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS; i++) {
		uint32_t expected = i + 1 < AS_NODE_MOVE_FAILED_TENDS ? 0 : 1;
		assert_that(kept[i], "tend %d removed or replaced node X", i + 1);
		assert_that(sizes[i] == 2, "tend %d left %u nodes", i + 1, sizes[i]);
		assert_that(tries[i] == expected, "tend %d left %u move tries", i + 1, tries[i]);
	}
	assert_int_eq(moves_kept, 0);
	assert_int_eq(rejects_kept, 0);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(tries_removed, 2);
	assert_true(x_gone);
	assert_false(x_old_active);
	assert_true(b_kept);
	assert_int_eq(size, 1);
	assert_that(rejects >= 1, "the fourth tend did not try the second address");
	assert_int_eq(after_status, AEROSPIKE_OK);
	assert_int_eq(moves_after, 0);
	assert_int_eq(size_after, 1);
}

TEST(nodes_move_single_address_unlisted_kept_then_moves,
	"U-16 singleAddressUnlistedNodeMovesBeforeRemoval: an unlisted failing node whose hostname resolves to one different address is kept until its third failed tend, then moves")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port));
	char hostname[64];
	stagger_hostname(hostname, "single-unlisted", FIRST);
	assert_true(move_unlisted_connect(&env, &x1, &x2, &b, hostname, port));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	as_node* bn = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(node, &x1));
	assert_true(node_at(bn, &b));
	assert_true(node->hostname && node->hostname_resolved);

	fail_node(&x1);
	resolver_register(hostname, SECOND, NULL);
	uint32_t x2_accepts = fnode_get(&x2, &x2.accepts);
	bool kept[AS_NODE_MOVE_FAILED_TENDS - 1];
	bool b_kept[AS_NODE_MOVE_FAILED_TENDS - 1];
	uint32_t sizes[AS_NODE_MOVE_FAILED_TENDS - 1];
	uint32_t moves[AS_NODE_MOVE_FAILED_TENDS - 1];
	uint32_t x2_tried[AS_NODE_MOVE_FAILED_TENDS - 1];

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		log_count_start("Move node");
		kept[i] = tends_keep(cluster, node, 1);
		moves[i] = log_count_stop();
		sizes[i] = node_count(cluster);
		b_kept[i] = holds_name(cluster, bn) && as_node_is_active(bn);
		x2_tried[i] = fnode_get(&x2, &x2.accepts) - x2_accepts;
	}

	char expected[256];
	move_message(expected, sizeof(expected), hostname, &x1, &x2);
	log_count_start(expected);
	as_status status = tend(cluster);
	uint32_t third_moves = log_count_stop();

	as_node* moved = get_node(cluster, MOVE_NODE);
	bool at_x2 = node_at(moved, &x2);
	bool old_active = as_node_is_active(node);
	bool b_same = holds_name(cluster, bn) && as_node_is_active(bn);
	uint32_t size = node_count(cluster);

	if (moved) {
		as_node_release(moved);
	}
	as_node_release(bn);
	as_node_release(node);

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		assert_that(kept[i], "tend %d removed or replaced node X", i + 1);
		assert_that(b_kept[i], "tend %d removed node B", i + 1);
		assert_that(sizes[i] == 2, "tend %d left %u nodes", i + 1, sizes[i]);
		assert_that(moves[i] == 0, "tend %d moved a node", i + 1);
		assert_that(x2_tried[i] == 0, "tend %d connected to the other address", i + 1);
	}
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(third_moves, 1);
	assert_true(at_x2);
	assert_false(old_active);
	assert_true(b_same);
	assert_int_eq(size, 2);
	assert_one_node_per_name(cluster);
}

TEST(nodes_move_single_address_unlisted_removed_when_candidate_fails,
	"U-16 singleAddressUnlistedNodeRemovedWhenCandidateFails: an unlisted failing node whose one other address fails is kept until its third failed tend, tries it once and is removed")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port));
	fnode_set_reject(&x2, true);
	char hostname[64];
	stagger_hostname(hostname, "single-exhaust", FIRST);
	assert_true(move_unlisted_connect(&env, &x1, &x2, &b, hostname, port));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	as_node* bn = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(node, &x1));
	assert_true(node_at(bn, &b));

	fail_node(&x1);
	resolver_register(hostname, SECOND, NULL);
	bool kept[AS_NODE_MOVE_FAILED_TENDS - 1];
	uint32_t sizes[AS_NODE_MOVE_FAILED_TENDS - 1];
	uint32_t tries[AS_NODE_MOVE_FAILED_TENDS - 1];

	log_count_start("Move node");

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		kept[i] = tends_keep(cluster, node, 1);
		sizes[i] = node_count(cluster);
		tries[i] = node->move_tries;
	}
	uint32_t rejects_kept = fnode_get(&x2, &x2.rejects);

	as_status status = tend(cluster);
	uint32_t tries_removed = node->move_tries;
	as_node* gone = get_node(cluster, MOVE_NODE);
	bool x_gone = gone == NULL;
	bool x_old_active = as_node_is_active(node);
	bool b_kept = holds_name(cluster, bn) && as_node_is_active(bn);
	uint32_t size = node_count(cluster);
	uint32_t rejects = fnode_get(&x2, &x2.rejects);

	if (gone) {
		as_node_release(gone);
	}
	as_status after_status = tend(cluster);
	uint32_t moves = log_count_stop();
	uint32_t size_after = node_count(cluster);
	uint32_t rejects_after = fnode_get(&x2, &x2.rejects);
	as_node_release(bn);
	as_node_release(node);

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS - 1; i++) {
		assert_that(kept[i], "tend %d removed or replaced node X", i + 1);
		assert_that(sizes[i] == 2, "tend %d left %u nodes", i + 1, sizes[i]);
		assert_that(tries[i] == 0, "tend %d left %u move tries", i + 1, tries[i]);
	}
	assert_int_eq(rejects_kept, 0);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(tries_removed, 1);
	assert_true(x_gone);
	assert_false(x_old_active);
	assert_true(b_kept);
	assert_int_eq(size, 1);
	assert_that(rejects >= 1, "the third tend did not try the other address");
	assert_int_eq(after_status, AEROSPIKE_OK);
	assert_int_eq(moves, 0);
	assert_int_eq(size_after, 1);
	assert_int_eq(rejects_after, rejects);
}

TEST(nodes_move_single_address_unlisted_own_removed,
	"U-16 singleOwnAddressUnlistedNodeRemoved: an unlisted failing node whose hostname resolves only to its own address is removed in the first tend that no node lists it")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port));
	char hostname[64];
	stagger_hostname(hostname, "single-own", FIRST);
	assert_true(move_unlisted_connect(&env, &x1, &x2, &b, hostname, port));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	as_node* bn = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(node, &x1));
	assert_true(node_at(bn, &b));

	fail_node(&x1);
	uint32_t x2_accepts = fnode_get(&x2, &x2.accepts);
	log_count_start("Move node");
	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();
	as_node* gone = get_node(cluster, MOVE_NODE);
	bool x_gone = gone == NULL;
	bool x_old_active = as_node_is_active(node);
	bool b_kept = holds_name(cluster, bn) && as_node_is_active(bn);
	uint32_t size = node_count(cluster);
	uint32_t tries = node->move_tries;

	if (gone) {
		as_node_release(gone);
	}
	as_node_release(bn);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(x_gone);
	assert_false(x_old_active);
	assert_true(b_kept);
	assert_int_eq(size, 1);
	assert_int_eq(moves, 0);
	assert_int_eq(fnode_get(&x2, &x2.accepts), x2_accepts);
	assert_int_eq(tries, 0);
}

TEST(nodes_move_unlisted_unresolved_removed,
	"U-16 unresolvedUnlistedNodeRemoved: an unlisted failing node whose address is not one of its hostname's addresses is removed in the first tend that no node lists it")
{
	char local[32];

	if (!local_address(local, sizeof(local))) {
		info("skipped: no non-loopback IPv4 address");
		return;
	}

	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, a1, fnode_stop);
	DISCOVERY_SCOPED(fnode, a2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair_on(&a1, &a2, MOVE_NODE, local, SECOND));

	// Without the hostname_resolved check the hostname would have two other addresses.
	char hostname[64];
	stagger_hostname(hostname, "unresolved", SECOND, THIRD);
	assert_true(move_peer_listed(&env, &a1, &a2, &b, local, hostname));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	assert_true(node_at(node, &a1));

	// B still lists X, so X is kept, and the peer path names it with an unresolved hostname.
	fail_node(&a1);
	fnode_bump_peers_generation(&b);
	log_count_start("Move node");
	bool kept = tends_keep(cluster, node, 1);
	bool named = node->hostname && strcmp(node->hostname, hostname) == 0;
	bool resolved = node->hostname_resolved;
	uint32_t lookups = resolver_lookups(hostname);

	set_peers(&b, "[]");
	fnode_bump_peers_generation(&b);
	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();
	as_node* gone = get_node(cluster, MOVE_NODE);
	bool x_gone = gone == NULL;
	uint32_t size = node_count(cluster);
	uint32_t lookups_after = resolver_lookups(hostname);

	if (gone) {
		as_node_release(gone);
	}
	as_node_release(node);

	assert_true(kept);
	assert_that(named, "the peer path did not set the hostname");
	assert_false(resolved);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(x_gone);
	assert_int_eq(size, 1);
	assert_int_eq(moves, 0);
	assert_int_eq(lookups_after, lookups);
	assert_int_eq(fnode_get(&a2, &a2.accepts), 0);
}

TEST(nodes_move_unlisted_ip_literal_removed,
	"U-16 ipLiteralUnlistedNodeRemoved: an unlisted failing node seeded by an IP literal is removed in one tend, with no lookup")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port));
	assert_true(move_unlisted_connect(&env, &x1, &x2, &b, FIRST, port));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	as_node* bn = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(node, &x1));
	assert_null(node->hostname);
	uint32_t lookups = resolver_dns_lookups();

	fail_node(&x1);
	log_count_start("Move node");
	as_status status = tend(cluster);
	uint32_t moves = log_count_stop();
	as_node* gone = get_node(cluster, MOVE_NODE);
	bool x_gone = gone == NULL;
	bool b_kept = holds_name(cluster, bn) && as_node_is_active(bn);
	uint32_t size = node_count(cluster);

	if (gone) {
		as_node_release(gone);
	}
	as_node_release(bn);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(x_gone);
	assert_true(b_kept);
	assert_int_eq(size, 1);
	assert_int_eq(moves, 0);
	assert_int_eq(resolver_dns_lookups(), lookups);
	assert_int_eq(fnode_get(&x2, &x2.accepts), 0);
}

TEST(nodes_move_unlisted_peers_failure_removed,
	"U-16 peersFailureUnlistedNodeRemoved: an unlisted node that answers its refresh but fails its peers refresh is removed in that tend, with no lookup")
{
	move_setup(env, port);
	DISCOVERY_SCOPED(fnode, x1, fnode_stop);
	DISCOVERY_SCOPED(fnode, x2, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(move_pair(&x1, &x2, MOVE_NODE, MOVE_NODE, port));
	char hostname[64];
	stagger_hostname(hostname, "peers-fail", FIRST, SECOND);
	assert_true(move_unlisted_connect(&env, &x1, &x2, &b, hostname, port));

	as_cluster* cluster = env.client->cluster;
	assert_int_eq(node_count(cluster), 2);
	as_node* node = get_node(cluster, MOVE_NODE);
	as_node* bn = get_node(cluster, MOVE_OTHER);
	assert_true(node_at(node, &x1));
	assert_true(node->hostname && node->hostname_resolved);

	// X answers its refresh, so its tries are reset every tend, but its peers reply cannot be
	// parsed.
	fnode_set_peers(&x1, "x");
	fnode_bump_peers_generation(&x1);
	uint32_t lookups = resolver_lookups(hostname);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_start_many("peers refresh failed", "Move node", NULL);
	as_status status = tend(cluster);
	log_count_stop_many(counts);
	as_node* gone = get_node(cluster, MOVE_NODE);
	bool x_gone = gone == NULL;
	bool b_kept = holds_name(cluster, bn) && as_node_is_active(bn);
	uint32_t size = node_count(cluster);
	uint32_t failed_tends = node->failed_tends;

	if (gone) {
		as_node_release(gone);
	}
	as_node_release(bn);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_that(counts[0] >= 1, "the peers refresh of X did not fail");
	assert_int_eq(failed_tends, 0);
	assert_true(x_gone);
	assert_true(b_kept);
	assert_int_eq(size, 1);
	assert_int_eq(counts[1], 0);
	assert_int_eq(resolver_lookups(hostname), lookups);
	assert_int_eq(fnode_get(&x2, &x2.accepts), 0);
}

// Three nodes of one hostname on two servers each, listing each other. Only C owns partitions.
// The hostname resolves to the first address, an address where nothing listens and the second
// address.
static bool
move_cut_connect(
	move_env* env, fnode* first, fnode* second, uint16_t* ports, const char* hostname
	)
{
	const char* names[3] = {MOVE_NODE, MOVE_OTHER, "C"};

	for (int i = 0; i < 3; i++) {
		ports[i] = free_port();

		if (ports[i] == 0 || !move_pair(&first[i], &second[i], names[i], names[i], ports[i])) {
			return false;
		}
	}

	for (int i = 0; i < 3; i++) {
		int j = (i + 1) % 3;
		int k = (i + 2) % 3;
		char peers[240];
		snprintf(peers, sizeof(peers), "1,3000,[[%s,,[%s:%u]],[%s,,[%s:%u]]]", names[j],
			hostname, ports[j], names[k], hostname, ports[k]);
		fnode_set_peers(&first[i], peers);
		fnode_set_peers(&second[i], peers);
	}
	fnode_set_partitions(&first[2], true);
	fnode_set_partitions(&second[2], true);
	return move_connect(env, hostname, ports[0], 1000);
}

// Cut the first servers of X and B, and the second servers too when exhausted. C lists nobody
// from now on, so no live node lists X and B.
static void
move_cut(fnode* first, fnode* second, bool exhausted)
{
	if (exhausted) {
		fnode_set_reject(&second[0], true);
		fnode_set_reject(&second[1], true);
	}
	fail_node(&first[0]);
	fail_node(&first[1]);
	set_peers(&first[2], "[]");
	fnode_bump_peers_generation(&first[2]);
}

TEST(nodes_move_zone_cut_unlisted_move_before_removal,
	"U-16 zoneCutUnlistedNodesMove: nodes that C stops listing and whose first address is cut move to their second address in the fourth tend")
{
	move_setup_env(env);
	fnode first[3] __attribute__((cleanup(fnode_stop_three))) = {{0}};
	fnode second[3] __attribute__((cleanup(fnode_stop_three))) = {{0}};
	uint16_t ports[3];
	char hostname[64];
	stagger_hostname(hostname, "cut", FIRST, THIRD, SECOND);
	assert_true(move_cut_connect(&env, first, second, ports, hostname));

	as_cluster* cluster = env.client->cluster;
	const char* names[3] = {MOVE_NODE, MOVE_OTHER, "C"};
	as_node* nodes[3];
	assert_int_eq(node_count(cluster), 3);

	for (int i = 0; i < 3; i++) {
		nodes[i] = get_node(cluster, names[i]);
		assert_that(node_at(nodes[i], &first[i]), "node %s is not on its first address", names[i]);
	}
	move_cut(first, second, false);

	bool kept[AS_NODE_MOVE_FAILED_TENDS];
	uint32_t sizes[AS_NODE_MOVE_FAILED_TENDS];
	uint32_t moves[AS_NODE_MOVE_FAILED_TENDS];

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS; i++) {
		log_count_start("Move node");
		kept[i] = tend(cluster) == AEROSPIKE_OK && holds_name(cluster, nodes[0]) &&
			holds_name(cluster, nodes[1]) && holds_name(cluster, nodes[2]);
		moves[i] = log_count_stop();
		sizes[i] = node_count(cluster);
	}

	log_count_start("Move node");
	as_status status = tend(cluster);
	uint32_t fourth_moves = log_count_stop();
	uint32_t size = node_count(cluster);
	bool moved[3];
	bool same[3];
	bool at_second[3];
	bool old_active[3];

	for (int i = 0; i < 3; i++) {
		as_node* now = get_node(cluster, names[i]);
		same[i] = now == nodes[i];
		moved[i] = now && now != nodes[i];
		at_second[i] = node_at(now, &second[i]);
		old_active[i] = as_node_is_active(nodes[i]);

		if (now) {
			as_node_release(now);
		}
	}

	bool later_ok = true;
	uint32_t later_size = 0;

	for (int i = 0; i < 3; i++) {
		later_ok = tend(cluster) == AEROSPIKE_OK && later_ok;
		later_size = node_count(cluster);
		later_ok = later_size == 3 && later_ok;
	}
	bool settled[3];

	for (int i = 0; i < 2; i++) {
		as_node* now = get_node(cluster, names[i]);
		settled[i] = node_at(now, &second[i]) && now != nodes[i];

		if (now) {
			as_node_release(now);
		}
	}

	for (int i = 0; i < 3; i++) {
		as_node_release(nodes[i]);
	}

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS; i++) {
		assert_that(kept[i], "tend %d removed or replaced a node", i + 1);
		assert_that(sizes[i] == 3, "tend %d left %u nodes", i + 1, sizes[i]);
		assert_that(moves[i] == 0, "tend %d moved a node", i + 1);
	}
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(fourth_moves, 2);
	assert_int_eq(size, 3);

	for (int i = 0; i < 2; i++) {
		assert_that(moved[i] && at_second[i], "node %s did not move to its second address", names[i]);
		assert_false(old_active[i]);
		assert_that(settled[i], "node %s did not stay on its second address", names[i]);
	}
	assert_true(same[2]);
	assert_false(at_second[2]);
	assert_true(old_active[2]);
	assert_true(later_ok);
	assert_one_node_per_name(cluster);
}

TEST(nodes_move_zone_cut_removed_when_exhausted,
	"U-16 zoneCutUnlistedNodesRemovedWhenExhausted: nodes that C stops listing and whose every address is cut are removed in the fourth tend")
{
	move_setup_env(env);
	fnode first[3] __attribute__((cleanup(fnode_stop_three))) = {{0}};
	fnode second[3] __attribute__((cleanup(fnode_stop_three))) = {{0}};
	uint16_t ports[3];
	char hostname[64];
	stagger_hostname(hostname, "cut-all", FIRST, THIRD, SECOND);
	assert_true(move_cut_connect(&env, first, second, ports, hostname));

	as_cluster* cluster = env.client->cluster;
	const char* names[3] = {MOVE_NODE, MOVE_OTHER, "C"};
	as_node* nodes[3];
	assert_int_eq(node_count(cluster), 3);

	for (int i = 0; i < 3; i++) {
		nodes[i] = get_node(cluster, names[i]);
		assert_that(node_at(nodes[i], &first[i]), "node %s is not on its first address", names[i]);
	}
	move_cut(first, second, true);

	bool kept[AS_NODE_MOVE_FAILED_TENDS];
	uint32_t sizes[AS_NODE_MOVE_FAILED_TENDS];

	log_count_start("Move node");

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS; i++) {
		kept[i] = tend(cluster) == AEROSPIKE_OK && holds_name(cluster, nodes[0]) &&
			holds_name(cluster, nodes[1]) && holds_name(cluster, nodes[2]);
		sizes[i] = node_count(cluster);
	}
	uint32_t moves_kept = log_count_stop();

	log_count_start("Move node");
	as_status status = tend(cluster);
	uint32_t fourth_moves = log_count_stop();
	uint32_t size = node_count(cluster);
	bool gone[2];

	for (int i = 0; i < 2; i++) {
		as_node* now = get_node(cluster, names[i]);
		gone[i] = now == NULL;

		if (now) {
			as_node_release(now);
		}
	}
	bool c_kept = holds_name(cluster, nodes[2]) && as_node_is_active(nodes[2]);
	bool later_ok = true;
	uint32_t later_size = 0;

	for (int i = 0; i < 2; i++) {
		later_ok = tend(cluster) == AEROSPIKE_OK && later_ok;
		later_size = node_count(cluster);
		later_ok = later_size == 1 && later_ok;
	}

	for (int i = 0; i < 3; i++) {
		as_node_release(nodes[i]);
	}

	for (int i = 0; i < AS_NODE_MOVE_FAILED_TENDS; i++) {
		assert_that(kept[i], "tend %d removed or replaced a node", i + 1);
		assert_that(sizes[i] == 3, "tend %d left %u nodes", i + 1, sizes[i]);
	}
	assert_int_eq(moves_kept, 0);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(gone[0]);
	assert_true(gone[1]);
	assert_true(c_kept);
	assert_int_eq(size, 1);
	assert_int_eq(fourth_moves, 0);
	assert_true(later_ok);
}

//---------------------------------
// Tests: init error when no seed connects
//---------------------------------

#define SEEDS_MANY 40

static void
seeds_config(as_config* config)
{
	as_config_init(config);
	config->tender_interval = NODES_TEND_INTERVAL;
	config->conn_timeout_ms = 1000;
	config->fail_if_not_connected = true;
	resolver_install();
}

// Does s end with suffix?
static bool
ends_with(const char* s, const char* suffix)
{
	size_t len = strlen(s);
	size_t size = strlen(suffix);
	return len >= size && strcmp(s + len - size, suffix) == 0;
}

static uint32_t
occurrences(const char* s, const char* needle)
{
	uint32_t count = 0;

	for (const char* p = strstr(s, needle); p; p = strstr(p + 1, needle)) {
		count++;
	}
	return count;
}

TEST(nodes_seeds_failed_lists_each,
	"init with no reachable seed fails with each seed and its error, and a skipped seed with none")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	as_config config;
	seeds_config(&config);
	as_config_add_host(&config, FIRST, port);
	as_config_add_host(&config, SECOND, port);

	// ip_map points the third seed at the first, which is a known invalid host by then, so it is
	// skipped.
	as_config_add_host(&config, "10.255.0.1", port);
	as_addr_map map = {.orig = "10.255.0.1", .alt = FIRST};
	config.ip_map = &map;
	config.ip_map_size = 1;
	as_error err;
	as_status status = connect_error(&config, &err);
	resolver_remove();
	info("%d %s", status, err.message);

	char first[96];
	snprintf(first, sizeof(first), "Failed to connect to [3] host(s): %s %u ", FIRST, port);
	char second[64];
	snprintf(second, sizeof(second), "; %s %u ", SECOND, port);
	char skipped[64];
	snprintf(skipped, sizeof(skipped), "; %s %u", FIRST, port);
	const char* second_at = strstr(err.message, second);

	assert_int_ne(status, AEROSPIKE_OK);
	assert_that(strncmp(err.message, first, strlen(first)) == 0, "%s", err.message);
	assert_that(err.message[strlen(first)] != ';', "no error for the first seed: %s", err.message);
	assert_that(second_at && second_at[strlen(second)] != ';', "%s", err.message);
	assert_that(ends_with(err.message, skipped), "%s", err.message);
}

TEST(nodes_seeds_failed_cut_to_fit,
	"init with more failed seeds than the error holds lists those that fit and counts the rest")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	as_config config;
	seeds_config(&config);

	for (uint32_t i = 0; i < SEEDS_MANY; i++) {
		char ip[INET_ADDRSTRLEN];
		snprintf(ip, sizeof(ip), "127.0.1.%u", i + 1);
		as_config_add_host(&config, ip, port);
	}
	as_error err;
	as_status status = connect_error(&config, &err);
	resolver_remove();
	info("%d %s", status, err.message);

	char first[96];
	snprintf(first, sizeof(first), "Failed to connect to [%u] host(s): 127.0.1.1 %u ", SEEDS_MANY,
		port);
	const char* tail = NULL;

	for (const char* p = strstr(err.message, "; and "); p; p = strstr(p + 1, "; and ")) {
		tail = p;
	}

	unsigned int more = 0;
	uint32_t listed = 1 + occurrences(err.message, "; 127.0.1.");

	assert_int_ne(status, AEROSPIKE_OK);
	assert_that(strncmp(err.message, first, strlen(first)) == 0, "%s", err.message);
	assert_that(strlen(err.message) < AS_ERROR_MESSAGE_MAX_SIZE, "%s", err.message);
	assert_that(tail && sscanf(tail, "; and %u more", &more) == 1 && ends_with(err.message, " more"),
		"%s", err.message);
	assert_that(more > 0 && listed + more == SEEDS_MANY, "%u listed and %u more: %s", listed, more,
		err.message);
}

TEST(nodes_seeds_failed_alternate_missing,
	"init returns the alternate-missing error of a seed, not the list of failed seeds")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	assert_true(start_named(&x, "X", SECOND, port));
	fnode_set_empty_alt(&x, true);
	as_config config;
	seeds_config(&config);
	config.use_services_alternate = true;
	as_config_add_host(&config, FIRST, port);
	as_config_add_host(&config, SECOND, port);
	as_error err;
	char rejected[128];
	snprintf(rejected, sizeof(rejected), "Seed %s %u failed:", SECOND, port);
	uint32_t counts[LOG_COUNT_MAX];
	char skipped[128];
	snprintf(skipped, sizeof(skipped), "Failed to connect to seed %s %u", SECOND, port);
	log_count_start_many(rejected, skipped, NULL);
	as_status status = connect_error(&config, &err);
	log_count_stop_many(counts);
	resolver_remove();
	info("%d %s", status, err.message);

	assert_int_eq(status, AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING);
	assert_int_eq(counts[0], 1);
	assert_int_eq(counts[1], 0);
	assert_that(strstr(err.message, "Node X ") && strstr(err.message, "no alternate-access-address") &&
		strstr(err.message, "use_services_alternate (useServicesAlternate) is true"), "%s", err.message);
	assert_that(! strstr(err.message, "Failed to connect to ["), "%s", err.message);
}

TEST(nodes_seeds_failed_lookup_listed,
	"init lists a seed whose name does not resolve with its lookup error")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	as_config config;
	seeds_config(&config);
	char hostname[64];
	stagger_hostname(hostname, "no-address", NULL);
	as_config_add_host(&config, hostname, port);
	as_config_add_host(&config, FIRST, port);
	as_error err;
	as_status status = connect_error(&config, &err);
	resolver_remove();
	info("%d %s", status, err.message);

	char first[256];
	snprintf(first, sizeof(first), "Failed to connect to [2] host(s): %s %u Invalid hostname %s: ",
		hostname, port, hostname);
	char second[64];
	snprintf(second, sizeof(second), "; %s %u ", FIRST, port);

	assert_int_ne(status, AEROSPIKE_OK);
	assert_that(strncmp(err.message, first, strlen(first)) == 0, "%s", err.message);
	assert_that(strstr(err.message, second), "%s", err.message);
}

TEST(nodes_seeds_strict_miss_per_host,
	"FR-44 a strict seed host whose addresses all miss is logged once, and one with a mapped address is used with no warning")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, y, fnode_stop);
	assert_true(start_named(&x, "X", FIRST, port));
	assert_true(start_named(&y, "Y", SECOND, port));
	fnode_set_service_std(&x, "10.9.9.9:1");
	fnode_set_service_std(&y, "10.9.9.8:1");

	char y_addr[64];
	fnode_addr(&y, y_addr, sizeof(y_addr));
	as_addr_map entries[] = {{y_addr, y_addr}};

	for (int mapped = 0; mapped <= 1; mapped++) {
		if (mapped) {
			fnode_set_service_std(&y, y_addr);
		}

		as_config config;
		seeds_config(&config);
		char hostname[64];
		stagger_hostname(hostname, "strict", FIRST, SECOND);
		as_config_add_host(&config, hostname, port);
		config.translation.on_miss = AS_TRANSLATION_STRICT;
		as_error err;
		assert_int_eq(as_config_set_port_map_translator(&config, entries, 1, &err), AEROSPIKE_OK);

		char rejected[128];
		snprintf(rejected, sizeof(rejected), "Seed %s %u failed:", hostname, port);
		uint32_t x_requests = fnode_get(&x, &x.requests);
		uint32_t y_requests = fnode_get(&y, &y.requests);
		uint32_t counts[LOG_COUNT_MAX];
		log_count_start_many(rejected, "Failed to connect to seed", NULL);
		as_status status = connect_error(&config, &err);
		log_count_stop_many(counts);
		resolver_remove();
		info("%d %s", status, err.message);

		assert_that(fnode_get(&x, &x.requests) > x_requests, "X was not tried");
		assert_that(fnode_get(&y, &y.requests) > y_requests, "Y was not tried");
		assert_int_eq(counts[1], 0);

		if (mapped) {
			assert_int_eq(status, AEROSPIKE_OK);
			assert_int_eq(counts[0], 0);
		}
		else {
			assert_int_eq(status, AEROSPIKE_ERR_TRANSLATION_MISS);
			assert_that(strstr(err.message, "node X") && strstr(err.message, "10.9.9.9:1"), "%s",
				err.message);
			assert_int_eq(counts[0], 1);
		}
	}
}

//---------------------------------
// Tests: seeds with several addresses (U-17)
//---------------------------------

typedef struct {
	as_status status;
	as_error err;
	aerospike* client;
	uint64_t lookup_us;
	int64_t elapsed_ms;
	uint32_t lookups;
} seed_result;

// Milliseconds from the first lookup of the seed to us, or -1 when either is missing. Timed from
// the lookup: client creation before it is slow under valgrind.
static int64_t
seed_since_lookup_ms(const seed_result* r, uint64_t us)
{
	return r->lookup_us && us ? ((int64_t)us - (int64_t)r->lookup_us) / 1000 : -1;
}

// Connect a client to config, whose seed is hostname, and time it from the first lookup of
// hostname. The client stays open, or is NULL when the connect failed.
static void
seed_connect(as_config* config, const char* hostname, seed_result* r)
{
	r->client = aerospike_new(config);
	r->status = aerospike_connect(r->client, &r->err);
	uint64_t end_us = cf_getus();
	r->lookups = resolver_lookups(hostname);
	r->lookup_us = resolver_first_lookup_us(hostname);
	r->elapsed_ms = seed_since_lookup_ms(r, end_us);
	resolver_remove();

	if (r->status != AEROSPIKE_OK) {
		nodes_close(r->client);
		r->client = NULL;
	}
}

// Seed x named name at ip and port, which lists the live node B at FIRST. A node without peers is
// an orphan, and the remaining addresses of its host are tried too.
static bool
seed_with_peer(fnode* x, fnode* b, const char* name, const char* ip, uint16_t port)
{
	uint16_t port_b = free_port();

	if (port_b == 0 || !start_named(x, name, ip, port) || !start_named(b, "B", FIRST, port_b)) {
		return false;
	}
	fnode_set_partitions(x, true);
	set_peers(x, "[[B,,[%s:%u]]]", FIRST, port_b);
	return true;
}

// Connect a seed host of n addresses: seed X at FIRST and port at index at, and silent addresses
// elsewhere. Return when its connect to X started, in milliseconds from the seed lookup, or -1.
static int64_t
seed_silent_start_ms(uint16_t port, uint32_t n, uint32_t at)
{
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);

	if (!seed_with_peer(&x, &b, "X", FIRST, port)) {
		return -1;
	}

	// A seed has no tend interval cap, so the connects outlast a tend interval of 1000 ms.
	as_config config;
	seeds_config(&config);
	config.tender_interval = 1000;
	char hostname[64];
	silent_hostname(hostname, sizeof(hostname), "seed-silent", n, FIRST, at);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);

	if (r.status != AEROSPIKE_OK) {
		info("%d %s", r.status, r.err.message);
	}
	int64_t started = r.status == AEROSPIKE_OK ?
		seed_since_lookup_ms(&r, fnode_first_accept_us(&x)) : -1;

	if (r.client) {
		nodes_close(r.client);
	}
	return started;
}

TEST(nodes_seed_stagger_hung_first_address,
	"U-17 a seed whose first address hangs starts the second after the stagger delay, the connect timeout divided by the addresses")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_hung(&silent, SECOND, port);
	assert_true(seed_with_peer(&x, &b, "X", FIRST, port));

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 800;
	char hostname[64];
	stagger_hostname(hostname, "seed-hung", SECOND, FIRST);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	int64_t started = r.status == AEROSPIKE_OK ?
		seed_since_lookup_ms(&r, fnode_first_accept_us(&x)) : -1;
	uint32_t size = r.status == AEROSPIKE_OK ? node_count(r.client->cluster) : 0;
	as_node* node = r.status == AEROSPIKE_OK ? get_node(r.client->cluster, "X") : NULL;
	bool at_x = node_at(node, &x);

	if (node) {
		as_node_release(node);
	}

	if (r.client) {
		nodes_close(r.client);
	}

	// The first connect would have taken the whole 800 ms before the second started.
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(started >= 400 && started < 400 + STAGGER_MARGIN,
		"second address started at %lld ms", (long long)started);
	assert_that(r.elapsed_ms < 400 + STAGGER_MARGIN, "connect took %lld ms",
		(long long)r.elapsed_ms);
	assert_int_eq(size, 2);
	assert_true(at_x);
}

TEST(nodes_seed_stagger_refused_first_address,
	"U-17 a seed whose first address refuses starts the second at once")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(seed_with_peer(&x, &b, "X", SECOND, port));

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 1000;
	char hostname[64];
	stagger_hostname(hostname, "seed-refused", FIRST, SECOND);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	int64_t started = r.status == AEROSPIKE_OK ?
		seed_since_lookup_ms(&r, fnode_first_accept_us(&x)) : -1;
	as_node* node = r.status == AEROSPIKE_OK ? get_node(r.client->cluster, "X") : NULL;
	bool at_x = node_at(node, &x);

	if (node) {
		as_node_release(node);
	}

	if (r.client) {
		nodes_close(r.client);
	}

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(started >= 0 && started < STAGGER_DELAY / 2, "second address started at %lld ms",
		(long long)started);
	assert_true(at_x);
}

TEST(nodes_seed_stagger_answering_first_one_connect,
	"U-17 a seed whose first address answers is validated on one connect, the second never starts")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	DISCOVERY_SCOPED(fnode, y, fnode_stop);
	assert_true(seed_with_peer(&x, &b, "X", FIRST, port));
	assert_true(start_named(&y, "Y", SECOND, port));

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 1000;
	char hostname[64];
	stagger_hostname(hostname, "seed-first", FIRST, SECOND);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	uint32_t x_accepts = fnode_get(&x, &x.accepts);
	uint32_t y_accepts = fnode_get(&y, &y.accepts);

	if (r.client) {
		nodes_close(r.client);
	}

	// The connect of the race is the one the node is validated on.
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_int_eq(x_accepts, 1);
	assert_int_eq(y_accepts, 0);
}

TEST(nodes_seed_stagger_single_address_as_before,
	"U-17 a seed with one address, or an IP literal, connects as before with no stagger")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(seed_with_peer(&x, &b, "X", FIRST, port));

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 600;
	char hostname[64];
	stagger_hostname(hostname, "seed-one", FIRST);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	uint32_t x_accepts = fnode_get(&x, &x.accepts);

	if (r.client) {
		nodes_close(r.client);
	}

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_int_eq(r.lookups, 1);
	assert_int_eq(x_accepts, 1);

	// A single hung address takes the connect timeout, with the error of a plain connect.
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_hung(&silent, SECOND, port);

	for (int literal = 0; literal <= 1; literal++) {
		seeds_config(&config);
		config.conn_timeout_ms = 600;

		if (literal) {
			// Registered only so that its lookup is timed.
			resolver_register(SECOND, SECOND, NULL);
			snprintf(hostname, sizeof(hostname), "%s", SECOND);
		}
		else {
			stagger_hostname(hostname, "seed-one-hung", SECOND);
		}
		as_config_add_host(&config, hostname, port);

		seed_connect(&config, hostname, &r);
		info("%d %s", r.status, r.err.message);

		assert_int_ne(r.status, AEROSPIKE_OK);
		assert_that(r.elapsed_ms >= 600 - 50 && r.elapsed_ms < 600 + STAGGER_MARGIN,
			"connect took %lld ms", (long long)r.elapsed_ms);
		assert_that(!strstr(r.err.message, "addresses with connect timeout"), "%s",
			r.err.message);
	}
}

TEST(nodes_seed_stagger_every_address_hung,
	"U-17 a seed whose addresses all hang gives each the full connect timeout, with no tend interval cap")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, hung1, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung2, fnode_stop);
	assert_hung(&hung1, SECOND, port);
	assert_hung(&hung2, THIRD, port);

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 1000;
	config.tender_interval = 300;
	char hostname[64];
	stagger_hostname(hostname, "seed-dead", SECOND, THIRD);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	info("%d %s", r.status, r.err.message);

	// The second address starts at 500 ms, after the tend interval of 300 ms, and ends at 1500 ms.
	// The old loop took 2000 ms.
	assert_int_eq(r.status, AEROSPIKE_ERR_CONNECTION);
	assert_that(r.elapsed_ms >= 500 + 1000 - 50 && r.elapsed_ms < 500 + 1000 + STAGGER_MARGIN,
		"connect took %lld ms", (long long)r.elapsed_ms);
	assert_that(strstr(r.err.message, "completed for 2 addresses with connect timeout 1000ms"),
		"%s", r.err.message);
	assert_that(!strstr(r.err.message, "tend interval"), "%s", r.err.message);
}

TEST(nodes_seed_stagger_validation_error_reported,
	"U-17 a seed whose connected address is rejected reports that error, not that no address connected")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_true(start_named(&x, "X", FIRST, port));
	fnode_set_empty_alt(&x, true);
	assert_hung(&silent, SECOND, port);

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 500;
	config.use_services_alternate = true;
	char hostname[64];
	stagger_hostname(hostname, "seed-reject", FIRST, SECOND);
	as_config_add_host(&config, hostname, port);

	char rejected[128];
	snprintf(rejected, sizeof(rejected), "Seed %s %u failed:", hostname, port);
	uint32_t counts[LOG_COUNT_MAX];
	log_count_start_many(rejected, "Failed to connect to seed", NULL);

	seed_result r;
	seed_connect(&config, hostname, &r);
	log_count_stop_many(counts);
	info("%d %s", r.status, r.err.message);

	// The hung address is tried after the rejection and ends at its connect timeout.
	assert_int_eq(r.status, AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"connect took %lld ms", (long long)r.elapsed_ms);
	assert_that(strstr(r.err.message, "no alternate-access-address"), "%s", r.err.message);
	assert_that(!strstr(r.err.message, "addresses with connect timeout"), "%s", r.err.message);
	assert_int_eq(counts[0], 1);
	assert_int_eq(counts[1], 0);
}

TEST(nodes_seed_stagger_orphan_then_remaining,
	"U-17 a seed address without peers is dropped when the next address has some")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, orphan, fnode_stop);
	DISCOVERY_SCOPED(fnode, y, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(start_named(&orphan, "X", FIRST, port));
	assert_true(seed_with_peer(&y, &b, "Y", SECOND, port));

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 1000;
	char hostname[64];
	stagger_hostname(hostname, "seed-orphan", FIRST, SECOND);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	uint32_t size = r.status == AEROSPIKE_OK ? node_count(r.client->cluster) : 0;
	as_node* x_node = r.status == AEROSPIKE_OK ? get_node(r.client->cluster, "X") : NULL;
	as_node* y_node = r.status == AEROSPIKE_OK ? get_node(r.client->cluster, "Y") : NULL;
	bool at_y = node_at(y_node, &y);
	bool has_x = x_node != NULL;

	if (x_node) {
		as_node_release(x_node);
	}

	if (y_node) {
		as_node_release(y_node);
	}

	if (r.client) {
		nodes_close(r.client);
	}

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_int_eq(size, 2);
	assert_false(has_x);
	assert_true(at_y);
}

TEST(nodes_seed_stagger_force_single_node,
	"U-17 force_single_node staggers the addresses of the first seed")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	assert_hung(&silent, SECOND, port);
	assert_true(start_named(&x, "X", FIRST, port));
	fnode_set_partitions(&x, true);

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 800;
	config.force_single_node = true;
	char hostname[64];
	stagger_hostname(hostname, "seed-single", SECOND, FIRST);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	int64_t started = r.status == AEROSPIKE_OK ?
		seed_since_lookup_ms(&r, fnode_first_accept_us(&x)) : -1;
	info("%d %s", r.status, r.err.message);
	as_node* node = r.status == AEROSPIKE_OK ? get_node(r.client->cluster, "X") : NULL;
	bool at_x = node_at(node, &x);

	if (node) {
		as_node_release(node);
	}

	if (r.client) {
		nodes_close(r.client);
	}

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(started >= 400 && started < 400 + STAGGER_MARGIN,
		"second address started at %lld ms", (long long)started);
	assert_that(r.elapsed_ms < 400 + STAGGER_MARGIN, "connect took %lld ms",
		(long long)r.elapsed_ms);
	assert_true(at_x);
}

TEST(nodes_seed_stagger_force_single_node_first_error,
	"U-17 force_single_node whose seed addresses are all rejected reports the first rejection")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, y, fnode_stop);
	assert_true(start_named(&x, "X", FIRST, port));
	assert_true(start_named(&y, "Y", SECOND, port));
	fnode_set_empty_alt(&x, true);
	fnode_set_empty_alt(&y, true);

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 1000;
	config.force_single_node = true;
	config.use_services_alternate = true;
	char hostname[64];
	stagger_hostname(hostname, "seed-single-reject", FIRST, SECOND);
	as_config_add_host(&config, hostname, port);

	uint32_t y_requests = fnode_get(&y, &y.requests);
	seed_result r;
	seed_connect(&config, hostname, &r);
	info("%d %s", r.status, r.err.message);

	assert_int_eq(r.status, AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING);
	assert_that(fnode_get(&y, &y.requests) > y_requests, "Y was not tried");
	assert_that(strstr(r.err.message, "Node X "), "%s", r.err.message);
	assert_that(!strstr(r.err.message, "Node Y "), "%s", r.err.message);
}

TEST(nodes_seed_stagger_divided_by_addresses,
	"U-17 the stagger delay of a seed is the connect timeout divided by its addresses")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, hung1, fnode_stop);
	DISCOVERY_SCOPED(fnode, hung2, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_hung(&hung1, SECOND, port);
	assert_hung(&hung2, THIRD, port);
	assert_true(seed_with_peer(&x, &b, "X", FIRST, port));

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 1200;
	char hostname[64];
	stagger_hostname(hostname, "seed-divided", SECOND, THIRD, FIRST);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	int64_t started = r.status == AEROSPIKE_OK ?
		seed_since_lookup_ms(&r, fnode_first_accept_us(&x)) : -1;

	if (r.client) {
		nodes_close(r.client);
	}

	// The delay is 400 ms. Two addresses would give 600 ms and a delay of 250 ms 500 ms.
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(started >= 800 && started < 800 + STAGGER_MARGIN,
		"third address started at %lld ms", (long long)started);
}

TEST(nodes_seed_stagger_silent_login_keeps_login_timeout,
	"U-17 with a user, a seed address that never answers its login keeps login_timeout_ms beyond the connect timeout and the tend interval, at several addresses and at one")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, x, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	assert_true(serve(&silent, FIRST, port));
	fnode_set_mute(&silent, true);
	assert_true(seed_with_peer(&x, &b, "X", SECOND, port));

	// The first address is validated first and its login ends at 1500 ms. The second is then
	// tried, and its peer logs in within the tend interval.
	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = 300;
	config.tender_interval = 1000;
	config.login_timeout_ms = 1500;
	as_config_set_user(&config, "user", "password");
	char hostname[64];
	stagger_hostname(hostname, "seed-silent-login", FIRST, SECOND);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	info("%d %s", r.status, r.err.message);
	uint32_t size = r.status == AEROSPIKE_OK ? node_count(r.client->cluster) : 0;
	as_node* node = r.status == AEROSPIKE_OK ? get_node(r.client->cluster, "X") : NULL;
	bool at_x = node_at(node, &x);

	if (node) {
		as_node_release(node);
	}

	if (r.client) {
		nodes_close(r.client);
	}
	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_that(r.elapsed_ms >= 1500 - 50 && r.elapsed_ms < 1500 + STAGGER_MARGIN,
		"connect took %lld ms", (long long)r.elapsed_ms);
	assert_int_eq(size, 2);
	assert_true(at_x);
	assert_that(fnode_get(&silent, &silent.accepts) >= 1, "the silent address was not tried");

	// The same with a seed that has one address.
	as_config single;
	seeds_config(&single);
	single.conn_timeout_ms = 300;
	single.tender_interval = 1000;
	single.login_timeout_ms = 1500;
	as_config_set_user(&single, "user", "password");
	char one[64];
	stagger_hostname(one, "seed-one-silent-login", FIRST);
	as_config_add_host(&single, one, port);

	seed_connect(&single, one, &r);
	info("%d %s", r.status, r.err.message);
	assert_int_ne(r.status, AEROSPIKE_OK);
	assert_that(r.elapsed_ms >= 1500 - 50 && r.elapsed_ms < 1500 + STAGGER_MARGIN,
		"connect took %lld ms", (long long)r.elapsed_ms);
}

TEST(nodes_seed_stagger_twenty_addresses_floor,
	"U-17 a seed with 20 addresses and a connect timeout of 1000 ms starts one every 100 ms until the first connect times out at 1000 ms, the floor of the delay, with no tend interval cap")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	silent_setup(silent, 20, port);
	int64_t second = seed_silent_start_ms(port, 20, 1);
	int64_t tenth = seed_silent_start_ms(port, 20, 9);
	int64_t eleventh = seed_silent_start_ms(port, 20, 10);
	int64_t last = seed_silent_start_ms(port, 20, 19);

	// 1000 / 20 is 50 ms, floored to 100 ms. A delay of 250 ms would start the second address at
	// 250 ms and the tenth after 1000 ms.
	assert_that(second >= 100 && second < STAGGER_DELAY, "second address started at %lld ms",
		(long long)second);
	assert_that(tenth >= 900 && tenth < 900 + STAGGER_MARGIN, "tenth address started at %lld ms",
		(long long)tenth);

	// Nothing starts before the first connect expires at 1000 ms. From then on every expiry
	// starts an address too, so the later ones start faster than every 100 ms, and with no cap by
	// the tend interval, 1000 ms here, the last does start.
	assert_that(eleventh >= 1000 && eleventh < 1000 + STAGGER_MARGIN,
		"eleventh address started at %lld ms", (long long)eleventh);
	assert_that(last >= 1000 && last < 1900 + STAGGER_MARGIN, "last address started at %lld ms",
		(long long)last);
}

//---------------------------------
// Tests: synchronous connect wait (CLIENT-6258)
//---------------------------------

// A clear text connection waits for the TCP connect before it authenticates or sends. The
// connect timeout is far from the login timeout, so a failure in the connect wait is told from
// one in the login.

as_status
as_node_ensure_login_shm(as_error* err, as_node* node);

// The connect timeout of these tests, and a bound that a wait on the login timeout (3000 ms) or
// on a command timeout of seconds does not meet.
#define CW_CONN_MS 300
#define CW_LOGIN_MS 3000
#define CW_MAX_MS 1500

// A deadline far enough above CW_CONN_MS to tell a failover without a wait from a wait that ends at it.
#define CW_LONG_MS (CW_CONN_MS * 5)

#define assert_bound(elapsed) \
	assert_that((elapsed) >= CW_CONN_MS - 10 && (elapsed) < CW_MAX_MS, "took %llu ms", \
		(unsigned long long)(elapsed))

// Make the node n, that already serves, silent. Skip the test, after releasing node when not
// NULL, when a connect to it does not hang.
#define assert_silent(n, node) \
	do { \
		if (!fnode_set_silent(n, true)) { \
			info("skipped: a connect to %s:%u does not hang", (n)->host, (n)->port); \
			if (node) { \
				as_node_release(node); \
			} \
			return; \
		} \
	} while (0)

typedef struct {
	uint32_t opened;
	uint32_t open_failures;
	uint32_t auth_failures;
	uint32_t error_rate;
	uint32_t pool_total;
	uint64_t timeouts;
} cw_counts;

static void
cw_read(as_node* node, cw_counts* c)
{
	as_node_stats stats;
	aerospike_node_stats(node, &stats);
	c->timeouts = stats.timeout_count;
	aerospike_node_stats_destroy(&stats);
	c->opened = as_node_get_sync_conns_opened(node);
	c->open_failures = as_load_uint32(&node->conn_open_failures);
	c->auth_failures = as_load_uint32(&node->conn_auth_failures);
	c->error_rate = as_node_get_error_rate(node);
	c->pool_total = as_load_uint32(&node->sync_conn_pools[0].queue.total);
}

// The failure counters record only while metrics and operational metrics are both enabled. See
// as_cluster_operational_recording(). Each test enables metrics just before the call that should
// fail and disables them after it, so the counters it compares change only during that call.
static void
cw_metrics(aerospike* client, bool on)
{
	as_error err;

	if (!on) {
		aerospike_disable_metrics(client, &err);
		return;
	}

	as_metrics_policy policy;
	as_metrics_policy_init(&policy);
	// Empty report_dir installs no file exporter.
	policy.report_dir[0] = '\0';
	policy.operational_enabled = true;
	aerospike_enable_metrics(client, &err, &policy);
	as_metrics_policy_destroy(&policy);
}

// Start n, which owns every partition, as the only node of a client, and return its node
// reserved, or NULL. A user logs in with the tokens of n. The connect timeout is CW_CONN_MS.
static as_node*
cw_command_node(move_env* env, fnode* n, bool user)
{
	if (!fnode_start(n, MOVE_NODE)) {
		return NULL;
	}
	fnode_set_partitions(n, true);

	if (user) {
		return auth_connect(env, n);
	}

	as_config config;
	nodes_config(&config, n);
	config.conn_timeout_ms = CW_CONN_MS;

	if (nodes_connect(&env->client, &config) != AEROSPIKE_OK) {
		return NULL;
	}
	return get_node(env->client->cluster, MOVE_NODE);
}

// Connect as a user to the token server n, which is started, and close the tend connection, so
// that the next tend connects again. Return the node reserved, or NULL.
static as_node*
cw_tend_node(move_env* env, fnode* n)
{
	as_node* node = cw_command_node(env, n, true);

	if (node && !drop_tend_socket(env->client->cluster, node, n)) {
		as_node_release(node);
		return NULL;
	}
	return node;
}

typedef struct {
	as_status status;
	as_error err;
	uint64_t elapsed_ms;
} cw_get;

// Read the key test/set/k, without retries.
static void
cw_key_get(aerospike* client, uint32_t total, uint32_t socket, uint32_t connect, cw_get* r)
{
	as_policy_read policy;
	as_policy_read_init(&policy);
	policy.base.total_timeout = total;
	policy.base.socket_timeout = socket;
	policy.base.connect_timeout = connect;
	policy.base.max_retries = 0;

	as_key key;
	as_key_init(&key, "test", "set", "k");
	as_record* rec = NULL;
	uint64_t begin = cf_getms();
	r->status = aerospike_key_get(client, &r->err, &policy, &key, &rec);
	r->elapsed_ms = cf_getms() - begin;

	if (rec) {
		as_record_destroy(rec);
	}
	as_key_destroy(&key);
}

typedef struct {
	aerospike* client;
	cw_get r;
	uint8_t done;
} cw_get_thread;

static void*
cw_get_run(void* arg)
{
	cw_get_thread* t = arg;
	cw_key_get(t->client, 0, 0, 0, &t->r);
	as_store_uint8(&t->done, 1);
	return NULL;
}

typedef struct {
	aerospike* client;
	as_node* node;
	cw_get r;
	uint8_t done;
} cw_info_thread;

// Run the info command "build" on the node, with no timeout.
static void*
cw_info_run(void* arg)
{
	cw_info_thread* t = arg;
	as_policy_info policy;
	as_policy_info_init(&policy);
	policy.timeout = 0;

	char* res = NULL;
	uint64_t begin = cf_getms();
	t->r.status = aerospike_info_node(t->client, &t->r.err, &policy, t->node, "build", &res);
	t->r.elapsed_ms = cf_getms() - begin;

	if (res) {
		cf_free(res);
	}
	as_store_uint8(&t->done, 1);
	return NULL;
}

static void
cw_addr(struct sockaddr_in* addr, const char* ip, uint16_t port)
{
	memset(addr, 0, sizeof(*addr));
	addr->sin_family = AF_INET;
	addr->sin_port = htons(port);
	inet_pton(AF_INET, ip, &addr->sin_addr);
}

// Close a connection that a call returned when it should not have.
static void
cw_close(as_node* node, as_status status, as_socket* sock)
{
	if (status == AEROSPIKE_OK) {
		as_node_close_connection(node, sock, sock->pool);
	}
}

TEST(nodes_connect_wait_tend_login_silent,
	"CLIENT-6258 a tend login to a node whose connect hangs ends after conn_timeout_ms, counts an open failure, and sends no login")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_tend_node(&env, &n);
	assert_not_null(node);
	as_cluster* cluster = env.client->cluster;
	assert_silent(&n, node);
	as_store_uint8(&node->perform_login, 1);

	cw_counts before;
	cw_counts after;
	cw_read(node, &before);
	uint32_t logins = fnode_get(&n, &n.logins);

	// A tend ends by resetting the error rate of every node, once per error_rate_window tends.
	cw_metrics(env.client, true);
	log_count_start("Connect timed out");
	pthread_mutex_lock(&cluster->tend_lock);
	uint32_t window = cluster->error_rate_window;
	cluster->error_rate_window = UINT32_MAX;
	pthread_mutex_unlock(&cluster->tend_lock);
	as_status status;
	uint64_t elapsed = timed_tend(cluster, &status);
	pthread_mutex_lock(&cluster->tend_lock);
	cluster->error_rate_window = window;
	pthread_mutex_unlock(&cluster->tend_lock);
	uint32_t logged = log_count_stop();
	cw_metrics(env.client, false);
	cw_read(node, &after);
	uint32_t logins_after = fnode_get(&n, &n.logins);
	bool kept = holds_name(cluster, node);
	as_node_release(node);

	assert_bound(elapsed);
	assert_int_eq(after.auth_failures, before.auth_failures);
	assert_int_eq(after.open_failures, before.open_failures + 1);
	assert_int_eq(after.error_rate, before.error_rate + 1);
	assert_int_eq(logins_after, logins);
	assert_int_eq(logged, 1);
	assert_true(kept);
}

TEST(nodes_connect_wait_shm_login_silent,
	"CLIENT-6258 a shared memory login to a node whose connect hangs ends after conn_timeout_ms as a connect timeout, before any login")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_tend_node(&env, &n);
	assert_not_null(node);
	assert_silent(&n, node);
	as_store_uint8(&node->perform_login, 1);

	cw_counts before;
	cw_counts after;
	cw_read(node, &before);
	uint32_t logins = fnode_get(&n, &n.logins);

	as_error err;
	uint64_t begin = cf_getms();
	as_status status = as_node_ensure_login_shm(&err, node);
	uint64_t elapsed = cf_getms() - begin;
	cw_read(node, &after);
	uint32_t logins_after = fnode_get(&n, &n.logins);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_ERR_TIMEOUT);
	assert_bound(elapsed);
	assert_that(strstr(err.message, "Connect timed out"), "%s", err.message);
	assert_int_eq(after.error_rate, before.error_rate + 1);
	assert_int_eq(logins_after, logins);
}

TEST(nodes_connect_wait_seed_single_address_user,
	"CLIENT-6258 with a user, a seed with one address whose connect hangs ends after conn_timeout_ms, not login_timeout_ms")
{
	uint16_t port = free_port();
	assert_int_ne(port, 0);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_hung(&silent, FIRST, port);

	as_config config;
	seeds_config(&config);
	config.conn_timeout_ms = CW_CONN_MS;
	config.login_timeout_ms = CW_LOGIN_MS;
	as_config_set_user(&config, "user", "password");
	char hostname[64];
	stagger_hostname(hostname, "seed-one-user", FIRST);
	as_config_add_host(&config, hostname, port);

	seed_result r;
	seed_connect(&config, hostname, &r);
	info("%d %s", r.status, r.err.message);

	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(r.elapsed_ms >= CW_CONN_MS - 10 && r.elapsed_ms < CW_MAX_MS,
		"connect took %lld ms", (long long)r.elapsed_ms);
	assert_that(strstr(r.err.message, "Socket connect timed out"), "%s", r.err.message);
}

TEST(nodes_connect_wait_peer_single_address_counters,
	"CLIENT-6258 with a user, a peer with one address whose connect hangs ends with the tend interval, counts a validation open failure and no auth failure")
{
	stagger_setup_user(env, CW_CONN_MS, 500, "user", port);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	assert_hung(&silent, FIRST, port);
	char hostname[64];
	stagger_hostname(hostname, "peer-one-user", FIRST);
	as_cluster* cluster = env.client->cluster;

	uint32_t open = as_load_uint32(&cluster->metrics_validation_open_failures);
	uint32_t auth = as_load_uint32(&cluster->metrics_validation_auth_failures);
	cw_metrics(env.client, true);
	stagger_result r;
	validate(cluster, hostname, port, &r);
	cw_metrics(env.client, false);
	uint32_t open_after = as_load_uint32(&cluster->metrics_validation_open_failures);
	uint32_t auth_after = as_load_uint32(&cluster->metrics_validation_auth_failures);

	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(strstr(r.err.message, "Socket connect timed out"), "%s", r.err.message);
	assert_int_eq(open_after, open + 1);
	assert_int_eq(auth_after, auth);
	assert_that(r.elapsed_ms >= 500 - 50 && r.elapsed_ms < 500 + STAGGER_MARGIN,
		"validation took %llu ms", (unsigned long long)r.elapsed_ms);
}

// A command to a node whose connect hangs fails as a client timeout after the connect wait,
// without a connection counted as opened, and feeds the error rate and the timeout count.
static void
cw_command_silent(atf_test_result* __result__, bool user, uint32_t total, uint32_t socket,
	uint32_t connect, uint64_t min_ms, uint64_t max_ms)
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_command_node(&env, &n, user);
	assert_not_null(node);
	assert_silent(&n, node);

	cw_counts before;
	cw_counts after;
	cw_read(node, &before);
	cw_metrics(env.client, true);
	cw_get r;
	cw_key_get(env.client, total, socket, connect, &r);
	cw_metrics(env.client, false);
	cw_read(node, &after);
	as_node_release(node);
	info("%d %s", r.status, r.err.message);

	assert_int_eq(r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(strncmp(r.err.message, "Client timeout", 14) == 0, "%s", r.err.message);
	assert_that(r.elapsed_ms >= min_ms && r.elapsed_ms < max_ms, "command took %llu ms",
		(unsigned long long)r.elapsed_ms);
	assert_int_eq(after.opened, before.opened);
	assert_int_eq(after.open_failures, before.open_failures + 1);
	assert_int_eq(after.auth_failures, before.auth_failures);
	assert_int_eq(after.error_rate, before.error_rate + 1);
	assert_int_eq(after.timeouts, before.timeouts + 1);
	assert_int_eq(after.pool_total, before.pool_total);
}

TEST(nodes_connect_wait_command_no_user,
	"CLIENT-6258 without a user, a command whose new connection hangs fails as a client timeout after the socket timeout, not as an opened connection")
{
	cw_command_silent(__result__, false, 2000, CW_CONN_MS, 0, CW_CONN_MS - 10, CW_MAX_MS);
}

TEST(nodes_connect_wait_command_with_user,
	"CLIENT-6258 with a user, a command whose new connection hangs fails as a client timeout in the connect wait, not as an authentication failure")
{
	cw_command_silent(__result__, true, 2000, CW_CONN_MS, 0, CW_CONN_MS - 10, CW_MAX_MS);
}

TEST(nodes_connect_wait_command_all_zero_2000,
	"CLIENT-6258 a command with no timeouts at all waits 2000 ms for a new connection")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_command_node(&env, &n, false);
	assert_not_null(node);
	assert_silent(&n, node);

	cw_counts before;
	cw_counts after;
	cw_read(node, &before);

	// The command runs on a thread, so that a connect that is not bounded does not hold the test:
	// after 4 seconds the node stops, and the next retransmitted SYN gets a reset.
	cw_get_thread t = {.client = env.client};
	cw_metrics(env.client, true);
	pthread_t thread;
	bool created = pthread_create(&thread, NULL, cw_get_run, &t) == 0;
	bool halted = false;

	if (created) {
		uint64_t end = cf_getms() + 4000;

		while (!as_load_uint8(&t.done) && cf_getms() < end) {
			as_sleep(10);
		}

		if (!as_load_uint8(&t.done)) {
			fnode_halt(&n);
			halted = true;
		}
		pthread_join(thread, NULL);
	}
	cw_metrics(env.client, false);
	cw_read(node, &after);
	as_node_release(node);
	info("%d %s", t.r.status, t.r.err.message);

	assert_true(created);
	assert_that(!halted, "the command was still waiting for the connect after 4 s");
	assert_int_eq(t.r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(t.r.elapsed_ms >= 2000 - 50 && t.r.elapsed_ms <= 3000, "command took %llu ms",
		(unsigned long long)t.r.elapsed_ms);
	assert_int_eq(after.opened, before.opened);
	assert_int_eq(after.error_rate, before.error_rate + 1);
}

TEST(nodes_connect_wait_info_zero_timeout_2000,
	"CLIENT-6269 a sync info command with timeout 0 waits 2000 ms for a new connection")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_command_node(&env, &n, false);
	assert_not_null(node);
	assert_silent(&n, node);

	cw_counts before;
	cw_counts after;
	cw_read(node, &before);

	// The info command runs on a thread, so that a connect that is not bounded does not hold the
	// test: after 4 seconds the node stops, and the next retransmitted SYN gets a reset.
	cw_info_thread t = {.client = env.client, .node = node};
	cw_metrics(env.client, true);
	pthread_t thread;
	bool created = pthread_create(&thread, NULL, cw_info_run, &t) == 0;
	bool halted = false;

	if (created) {
		uint64_t end = cf_getms() + 4000;

		while (!as_load_uint8(&t.done) && cf_getms() < end) {
			as_sleep(10);
		}

		if (!as_load_uint8(&t.done)) {
			fnode_halt(&n);
			halted = true;
		}
		pthread_join(thread, NULL);
	}
	cw_metrics(env.client, false);
	cw_read(node, &after);
	as_node_release(node);
	info("%d %s", t.r.status, t.r.err.message);

	assert_true(created);
	assert_that(!halted, "the info command was still waiting for the connect after 4 s");
	assert_int_eq(t.r.status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(t.r.elapsed_ms >= 2000 - 50 && t.r.elapsed_ms <= 3000, "info command took %llu ms",
		(unsigned long long)t.r.elapsed_ms);
	assert_that(strncmp(t.r.err.message, "Connect timed out", 17) == 0, "%s", t.r.err.message);
	assert_int_eq(after.opened, before.opened);
	assert_int_eq(after.open_failures, before.open_failures + 1);
	assert_int_eq(after.error_rate, before.error_rate + 1);
}

TEST(nodes_connect_wait_command_connect_timeout,
	"CLIENT-6258 connect_timeout bounds the connect wait of a command, not the socket timeout")
{
	cw_command_silent(__result__, false, 5000, 0, CW_CONN_MS, CW_CONN_MS - 10, 2500);
}

TEST(nodes_connect_wait_min_conns_no_unconnected_socket,
	"CLIENT-6258 creating the minimum connections of a node whose connect hangs stops at the first failure and pools no unconnected socket")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_command_node(&env, &n, false);
	assert_not_null(node);
	as_cluster* cluster = env.client->cluster;
	assert_silent(&n, node);
	as_conn_pool* pool = &node->sync_conn_pools[0];

	cw_counts before;
	cw_counts after;
	cw_read(node, &before);
	pool->min_size = 2;
	cw_metrics(env.client, true);
	uint64_t begin = cf_getms();

	// The balance runs on the tend thread, under its lock.
	pthread_mutex_lock(&cluster->tend_lock);
	as_node_balance_connections(node);
	pthread_mutex_unlock(&cluster->tend_lock);
	uint64_t elapsed = cf_getms() - begin;
	cw_metrics(env.client, false);
	pool->min_size = 0;
	cw_read(node, &after);
	as_node_release(node);

	assert_bound(elapsed);
	assert_int_eq(after.pool_total, before.pool_total);
	assert_int_eq(after.opened, before.opened);
	assert_int_eq(after.open_failures, before.open_failures + 1);
	assert_int_eq(after.error_rate, before.error_rate + 1);
}

// Node X at FIRST and port, which is a and is the only node of a client, with the address SECOND
// of b added as an alias, after the first `refused` of the addresses THIRD and FOURTH at the port
// of a, at which nothing listens. Return the node reserved, or NULL.
static as_node*
cw_alias_node(move_env* env, fnode* a, fnode* b, uint32_t refused)
{
	if (!move_pair_on(a, b, MOVE_NODE, FIRST, SECOND)) {
		return NULL;
	}
	fnode_set_partitions(a, true);

	as_config config;
	nodes_config(&config, a);
	config.conn_timeout_ms = CW_CONN_MS;

	if (nodes_connect(&env->client, &config) != AEROSPIKE_OK) {
		return NULL;
	}

	as_cluster* cluster = env->client->cluster;
	as_node* node = get_node(cluster, MOVE_NODE);

	if (node) {
		struct sockaddr_in addr;
		pthread_mutex_lock(&cluster->tend_lock);

		const char* ips[] = {THIRD, FOURTH};

		for (uint32_t i = 0; i < refused; i++) {
			cw_addr(&addr, ips[i], a->port);
			as_node_add_address(node, (struct sockaddr*)&addr);
		}
		cw_addr(&addr, SECOND, b->port);
		as_node_add_address(node, (struct sockaddr*)&addr);
		pthread_mutex_unlock(&cluster->tend_lock);
	}
	return node;
}

TEST(nodes_connect_wait_multi_address_silent_primary_stops,
	"CLIENT-6258 a primary address whose connect hangs ends the attempt with one open failure, and no other address is tried")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, a, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	as_node* node = cw_alias_node(&env, &a, &b, 0);
	assert_not_null(node);
	assert_silent(&a, node);

	cw_counts before;
	cw_counts after;
	cw_read(node, &before);
	uint32_t accepts = fnode_get(&b, &b.accepts);
	char expected[128];
	snprintf(expected, sizeof(expected), "Connect timed out: %s %s:%u", MOVE_NODE, FIRST, a.port);

	cw_metrics(env.client, true);
	as_error err;
	as_socket sock;
	uint64_t begin = cf_getms();
	as_status status = as_node_get_connection(&err, node, NULL, as_socket_deadline(CW_CONN_MS),
		&sock, NULL);
	uint64_t elapsed = cf_getms() - begin;
	cw_metrics(env.client, false);
	cw_close(node, status, &sock);
	cw_read(node, &after);
	uint32_t accepts_after = fnode_get(&b, &b.accepts);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_ERR_TIMEOUT);
	assert_string_eq(err.message, expected);
	assert_bound(elapsed);
	assert_int_eq(after.open_failures, before.open_failures + 1);
	assert_int_eq(after.error_rate, before.error_rate + 1);
	assert_int_eq(accepts_after, accepts);
}

// Return true if nothing listens at the first n addresses that cw_alias_node() adds for refusals,
// at port. Otherwise log a skip.
static bool
cw_unbound(uint16_t port, uint32_t n)
{
	const char* ips[] = {THIRD, FOURTH};

	for (uint32_t i = 0; i < n; i++) {
		int fd = socket(AF_INET, SOCK_STREAM, 0);
		struct sockaddr_in addr;
		cw_addr(&addr, ips[i], port);
		bool unbound = fd >= 0 && bind(fd, (struct sockaddr*)&addr, sizeof(addr)) == 0;

		if (fd >= 0) {
			close(fd);
		}

		if (!unbound) {
			info("skipped: %s:%u is in use", ips[i], port);
			return false;
		}
	}
	return true;
}

// Connections to the primary address of X and to `refused` more addresses are refused. The
// connection ends at the live address of b after one open failure per refused address, with no
// node error and no descriptor left open.
static void
cw_refused_fails_over(atf_test_result* __result__, uint32_t refused)
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, a, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	as_node* node = cw_alias_node(&env, &a, &b, refused);
	assert_not_null(node);

	if (!cw_unbound(a.port, refused)) {
		as_node_release(node);
		return;
	}

	// Nothing listens at the primary address now.
	fnode_halt(&a);

	cw_counts before;
	cw_counts after;
	cw_read(node, &before);
	as_sleep(100);
	int fds = discovery_fd_count();

	cw_metrics(env.client, true);
	as_error err;
	as_socket sock;
	uint64_t begin = cf_getms();
	as_status status = as_node_get_connection(&err, node, NULL, as_socket_deadline(CW_LONG_MS),
		&sock, NULL);
	uint64_t elapsed = cf_getms() - begin;
	cw_metrics(env.client, false);
	cw_close(node, status, &sock);
	cw_read(node, &after);
	bool at_b = node_at(node, &b);
	as_node_release(node);
	int fds_after = fds < 0 ? fds : settle_fds(fds);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(at_b);
	assert_int_eq(after.open_failures, before.open_failures + 1 + refused);
	assert_int_eq(after.error_rate, before.error_rate);
	assert_that(elapsed < CW_CONN_MS, "took %llu ms", (unsigned long long)elapsed);

	// The failed sockets are closed when replaced, and the returned one by the caller.
	assert_int_eq(fds_after, fds);
}

TEST(nodes_connect_wait_refused_primary_fails_over,
	"CLIENT-6258 a primary address that refuses the connect goes on to the next address at once on a fresh socket, without a node error")
{
	cw_refused_fails_over(__result__, 0);
}

TEST(nodes_connect_wait_two_refused_addresses_fail_over,
	"CLIENT-6258 with two refused addresses before a live one, each counts one open failure and the connection ends at the live one (passes on Linux without fresh sockets too, see the three-address test)")
{
	cw_refused_fails_over(__result__, 1);
}

TEST(nodes_connect_wait_three_refused_addresses_fail_over,
	"CLIENT-6258 three refused addresses before a live one each get a fresh socket: reusing the failed socket would end the connection in failure")
{
	cw_refused_fails_over(__result__, 2);
}

TEST(nodes_connect_wait_tls_refused_address_renews_socket,
	"CLIENT-6258 with TLS, an address after a refused one gets a fresh socket and its own handshake, and nothing leaks")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, a, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	as_node* node = cw_alias_node(&env, &a, &b, 0);
	assert_not_null(node);
	as_cluster* cluster = env.client->cluster;
	as_tls_context tls;

	if (!tls_context(&tls)) {
		as_node_release(node);
		return;
	}

	// The primary refuses, which fails its handshake. The fake node b is no TLS server and closes
	// on the client hello, so its handshake fails too, on a socket that is not the one the refusal
	// failed: each address counts one handshake failure. On the failed socket, the connect to b
	// would fail before its handshake.
	fnode_halt(&a);
	pthread_mutex_lock(&cluster->tend_lock);
	as_tls_context* saved = cluster->tls_ctx;
	cluster->tls_ctx = &tls;
	node->tls_name = cf_strdup("fake");
	pthread_mutex_unlock(&cluster->tend_lock);

	cw_counts before;
	cw_counts after;
	cw_read(node, &before);
	uint32_t handshakes = as_load_uint32(&node->conn_tls_handshake_failures);
	as_sleep(100);
	int fds = discovery_fd_count();

	cw_metrics(env.client, true);
	as_error err;
	as_socket sock;
	as_status status = as_node_get_connection(&err, node, NULL, as_socket_deadline(CW_LONG_MS),
		&sock, NULL);
	cw_metrics(env.client, false);
	cw_close(node, status, &sock);
	cw_read(node, &after);
	uint32_t handshakes_after = as_load_uint32(&node->conn_tls_handshake_failures);
	int fds_after = fds < 0 ? fds : settle_fds(fds);

	pthread_mutex_lock(&cluster->tend_lock);
	cluster->tls_ctx = saved;
	cf_free(node->tls_name);
	node->tls_name = NULL;
	pthread_mutex_unlock(&cluster->tend_lock);
	as_tls_context_destroy(&tls);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_ERR_CONNECTION);
	assert_int_eq(after.opened, before.opened);
	assert_int_eq(after.open_failures, before.open_failures + 2);
	assert_int_eq(handshakes_after, handshakes + 2);
	assert_int_eq(after.error_rate, before.error_rate + 1);
	assert_int_eq(fds_after, fds);
}

TEST(nodes_connect_wait_all_refused_addresses_raise_error_rate,
	"CLIENT-6258 a connect that every address refuses fails as a connection error, counts one open failure per address and raises the node error rate once")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, a, fnode_stop);
	DISCOVERY_SCOPED(fnode, b, fnode_stop);
	as_node* node = cw_alias_node(&env, &a, &b, 2);
	assert_not_null(node);

	if (!cw_unbound(a.port, 2)) {
		as_node_release(node);
		return;
	}
	fnode_halt(&a);
	fnode_halt(&b);

	uint32_t addresses = node->address4_size + node->address6_size;
	cw_counts before;
	cw_counts after;
	cw_read(node, &before);
	as_sleep(100);

	cw_metrics(env.client, true);
	as_error err;
	as_socket sock;
	uint64_t begin = cf_getms();
	as_status status = as_node_get_connection(&err, node, NULL, as_socket_deadline(CW_LONG_MS),
		&sock, NULL);
	uint64_t elapsed = cf_getms() - begin;
	cw_metrics(env.client, false);
	cw_close(node, status, &sock);
	cw_read(node, &after);
	as_node_release(node);
	info("%d %s", status, err.message);

	assert_int_eq(status, AEROSPIKE_ERR_CONNECTION);
	assert_int_eq(after.opened, before.opened);
	assert_that(after.open_failures >= before.open_failures + addresses,
		"open failures %u, from %u, %u addresses", after.open_failures, before.open_failures,
		addresses);
	assert_int_eq(after.error_rate, before.error_rate + 1);
	assert_that(elapsed < CW_CONN_MS, "took %llu ms", (unsigned long long)elapsed);
}

TEST(nodes_connect_wait_failed_connect_keeps_command_deadline,
	"CLIENT-6258 a command connect with connect_timeout that fails does not credit its time to the command deadline")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_command_node(&env, &n, false);
	assert_not_null(node);
	assert_silent(&n, node);

	as_policy_read policy;
	as_policy_read_init(&policy);
	policy.base.connect_timeout = CW_CONN_MS;
	as_command cmd;
	memset(&cmd, 0, sizeof(cmd));
	cmd.policy = &policy.base;
	cmd.deadline_ms = cf_getms() + 5000;
	uint64_t deadline = cmd.deadline_ms;

	as_error err;
	as_socket sock;
	uint64_t begin = cf_getms();
	as_status status = as_node_get_connection(&err, node, &cmd, cmd.deadline_ms, &sock, NULL);
	uint64_t elapsed = cf_getms() - begin;
	cw_close(node, status, &sock);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(elapsed >= CW_CONN_MS - 10, "took %llu ms", (unsigned long long)elapsed);
	assert_that(cmd.deadline_ms == deadline, "deadline_ms moved by %lld ms",
		(long long)(cmd.deadline_ms - deadline));
}

TEST(nodes_connect_wait_failed_connects_end_within_total_timeout,
	"CLIENT-6258 a command whose every new connection times out ends with its total timeout, not after retries that each get the connect time back")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_command_node(&env, &n, false);
	assert_not_null(node);
	assert_silent(&n, node);
	as_node_release(node);

	as_policy_read policy;
	as_policy_read_init(&policy);
	policy.base.total_timeout = 1000;
	policy.base.socket_timeout = 0;
	policy.base.connect_timeout = CW_CONN_MS;
	policy.base.max_retries = 10;
	policy.base.sleep_between_retries = 0;

	as_key key;
	as_key_init(&key, "test", "set", "k");
	as_record* rec = NULL;
	as_error err;
	uint64_t begin = cf_getms();
	as_status status = aerospike_key_get(env.client, &err, &policy, &key, &rec);
	uint64_t elapsed = cf_getms() - begin;

	if (rec) {
		as_record_destroy(rec);
	}
	as_key_destroy(&key);

	assert_int_eq(status, AEROSPIKE_ERR_TIMEOUT);
	assert_that(elapsed < 2000, "took %llu ms", (unsigned long long)elapsed);
}

TEST(nodes_connect_wait_create_and_connect,
	"CLIENT-6258 as_socket_create_and_connect() times out a connect that hangs, fails a refused one, and waits without limit for none")
{
	uint16_t port = free_port();
	uint16_t closed = free_port();
	assert_int_ne(port, 0);
	assert_int_ne(closed, 0);
	DISCOVERY_SCOPED(fnode, silent, fnode_stop);
	DISCOVERY_SCOPED(fnode, live, fnode_stop);
	assert_hung(&silent, FIRST, port);
	assert_true(fnode_start(&live, MOVE_NODE));

	struct sockaddr_in addr;
	as_error err;
	as_socket sock;

	cw_addr(&addr, FIRST, port);
	uint64_t begin = cf_getms();
	as_status hung_status = as_socket_create_and_connect(&sock, &err, (struct sockaddr*)&addr,
		NULL, NULL, cf_getms() + CW_CONN_MS);
	uint64_t hung_ms = cf_getms() - begin;
	int hung_fd = sock.fd;

	if (hung_status == AEROSPIKE_OK) {
		as_socket_close(&sock);
	}
	char hung_msg[sizeof(err.message)];
	snprintf(hung_msg, sizeof(hung_msg), "%s", err.message);
	char expected[64];
	snprintf(expected, sizeof(expected), "Socket connect timed out: %s:%u", FIRST, port);

	cw_addr(&addr, FIRST, closed);
	as_status closed_status = as_socket_create_and_connect(&sock, &err, (struct sockaddr*)&addr,
		NULL, NULL, cf_getms() + CW_CONN_MS);

	if (closed_status == AEROSPIKE_OK) {
		as_socket_close(&sock);
	}
	char closed_msg[sizeof(err.message)];
	snprintf(closed_msg, sizeof(closed_msg), "%s", err.message);

	// No deadline is no limit, so a connect that completes is not cut short.
	cw_addr(&addr, live.host, live.port);
	begin = cf_getms();
	as_status live_status = as_socket_create_and_connect(&sock, &err, (struct sockaddr*)&addr,
		NULL, NULL, 0);
	uint64_t live_ms = cf_getms() - begin;

	if (live_status == AEROSPIKE_OK) {
		as_socket_close(&sock);
	}

	assert_int_eq(hung_status, AEROSPIKE_ERR_TIMEOUT);
	assert_string_eq(hung_msg, expected);
	assert_int_eq(hung_fd, -1);
	assert_that(hung_ms >= CW_CONN_MS - 10 && hung_ms < CW_MAX_MS, "took %llu ms",
		(unsigned long long)hung_ms);
	assert_int_eq(closed_status, AEROSPIKE_ERR_CONNECTION);
	assert_that(strstr(closed_msg, "Socket connect failed"), "%s", closed_msg);
	assert_int_eq(live_status, AEROSPIKE_OK);
	assert_that(live_ms < 500, "took %llu ms", (unsigned long long)live_ms);
}

TEST(nodes_connect_wait_live_node_no_latency,
	"CLIENT-6258 a connect to a live node, with a deadline or none, completes at once and counts as opened")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_command_node(&env, &n, false);
	assert_not_null(node);

	uint64_t deadlines[] = {as_socket_deadline(1000), 0};
	as_status status[2];
	uint64_t elapsed[2];
	uint32_t opened[3];
	opened[0] = as_node_get_sync_conns_opened(node);

	for (int i = 0; i < 2; i++) {
		as_error err;
		as_socket sock;
		uint64_t begin = cf_getms();
		status[i] = as_node_get_connection(&err, node, NULL, deadlines[i], &sock, NULL);
		elapsed[i] = cf_getms() - begin;
		cw_close(node, status[i], &sock);
		opened[i + 1] = as_node_get_sync_conns_opened(node);
	}
	as_node_release(node);

	for (int i = 0; i < 2; i++) {
		assert_int_eq(status[i], AEROSPIKE_OK);
		assert_that(elapsed[i] < 500, "took %llu ms", (unsigned long long)elapsed[i]);
		assert_int_eq(opened[i + 1], opened[i] + 1);
	}
}

TEST(nodes_connect_wait_command_connect_timeout_no_deadline,
	"CLIENT-6258 a command connect with connect_timeout does not turn a command with no deadline into one with a deadline in the past")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_command_node(&env, &n, true);
	assert_not_null(node);

	// The token authentication of the new connection is answered late, so that creating the
	// connection takes time: the connect itself is too quick to see on a node that answers.
	unmute_timer timer;

	if (!unmute_after(&timer, &n, 150)) {
		as_node_release(node);
		assert_true(false);
	}

	as_policy_read policy;
	as_policy_read_init(&policy);
	policy.base.connect_timeout = CW_LOGIN_MS;
	as_command cmd;
	memset(&cmd, 0, sizeof(cmd));
	cmd.policy = &policy.base;

	as_error err;
	as_socket sock;
	uint64_t begin = cf_getms();
	as_status status = as_node_get_connection(&err, node, &cmd, cmd.deadline_ms, &sock, NULL);
	uint64_t elapsed = cf_getms() - begin;
	unmute_wait(&timer);
	cw_close(node, status, &sock);
	as_node_release(node);

	if (elapsed < 100) {
		info("skipped: creating the connection took %llu ms", (unsigned long long)elapsed);
		return;
	}
	assert_int_eq(status, AEROSPIKE_OK);
	assert_that(cmd.deadline_ms == 0, "deadline_ms %llu", (unsigned long long)cmd.deadline_ms);
}

TEST(nodes_connect_wait_tls_deadline_unchanged,
	"CLIENT-6258 a TLS handshake of a command connection keeps the deadline it is given, not the socket timeout")
{
	move_setup_env(env);
	DISCOVERY_SCOPED(fnode, n, fnode_stop);
	as_node* node = cw_command_node(&env, &n, false);
	assert_not_null(node);
	as_cluster* cluster = env.client->cluster;
	as_tls_context tls;

	if (!tls_context(&tls)) {
		as_node_release(node);
		return;
	}

	// The node accepts and never answers the handshake. A TLS name lets the socket wrap.
	fnode_set_mute(&n, true);
	pthread_mutex_lock(&cluster->tend_lock);
	as_tls_context* saved = cluster->tls_ctx;
	cluster->tls_ctx = &tls;
	node->tls_name = cf_strdup("fake");
	pthread_mutex_unlock(&cluster->tend_lock);

	as_policy_read policy;
	as_policy_read_init(&policy);
	as_command cmd;
	memset(&cmd, 0, sizeof(cmd));
	cmd.policy = &policy.base;
	cmd.socket_timeout = 200;
	cmd.deadline_ms = cf_getms() + 1200;

	uint32_t opened = as_node_get_sync_conns_opened(node);
	as_error err;
	as_socket sock;
	uint64_t begin = cf_getms();
	as_status status = as_node_get_connection(&err, node, &cmd, cmd.deadline_ms, &sock, NULL);
	uint64_t elapsed = cf_getms() - begin;
	cw_close(node, status, &sock);
	uint32_t opened_after = as_node_get_sync_conns_opened(node);

	pthread_mutex_lock(&cluster->tend_lock);
	cluster->tls_ctx = saved;
	cf_free(node->tls_name);
	node->tls_name = NULL;
	pthread_mutex_unlock(&cluster->tend_lock);
	as_tls_context_destroy(&tls);
	as_node_release(node);

	assert_int_eq(status, AEROSPIKE_ERR_CONNECTION);
	assert_that(elapsed >= 1000 && elapsed < 2500, "took %llu ms", (unsigned long long)elapsed);
	assert_int_eq(opened_after, opened);
}

#endif // __linux__

#else

TEST(nodes_fake_servers_skipped, "node lifecycle tests need POSIX loopback servers")
{
	info("skipped: the node lifecycle tests need POSIX sockets");
}

#endif // DISCOVERY_FAKE_SERVERS

//---------------------------------
// Portable tests (all platforms, including Windows)
//---------------------------------

// Set addr to a loopback port that nothing listens at: bind, read the port, close.
static bool
free_loopback_port(struct sockaddr_in* addr)
{
	memset(addr, 0, sizeof(*addr));
	addr->sin_family = AF_INET;
	addr->sin_addr.s_addr = htonl(INADDR_LOOPBACK);

	as_socket_fd fd;

	if (as_socket_create_fd(AF_INET, &fd) != 0) {
		return false;
	}

	socklen_t len = sizeof(*addr);
	bool bound = bind(fd, (struct sockaddr*)addr, sizeof(*addr)) == 0 &&
		getsockname(fd, (struct sockaddr*)addr, &len) == 0;
	as_close(fd);
	return bound;
}

// On Windows a refused connect is reported in the select error set, and only after the SYN
// retries (about 2 s), so the deadline is long and the elapsed time is logged.
TEST(nodes_connect_wait_refused_any_platform,
	"CLIENT-6258 a refused clear text connect fails as a connection error before its deadline")
{
	struct sockaddr_in addr;

	if (!free_loopback_port(&addr)) {
		info("skipped: no free loopback port");
		return;
	}

	as_socket sock;
	as_error err;
	uint64_t begin = cf_getms();
	as_status status = as_socket_create_and_connect(&sock, &err, (struct sockaddr*)&addr, NULL, NULL,
		cf_getms() + 10000);
	uint64_t elapsed = cf_getms() - begin;
	info("refused connect took %llu ms", (unsigned long long)elapsed);

	if (status == AEROSPIKE_OK) {
		as_socket_close(&sock);
	}

	assert_int_eq(status, AEROSPIKE_ERR_CONNECTION);
	assert_log(strstr(err.message, "Socket connect failed") == NULL, "message: %s", err.message);
	assert_log(elapsed >= 9000, "took %llu ms", (unsigned long long)elapsed);
}

// Windows reports a refused connect only after its SYN retries, so a short deadline ends the wait
// first and exercises the timeout branch there. Where the refusal comes first (Linux, macOS) the
// test is skipped.
TEST(nodes_connect_wait_deadline_any_platform,
	"CLIENT-6258 a clear text connect that has not completed by its deadline fails as a connect timeout")
{
	struct sockaddr_in addr;

	if (!free_loopback_port(&addr)) {
		info("skipped: no free loopback port");
		return;
	}

	as_socket sock;
	as_error err;
	uint64_t begin = cf_getms();
	as_status status = as_socket_create_and_connect(&sock, &err, (struct sockaddr*)&addr, NULL, NULL,
		cf_getms() + 300);
	uint64_t elapsed = cf_getms() - begin;

	if (status == AEROSPIKE_OK) {
		as_socket_close(&sock);
	}

	if (status == AEROSPIKE_ERR_CONNECTION) {
		info("skipped: the refusal came before the deadline, after %llu ms", (unsigned long long)elapsed);
		return;
	}

	info("connect timed out after %llu ms", (unsigned long long)elapsed);
	assert_int_eq(status, AEROSPIKE_ERR_TIMEOUT);
	assert_log(strstr(err.message, "Socket connect timed out") == NULL, "message: %s", err.message);
	assert_log(elapsed < 290 || elapsed >= 2000, "took %llu ms", (unsigned long long)elapsed);
}

//---------------------------------
// Test Suite
//---------------------------------

SUITE(discovery_nodes, "pluggable discovery node lifecycle tests")
{
#ifdef DISCOVERY_FAKE_SERVERS
	suite_add(nodes_one_per_name_after_second_phase_replace);
	suite_add(nodes_second_phase_replace_same_tend);
	suite_add(nodes_not_name_holder_removed);
	suite_add(nodes_same_name_removals_applied);
#if !defined(__APPLE__)
	suite_add(nodes_shm_replace_keeps_slot_active);
	suite_add(nodes_shm_follower_replaces_node);
#endif
#if defined(__linux__)
	suite_add(nodes_stagger_delay_formula);
	suite_add(nodes_stagger_first_address_one_connect);
	suite_add(nodes_stagger_hung_address_delays_next);
	suite_add(nodes_stagger_delay_capped);
	suite_add(nodes_stagger_refused_address_starts_next);
	suite_add(nodes_stagger_every_address_hung_fails);
	suite_add(nodes_stagger_no_start_after_tend_interval);
	suite_add(nodes_stagger_last_valid_preferred);
	suite_add(nodes_stagger_single_address_as_before);
	suite_add(nodes_stagger_ip_literal_as_before);
	suite_add(nodes_stagger_timeout_below_tend_interval);
	suite_add(nodes_stagger_short_timeout_starts_next_on_expiry);
	suite_add(nodes_stagger_peer_budget_divided);
	suite_add(nodes_stagger_peer_budget_connect_timeout);
	suite_add(nodes_stagger_twenty_addresses_floor);
	suite_add(nodes_stagger_ten_addresses_all_start);
	suite_add(nodes_stagger_wrong_node_tries_next);
	suite_add(nodes_stagger_login_skips_hung_address);
	suite_add(nodes_stagger_no_descriptor_leak);
	suite_add(nodes_stagger_tls_failure_bounded);
	suite_add(nodes_stagger_tls_handshake_ends_with_tend_interval);
	suite_add(nodes_stagger_refused_names_first_failure);
	suite_add(nodes_stagger_alternate_missing);
	suite_add(nodes_stagger_silent_login_ends_with_tend_interval);
	suite_add(nodes_stagger_silent_login_keeps_login_timeout);
	suite_add(nodes_stagger_silent_info_ends_with_tend_interval);
	suite_add(nodes_stagger_silent_info_keeps_connect_timeout);
	suite_add(nodes_stagger_slow_login_within_tend_interval);
	suite_add(nodes_stagger_single_address_silent_login_ends_with_tend_interval);
	suite_add(nodes_stagger_single_address_ends_with_tend_interval);
	suite_add(nodes_stagger_rejected_then_silent_ends_with_tend_interval);
	suite_add(nodes_peer_wrong_node_tries_next);
	suite_add(nodes_peer_every_address_wrong_node);
	suite_add(nodes_peer_wrong_node_then_alternate_missing);
	suite_add(nodes_peer_known_node_skipped);
	suite_add(nodes_peer_known_host_logged_once);
	suite_add(nodes_peer_known_and_unknown_fails);
	suite_add(nodes_peer_socket_collision_stops);
	suite_add(nodes_peer_hostname_socket_first_stops);
	suite_add(nodes_peer_newcomer_socket_kept);
	suite_add(nodes_peer_collided_name_joins);
	suite_add(nodes_peer_known_then_socket_one_entry);
	suite_add(nodes_peer_hung_address_joins_in_one_tend);
	suite_add(nodes_peer_with_user_joins);
	suite_add(nodes_valid_addresses_pruned);
	suite_add(nodes_move_not_before_third_failed_tend);
	suite_add(nodes_move_failing_node_moves);
	suite_add(nodes_move_recovered_node_counts_again);
	suite_add(nodes_move_every_node_on_dead_address);
	suite_add(nodes_move_one_candidate_per_tend);
	suite_add(nodes_move_silent_candidate_within_bound);
	suite_add(nodes_move_other_name_skipped);
	suite_add(nodes_move_collision_skipped);
	suite_add(nodes_move_newcomer_socket_kept);
	suite_add(nodes_move_ip_literal_no_move);
	suite_add(nodes_move_single_address_no_move);
	suite_add(nodes_move_single_address_moves);
	suite_add(nodes_move_single_address_retries);
	suite_add(nodes_move_no_lookup_without_failures);
	suite_add(nodes_move_peer_path_not_sooner);
	suite_add(nodes_move_slow_lookup_on_tend_thread);
	suite_add(nodes_move_silent_login_within_bound);
	suite_add(nodes_tend_auth_timeout_no_login);
	suite_add(nodes_conn_auth_timeout_keeps_login_flag_clear);
	suite_add(nodes_tend_auth_rejected_logs_in);
	suite_add(nodes_conn_auth_rejected_signals_login);
	suite_add(nodes_tend_auth_security_not_enabled_ok);
	suite_add(nodes_conn_auth_timeout_recovery_keeps_socket);
	suite_add(nodes_move_loopback_peer_match_no_move);
	suite_add(nodes_move_loopback_before_address_moves);
	suite_add(nodes_move_load_balancer_seed_no_move);
	suite_add(nodes_move_unlisted_kept_then_moves);
	suite_add(nodes_move_unlisted_removed_when_candidates_exhausted);
	suite_add(nodes_move_single_address_unlisted_kept_then_moves);
	suite_add(nodes_move_single_address_unlisted_removed_when_candidate_fails);
	suite_add(nodes_move_single_address_unlisted_own_removed);
	suite_add(nodes_move_unlisted_unresolved_removed);
	suite_add(nodes_move_unlisted_ip_literal_removed);
	suite_add(nodes_move_unlisted_peers_failure_removed);
	suite_add(nodes_move_zone_cut_unlisted_move_before_removal);
	suite_add(nodes_move_zone_cut_removed_when_exhausted);
	suite_add(nodes_seeds_failed_lists_each);
	suite_add(nodes_seeds_failed_cut_to_fit);
	suite_add(nodes_seeds_failed_alternate_missing);
	suite_add(nodes_seeds_failed_lookup_listed);
	suite_add(nodes_seeds_strict_miss_per_host);
	suite_add(nodes_seed_stagger_hung_first_address);
	suite_add(nodes_seed_stagger_refused_first_address);
	suite_add(nodes_seed_stagger_answering_first_one_connect);
	suite_add(nodes_seed_stagger_single_address_as_before);
	suite_add(nodes_seed_stagger_every_address_hung);
	suite_add(nodes_seed_stagger_validation_error_reported);
	suite_add(nodes_seed_stagger_orphan_then_remaining);
	suite_add(nodes_seed_stagger_force_single_node);
	suite_add(nodes_seed_stagger_force_single_node_first_error);
	suite_add(nodes_seed_stagger_divided_by_addresses);
	suite_add(nodes_seed_stagger_silent_login_keeps_login_timeout);
	suite_add(nodes_seed_stagger_twenty_addresses_floor);
	suite_add(nodes_connect_wait_tend_login_silent);
	suite_add(nodes_connect_wait_shm_login_silent);
	suite_add(nodes_connect_wait_seed_single_address_user);
	suite_add(nodes_connect_wait_peer_single_address_counters);
	suite_add(nodes_connect_wait_command_no_user);
	suite_add(nodes_connect_wait_command_with_user);
	suite_add(nodes_connect_wait_command_all_zero_2000);
	suite_add(nodes_connect_wait_info_zero_timeout_2000);
	suite_add(nodes_connect_wait_command_connect_timeout);
	suite_add(nodes_connect_wait_min_conns_no_unconnected_socket);
	suite_add(nodes_connect_wait_multi_address_silent_primary_stops);
	suite_add(nodes_connect_wait_refused_primary_fails_over);
	suite_add(nodes_connect_wait_two_refused_addresses_fail_over);
	suite_add(nodes_connect_wait_three_refused_addresses_fail_over);
	suite_add(nodes_connect_wait_tls_refused_address_renews_socket);
	suite_add(nodes_connect_wait_all_refused_addresses_raise_error_rate);
	suite_add(nodes_connect_wait_failed_connect_keeps_command_deadline);
	suite_add(nodes_connect_wait_failed_connects_end_within_total_timeout);
	suite_add(nodes_connect_wait_create_and_connect);
	suite_add(nodes_connect_wait_live_node_no_latency);
	suite_add(nodes_connect_wait_command_connect_timeout_no_deadline);
	suite_add(nodes_connect_wait_tls_deadline_unchanged);
#endif
#else
	suite_add(nodes_fake_servers_skipped);
#endif
	suite_add(nodes_connect_wait_refused_any_platform);
	suite_add(nodes_connect_wait_deadline_any_platform);
}
