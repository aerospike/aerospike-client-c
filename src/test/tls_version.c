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

// CLIENT-6260 TLS protocol version negotiation with a node that accepts only one version.
//
// A client and a node that share no TLS version fail in the handshake: the node answers with a
// protocol_version alert, nothing is sent, and the client does not fall back to a version its
// protocols setting excludes. A client with the default protocols (TLS 1.2 and 1.3) uses the
// version the node accepts. Suites:
//   tls_version        connect and sync commands against a fake TLS node (tnode)
//   tls_version_async  the same commands with the async API of the event library
// The tests start tnode servers on loopback and a client per test, but need the shared server of
// the test binary for its plan before() step.

#include <aerospike/aerospike.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/as_atomic.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_config.h>
#include <aerospike/as_event.h>
#include <aerospike/as_key.h>
#include <aerospike/as_log.h>
#include <aerospike/as_monitor.h>
#include <aerospike/as_node.h>
#include <aerospike/as_record.h>
#include <aerospike/as_socket.h>
#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_clock.h>

#include <openssl/ssl.h>

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>

#include "test.h"
#include "aerospike_test.h"
#include "tls_node.h"

#ifdef DISCOVERY_FAKE_SERVERS

// Not in a public header. Frees a client that never connected.
void
aerospike_destroy_internal(aerospike* as);

#define NAMESPACE "test"
#define SET "tls_version"

#define TV_RETRIES 2

// Attempts of a put whose every connection fails in the TLS handshake. Sync and libev/libevent
// retry a failed connect, libuv does not.
#define TV_ATTEMPTS_SYNC (TV_RETRIES + 1)
#define TV_ATTEMPTS_EVENT (TV_RETRIES + 1)
#define TV_ATTEMPTS_LIBUV 1

// A handshake without a shared version fails at once on loopback. A hang would last until the
// connect timeout.
#define TV_CONN_TIMEOUT 5000
#define TV_FAIL_FAST_MS 2000

//---------------------------------
// Static Functions: log capture
//---------------------------------

static pthread_mutex_t tv_log_lock = PTHREAD_MUTEX_INITIALIZER;
static as_log_callback tv_log_prev;
static char tv_log_needle[64];
static uint32_t tv_log_hits;

static bool
tv_log_capture(as_log_level level, const char* func, const char* file, uint32_t line,
	const char* fmt, ...)
{
	char msg[1024];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(msg, sizeof(msg), fmt, ap);
	va_end(ap);

	if (level == AS_LOG_LEVEL_WARN && strstr(msg, "SSL_connect") &&
		strstr(msg, tv_log_needle)) {
		pthread_mutex_lock(&tv_log_lock);
		tv_log_hits++;
		pthread_mutex_unlock(&tv_log_lock);
	}

	if (tv_log_prev) {
		tv_log_prev(level, func, file, line, "%s", msg);
	}
	return true;
}

// Count the SSL_connect warnings of the client that contain needle.
static void
tv_log_start(const char* needle)
{
	pthread_mutex_lock(&tv_log_lock);
	snprintf(tv_log_needle, sizeof(tv_log_needle), "%s", needle);
	tv_log_hits = 0;
	pthread_mutex_unlock(&tv_log_lock);
	tv_log_prev = g_as_log.callback;
	as_log_set_callback(tv_log_capture);
}

static uint32_t
tv_log_stop(void)
{
	as_log_set_callback(tv_log_prev);
	pthread_mutex_lock(&tv_log_lock);
	uint32_t hits = tv_log_hits;
	pthread_mutex_unlock(&tv_log_lock);
	return hits;
}

//---------------------------------
// Static Functions: environment
//---------------------------------

typedef struct {
	tnode node;
	aerospike* client;
	as_node* cnode;
	as_config config;
	bool configured;
} tv_env;

// The client is closed before the node stops, so no connection thread outlives the context.
static void
tv_teardown(tv_env* e)
{
	if (e->cnode) {
		as_node_release(e->cnode);
		e->cnode = NULL;
	}

	if (e->client) {
		as_error err;
		bool connected = e->client->cluster != NULL;

		if (connected) {
			aerospike_close(e->client, &err);
		}

		if (as_event_loop_size == 0 || as_event_single_thread) {
			aerospike_destroy(e->client);
		}
		else if (!connected) {
			aerospike_destroy_internal(e->client);
		}
		e->client = NULL;
	}
	else if (e->configured) {
		as_config_destroy(&e->config);
		e->configured = false;
	}
	tnode_stop(&e->node);
}

#define TV_SCOPED(name) DISCOVERY_SCOPED(tv_env, name, tv_teardown)

// Start a node that accepts only node_version and configure a client with protocols, or the
// default protocols when NULL.
static bool
tv_start(tv_env* e, int node_version, const char* protocols)
{
	if (!tnode_start(&e->node, 0, node_version)) {
		info("tnode_start failed");
		return false;
	}

	as_config* c = &e->config;
	as_config_init(c);
	as_config_tls_add_host(c, "127.0.0.1", "localhost", e->node.port);
	c->tls.enable = true;
	c->tls.cafile = cf_strdup(e->node.ca_file);

	if (protocols) {
		c->tls.protocols = cf_strdup(protocols);
	}

	// A tend must not touch the node during a test.
	c->tender_interval = 60000;
	c->conn_timeout_ms = TV_CONN_TIMEOUT;
	c->fail_if_not_connected = true;
	c->max_error_rate = 100000;
	c->error_rate_window = 1000;
	e->configured = true;
	return true;
}

static as_status
tv_connect(tv_env* e, as_error* err)
{
	e->client = aerospike_new(&e->config);
	e->configured = false;
	as_status status = aerospike_connect(e->client, err);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	e->cnode = as_node_get_random(e->client->cluster);

	if (!e->cnode) {
		return AEROSPIKE_ERR_CLIENT;
	}

	// The failure counters record only while metrics and operational metrics
	// are both enabled. See as_cluster_operational_recording().
	as_metrics_policy policy;
	as_metrics_policy_init(&policy);
	// Empty report_dir installs no file exporter.
	policy.report_dir[0] = '\0';
	policy.operational_enabled = true;
	status = aerospike_enable_metrics(e->client, err, &policy);
	as_metrics_policy_destroy(&policy);
	return status;
}

// The TLS version of a new pooled connection of the client.
static int
tv_negotiated_version(tv_env* e)
{
	as_error err;
	as_socket sock;

	if (as_node_get_connection(&err, e->cnode, NULL, as_socket_deadline(2000), &sock, NULL) !=
		AEROSPIKE_OK) {
		info("get connection failed: %d %s", err.code, err.message);
		return 0;
	}

	int version = sock.ssl ? SSL_version(sock.ssl) : 0;
	as_node_put_connection(e->cnode, &sock);
	return version;
}

//---------------------------------
// Static Functions: put
//---------------------------------

typedef struct {
	as_status code;
	bool in_doubt;
	char message[1024];
} tv_res;

static void
tv_fill(tv_res* r, const as_error* err)
{
	r->code = err ? err->code : AEROSPIKE_OK;
	r->in_doubt = err ? err->in_doubt : false;
	snprintf(r->message, sizeof(r->message), "%s", err ? err->message : "");
}

static void
tv_put_policy(as_policy_write* p)
{
	as_policy_write_init(p);
	p->base.max_retries = TV_RETRIES;
	p->base.sleep_between_retries = 0;
	p->base.total_timeout = 5000;
}

#if AS_EVENT_LIB_DEFINED

typedef struct {
	as_monitor monitor;
	tv_res* res;
} tv_async;

static void
tv_put_listener(as_error* err, void* udata, as_event_loop* loop)
{
	tv_async* a = udata;
	tv_fill(a->res, err);
	as_monitor_notify(&a->monitor);
}

#endif

static void
tv_put(tv_env* e, bool async, tv_res* r)
{
	memset(r, 0, sizeof(*r));

	as_key key;
	as_key_init_str(&key, NAMESPACE, SET, "tvkey");

	as_record rec;
	as_record_inita(&rec, 1);
	as_record_set_int64(&rec, "a", 1);

	as_policy_write p;
	tv_put_policy(&p);

	as_error err;

#if AS_EVENT_LIB_DEFINED
	if (async) {
		tv_async a = {.res = r};
		as_monitor_init(&a.monitor);
		as_monitor_begin(&a.monitor);

		if (aerospike_key_put_async(e->client, &err, &p, &key, &rec, tv_put_listener, &a, NULL,
			NULL) != AEROSPIKE_OK) {
			tv_fill(r, &err);
		}
		else {
			as_monitor_wait(&a.monitor);
		}
		as_monitor_destroy(&a.monitor);
		as_record_destroy(&rec);
		return;
	}
#endif
	(void)async;
	aerospike_key_put(e->client, &err, &p, &key, &rec);
	tv_fill(r, &err);
	as_record_destroy(&rec);
}

//---------------------------------
// Static Functions: shared test bodies
//---------------------------------

// The client cannot connect to a node that accepts only a version its protocols exclude: the node
// alerts protocol_version in the handshake, nothing is sent, and the client fails fast.
static void
tv_check_connect_fails(atf_test_result* __result__, int node_version, const char* protocols)
{
	TV_SCOPED(e);
	assert_true(tv_start(&e, node_version, protocols));

	tv_log_start("alert protocol version");
	uint64_t start = cf_getms();
	as_error err;
	as_status status = tv_connect(&e, &err);
	uint64_t elapsed = cf_getms() - start;
	uint32_t alerts = tv_log_stop();

	info("connect: %d '%s' in %llu ms, alerts logged %u", status, err.message,
		(unsigned long long)elapsed, alerts);

	assert_int_eq(status, AEROSPIKE_ERR_CONNECTION);
	assert_not_null(strstr(err.message, "Socket connect failed"));
	assert_true(alerts >= 1);
	assert_true(elapsed < TV_FAIL_FAST_MS);

	// The node's connection thread finishes after the client saw the alert.
	assert_true(tnode_wait(&e.node, TNODE_REJECTED, 1, 2000));
	assert_true(tnode_count(&e.node, TNODE_ACCEPTS) >= 1);
	assert_int_eq(tnode_count(&e.node, TNODE_HANDSHAKES_OK), 0);
	assert_int_eq(tnode_count(&e.node, TNODE_INFOS), 0);
}

// A client with the default protocols connects to a node limited to one version and uses it.
static void
tv_check_default_negotiates(atf_test_result* __result__, int node_version)
{
	TV_SCOPED(e);
	assert_true(tv_start(&e, node_version, NULL));

	as_error err;
	as_status status = tv_connect(&e, &err);
	assert_int_eq(status, AEROSPIKE_OK);

	int version = tv_negotiated_version(&e);
	assert_int_eq(version, node_version);

	tv_res r;
	tv_put(&e, false, &r);
	assert_int_eq(r.code, AEROSPIKE_OK);
}

// A client is connected over its only version when the node stops accepting it (for example a
// node rolled back to a release without TLS 1.3). A put needs a new connection, whose handshake
// fails: the error is a connection error, not in doubt, and no request reached the node.
static void
tv_check_put_after_node_change(atf_test_result* __result__, bool async, int client_version,
	const char* protocols, int node_version)
{
	TV_SCOPED(e);
	assert_true(tv_start(&e, client_version, protocols));

	as_error err;
	as_status status = tv_connect(&e, &err);
	assert_int_eq(status, AEROSPIKE_OK);

	tnode_set_version(&e.node, node_version);

	uint32_t accepts = tnode_count(&e.node, TNODE_ACCEPTS);
	uint32_t rejected = tnode_count(&e.node, TNODE_REJECTED);
	uint32_t requests = tnode_count(&e.node, TNODE_REQUESTS);
	uint32_t tls_failures = as_load_uint32(&e.cnode->conn_tls_handshake_failures);

	tv_res r;
	tv_put(&e, async, &r);

#if !AS_EVENT_LIB_DEFINED
	uint32_t attempts = TV_ATTEMPTS_SYNC;
#elif defined(AS_USE_LIBUV)
	uint32_t attempts = async ? TV_ATTEMPTS_LIBUV : TV_ATTEMPTS_SYNC;
#else
	uint32_t attempts = async ? TV_ATTEMPTS_EVENT : TV_ATTEMPTS_SYNC;
#endif

	// Let the node's thread of the last attempt finish.
	tnode_wait(&e.node, TNODE_REJECTED, rejected + attempts, 2000);

	uint32_t tls_failures_delta = as_load_uint32(&e.cnode->conn_tls_handshake_failures) -
		tls_failures;

	info("put: %d '%s' in_doubt %d, attempts (accepts) %u rejected %u tls failures %u", r.code,
		r.message, r.in_doubt, tnode_count(&e.node, TNODE_ACCEPTS) - accepts,
		tnode_count(&e.node, TNODE_REJECTED) - rejected, tls_failures_delta);

	assert_true(r.code == AEROSPIKE_ERR_CONNECTION || r.code == AEROSPIKE_ERR_TLS_ERROR ||
		r.code == AEROSPIKE_ERR_ASYNC_CONNECTION);
	assert_false(r.in_doubt);

	// A version mismatch is not a rejected client certificate.
	assert_null(strstr(r.message, "rejected"));
	assert_int_eq(tls_failures_delta, attempts);
	assert_int_eq(tnode_count(&e.node, TNODE_REQUESTS), requests);
	assert_int_eq(tnode_count(&e.node, TNODE_ACCEPTS) - accepts, attempts);
	assert_int_eq(tnode_count(&e.node, TNODE_REJECTED) - rejected, attempts);
}

//---------------------------------
// Test Cases: tls_version
//---------------------------------

TEST(tls13_client_tls12_node_connect_fails, "a client limited to TLS 1.3 fails to connect to a TLS 1.2 node")
{
	tv_check_connect_fails(__result__, TLS1_2_VERSION, "TLSv1.3");
}

TEST(tls12_client_tls13_node_connect_fails, "a client limited to TLS 1.2 fails to connect to a TLS 1.3 node")
{
	tv_check_connect_fails(__result__, TLS1_3_VERSION, "TLSv1.2");
}

TEST(default_client_tls12_node_uses_tls12, "a client with the default protocols uses TLS 1.2 with a TLS 1.2 node")
{
	tv_check_default_negotiates(__result__, TLS1_2_VERSION);
}

TEST(default_client_tls13_node_uses_tls13, "a client with the default protocols uses TLS 1.3 with a TLS 1.3 node")
{
	tv_check_default_negotiates(__result__, TLS1_3_VERSION);
}

TEST(tls13_client_node_drops_tls13_put_fails, "a put after the node stopped accepting TLS 1.3 fails and is not in doubt")
{
	tv_check_put_after_node_change(__result__, false, TLS1_3_VERSION, "TLSv1.3", TLS1_2_VERSION);
}

TEST(tls12_client_node_drops_tls12_put_fails, "a put after the node stopped accepting TLS 1.2 fails and is not in doubt")
{
	tv_check_put_after_node_change(__result__, false, TLS1_2_VERSION, "TLSv1.2", TLS1_3_VERSION);
}

SUITE(tls_version, "CLIENT-6260 TLS version negotiation with a node limited to one version")
{
	suite_add(tls13_client_tls12_node_connect_fails);
	suite_add(tls12_client_tls13_node_connect_fails);
	suite_add(default_client_tls12_node_uses_tls12);
	suite_add(default_client_tls13_node_uses_tls13);
	suite_add(tls13_client_node_drops_tls13_put_fails);
	suite_add(tls12_client_node_drops_tls12_put_fails);
}

//---------------------------------
// Test Cases: tls_version_async
//---------------------------------

#if AS_EVENT_LIB_DEFINED

TEST(tls13_client_node_drops_tls13_put_fails_async, "an async put after the node stopped accepting TLS 1.3 fails and is not in doubt")
{
	tv_check_put_after_node_change(__result__, true, TLS1_3_VERSION, "TLSv1.3", TLS1_2_VERSION);
}

TEST(tls12_client_node_drops_tls12_put_fails_async, "an async put after the node stopped accepting TLS 1.2 fails and is not in doubt")
{
	tv_check_put_after_node_change(__result__, true, TLS1_2_VERSION, "TLSv1.2", TLS1_3_VERSION);
}

SUITE(tls_version_async, "CLIENT-6260 TLS version negotiation with a node limited to one version, async commands")
{
	suite_add(tls13_client_node_drops_tls13_put_fails_async);
	suite_add(tls12_client_node_drops_tls12_put_fails_async);
}

#endif

#else

SUITE(tls_version, "CLIENT-6260 TLS version negotiation with a node limited to one version")
{
}

#if AS_EVENT_LIB_DEFINED
SUITE(tls_version_async, "CLIENT-6260 TLS version negotiation with a node limited to one version, async commands")
{
}
#endif

#endif // DISCOVERY_FAKE_SERVERS
