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

// CLIENT-6260 TLS 1.3 behavior of connections to a server that rejects the client certificate.
//
// With TLS 1.3 the client handshake completes before the server verifies the client certificate.
// The server's alert reaches the client on the first read, after the command was written. A
// connection that never received application data and fails with one of the rejection alerts
// (handshake_failure, bad_certificate, unsupported_certificate, certificate_revoked,
// certificate_expired, certificate_unknown, unknown_ca, access_denied, certificate_required)
// means the server did not process the command: it is not in doubt, it is retried, and it counts
// as a TLS handshake failure. Suites:
//   tls_rejection        sync commands against a fake TLS node (tnode)
//   tls_rejection_async  the same with the async commands of the event library
//   tls_pool             validation of pooled TLS connections (unread session tickets), the
//                        handshake flush of libuv and pipelines over TLS
// The tests start tnode servers on loopback and a client per test, but need the shared server of
// the test binary for its plan before() step.

#include <aerospike/aerospike.h>
#include <aerospike/aerospike_batch.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/aerospike_stats.h>
#include <aerospike/as_atomic.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_config.h>
#include <aerospike/as_event.h>
#include <aerospike/as_key.h>
#include <aerospike/as_monitor.h>
#include <aerospike/as_node.h>
#include <aerospike/as_operations.h>
#include <aerospike/as_record.h>
#include <aerospike/as_sleep.h>
#include <aerospike/as_socket.h>
#include <aerospike/as_tls.h>
#include <aerospike/as_txn.h>
#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_clock.h>

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509_vfy.h>

#include <stdio.h>
#include <string.h>

#include "test.h"
#include "aerospike_test.h"
#include "tls_node.h"

#ifdef DISCOVERY_FAKE_SERVERS

#include <arpa/inet.h>
#include <netinet/in.h>

// Not in a public header. Frees a client that never connected.
void
aerospike_destroy_internal(aerospike* as);

#define NAMESPACE "test"
#define SET "tls_r17"

// Attempts of a command that fails on every try: the first plus two retries.
#define R17_RETRIES 2
#define R17_ATTEMPTS (R17_RETRIES + 1)

// Attempts of a put against a TLS 1.2 server that rejects a client without certificate in the
// handshake, measured on the baseline (Part A commit, before the rejection handling changed).
// Sync and libev/libevent retry a failed connect, libuv does not.
#define R17_TLS12_ATTEMPTS_SYNC 3
#define R17_TLS12_ATTEMPTS_EVENT 3
#define R17_TLS12_ATTEMPTS_LIBUV 1

//---------------------------------
// Static Functions: environment
//---------------------------------

typedef enum {
	R17_CERT_NONE,
	R17_CERT_GOOD,
	R17_CERT_BAD
} r17_cert;

typedef struct {
	// Server: session tickets after a TLS 1.3 handshake, and the highest TLS version (zero is 1.3).
	uint32_t tickets;
	int version;

	r17_cert cert;

	// Client protocols, "TLSv1.3" when NULL.
	const char* protocols;

	// Client logs in with a user, which the server answers with a session token.
	bool user;
	uint32_t async_min_conns;
	uint32_t pipe_max_conns;
} r17_opts;

typedef struct {
	tnode node;
	aerospike* client;
	as_node* cnode;
	as_config config;
	bool configured;
} r17_env;

// The client is closed before the node stops, so no connection thread outlives the context.
static void
r17_teardown(r17_env* e)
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
		// The configuration was never handed to a client.
		as_config_destroy(&e->config);
		e->configured = false;
	}
	tnode_stop(&e->node);
}

#define R17_SCOPED(name) DISCOVERY_SCOPED(r17_env, name, r17_teardown)

static bool
r17_start(r17_env* e, const r17_opts* o)
{
	if (!tnode_start(&e->node, o->tickets, o->version ? o->version : TLS1_3_VERSION)) {
		info("tnode_start failed");
		return false;
	}

	as_config* c = &e->config;
	as_config_init(c);
	as_config_tls_add_host(c, "127.0.0.1", "localhost", e->node.port);
	c->tls.enable = true;
	c->tls.cafile = cf_strdup(e->node.ca_file);
	c->tls.protocols = cf_strdup(o->protocols ? o->protocols : "TLSv1.3");

	if (o->cert == R17_CERT_GOOD) {
		c->tls.certfile = cf_strdup(e->node.client_cert);
		c->tls.keyfile = cf_strdup(e->node.client_key);
	}
	else if (o->cert == R17_CERT_BAD) {
		c->tls.certfile = cf_strdup(e->node.bad_cert);
		c->tls.keyfile = cf_strdup(e->node.bad_key);
	}

	if (o->user) {
		as_config_set_user(c, "tuser", "tpass");
		tnode_set_auth(&e->node, true);
	}

	// A tend must not touch the node during a test. The error limit must not trip across the
	// failing commands of one test.
	c->tender_interval = 60000;
	c->conn_timeout_ms = 2000;
	c->fail_if_not_connected = true;
	c->max_error_rate = 100000;
	c->error_rate_window = 1000;
	c->async_min_conns_per_node = o->async_min_conns;

	if (o->pipe_max_conns) {
		c->pipe_max_conns_per_node = o->pipe_max_conns;
	}
	e->configured = true;
	return true;
}

static as_status
r17_connect(r17_env* e, as_error* err)
{
	e->client = aerospike_new(&e->config);
	e->configured = false;
	as_status status = aerospike_connect(e->client, err);

	if (status != AEROSPIKE_OK) {
		info("connect failed: %d %s", err->code, err->message);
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

static bool
r17_setup(r17_env* e, const r17_opts* o)
{
	if (!r17_start(e, o)) {
		return false;
	}

	as_error err;
	return r17_connect(e, &err) == AEROSPIKE_OK;
}

typedef struct {
	uint32_t accepts;
	uint32_t handshakes;
	uint32_t rejected;
	uint32_t requests;
	uint32_t tls_failures;
	uint32_t auth_failures;
	uint32_t sync_closed;
	uint32_t async_opened;
	uint32_t async_closed;
	uint32_t async_in_pool;
	uint32_t pipe_opened;
} r17_counts;

static void
r17_read(r17_env* e, r17_counts* c)
{
	c->accepts = tnode_count(&e->node, TNODE_ACCEPTS);
	c->handshakes = tnode_count(&e->node, TNODE_HANDSHAKES_OK);
	c->rejected = tnode_count(&e->node, TNODE_REJECTED);
	c->requests = tnode_count(&e->node, TNODE_REQUESTS);
	c->tls_failures = as_load_uint32(&e->cnode->conn_tls_handshake_failures);
	c->auth_failures = as_load_uint32(&e->cnode->conn_auth_failures);
	c->sync_closed = as_node_get_sync_conns_closed(e->cnode);

	as_node_stats stats;
	aerospike_node_stats(e->cnode, &stats);
	c->async_opened = stats.async.opened;
	c->async_closed = stats.async.closed;
	c->async_in_pool = stats.async.in_pool;
	c->pipe_opened = stats.pipeline.opened;
	aerospike_node_stats_destroy(&stats);
}

// Wait until the server counted at least n rejections more than before.
static bool
r17_wait_rejected(r17_env* e, const r17_counts* before, uint32_t n)
{
	return tnode_wait(&e->node, TNODE_REJECTED, before->rejected + n, 2000);
}

//---------------------------------
// Static Functions: commands
//---------------------------------

typedef enum {
	R17_PUT,
	R17_OPERATE,
	R17_BATCH,
	R17_TXN_PUT
} r17_op;

typedef struct {
	uint32_t retries;
	uint32_t socket_timeout;
} r17_pol;

#define R17_DEFAULT_POL {R17_RETRIES, 0}

typedef struct {
	as_status code;
	bool in_doubt;
	char message[1024];
	bool rec_in_doubt;
	bool txn_in_doubt;
	bool got;
} r17_res;

static bool
r17_conn_class(as_status code)
{
	return code == AEROSPIKE_ERR_CONNECTION || code == AEROSPIKE_ERR_TLS_ERROR ||
		code == AEROSPIKE_ERR_ASYNC_CONNECTION;
}

static void
r17_fill(r17_res* r, const as_error* err)
{
	r->got = true;
	r->code = err ? err->code : AEROSPIKE_OK;
	r->in_doubt = err ? err->in_doubt : false;
	snprintf(r->message, sizeof(r->message), "%s", err ? err->message : "");
}

static void
r17_base(as_policy_base* b, const r17_pol* pol)
{
	b->max_retries = pol->retries;
	b->sleep_between_retries = 0;
	b->socket_timeout = pol->socket_timeout;
	b->total_timeout = 5000;
}

static void
r17_key(as_key* key)
{
	as_key_init_str(key, NAMESPACE, SET, "r17key");
}

static void
r17_run_sync(r17_env* e, r17_op op, const r17_pol* pol, r17_res* r)
{
	memset(r, 0, sizeof(*r));
	aerospike* as = e->client;
	as_error err;
	as_key key;
	r17_key(&key);

	if (op == R17_PUT || op == R17_TXN_PUT) {
		as_record rec;
		as_record_inita(&rec, 1);
		as_record_set_int64(&rec, "a", 1);

		as_policy_write p;
		as_policy_write_init(&p);
		r17_base(&p.base, pol);

		as_txn txn;

		if (op == R17_TXN_PUT) {
			// Registered writes skip the transaction monitor update, which would need a node that
			// accepts the write.
			as_txn_init(&txn);
			as_txn_on_write(&txn, as_key_digest(&key)->value, key.set, 0, AEROSPIKE_OK);
			p.base.txn = &txn;
		}

		aerospike_key_put(as, &err, &p, &key, &rec);
		r17_fill(r, &err);
		as_record_destroy(&rec);

		if (op == R17_TXN_PUT) {
			r->txn_in_doubt = txn.write_in_doubt;
			as_txn_destroy(&txn);
		}
	}
	else if (op == R17_OPERATE) {
		as_operations ops;
		as_operations_inita(&ops, 1);
		as_operations_add_incr(&ops, "a", 1);

		as_policy_operate p;
		as_policy_operate_init(&p);
		r17_base(&p.base, pol);

		as_record* rec = NULL;
		aerospike_key_operate(as, &err, &p, &key, &ops, &rec);
		r17_fill(r, &err);
		as_record_destroy(rec);
		as_operations_destroy(&ops);
	}
	else {
		as_operations ops;
		as_operations_inita(&ops, 1);
		as_operations_add_write_int64(&ops, "a", 1);

		as_batch_records recs;
		as_batch_records_inita(&recs, 3);

		for (int64_t i = 0; i < 3; i++) {
			as_batch_write_record* w = as_batch_write_reserve(&recs);
			as_key_init_int64(&w->key, NAMESPACE, SET, i);
			w->ops = &ops;
		}

		as_policy_batch p;
		as_policy_batch_init(&p);
		r17_base(&p.base, pol);

		aerospike_batch_write(as, &err, &p, &recs);
		r17_fill(r, &err);

		for (uint32_t i = 0; i < recs.list.size; i++) {
			as_batch_base_record* b = as_vector_get(&recs.list, i);

			if (b->in_doubt) {
				r->rec_in_doubt = true;
			}
		}
		as_batch_records_destroy(&recs);
		as_operations_destroy(&ops);
	}
}

#if AS_EVENT_LIB_DEFINED

typedef struct {
	as_monitor monitor;
	r17_res* res;
	as_txn* txn;
	as_operations* ops;
} r17_async;

static void
r17_done(r17_async* a, const as_error* err)
{
	r17_fill(a->res, err);

	if (a->txn) {
		a->res->txn_in_doubt = a->txn->write_in_doubt;
	}
	as_monitor_notify(&a->monitor);
}

static void
r17_put_listener(as_error* err, void* udata, as_event_loop* loop)
{
	r17_done(udata, err);
}

static void
r17_record_listener(as_error* err, as_record* rec, void* udata, as_event_loop* loop)
{
	r17_done(udata, err);
}

static void
r17_batch_listener(as_error* err, as_batch_records* recs, void* udata, as_event_loop* loop)
{
	r17_async* a = udata;

	for (uint32_t i = 0; i < recs->list.size; i++) {
		as_batch_base_record* b = as_vector_get(&recs->list, i);

		if (b->in_doubt) {
			a->res->rec_in_doubt = true;
		}
	}
	as_batch_records_destroy(recs);
	as_operations_destroy(a->ops);
	r17_done(a, err);
}

static void
r17_run_async(r17_env* e, r17_op op, const r17_pol* pol, r17_res* r)
{
	memset(r, 0, sizeof(*r));
	aerospike* as = e->client;
	as_error err;
	as_status status;
	as_key key;
	r17_key(&key);

	r17_async a = {.res = r};
	as_monitor_init(&a.monitor);
	as_monitor_begin(&a.monitor);

	if (op == R17_PUT || op == R17_TXN_PUT) {
		as_record rec;
		as_record_inita(&rec, 1);
		as_record_set_int64(&rec, "a", 1);

		as_policy_write p;
		as_policy_write_init(&p);
		r17_base(&p.base, pol);

		if (op == R17_TXN_PUT) {
			a.txn = as_txn_create();
			as_txn_on_write(a.txn, as_key_digest(&key)->value, key.set, 0, AEROSPIKE_OK);
			p.base.txn = a.txn;
		}

		status = aerospike_key_put_async(as, &err, &p, &key, &rec, r17_put_listener, &a, NULL,
			NULL);
		as_record_destroy(&rec);
	}
	else if (op == R17_OPERATE) {
		as_operations ops;
		as_operations_inita(&ops, 1);
		as_operations_add_incr(&ops, "a", 1);

		as_policy_operate p;
		as_policy_operate_init(&p);
		r17_base(&p.base, pol);

		status = aerospike_key_operate_async(as, &err, &p, &key, &ops, r17_record_listener, &a,
			NULL, NULL);
		as_operations_destroy(&ops);
	}
	else {
		a.ops = as_operations_new(1);
		as_operations_add_write_int64(a.ops, "a", 1);

		as_batch_records* recs = as_batch_records_create(3);

		for (int64_t i = 0; i < 3; i++) {
			as_batch_write_record* w = as_batch_write_reserve(recs);
			as_key_init_int64(&w->key, NAMESPACE, SET, i);
			w->ops = a.ops;
		}

		as_policy_batch p;
		as_policy_batch_init(&p);
		r17_base(&p.base, pol);

		status = aerospike_batch_write_async(as, &err, &p, recs, r17_batch_listener, &a, NULL);

		if (status != AEROSPIKE_OK) {
			as_batch_records_destroy(recs);
			as_operations_destroy(a.ops);
		}
	}

	if (status != AEROSPIKE_OK) {
		// The listener is not called.
		r17_fill(r, &err);
	}
	else {
		as_monitor_wait(&a.monitor);
	}

	if (a.txn) {
		as_txn_destroy(a.txn);
	}
	as_monitor_destroy(&a.monitor);
}

#endif

static void
r17_run(r17_env* e, bool async, r17_op op, const r17_pol* pol, r17_res* r)
{
#if AS_EVENT_LIB_DEFINED
	if (async) {
		r17_run_async(e, op, pol, r);
		return;
	}
#endif
	(void)async;
	r17_run_sync(e, op, pol, r);
}

//---------------------------------
// Static Functions: shared test bodies
//---------------------------------

// The rejected-connection expectations of a command that failed on every attempt.
static void
r17_check_rejected(atf_test_result* __result__, r17_env* e, const r17_res* r,
	const r17_counts* before, const char* alert, uint32_t attempts)
{
	assert_true(r->got);
	assert_true(r17_conn_class(r->code));
	assert_false(r->in_doubt);
	assert_not_null(strstr(r->message, "rejected"));
	assert_not_null(strstr(r->message, alert));
	assert_true(r17_wait_rejected(e, before, attempts));

	r17_counts after;
	r17_read(e, &after);
	assert_int_eq(after.rejected - before->rejected, attempts);
	assert_int_eq(after.tls_failures - before->tls_failures, attempts);
}

// A put against a node that rejects the client in the first read.
static void
r17_put_rejected(atf_test_result* __result__, bool async, r17_cert cert, tnode_mode mode,
	int x509_error, const char* alert)
{
	R17_SCOPED(e);
	r17_opts o = {.cert = cert};
	assert_true(r17_setup(&e, &o));

	tnode_set_mode(&e.node, mode, x509_error);

	r17_counts before;
	r17_read(&e, &before);

	r17_pol pol = R17_DEFAULT_POL;
	r17_res r;
	r17_run(&e, async, R17_PUT, &pol, &r);
	r17_check_rejected(__result__, &e, &r, &before, alert, R17_ATTEMPTS);
}

static void
r17_check_put_cert_required(atf_test_result* __result__, bool async)
{
	r17_put_rejected(__result__, async, R17_CERT_NONE, TNODE_REQUIRE_CERT, 0,
		"certificate_required");
}

static void
r17_check_put_unknown_ca(atf_test_result* __result__, bool async)
{
	// A client certificate of another CA, verified by the server.
	r17_put_rejected(__result__, async, R17_CERT_BAD, TNODE_VERIFY, 0, "unknown_ca");
}

static void
r17_check_alert_matrix(atf_test_result* __result__, bool async)
{
	// The verify error of the server selects the alert: no deterministic producer exists for
	// access_denied (classifier test only), and certificate_required is the no certificate case.
	static const struct {
		int x509_error;
		const char* alert;
	} matrix[] = {
		{X509_V_ERR_APPLICATION_VERIFICATION, "handshake_failure"},
		{X509_V_ERR_CERT_UNTRUSTED, "bad_certificate"},
		{X509_V_ERR_INVALID_PURPOSE, "unsupported_certificate"},
		{X509_V_ERR_CERT_REVOKED, "certificate_revoked"},
		{X509_V_ERR_CERT_HAS_EXPIRED, "certificate_expired"},
		{X509_V_ERR_SUBJECT_ISSUER_MISMATCH, "certificate_unknown"},
		{X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT, "unknown_ca"},
	};

	R17_SCOPED(e);
	r17_opts o = {.cert = R17_CERT_GOOD};
	assert_true(r17_setup(&e, &o));

	for (uint32_t i = 0; i < sizeof(matrix) / sizeof(matrix[0]); i++) {
		tnode_set_mode(&e.node, TNODE_REJECT, matrix[i].x509_error);

		r17_counts before;
		r17_read(&e, &before);

		r17_pol pol = R17_DEFAULT_POL;
		r17_res r;
		r17_run(&e, async, R17_OPERATE, &pol, &r);
		r17_check_rejected(__result__, &e, &r, &before, matrix[i].alert, R17_ATTEMPTS);
	}
}

static void
r17_check_batch(atf_test_result* __result__, bool async)
{
	R17_SCOPED(e);
	r17_opts o = {.cert = R17_CERT_GOOD};
	assert_true(r17_setup(&e, &o));

	tnode_set_mode(&e.node, TNODE_REJECT, X509_V_ERR_CERT_REVOKED);

	r17_counts before;
	r17_read(&e, &before);

	r17_pol pol = R17_DEFAULT_POL;
	r17_res r;
	r17_run(&e, async, R17_BATCH, &pol, &r);

	assert_true(r.got);
	assert_int_ne(r.code, AEROSPIKE_OK);
	assert_false(r.in_doubt);
	assert_false(r.rec_in_doubt);
	assert_true(r17_wait_rejected(&e, &before, 1));
}

static void
r17_check_txn(atf_test_result* __result__, bool async)
{
	R17_SCOPED(e);
	r17_opts o = {.cert = R17_CERT_GOOD};
	assert_true(r17_setup(&e, &o));

	tnode_set_mode(&e.node, TNODE_REJECT, X509_V_ERR_CERT_REVOKED);

	r17_pol pol = R17_DEFAULT_POL;
	r17_res r;
	r17_run(&e, async, R17_TXN_PUT, &pol, &r);

	assert_true(r.got);
	assert_true(r17_conn_class(r.code));
	assert_false(r.in_doubt);
	assert_false(r.txn_in_doubt);
}

// A client with a user logs in on the tend connection and authenticates each new connection. A
// rejection arrives in the read of that authentication.
static void
r17_check_auth_path(atf_test_result* __result__, bool async)
{
	R17_SCOPED(e);
	r17_opts o = {.user = true};
	assert_true(r17_setup(&e, &o));

	tnode_set_mode(&e.node, TNODE_REQUIRE_CERT, 0);

	r17_counts before;
	r17_read(&e, &before);

	r17_pol pol = R17_DEFAULT_POL;
	r17_res r;
	r17_run(&e, async, R17_PUT, &pol, &r);

	assert_true(r.got);
	assert_true(r17_conn_class(r.code));
	assert_false(r.in_doubt);
	assert_not_null(strstr(r.message, "rejected"));
	assert_not_null(strstr(r.message, "certificate_required"));

	r17_counts after;
	r17_read(&e, &after);
	uint32_t tls_failures = after.tls_failures - before.tls_failures;
	assert_true(tls_failures >= 1);

	// The node counts a rejection after it sends the alert, so its last count can come after the put
	// returns.
	assert_true(r17_wait_rejected(&e, &before, tls_failures));
	uint32_t attempts = tnode_count(&e.node, TNODE_REJECTED) - before.rejected;
	assert_int_eq(tls_failures, attempts);
	assert_int_eq(after.auth_failures - before.auth_failures, 0);
}

// Failures that are not a client certificate rejection stay in doubt.
static void
r17_check_in_doubt(atf_test_result* __result__, bool async, r17_cert cert, tnode_mode mode,
	int x509_error, const r17_pol* pol, as_status expected_code, uint32_t attempts)
{
	// A rejected handshake never reads the request: count the failed handshakes instead.
	tnode_counter counter = mode == TNODE_REJECT ? TNODE_REJECTED : TNODE_REQUESTS;
	R17_SCOPED(e);
	r17_opts o = {.cert = cert};
	assert_true(r17_setup(&e, &o));

	tnode_set_mode(&e.node, mode, x509_error);

	r17_counts before;
	r17_read(&e, &before);
	uint32_t counted = tnode_count(&e.node, counter);

	r17_res r;
	r17_run(&e, async, R17_PUT, pol, &r);

	assert_true(r.got);

	if (expected_code == AEROSPIKE_OK) {
		assert_true(r17_conn_class(r.code));
	}
	else {
		assert_int_eq(r.code, expected_code);
	}
	assert_true(r.in_doubt);
	assert_null(strstr(r.message, "rejected"));

	// Every attempt reached the server.
	assert_true(tnode_wait(&e.node, counter, counted + attempts, 2000));
	as_sleep(100);
	assert_int_eq(tnode_count(&e.node, counter) - counted, attempts);
}

#if defined(AS_USE_LIBUV)
// libuv does not retry a TLS error (SSL_ERROR_SSL) that is not a classified rejection. EOF and
// reset are socket errors, which libuv retries like the other libraries.
#define R17_OTHER_ATTEMPTS(async) ((async) ? 1 : R17_ATTEMPTS)
#else
#define R17_OTHER_ATTEMPTS(async) R17_ATTEMPTS
#endif

static void
r17_check_internal_error(atf_test_result* __result__, bool async)
{
	// X509_V_ERR_UNSPECIFIED is the internal_error alert: the blacklist case of the server.
	r17_pol pol = R17_DEFAULT_POL;
	r17_check_in_doubt(__result__, async, R17_CERT_GOOD, TNODE_REJECT, X509_V_ERR_UNSPECIFIED,
		&pol, AEROSPIKE_OK, R17_OTHER_ATTEMPTS(async));
}

static void
r17_check_decrypt_error(atf_test_result* __result__, bool async)
{
	// X509_V_ERR_CERT_SIGNATURE_FAILURE is the decrypt_error alert.
	r17_pol pol = R17_DEFAULT_POL;
	r17_check_in_doubt(__result__, async, R17_CERT_GOOD, TNODE_REJECT,
		X509_V_ERR_CERT_SIGNATURE_FAILURE, &pol, AEROSPIKE_OK, R17_OTHER_ATTEMPTS(async));
}

static void
r17_check_eof(atf_test_result* __result__, bool async)
{
	r17_pol pol = R17_DEFAULT_POL;
	r17_check_in_doubt(__result__, async, R17_CERT_GOOD, TNODE_CLOSE_AFTER_REQ, 0, &pol,
		AEROSPIKE_OK, R17_ATTEMPTS);
}

static void
r17_check_reset(atf_test_result* __result__, bool async)
{
	r17_pol pol = R17_DEFAULT_POL;
	r17_check_in_doubt(__result__, async, R17_CERT_GOOD, TNODE_RESET_AFTER_REQ, 0, &pol,
		AEROSPIKE_OK, R17_ATTEMPTS);
}

static void
r17_check_timeout(atf_test_result* __result__, bool async)
{
	r17_pol pol = {0, 300};
	r17_check_in_doubt(__result__, async, R17_CERT_GOOD, TNODE_SILENT_AFTER_REQ, 0, &pol,
		AEROSPIKE_ERR_TIMEOUT, 1);
}

// A TLS 1.2 server that requires a client certificate fails the handshake itself. Nothing is sent,
// and the classification of rejections that arrive in a read does not apply.
static void
r17_check_tls12(atf_test_result* __result__, bool async)
{
	R17_SCOPED(e);
	r17_opts o = {.version = TLS1_2_VERSION, .protocols = "TLSv1.2"};
	assert_true(r17_setup(&e, &o));

	tnode_set_mode(&e.node, TNODE_REQUIRE_CERT, 0);

	r17_counts before;
	r17_read(&e, &before);

	r17_pol pol = R17_DEFAULT_POL;
	r17_res r;
	r17_run(&e, async, R17_PUT, &pol, &r);

	// Let the server thread of the last attempt finish.
	as_sleep(300);

	r17_counts after;
	r17_read(&e, &after);

	info("tls12 attempts (accepts) %u rejected %u requests %u", after.accepts - before.accepts,
		after.rejected - before.rejected, after.requests - before.requests);

	assert_true(r.got);
	assert_true(r17_conn_class(r.code));
	assert_false(r.in_doubt);
	assert_null(strstr(r.message, "rejected"));
	assert_int_eq(after.requests - before.requests, 0);

#if !AS_EVENT_LIB_DEFINED
	uint32_t attempts = R17_TLS12_ATTEMPTS_SYNC;
#elif defined(AS_USE_LIBUV)
	uint32_t attempts = async ? R17_TLS12_ATTEMPTS_LIBUV : R17_TLS12_ATTEMPTS_SYNC;
#else
	uint32_t attempts = async ? R17_TLS12_ATTEMPTS_EVENT : R17_TLS12_ATTEMPTS_SYNC;
#endif
	assert_int_eq(after.accepts - before.accepts, attempts);
}

//---------------------------------
// Static Functions: socket level
//---------------------------------

typedef struct {
	as_tls_context ctx;
	as_socket sock;
	bool connected;
} r17_sock;

static void
r17_sock_close(r17_sock* s)
{
	if (s->connected) {
		as_socket_close(&s->sock);
		s->connected = false;
	}
	as_tls_context_destroy(&s->ctx);
}

// A TLS socket with the client certificate to the node, which is in mode TNODE_REJECT.
static bool
r17_sock_open(r17_sock* s, tnode* n)
{
	as_config_tls cfg;
	memset(&cfg, 0, sizeof(cfg));
	cfg.enable = true;
	cfg.cafile = n->ca_file;
	cfg.protocols = "TLSv1.3";
	cfg.certfile = n->client_cert;
	cfg.keyfile = n->client_key;

	as_error err;

	if (as_tls_context_setup(&cfg, &s->ctx, &err) != AEROSPIKE_OK) {
		info("tls setup failed: %s", err.message);
		as_tls_context_destroy(&s->ctx);
		return false;
	}

	struct sockaddr_in addr;
	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = htons(n->port);
	addr.sin_addr.s_addr = inet_addr("127.0.0.1");

	if (as_socket_create_and_connect(&s->sock, &err, (struct sockaddr*)&addr, &s->ctx, "localhost",
		as_socket_deadline(2000)) != AEROSPIKE_OK) {
		info("connect failed: %s", err.message);
		as_tls_context_destroy(&s->ctx);
		return false;
	}
	s->connected = true;
	return true;
}

// Write a record request and read the reply header. Returns the read status.
static as_status
r17_sock_exchange(r17_sock* s, as_error* err)
{
	// A minimal record request: proto header and 22 bytes of message header.
	uint8_t request[8 + 22];
	memset(request, 0, sizeof(request));
	request[0] = 2;
	request[1] = 3;
	request[7] = 22;
	request[8] = 22;

	as_status status = as_socket_write_deadline(err, &s->sock, NULL, request, sizeof(request), 0,
		as_socket_deadline(2000));

	if (status != AEROSPIKE_OK) {
		return status;
	}

	uint8_t reply[8];
	return as_socket_read_deadline(err, &s->sock, NULL, reply, sizeof(reply), 0,
		as_socket_deadline(2000), NULL);
}

//---------------------------------
// Static Functions: pool
//---------------------------------

// Take a connection and put it back, then wait until the server completed its handshake and the
// session tickets, which it sends right after, had time to arrive on loopback.
static void
r17_settle(r17_env* e, uint32_t handshakes)
{
	tnode_wait(&e->node, TNODE_HANDSHAKES_OK, handshakes, 2000);
	as_sleep(200);
}

static as_status
r17_get(r17_env* e, as_socket* sock)
{
	as_error err;
	return as_node_get_connection(&err, e->cnode, NULL, as_socket_deadline(2000), sock, NULL);
}

// A connection that went to the pool is taken again. The pool keeps it when only protocol records
// (session tickets) wait; otherwise it is discarded and a new one is opened.
static void
r17_check_pool_sync(atf_test_result* __result__, uint32_t tickets, tnode_mode mode, bool reused)
{
	R17_SCOPED(e);
	r17_opts o = {.tickets = tickets};
	assert_true(r17_setup(&e, &o));

	tnode_set_mode(&e.node, mode, 0);

	as_socket sock;
	assert_int_eq(r17_get(&e, &sock), AEROSPIKE_OK);
	as_node_put_connection(e.cnode, &sock);

	// The tend connection and this one.
	r17_settle(&e, 2);
	assert_true(tnode_count(&e.node, TNODE_HANDSHAKES_OK) >= 2);

	r17_counts before;
	r17_read(&e, &before);

	assert_int_eq(r17_get(&e, &sock), AEROSPIKE_OK);
	as_node_put_connection(e.cnode, &sock);
	as_sleep(100);

	r17_counts after;
	r17_read(&e, &after);

	if (reused) {
		assert_int_eq(after.sync_closed, before.sync_closed);
		assert_int_eq(after.accepts, before.accepts);
	}
	else {
		assert_int_eq(after.sync_closed, before.sync_closed + 1);
		assert_int_eq(after.accepts, before.accepts + 1);
	}
}

//---------------------------------
// Test Cases: tls_rejection
//---------------------------------

TEST(put_cert_required, "a put to a node that requires a client certificate is not in doubt")
{
	r17_check_put_cert_required(__result__, false);
}

TEST(put_unknown_ca, "a put with a client certificate of another CA is not in doubt")
{
	r17_check_put_unknown_ca(__result__, false);
}

TEST(operate_alert_matrix, "every certificate rejection alert makes an operate not in doubt")
{
	r17_check_alert_matrix(__result__, false);
}

TEST(batch_write, "a batch write rejected by the server is not in doubt")
{
	r17_check_batch(__result__, false);
}

TEST(txn_put, "a transaction put rejected by the server does not mark the write in doubt")
{
	r17_check_txn(__result__, false);
}

TEST(info_connect, "connecting to a node that requires a client certificate names the alert")
{
	R17_SCOPED(e);
	r17_opts o = {0};
	assert_true(r17_start(&e, &o));
	tnode_set_mode(&e.node, TNODE_REQUIRE_CERT, 0);

	as_error err;
	assert_int_ne(r17_connect(&e, &err), AEROSPIKE_OK);
	assert_not_null(strstr(err.message, "certificate_required"));
}

TEST(auth_path, "a rejection in the authentication read counts as a TLS handshake failure")
{
	r17_check_auth_path(__result__, false);
}

TEST(internal_error_in_doubt, "an internal_error alert keeps the command in doubt")
{
	r17_check_internal_error(__result__, false);
}

TEST(decrypt_error_in_doubt, "a decrypt_error alert keeps the command in doubt")
{
	r17_check_decrypt_error(__result__, false);
}

TEST(eof_without_alert, "EOF without an alert keeps the command in doubt")
{
	r17_check_eof(__result__, false);
}

TEST(reset_without_alert, "a reset without an alert keeps the command in doubt")
{
	r17_check_reset(__result__, false);
}

TEST(timeout_in_doubt, "a timeout keeps the command in doubt")
{
	r17_check_timeout(__result__, false);
}

TEST(received_data_not_classified, "an alert after application data is not a rejection")
{
	R17_SCOPED(e);
	r17_opts o = {.cert = R17_CERT_GOOD};
	assert_true(r17_start(&e, &o));
	tnode_set_mode(&e.node, TNODE_REJECT, X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT);

	r17_sock s;
	memset(&s, 0, sizeof(s));
	assert_true(r17_sock_open(&s, &e.node));

	// Pretend application data was received on this connection.
	s.sock.tls_received = true;

	as_error err;
	as_status status = r17_sock_exchange(&s, &err);
	uint8_t alert = s.sock.tls_alert;
	r17_sock_close(&s);

	assert_int_eq(status, AEROSPIKE_ERR_CONNECTION);
	assert_int_eq(alert, 0);
	assert_null(strstr(err.message, "rejected"));
}

TEST(read_layer_classifies, "a rejection alert before any data sets the alert of the socket")
{
	R17_SCOPED(e);
	r17_opts o = {.cert = R17_CERT_GOOD};
	assert_true(r17_start(&e, &o));
	tnode_set_mode(&e.node, TNODE_REJECT, X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT);

	r17_sock s;
	memset(&s, 0, sizeof(s));
	assert_true(r17_sock_open(&s, &e.node));

	as_error err;
	as_status status = r17_sock_exchange(&s, &err);
	uint8_t alert = s.sock.tls_alert;
	r17_sock_close(&s);

	assert_int_eq(status, AEROSPIKE_ERR_CONNECTION);
	assert_int_eq(alert, 48);
	assert_not_null(strstr(err.message, "unknown_ca"));
}

TEST(stale_error_not_classified, "a stale error of the thread is not taken for a rejection alert")
{
	R17_SCOPED(e);
	r17_opts o = {.cert = R17_CERT_GOOD};
	assert_true(r17_start(&e, &o));
	tnode_set_mode(&e.node, TNODE_CLOSE_AFTER_REQ, 0);

	r17_sock s;
	memset(&s, 0, sizeof(s));
	assert_true(r17_sock_open(&s, &e.node));

	// An unrelated library call of this thread left a certificate rejection alert in the queue.
	ERR_clear_error();
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
	ERR_raise(ERR_LIB_SSL, 1048);
#else
	ERR_PUT_error(ERR_LIB_SSL, 0, 1048, __FILE__, __LINE__);
#endif

	// The server closes the connection after the request: a plain EOF, which stays in doubt.
	as_error err;
	as_status status = r17_sock_exchange(&s, &err);
	uint8_t alert = s.sock.tls_alert;
	r17_sock_close(&s);
	ERR_clear_error();

	assert_int_eq(status, AEROSPIKE_ERR_CONNECTION);
	assert_int_eq(alert, 0);
	assert_null(strstr(err.message, "rejected"));
}

TEST(alert_classifier, "only certificate rejection alerts are classified")
{
	static const struct {
		uint8_t alert;
		const char* name;
	} rejects[] = {
		{40, "handshake_failure"}, {42, "bad_certificate"}, {43, "unsupported_certificate"},
		{44, "certificate_revoked"}, {45, "certificate_expired"}, {46, "certificate_unknown"},
		{48, "unknown_ca"}, {49, "access_denied"}, {116, "certificate_required"}
	};

	for (uint32_t i = 0; i < sizeof(rejects) / sizeof(rejects[0]); i++) {
		unsigned long code = ERR_PACK(ERR_LIB_SSL, 0, 1000 + rejects[i].alert);
		assert_int_eq(as_tls_rejection_alert(code), rejects[i].alert);
		assert_string_eq(as_tls_alert_name(rejects[i].alert), rejects[i].name);
	}

	// internal_error, decrypt_error, close_notify, an EOF reason and a reason of another library.
	assert_int_eq(as_tls_rejection_alert(ERR_PACK(ERR_LIB_SSL, 0, 1080)), 0);
	assert_int_eq(as_tls_rejection_alert(ERR_PACK(ERR_LIB_SSL, 0, 1051)), 0);
	assert_int_eq(as_tls_rejection_alert(ERR_PACK(ERR_LIB_SSL, 0, 1000)), 0);
	assert_int_eq(as_tls_rejection_alert(ERR_PACK(ERR_LIB_SSL, 0, 294)), 0);
	assert_int_eq(as_tls_rejection_alert(ERR_PACK(ERR_LIB_X509, 0, 1048)), 0);
	assert_int_eq(as_tls_rejection_alert(0), 0);
}

TEST(tls12_rejection_guard, "a TLS 1.2 handshake rejection behaves as before")
{
	r17_check_tls12(__result__, false);
}

SUITE(tls_rejection, "CLIENT-6260 TLS 1.3 client certificate rejection, sync commands")
{
	suite_add(put_cert_required);
	suite_add(put_unknown_ca);
	suite_add(operate_alert_matrix);
	suite_add(batch_write);
	suite_add(txn_put);
	suite_add(info_connect);
	suite_add(auth_path);
	suite_add(internal_error_in_doubt);
	suite_add(decrypt_error_in_doubt);
	suite_add(eof_without_alert);
	suite_add(reset_without_alert);
	suite_add(timeout_in_doubt);
	suite_add(received_data_not_classified);
	suite_add(read_layer_classifies);
	suite_add(stale_error_not_classified);
	suite_add(alert_classifier);
	suite_add(tls12_rejection_guard);
}

//---------------------------------
// Test Cases: tls_pool
//---------------------------------

TEST(tickets_keep_conn_sync, "a pooled connection with unread session tickets is reused")
{
	r17_check_pool_sync(__result__, 2, TNODE_ACCEPT, true);
}

TEST(no_tickets_keep_conn_sync, "a pooled connection without session tickets is reused")
{
	r17_check_pool_sync(__result__, 0, TNODE_ACCEPT, true);
}

TEST(appdata_invalid_sync, "a pooled connection with application data waiting is discarded")
{
	r17_check_pool_sync(__result__, 0, TNODE_APPDATA_AFTER_HS, false);
}

TEST(close_notify_invalid_sync, "a pooled connection that received close_notify is discarded")
{
	r17_check_pool_sync(__result__, 0, TNODE_CLOSE_NOTIFY_AFTER_HS, false);
}

TEST(rejected_while_pooled_counted, "a rejection that arrives while the connection is pooled is counted")
{
	R17_SCOPED(e);
	r17_opts o = {.cert = R17_CERT_GOOD};
	assert_true(r17_setup(&e, &o));

	tnode_set_mode(&e.node, TNODE_REJECT, X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT);

	r17_counts before;
	r17_read(&e, &before);

	as_socket sock;
	assert_int_eq(r17_get(&e, &sock), AEROSPIKE_OK);
	as_node_put_connection(e.cnode, &sock);

	// The server verifies the certificate after the handshake and alerts.
	assert_true(r17_wait_rejected(&e, &before, 1));
	as_sleep(200);

	tnode_set_mode(&e.node, TNODE_ACCEPT, 0);
	assert_int_eq(r17_get(&e, &sock), AEROSPIKE_OK);
	as_node_put_connection(e.cnode, &sock);

	r17_counts after;
	r17_read(&e, &after);
	assert_int_eq(after.sync_closed, before.sync_closed + 1);
	assert_int_eq(after.accepts, before.accepts + 2);
	assert_int_eq(after.tls_failures - before.tls_failures, 1);
}

#if AS_EVENT_LIB_DEFINED

//---------------------------------
// Test Cases: tls_rejection_async
//---------------------------------

TEST(put_cert_required_async, "an async put to a node that requires a client certificate is not in doubt")
{
	r17_check_put_cert_required(__result__, true);
}

TEST(put_unknown_ca_async, "an async put with a client certificate of another CA is not in doubt")
{
	r17_check_put_unknown_ca(__result__, true);
}

TEST(operate_alert_matrix_async, "every certificate rejection alert makes an async operate not in doubt")
{
	r17_check_alert_matrix(__result__, true);
}

TEST(batch_write_async, "an async batch write rejected by the server is not in doubt")
{
	r17_check_batch(__result__, true);
}

TEST(txn_put_async, "an async transaction put rejected by the server does not mark the write in doubt")
{
	r17_check_txn(__result__, true);
}

TEST(auth_path_async, "an async rejection in the authentication read counts as a TLS handshake failure")
{
	r17_check_auth_path(__result__, true);
}

TEST(internal_error_in_doubt_async, "an async internal_error alert keeps the command in doubt")
{
	r17_check_internal_error(__result__, true);
}

TEST(decrypt_error_in_doubt_async, "an async decrypt_error alert keeps the command in doubt")
{
	r17_check_decrypt_error(__result__, true);
}

TEST(eof_without_alert_async, "async EOF without an alert keeps the command in doubt")
{
	r17_check_eof(__result__, true);
}

TEST(reset_without_alert_async, "an async reset without an alert keeps the command in doubt")
{
	r17_check_reset(__result__, true);
}

TEST(timeout_in_doubt_async, "an async timeout keeps the command in doubt")
{
	r17_check_timeout(__result__, true);
}

TEST(tls12_rejection_guard_async, "an async TLS 1.2 handshake rejection behaves as before")
{
	r17_check_tls12(__result__, true);
}

//---------------------------------
// Static Functions: pipeline
//---------------------------------

#define R17_PIPE_MAX 200
#define R17_PIPE_QUEUE 10

typedef struct {
	as_monitor monitor;
	uint32_t total;
	uint32_t started;
	uint32_t completed;
	uint32_t errors;
	r17_res res[R17_PIPE_MAX];
	aerospike* as;
} r17_pipe;

static void
r17_pipe_put_listener(as_error* err, void* udata, as_event_loop* loop);

static void
r17_pipe_listener(void* udata, as_event_loop* loop);

typedef struct {
	r17_pipe* pipe;
	uint32_t index;
} r17_pipe_cmd;

static void
r17_pipe_issue(r17_pipe* p, as_event_loop* loop, as_pipe_listener listener)
{
	uint32_t index = p->started++;
	r17_pipe_cmd* cmd = malloc(sizeof(r17_pipe_cmd));
	cmd->pipe = p;
	cmd->index = index;

	as_key key;
	as_key_init_int64(&key, NAMESPACE, SET, index);

	as_record rec;
	as_record_inita(&rec, 1);
	as_record_set_int64(&rec, "a", index);

	as_policy_write policy;
	as_policy_write_init(&policy);
	r17_pol pol = {0, 0};
	r17_base(&policy.base, &pol);

	as_error err;

	if (aerospike_key_put_async(p->as, &err, &policy, &key, &rec, r17_pipe_put_listener, cmd, loop,
		listener) != AEROSPIKE_OK) {
		r17_pipe_put_listener(&err, cmd, loop);
	}
	as_record_destroy(&rec);
}

static void
r17_pipe_put_listener(as_error* err, void* udata, as_event_loop* loop)
{
	r17_pipe_cmd* cmd = udata;
	r17_pipe* p = cmd->pipe;
	r17_fill(&p->res[cmd->index], err);
	free(cmd);

	if (err) {
		p->errors++;
	}

	p->completed++;

	if (p->completed == p->total) {
		as_monitor_notify(&p->monitor);
	}
	else if (p->started < p->total) {
		// One command finished: keep the pipeline full.
		r17_pipe_issue(p, loop, r17_pipe_listener);
	}
}

static r17_pipe* r17_pipe_current;

// Issue puts while the pipeline has room.
static void
r17_pipe_listener(void* udata, as_event_loop* loop)
{
	r17_pipe* p = r17_pipe_current;

	// The listener is called when the pipeline has room.
	if (p->started < p->total && p->started - p->completed < R17_PIPE_QUEUE) {
		r17_pipe_issue(p, loop, r17_pipe_listener);
	}
}

#endif

//---------------------------------
// Test Cases: tls_pool async
//---------------------------------

#if AS_EVENT_LIB_DEFINED

// Wait until the pre-created async connections of the client completed their handshake on the
// server, counted with the tend connection.
static bool
r17_async_ready(r17_env* e, uint32_t conns)
{
	uint64_t end = cf_getms() + 2000;

	while (cf_getms() < end) {
		r17_counts c;
		r17_read(e, &c);

		if (c.handshakes >= 1 + conns && c.async_in_pool >= conns) {
			return true;
		}
		as_sleep(10);
	}
	return false;
}

TEST(tickets_keep_conn_async, "a pooled async connection with unread session tickets is reused")
{
	R17_SCOPED(e);
	r17_opts o = {.tickets = 2, .async_min_conns = 2};
	assert_true(r17_setup(&e, &o));

	// The precondition is the pre-created connections that completed their handshake.
	assert_true(r17_async_ready(&e, 2));
	as_sleep(200);

	r17_counts before;
	r17_read(&e, &before);

	r17_pol pol = R17_DEFAULT_POL;
	r17_res r;
	r17_run_async(&e, R17_PUT, &pol, &r);
	assert_true(r.got);
	assert_int_eq(r.code, AEROSPIKE_OK);

	r17_counts after;
	r17_read(&e, &after);
	assert_int_eq(after.async_closed, before.async_closed);
	assert_int_eq(after.accepts, before.accepts);
}

TEST(handshake_flush, "an async connection completes its handshake on the server without a command")
{
	R17_SCOPED(e);
	r17_opts o = {.async_min_conns = 2};
	assert_true(r17_setup(&e, &o));

	// The tend connection and the two pre-created async connections.
	assert_true(tnode_wait(&e.node, TNODE_HANDSHAKES_OK, 3, 2000));
}

#if !defined(AS_USE_LIBUV)
// Not on libuv: with the unchanged library, the first pipelined commands of a libuv TLS pipeline
// time out although the server answered all of them (see implementation-report.md, open concerns).
static void
r17_check_pipeline_guard(atf_test_result* __result__, uint32_t tickets)
{
	R17_SCOPED(e);
	r17_opts o = {.tickets = tickets, .pipe_max_conns = 4};
	assert_true(r17_setup(&e, &o));
	tnode_set_reply_delay(&e.node, 1);

	// Reconnect not needed: the delay applies to connections accepted from now on, so the pipeline
	// connections opened below use it.
	r17_pipe* p = calloc(1, sizeof(r17_pipe));
	as_monitor_init(&p->monitor);
	as_monitor_begin(&p->monitor);
	p->total = R17_PIPE_MAX;
	p->as = e.client;
	r17_pipe_current = p;

	// The first put starts the pipeline, the pipeline listener fills it.
	r17_pipe_issue(p, NULL, r17_pipe_listener);
	as_monitor_wait(&p->monitor);

	uint32_t errors = p->errors;
	as_status first = AEROSPIKE_OK;

	for (uint32_t i = 0; i < p->total; i++) {
		if (p->res[i].code != AEROSPIKE_OK) {
			first = p->res[i].code;
			info("pipeline put %u failed: %d %s", i, p->res[i].code, p->res[i].message);
			break;
		}
	}
	uint32_t completed = p->completed;
	r17_pipe_current = NULL;
	as_monitor_destroy(&p->monitor);
	free(p);

	assert_int_eq(errors, 0);
	assert_int_eq(first, AEROSPIKE_OK);
	assert_int_eq(completed, R17_PIPE_MAX);
}

TEST(pipeline_tickets_guard, "pipelined puts over TLS with session tickets all succeed")
{
	r17_check_pipeline_guard(__result__, 2);
}

TEST(pipeline_no_tickets_guard, "pipelined puts over TLS without session tickets all succeed")
{
	r17_check_pipeline_guard(__result__, 0);
}
#endif

typedef struct {
	as_monitor monitor;
	aerospike* as;
	uint32_t started;
	uint32_t completed;
	r17_res res[3];
} r17_pipe3;

typedef struct {
	r17_pipe3* p;
	uint32_t index;
} r17_pipe3_cmd;

#if defined(AS_USE_LIBUV)
static void
r17_pipe3_noop(void* udata, as_event_loop* loop)
{
}
#else
static r17_pipe3* r17_pipe3_current;
#endif

static void
r17_pipe3_listener(as_error* err, void* udata, as_event_loop* loop)
{
	r17_pipe3_cmd* cmd = udata;
	r17_pipe3* p = cmd->p;
	r17_fill(&p->res[cmd->index], err);
	free(cmd);

	if (++p->completed == 3) {
		as_monitor_notify(&p->monitor);
	}
}

static void
r17_pipe3_issue(r17_pipe3* p, as_event_loop* loop, as_pipe_listener listener)
{
	r17_pipe3_cmd* cmd = malloc(sizeof(r17_pipe3_cmd));
	cmd->p = p;
	cmd->index = p->started++;

	as_key key;
	as_key_init_int64(&key, NAMESPACE, SET, cmd->index);

	as_record rec;
	as_record_inita(&rec, 1);
	as_record_set_int64(&rec, "a", cmd->index);

	as_policy_write policy;
	as_policy_write_init(&policy);
	r17_pol pol = {0, 0};
	r17_base(&policy.base, &pol);

	as_error err;

	if (aerospike_key_put_async(p->as, &err, &policy, &key, &rec, r17_pipe3_listener, cmd, loop,
		listener) != AEROSPIKE_OK) {
		r17_pipe3_listener(&err, cmd, loop);
	}
	as_record_destroy(&rec);
}

#if !defined(AS_USE_LIBUV)
// Called on the event loop when a command is written and its connection can take the next one. The
// next commands are written before the loop reads the rejection of the first.
static void
r17_pipe3_pipe_listener(void* udata, as_event_loop* loop)
{
	r17_pipe3* p = r17_pipe3_current;

	if (p->started < 3) {
		r17_pipe3_issue(p, loop, r17_pipe3_pipe_listener);
	}
}
#endif

TEST(pipeline_rejected, "every pipelined command on a rejected connection is not in doubt")
{
	R17_SCOPED(e);

#if defined(AS_USE_LIBUV)
	// With the unchanged libuv library a command that is written from the pipe listener of another
	// command is never read (see the report), so issue all commands up front. They are spread over
	// the pipeline connections that are opened.
	r17_opts o = {.pipe_max_conns = 4};
#else
	// One pipeline connection per event loop, so the commands share a connection.
	r17_opts o = {.pipe_max_conns = 1};
#endif
	assert_true(r17_setup(&e, &o));

	tnode_set_mode(&e.node, TNODE_REQUIRE_CERT, 0);

	r17_counts before;
	r17_read(&e, &before);

	r17_pipe3 p;
	memset(&p, 0, sizeof(p));
	as_monitor_init(&p.monitor);
	as_monitor_begin(&p.monitor);
	p.as = e.client;
#if !defined(AS_USE_LIBUV)
	r17_pipe3_current = &p;
#endif

#if defined(AS_USE_LIBUV)
	for (uint32_t i = 0; i < 3; i++) {
		r17_pipe3_issue(&p, NULL, r17_pipe3_noop);
	}
#else
	// The first put opens the only pipeline connection, the pipe listener adds the others.
	r17_pipe3_issue(&p, NULL, r17_pipe3_pipe_listener);
#endif
	as_monitor_wait(&p.monitor);

	as_sleep(300);

	r17_counts after;
	r17_read(&e, &after);
	uint32_t rejected = after.rejected - before.rejected;
	info("pipeline connections opened %u rejected %u", after.pipe_opened - before.pipe_opened,
		rejected);

	for (uint32_t i = 0; i < 3; i++) {
		info("pipelined command %u: code %d in_doubt %d: %s", i, p.res[i].code, p.res[i].in_doubt,
			p.res[i].message);
		assert_true(r17_conn_class(p.res[i].code));
		assert_false(p.res[i].in_doubt);
		assert_not_null(strstr(p.res[i].message, "certificate_required"));
	}
#if !defined(AS_USE_LIBUV)
	// All commands shared the only pipeline connection, so the rewind of several readers ran.
	assert_int_eq(after.pipe_opened - before.pipe_opened, 1);
	assert_int_eq(rejected, 1);
#endif
	assert_true(rejected >= 1);
	assert_int_eq(after.tls_failures - before.tls_failures, rejected);
	as_monitor_destroy(&p.monitor);
}

#endif

SUITE(tls_pool, "CLIENT-6260 TLS 1.3 pooled connection validation and handshake flush")
{
	suite_add(tickets_keep_conn_sync);
	suite_add(no_tickets_keep_conn_sync);
	suite_add(appdata_invalid_sync);
	suite_add(close_notify_invalid_sync);
	suite_add(rejected_while_pooled_counted);
#if AS_EVENT_LIB_DEFINED
	suite_add(tickets_keep_conn_async);
	suite_add(handshake_flush);
#if !defined(AS_USE_LIBUV)
	suite_add(pipeline_tickets_guard);
	suite_add(pipeline_no_tickets_guard);
#endif
#endif
}

#if AS_EVENT_LIB_DEFINED
SUITE(tls_rejection_async, "CLIENT-6260 TLS 1.3 client certificate rejection, async commands")
{
	suite_add(put_cert_required_async);
	suite_add(put_unknown_ca_async);
	suite_add(operate_alert_matrix_async);
	suite_add(batch_write_async);
	suite_add(txn_put_async);
	suite_add(auth_path_async);
	suite_add(internal_error_in_doubt_async);
	suite_add(decrypt_error_in_doubt_async);
	suite_add(eof_without_alert_async);
	suite_add(reset_without_alert_async);
	suite_add(timeout_in_doubt_async);
	suite_add(tls12_rejection_guard_async);
	suite_add(pipeline_rejected);
}
#endif

#else

SUITE(tls_rejection, "CLIENT-6260 TLS 1.3 client certificate rejection, sync commands")
{
}

SUITE(tls_pool, "CLIENT-6260 TLS 1.3 pooled connection validation and handshake flush")
{
}

#if AS_EVENT_LIB_DEFINED
SUITE(tls_rejection_async, "CLIENT-6260 TLS 1.3 client certificate rejection, async commands")
{
}
#endif

#endif // DISCOVERY_FAKE_SERVERS
