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

// FIPS 140-3 auth: no bcrypt in FIPS mode, INTERNAL refused. Also what each login sends:
// EXTERNAL logins send no bcrypt hash, in or out of FIPS mode, and change_password from an
// EXTERNAL client fails in the client.
//
// Each test switches OpenSSL's FIPS state at runtime and restores it before asserting, so a failed
// assert never leaks FIPS mode into other suites. Tests that need a FIPS provider, a security-off
// server or PKI skip with a note when the run doesn't have one.

#include <aerospike/aerospike.h>
#include <aerospike/aerospike_info.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/as_admin.h>
#include <aerospike/as_admin_internal.h>
#include <aerospike/as_atomic.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_event.h>
#include <aerospike/as_log.h>
#include <aerospike/as_monitor.h>
#include <aerospike/as_node.h>
#include <aerospike/as_password.h>
#include <aerospike/as_record.h>
#include <aerospike/as_sleep.h>
#include <aerospike/as_socket.h>
#include <aerospike/as_tls.h>
#include <citrusleaf/alloc.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
#include <openssl/provider.h>
#endif
#include <pthread.h>
#include <string.h>

#include "../discovery_fake_node.h"
#include "../test.h"
#include "../tls_node.h"

//---------------------------------
// Globals
//---------------------------------

extern aerospike* as;
extern as_auth_mode g_auth_mode;

static bool g_fips_at_start;
static bool g_security_on;
static bool g_community;

//---------------------------------
// bcrypt call counter
//---------------------------------

// On Linux, project/test.mk links the test binary with --wrap=_crypt_blowfish_rn, the function
// every bcrypt path in the client ends in. Other platforms have no --wrap, so counts are skipped.
#if defined(AS_TEST_BCRYPT_WRAP)
static uint32_t g_bcrypt_calls;

char* __real__crypt_blowfish_rn(const char* key, const char* setting, char* output, int size);

char*
__wrap__crypt_blowfish_rn(const char* key, const char* setting, char* output, int size)
{
	as_incr_uint32(&g_bcrypt_calls);
	return __real__crypt_blowfish_rn(key, setting, output, size);
}

#define bcrypt_reset() as_store_uint32(&g_bcrypt_calls, 0)
#define assert_bcrypt(_expected_) assert_int_eq(as_load_uint32(&g_bcrypt_calls), (_expected_))
#else
#define bcrypt_reset()
#define assert_bcrypt(_expected_)
#endif

//---------------------------------
// FIPS state
//---------------------------------

#if OPENSSL_VERSION_NUMBER >= 0x30000000L
static OSSL_PROVIDER* g_fips_provider;
static OSSL_PROVIDER* g_base_provider;
#endif

// Put OpenSSL in FIPS mode. With a provider, load the FIPS and base providers first. Without one,
// only request FIPS, which is the "requested but no provider" state. Return false if this OpenSSL
// can't reach the asked-for state.
static bool
fips_enter(bool with_provider)
{
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
	if (with_provider) {
		g_fips_provider = OSSL_PROVIDER_try_load(NULL, "fips", 1);
		g_base_provider = OSSL_PROVIDER_try_load(NULL, "base", 1);
	}

	EVP_default_properties_enable_fips(NULL, 1);

	bool provider = OSSL_PROVIDER_available(NULL, "fips") == 1;
	return provider == with_provider;
#else
	return with_provider && FIPS_mode_set(1) == 1;
#endif
}

static void
fips_leave(void)
{
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
	EVP_default_properties_enable_fips(NULL, g_fips_at_start ? 1 : 0);

	if (g_base_provider) {
		OSSL_PROVIDER_unload(g_base_provider);
		g_base_provider = NULL;
	}

	if (g_fips_provider) {
		OSSL_PROVIDER_unload(g_fips_provider);
		g_fips_provider = NULL;
	}
#else
	FIPS_mode_set(g_fips_at_start ? 1 : 0);
#endif
	ERR_clear_error();
}

// Put OpenSSL in FIPS mode with a provider if one loads, or else request FIPS without one, which
// the client also treats as FIPS mode. TLS needs the provider.
static bool
fips_enter_any(void)
{
	if (fips_enter(true)) {
		return true;
	}
	fips_leave();
	return fips_enter(false);
}

// Put OpenSSL out of FIPS mode, even when the run started in it.
static void
fips_off(void)
{
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
	EVP_default_properties_enable_fips(NULL, 0);
#else
	FIPS_mode_set(0);
#endif
}

//---------------------------------
// FIPS warning capture
//---------------------------------

static uint32_t g_fips_warnings;
static as_log_callback g_saved_log_callback;

static bool
capture_log(as_log_level level, const char* func, const char* file, uint32_t line,
	const char* fmt, ...)
{
	if (level == AS_LOG_LEVEL_WARN && strstr(fmt, "FIPS provider")) {
		as_incr_uint32(&g_fips_warnings);
	}
	return true;
}

static void
capture_start(void)
{
	as_store_uint32(&g_fips_warnings, 0);
	g_saved_log_callback = g_as_log.callback;
	as_log_set_callback(capture_log);
}

static void
capture_stop(void)
{
	as_log_set_callback(g_saved_log_callback);
}

//---------------------------------
// Clusters
//---------------------------------

// The run's own login: PKI in the FIPS CI job, none against a security-off server.
static as_auth_mode
base_auth_mode(void)
{
	return g_auth_mode == AS_AUTH_PKI ? AS_AUTH_PKI : AS_AUTH_INTERNAL;
}

static bool
base_auth_works(void)
{
	return g_auth_mode == AS_AUTH_PKI || ! g_security_on;
}

static void
copy_string(char** dst, const char* src)
{
	*dst = src ? cf_strdup(src) : NULL;
}

// Same hosts and TLS settings as the global client, with the given login.
static void
fips_config(as_config* config, as_auth_mode mode, const char* user, const char* password)
{
	as_config_init(config);

	as_vector* hosts = as->config.hosts;

	for (uint32_t i = 0; i < hosts->size; i++) {
		as_host* host = as_vector_get(hosts, i);

		if (host->tls_name) {
			as_config_tls_add_host(config, host->name, host->tls_name, host->port);
		}
		else {
			as_config_add_host(config, host->name, host->port);
		}
	}

	as_config_tls* src = &as->config.tls;
	as_config_tls* dst = &config->tls;

	dst->enable = src->enable;
	copy_string(&dst->cafile, src->cafile);
	copy_string(&dst->castring, src->castring);
	copy_string(&dst->capath, src->capath);
	copy_string(&dst->protocols, src->protocols);
	copy_string(&dst->cipher_suite, src->cipher_suite);
	copy_string(&dst->cert_blacklist, src->cert_blacklist);
	copy_string(&dst->keyfile, src->keyfile);
	copy_string(&dst->keyfile_pw, src->keyfile_pw);
	copy_string(&dst->keystring, src->keystring);
	copy_string(&dst->certfile, src->certfile);
	copy_string(&dst->certstring, src->certstring);
	dst->crl_check = src->crl_check;
	dst->crl_check_all = src->crl_check_all;
	dst->log_session_info = src->log_session_info;
	dst->for_login_only = src->for_login_only;

	config->use_services_alternate = as->config.use_services_alternate;
	config->auth_mode = mode;

	// Direct copies, so a password-only config can be built: as_config_set_user() rejects it.
	if (user) {
		strcpy(config->user, user);
	}

	if (password) {
		strcpy(config->password, password);
	}
}

// On failure the client is already freed.
static as_status
fips_connect_config(aerospike* client, as_config* config, as_error* err)
{
	aerospike_init(client, config);

	as_status status = aerospike_connect(client, err);

	if (status != AEROSPIKE_OK) {
		// With event loops, aerospike_destroy() leaves the freeing to the cluster close, and a
		// failed connect has no cluster. Free the config directly, as discovery_contract.c does.
		if (as_event_loop_size > 0 && ! as_event_single_thread) {
			as_config_destroy(&client->config);
		}
		else {
			aerospike_destroy(client);
		}
	}
	return status;
}

static as_status
fips_connect(aerospike* client, as_auth_mode mode, const char* user, const char* password,
	as_error* err)
{
	as_config config;
	fips_config(&config, mode, user, password);
	return fips_connect_config(client, &config, err);
}

static void
fips_close(aerospike* client)
{
	as_error err;
	aerospike_close(client, &err);
	aerospike_destroy(client);
}

// Connect with the run's own login and report the cluster's FIPS flag, or -1 on failure.
static int
fips_flag_at_connect(void)
{
	aerospike client;
	as_error err;

	if (fips_connect(&client, base_auth_mode(), NULL, NULL, &err) != AEROSPIKE_OK) {
		info("connect failed: %d %s", err.code, err.message);
		return -1;
	}

	int fips = client.cluster->fips ? 1 : 0;
	fips_close(&client);
	return fips;
}

// The server applies user changes a moment after the admin call returns. Wait until the user
// exists, or no longer exists, for up to 5 seconds.
static bool
wait_user(aerospike* client, const char* name, bool exists)
{
	for (int i = 0; i < 50; i++) {
		as_error err;
		as_user* user = NULL;
		as_status status = aerospike_query_user(client, &err, NULL, name, &user);

		if (user) {
			as_user_destroy(user);
		}

		if ((status == AEROSPIKE_OK) == exists) {
			return true;
		}
		as_sleep(100);
	}
	return false;
}

// Drop a user and wait until it is gone. Return false if it is still there.
static bool
drop_user(aerospike* client, const char* name)
{
	as_error err;
	aerospike_drop_user(client, &err, NULL, name);
	return wait_user(client, name, false);
}

// What a login with a user gets from a server with security off. Enterprise answers
// SECURITY_NOT_ENABLED, which the client treats as success. Community has no security and answers
// SECURITY_NOT_SUPPORTED, which fails the connect after the client has hashed, or not.
static as_status
user_login_status(void)
{
	return g_community ? AEROSPIKE_SECURITY_NOT_SUPPORTED : AEROSPIKE_OK;
}

// What a user admin call gets: success with security on. With it off, Enterprise answers
// SECURITY_NOT_ENABLED and Community SECURITY_NOT_SUPPORTED.
static as_status
admin_status(void)
{
	if (g_security_on) {
		return AEROSPIKE_OK;
	}
	return g_community ? AEROSPIKE_SECURITY_NOT_SUPPORTED : AEROSPIKE_SECURITY_NOT_ENABLED;
}

static bool
server_is_community(void)
{
	as_error err;
	char* result = NULL;

	if (aerospike_info_any(as, &err, NULL, "edition", &result) != AEROSPIKE_OK) {
		return false;
	}

	bool community = result && strstr(result, "Community");
	cf_free(result);
	return community;
}

static bool
server_security_on(void)
{
	as_error err;
	char* result = NULL;

	if (aerospike_info_any(as, &err, NULL, "get-config:context=security", &result) !=
		AEROSPIKE_OK) {
		return false;
	}

	bool on = result && strstr(result, "enable-security=true");
	cf_free(result);
	return on;
}

// change_password from an EXTERNAL client, for its own user and for another user. named is true
// when both errors name EXTERNAL authentication.
static void
external_change_password(aerospike* client, as_status* own, as_status* other, bool* named)
{
	as_error err;
	*own = aerospike_change_password(client, &err, NULL, NULL, "fips_pass2");
	bool own_named = strstr(err.message, "EXTERNAL authentication") != NULL;

	*other = aerospike_change_password(client, &err, NULL, "fips_other", "fips_pass2");
	*named = own_named && strstr(err.message, "EXTERNAL authentication") != NULL;
}

//---------------------------------
// Fake nodes
//---------------------------------

#if defined(DISCOVERY_FAKE_SERVERS)

// What a connect to a fake node did: the connect result, the cluster's FIPS flag and password
// hash, and the connections and LOGINs the node received.
typedef struct wire_result_s {
	as_status status;
	as_error err;
	bool fips;
	char hash[AS_PASSWORD_HASH_SIZE];
	uint32_t accepts;
	fake_logins logins;
} wire_result;

// A client of one fake node. No periodic tend runs during a test.
static void
wire_config(as_config* config, as_auth_mode mode, const char* user, const char* password)
{
	as_config_init(config);
	config->auth_mode = mode;

	if (user) {
		strcpy(config->user, user);
	}

	if (password) {
		strcpy(config->password, password);
	}

	config->tender_interval = 60000;
	config->conn_timeout_ms = 2000;
	config->fail_if_not_connected = true;
}

// Connect, note what the cluster made, and close.
static void
wire_connect(as_config* config, wire_result* r)
{
	aerospike client;
	r->status = fips_connect_config(&client, config, &r->err);

	if (r->status != AEROSPIKE_OK) {
		return;
	}

	r->fips = client.cluster->fips;

	if (client.cluster->password_hash) {
		snprintf(r->hash, sizeof(r->hash), "%s", client.cluster->password_hash);
	}
	fips_close(&client);
}

// Log in to a fake node without TLS.
static void
wire_plain(as_auth_mode mode, const char* user, const char* password, wire_result* r)
{
	memset(r, 0, sizeof(wire_result));
	DISCOVERY_SCOPED(fnode, node, fnode_stop);

	if (! fnode_start(&node, "fips_wire")) {
		r->status = AEROSPIKE_ERR_CLIENT;
		snprintf(r->err.message, sizeof(r->err.message), "fnode_start failed");
		return;
	}

	as_config config;
	wire_config(&config, mode, user, password);
	as_config_add_host(&config, "127.0.0.1", node.port);
	wire_connect(&config, r);

	r->accepts = fnode_get(&node, &node.accepts);
	fnode_get_logins(&node, &r->logins);
}

// A client of the started TLS 1.3 node n, with n's client certificate when cert is true.
static void
wire_tls_config(as_config* config, tnode* n, as_auth_mode mode, const char* user,
	const char* password, bool cert)
{
	wire_config(config, mode, user, password);
	as_config_tls_add_host(config, "127.0.0.1", "localhost", n->port);
	config->tls.enable = true;
	config->tls.cafile = cf_strdup(n->ca_file);
	config->tls.protocols = cf_strdup("TLSv1.3");

	if (cert) {
		config->tls.certfile = cf_strdup(n->client_cert);
		config->tls.keyfile = cf_strdup(n->client_key);
	}
}

// Log in to a fake node over TLS 1.3, with the node's client certificate when cert is true.
static void
wire_tls(as_auth_mode mode, const char* user, const char* password, bool cert, wire_result* r)
{
	memset(r, 0, sizeof(wire_result));
	DISCOVERY_SCOPED(tnode, node, tnode_stop);

	if (! tnode_start(&node, 0, TLS1_3_VERSION)) {
		r->status = AEROSPIKE_ERR_CLIENT;
		snprintf(r->err.message, sizeof(r->err.message), "tnode_start failed");
		return;
	}

	as_config config;
	wire_tls_config(&config, &node, mode, user, password, cert);
	wire_connect(&config, r);

	r->accepts = tnode_count(&node, TNODE_ACCEPTS);
	tnode_get_logins(&node, &r->logins);
}

// The LOGIN is well formed and carries exactly these fields in this order. A NULL value isn't
// compared.
static bool
login_fields_are(const fake_login* login, uint8_t count, const uint8_t* ids,
	const char* const* values)
{
	if (! login->valid) {
		info("malformed LOGIN");
		return false;
	}

	if (login->count != count) {
		info("LOGIN has %u fields, expected %u", login->count, count);
		return false;
	}

	for (uint8_t i = 0; i < count; i++) {
		if (login->ids[i] != ids[i]) {
			info("LOGIN field %u has id %u, expected %u", i, login->ids[i], ids[i]);
			return false;
		}

		if (values[i] && strcmp(login->values[i], values[i]) != 0) {
			info("LOGIN field %u is \"%s\", expected \"%s\"", i, login->values[i], values[i]);
			return false;
		}
	}
	return true;
}

// Every LOGIN the node received was the same, well formed, and carried exactly these fields in
// this order. A NULL value isn't compared.
static bool
login_is(const fake_logins* logins, uint8_t count, const uint8_t* ids, const char* const* values)
{
	if (logins->count == 0) {
		info("no LOGIN received");
		return false;
	}

	if (logins->diffs != 0) {
		info("%u of %u LOGINs differ from the first", logins->diffs, logins->count);
		return false;
	}
	return login_fields_are(&logins->first, count, ids, values);
}

// Connect an EXTERNAL_INSECURE client as fips_user to the started node n. With tokens, n answers
// LOGIN with a session token and every other admin message with success.
static as_status
wire_open(fnode* n, bool tokens, aerospike* client, as_error* err)
{
	fnode_set_tokens(n, tokens);

	as_config config;
	wire_config(&config, AS_AUTH_EXTERNAL_INSECURE, "fips_user", "fips_pass");
	as_config_add_host(&config, "127.0.0.1", n->port);
	return fips_connect_config(client, &config, err);
}

// Make the token mode node n reject the session token. A connection whose token is rejected asks
// the tend thread to log in again. Return true when it did within 3 seconds.
static bool
wire_relogin(fnode* n, aerospike* client)
{
	uint32_t logins = fnode_get(n, &n->logins);
	fnode_set_auth_result(n, AEROSPIKE_EXPIRED_SESSION);

	as_status status = as_node_authenticate_connection(client->cluster, as_socket_deadline(1000));
	bool relogged = status == AEROSPIKE_EXPIRED_SESSION &&
		fnode_wait(n, &n->logins, logins + 1, 3000);

	fnode_set_auth_result(n, AEROSPIKE_OK);
	return relogged;
}

// Connect to the started node n without tokens, call external_change_password(), and count the
// admin messages the two calls sent.
static as_status
wire_change_password(fnode* n, as_status* own, as_status* other, bool* named, uint32_t* sent)
{
	aerospike client;
	as_error err;
	as_status status = wire_open(n, false, &client, &err);

	if (status == AEROSPIKE_OK) {
		// Without tokens, the node counts every admin message it gets as a login.
		uint32_t before = fnode_get(n, &n->logins);
		external_change_password(&client, own, other, named);
		*sent = fnode_get(n, &n->logins) - before;
		fips_close(&client);
	}
	return status;
}

#endif // DISCOVERY_FAKE_SERVERS

//---------------------------------
// Suite setup
//---------------------------------

static bool
before(atf_suite* suite)
{
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
	g_fips_at_start = EVP_default_properties_is_fips_enabled(NULL) == 1;
#else
	g_fips_at_start = FIPS_mode() != 0;
#endif
	g_security_on = server_security_on();
	g_community = server_is_community();
	return true;
}

static bool
after(atf_suite* suite)
{
	fips_leave();
	return true;
}

#define skip_unless(_cond_, _why_) \
	if (! (_cond_)) { info("skipped: %s", _why_); return; }

//---------------------------------
// Detection
//---------------------------------

TEST(fips_detect_off, "not in FIPS mode when OpenSSL doesn't require FIPS")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	fips_off();
	bool mode = as_fips_mode();
	int flag = fips_flag_at_connect();
	fips_leave();

	assert_false(mode);
	assert_int_eq(flag, 0);
}

TEST(fips_detect_on, "in FIPS mode when OpenSSL requires FIPS and a provider is loaded")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	bool mode = as_fips_mode();
	int flag = fips_flag_at_connect();
	fips_leave();

	assert_true(mode);
	assert_int_eq(flag, 1);
}

static void*
call_fips_mode(void* udata)
{
	for (int i = 0; i < 50; i++) {
		as_fips_mode();
	}
	return NULL;
}

TEST(fips_detect_no_provider, "FIPS requested without a provider: FIPS mode, warned once")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	if (! fips_enter(false)) {
		fips_leave();
		info("skipped: a FIPS provider is loaded, or OpenSSL 1.x");
		return;
	}

	capture_start();

	bool mode = as_fips_mode();
	int flags[3];

	// With TLS, OpenSSL in this state can't create a TLS context ("library has no ciphers"), so
	// connect fails before the client's check. Without TLS, connect and read the cluster's flag.
	for (int i = 0; i < 3; i++) {
		flags[i] = as->config.tls.enable ? (as_fips_mode() ? 1 : 0) : fips_flag_at_connect();
	}

	pthread_t threads[16];

	for (int i = 0; i < 16; i++) {
		pthread_create(&threads[i], NULL, call_fips_mode, NULL);
	}

	for (int i = 0; i < 16; i++) {
		pthread_join(threads[i], NULL);
	}

	uint32_t warnings = as_load_uint32(&g_fips_warnings);
	capture_stop();
	fips_leave();

	assert_true(mode);

	for (int i = 0; i < 3; i++) {
		assert_int_eq(flags[i], 1);
	}

	// The warning is once per process. If the run started in this state, it was already logged.
	if (g_fips_at_start) {
		assert_true(warnings <= 1);
	}
	else {
		assert_int_eq(warnings, 1);
	}
}

TEST(fips_no_provider_refuses, "no FIPS provider: INTERNAL and password calls get 53, no bcrypt")
{
	// With TLS, OpenSSL in this state can't create a TLS context, so nothing connects.
	skip_unless(! as->config.tls.enable, "needs a run without TLS");
	skip_unless(! g_security_on, "needs a security-off server");

	if (! fips_enter(false)) {
		fips_leave();
		info("skipped: a FIPS provider is loaded, or OpenSSL 1.x");
		return;
	}

	aerospike client;
	as_error err;
	bcrypt_reset();

	as_status internal = fips_connect(&client, AS_AUTH_INTERNAL, "fips_user", "fips_pass", &err);
	bool internal_message = internal != AEROSPIKE_OK && strstr(err.message, "FIPS 140-3") != NULL;

	if (internal == AEROSPIKE_OK) {
		fips_close(&client);
	}

	as_status external = fips_connect(&client, AS_AUTH_EXTERNAL_INSECURE, "fips_user", "fips_pass",
		&err);
	bool external_fips = external == AEROSPIKE_OK && client.cluster->fips;
	bool no_hash = external == AEROSPIKE_OK && client.cluster->password_hash == NULL;

	if (external == AEROSPIKE_OK) {
		fips_close(&client);
	}

	as_status status = fips_connect(&client, base_auth_mode(), NULL, NULL, &err);

	if (status != AEROSPIKE_OK) {
		fips_leave();
		assert_int_eq(status, AEROSPIKE_OK);
	}

	const char* roles[] = {"read-write"};
	as_status create = aerospike_create_user(&client, &err, NULL, "fips_user", "fips_pass", roles,
		1);
	as_status set = aerospike_set_password(&client, &err, NULL, "fips_user", "fips_pass");
	as_status change = aerospike_change_password(&client, &err, NULL, "fips_user", "fips_pass");

	fips_close(&client);
	fips_leave();

	assert_int_eq(internal, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_true(internal_message);
	assert_int_eq(external, user_login_status());

	// Only a connected cluster can be inspected.
	if (external == AEROSPIKE_OK) {
		assert_true(external_fips);
		assert_true(no_hash);
	}

	assert_int_eq(create, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_int_eq(set, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_int_eq(change, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_bcrypt(0);
}

//---------------------------------
// Connect
//---------------------------------

TEST(fips_internal_refused, "INTERNAL with a user fails with 53 in FIPS mode, with no bcrypt")
{
	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	aerospike client;
	as_error err;
	bcrypt_reset();
	as_status status = fips_connect(&client, AS_AUTH_INTERNAL, "fips_user", "fips_pass", &err);
	fips_leave();

	if (status == AEROSPIKE_OK) {
		fips_close(&client);
	}

	assert_int_eq(status, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_not_null(strstr(err.message, "FIPS 140-3"));
	assert_bcrypt(0);
}

TEST(fips_internal_allowed, "INTERNAL with a user still connects outside FIPS mode")
{
	skip_unless(! g_security_on, "needs a security-off server");

	aerospike client;
	as_error err;
	fips_off();
	bcrypt_reset();
	as_status status = fips_connect(&client, AS_AUTH_INTERNAL, "fips_user", "fips_pass", &err);
	fips_leave();

	if (status == AEROSPIKE_OK) {
		fips_close(&client);
	}

	assert_int_eq(status, user_login_status());
	assert_bcrypt(1);
}

TEST(fips_internal_password_only, "INTERNAL with a password but no user: no login, no refusal")
{
	skip_unless(! g_security_on, "needs a security-off server");

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	aerospike client;
	as_error err;
	bcrypt_reset();
	as_status status = fips_connect(&client, AS_AUTH_INTERNAL, NULL, "fips_pass", &err);
	bool fips = status == AEROSPIKE_OK && client.cluster->fips;

	if (status == AEROSPIKE_OK) {
		fips_close(&client);
	}
	fips_leave();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(fips);
	assert_bcrypt(0);
}

// Try EXTERNAL with TLS off in this client only. The client refuses before it connects, so the
// run's TLS and hosts don't matter.
static as_status
external_no_tls_connect(as_error* err)
{
	as_config config;
	fips_config(&config, AS_AUTH_EXTERNAL, "fips_user", "fips_pass");
	config.tls.enable = false;

	aerospike client;
	as_status status = fips_connect_config(&client, &config, err);

	if (status == AEROSPIKE_OK) {
		fips_close(&client);
	}
	return status;
}

TEST(fips_external_no_tls, "EXTERNAL without TLS: TLS error and no bcrypt, in or out of FIPS mode")
{
	as_error err;

	// Outside FIPS mode first, so a host that can't enter FIPS mode still runs it.
	fips_off();
	bcrypt_reset();
	as_status status = external_no_tls_connect(&err);
	fips_leave();

	assert_int_eq(status, AEROSPIKE_ERR_CLIENT);
	assert_not_null(strstr(err.message, "TLS is required"));
	assert_bcrypt(0);

	// No TLS, so FIPS mode needs no provider.
	if (! fips_enter_any()) {
		fips_leave();
		info("skipped: OpenSSL can't enter FIPS mode");
		return;
	}

	bcrypt_reset();
	status = external_no_tls_connect(&err);
	fips_leave();

	assert_int_eq(status, AEROSPIKE_ERR_CLIENT);
	assert_not_null(strstr(err.message, "TLS is required"));
	assert_bcrypt(0);
}

TEST(fips_external_insecure, "EXTERNAL_INSECURE: no hash and no bcrypt, in or out of FIPS mode")
{
	skip_unless(! g_security_on, "needs a security-off server");

	aerospike client;
	as_error err;

	// Outside FIPS mode first, so a host that can't enter FIPS mode still runs it.
	fips_off();
	bcrypt_reset();
	as_status status = fips_connect(&client, AS_AUTH_EXTERNAL_INSECURE, "fips_user", "fips_pass",
		&err);
	bool no_hash = status == AEROSPIKE_OK && client.cluster->password_hash == NULL;

	if (status == AEROSPIKE_OK) {
		fips_close(&client);
	}
	fips_leave();

	assert_int_eq(status, user_login_status());
	assert_bcrypt(0);

	// Only a connected cluster can be inspected.
	if (status == AEROSPIKE_OK) {
		assert_true(no_hash);
	}

	// This client uses the run's TLS settings, and TLS in FIPS mode needs the provider.
	bool tls = as->config.tls.enable;

	if (! (tls ? fips_enter(true) : fips_enter_any())) {
		fips_leave();
		info("skipped: %s", tls ? "no FIPS provider" : "OpenSSL can't enter FIPS mode");
		return;
	}

	bcrypt_reset();
	status = fips_connect(&client, AS_AUTH_EXTERNAL_INSECURE, "fips_user", "fips_pass", &err);
	no_hash = status == AEROSPIKE_OK && client.cluster->password_hash == NULL;
	bool fips = status == AEROSPIKE_OK && client.cluster->fips;

	if (status == AEROSPIKE_OK) {
		fips_close(&client);
	}
	fips_leave();

	assert_int_eq(status, user_login_status());
	assert_bcrypt(0);

	if (status == AEROSPIKE_OK) {
		assert_true(fips);
		assert_true(no_hash);
	}
}

//---------------------------------
// What LOGIN carries, read by a fake node
//---------------------------------

// Each test here that checks both modes runs outside FIPS mode first, so a host that can't enter
// FIPS mode still runs that half. Without TLS, FIPS mode needs no provider: the client treats
// "requested, no provider" as FIPS mode too. TLS in FIPS mode needs the provider.

TEST(fips_wire_external_insecure, "EXTERNAL_INSECURE LOGIN: no CREDENTIAL, in or out of FIPS mode")
{
#if !defined(DISCOVERY_FAKE_SERVERS)
	info("skipped: no fake nodes on Windows");
#else
	const uint8_t ids[] = {FAKE_LOGIN_USER, FAKE_LOGIN_CLEAR_PASSWORD};
	const char* values[] = {"fips_user", "fips_pass"};
	wire_result r;

	// Outside FIPS mode: only the user and the clear password.
	fips_off();
	bcrypt_reset();
	wire_plain(AS_AUTH_EXTERNAL_INSECURE, "fips_user", "fips_pass", &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_false(r.fips);
	assert_string_eq(r.hash, "");
	assert_bcrypt(0);
	assert_true(login_is(&r.logins, 2, ids, values));

	// FIPS mode: the same.
	if (! fips_enter_any()) {
		fips_leave();
		info("skipped: OpenSSL can't enter FIPS mode");
		return;
	}

	bcrypt_reset();
	wire_plain(AS_AUTH_EXTERNAL_INSECURE, "fips_user", "fips_pass", &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(r.fips);
	assert_string_eq(r.hash, "");
	assert_bcrypt(0);
	assert_true(login_is(&r.logins, 2, ids, values));
#endif
}

TEST(fips_wire_internal, "INTERNAL: LOGIN has user and hash; in FIPS mode, no connection at all")
{
#if !defined(DISCOVERY_FAKE_SERVERS)
	info("skipped: no fake nodes on Windows");
#else
	const uint8_t normal_ids[] = {FAKE_LOGIN_USER, FAKE_LOGIN_CREDENTIAL};
	wire_result r;

	// Outside FIPS mode: the user and the bcrypt hash.
	fips_off();
	bcrypt_reset();
	wire_plain(AS_AUTH_INTERNAL, "fips_user", "fips_pass", &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_false(r.fips);
	assert_bcrypt(1);
	assert_int_eq(strlen(r.hash), 60);

	const char* normal_values[] = {"fips_user", r.hash};
	assert_true(login_is(&r.logins, 2, normal_ids, normal_values));

	// FIPS mode: refused before any connection, so the node sees nothing.
	if (! fips_enter_any()) {
		fips_leave();
		info("skipped: OpenSSL can't enter FIPS mode");
		return;
	}

	bcrypt_reset();
	wire_plain(AS_AUTH_INTERNAL, "fips_user", "fips_pass", &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_not_null(strstr(r.err.message, "FIPS 140-3"));
	assert_int_eq(r.accepts, 0);
	assert_int_eq(r.logins.count, 0);
	assert_bcrypt(0);
#endif
}

TEST(fips_max_length_credentials, "longest user and password sent whole, in or out of FIPS mode")
{
#if !defined(DISCOVERY_FAKE_SERVERS)
	info("skipped: no fake nodes on Windows");
#else
	char user[AS_USER_SIZE];
	char password[AS_PASSWORD_SIZE];
	memset(user, 'u', sizeof(user) - 1);
	user[sizeof(user) - 1] = 0;
	memset(password, 'p', sizeof(password) - 1);
	password[sizeof(password) - 1] = 0;

	const uint8_t ids[] = {FAKE_LOGIN_USER, FAKE_LOGIN_CLEAR_PASSWORD};
	const char* values[] = {user, password};
	wire_result r;

	// Outside FIPS mode.
	fips_off();
	bcrypt_reset();
	wire_plain(AS_AUTH_EXTERNAL_INSECURE, user, password, &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_false(r.fips);
	assert_string_eq(r.hash, "");
	assert_bcrypt(0);
	assert_true(login_is(&r.logins, 2, ids, values));

	// FIPS mode: the same.
	if (! fips_enter_any()) {
		fips_leave();
		info("skipped: OpenSSL can't enter FIPS mode");
		return;
	}

	bcrypt_reset();
	wire_plain(AS_AUTH_EXTERNAL_INSECURE, user, password, &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(r.fips);
	assert_string_eq(r.hash, "");
	assert_bcrypt(0);
	assert_true(login_is(&r.logins, 2, ids, values));
#endif
}

TEST(fips_wire_external_tls, "EXTERNAL over TLS LOGIN: no CREDENTIAL, in or out of FIPS mode")
{
#if !defined(DISCOVERY_FAKE_SERVERS)
	info("skipped: no fake nodes on Windows");
#else
	const uint8_t ids[] = {FAKE_LOGIN_USER, FAKE_LOGIN_CLEAR_PASSWORD};
	const char* values[] = {"fips_user", "fips_pass"};
	wire_result r;

	// Outside FIPS mode: only the user and the clear password.
	fips_off();
	bcrypt_reset();
	wire_tls(AS_AUTH_EXTERNAL, "fips_user", "fips_pass", false, &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_false(r.fips);
	assert_string_eq(r.hash, "");
	assert_bcrypt(0);
	assert_true(login_is(&r.logins, 2, ids, values));

	// FIPS mode: the same.
	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	bcrypt_reset();
	wire_tls(AS_AUTH_EXTERNAL, "fips_user", "fips_pass", false, &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(r.fips);
	assert_string_eq(r.hash, "");
	assert_bcrypt(0);
	assert_true(login_is(&r.logins, 2, ids, values));
#endif
}

TEST(fips_wire_pki, "PKI LOGIN: no fields, in or out of FIPS mode")
{
#if !defined(DISCOVERY_FAKE_SERVERS)
	info("skipped: no fake nodes on Windows");
#else
	wire_result r;

	fips_off();
	bcrypt_reset();
	wire_tls(AS_AUTH_PKI, NULL, NULL, true, &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_false(r.fips);
	assert_bcrypt(0);
	assert_true(login_is(&r.logins, 0, NULL, NULL));

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	bcrypt_reset();
	wire_tls(AS_AUTH_PKI, NULL, NULL, true, &r);
	fips_leave();

	assert_int_eq(r.status, AEROSPIKE_OK);
	assert_true(r.fips);
	assert_bcrypt(0);
	assert_true(login_is(&r.logins, 0, NULL, NULL));
#endif
}

TEST(fips_wire_external_relogin, "EXTERNAL_INSECURE re-login after a rejected token: no CREDENTIAL")
{
#if !defined(DISCOVERY_FAKE_SERVERS)
	info("skipped: no fake nodes on Windows");
#else
	const uint8_t ids[] = {FAKE_LOGIN_USER, FAKE_LOGIN_CLEAR_PASSWORD};
	const char* values[] = {"fips_user", "fips_pass"};
	DISCOVERY_SCOPED(fnode, node, fnode_stop);
	assert_true(fnode_start(&node, "fips_wire"));

	aerospike client;
	as_error err;
	bool relogged = false;

	fips_off();
	bcrypt_reset();
	as_status status = wire_open(&node, true, &client, &err);

	if (status == AEROSPIKE_OK) {
		relogged = wire_relogin(&node, &client);
		fips_close(&client);
	}
	fips_leave();

	fake_logins logins;
	fnode_get_logins(&node, &logins);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(relogged);
	assert_true(logins.count >= 2);
	assert_true(login_is(&logins, 2, ids, values));
	assert_bcrypt(0);
#endif
}

TEST(fips_wire_external_set_password, "EXTERNAL_INSECURE set_password on itself: no CREDENTIAL")
{
#if !defined(DISCOVERY_FAKE_SERVERS)
	info("skipped: no fake nodes on Windows");
#else
	const uint8_t ids[] = {FAKE_LOGIN_USER, FAKE_LOGIN_CLEAR_PASSWORD};
	const char* old_values[] = {"fips_user", "fips_pass"};
	const char* new_values[] = {"fips_user", "fips_pass2"};
	DISCOVERY_SCOPED(fnode, node, fnode_stop);
	assert_true(fnode_start(&node, "fips_wire"));

	aerospike client;
	as_error err;
	as_status set = AEROSPIKE_ERR_CLIENT;
	as_status change = AEROSPIKE_OK;
	bool relogged = false;

	fips_off();
	bcrypt_reset();
	as_status status = wire_open(&node, true, &client, &err);

	if (status == AEROSPIKE_OK) {
		// In token mode the node answers SET_PASSWORD with success, so the client keeps the new
		// password, and its hash.
		set = aerospike_set_password(&client, &err, NULL, NULL, "fips_pass2");
		change = aerospike_change_password(&client, &err, NULL, NULL, "fips_pass3");
		relogged = wire_relogin(&node, &client);
		fips_close(&client);
	}
	fips_leave();

	fake_logins logins;
	fnode_get_logins(&node, &logins);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(set, AEROSPIKE_OK);
	assert_int_eq(change, AEROSPIKE_ERR_PARAM);
	assert_true(relogged);
	assert_true(login_fields_are(&logins.first, 2, ids, old_values));

	// The re-login sends the new clear password, and not the hash the client now holds.
	assert_true(login_fields_are(&logins.last, 2, ids, new_values));

	// One bcrypt: set_password hashes the new password for the server.
	assert_bcrypt(1);
#endif
}

TEST(fips_pki_connects, "PKI connects in FIPS mode with no bcrypt")
{
	skip_unless(g_auth_mode == AS_AUTH_PKI, "needs a PKI run");

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	aerospike client;
	as_error err;
	bcrypt_reset();
	as_status status = fips_connect(&client, AS_AUTH_PKI, NULL, NULL, &err);
	bool fips = status == AEROSPIKE_OK && client.cluster->fips;

	if (status == AEROSPIKE_OK) {
		fips_close(&client);
	}
	fips_leave();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(fips);
	assert_bcrypt(0);
}

TEST(fips_pki_outside_fips, "PKI connects outside FIPS mode with no bcrypt")
{
	skip_unless(g_auth_mode == AS_AUTH_PKI, "needs a PKI run");

	aerospike client;
	as_error err;
	fips_off();
	bcrypt_reset();
	as_status status = fips_connect(&client, AS_AUTH_PKI, NULL, NULL, &err);
	bool fips = status == AEROSPIKE_OK && client.cluster->fips;

	if (status == AEROSPIKE_OK) {
		fips_close(&client);
	}
	fips_leave();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_false(fips);
	assert_bcrypt(0);
}

TEST(fips_pki_password_forbidden, "PKI with a password still fails with 64, in or out of FIPS mode")
{
	bool entered = fips_enter(true);

	aerospike client;
	as_error err;
	as_status in_fips = fips_connect(&client, AS_AUTH_PKI, NULL, "fips_pass", &err);
	fips_leave();

	if (in_fips == AEROSPIKE_OK) {
		fips_close(&client);
	}

	fips_off();
	as_status out_of_fips = fips_connect(&client, AS_AUTH_PKI, NULL, "fips_pass", &err);
	fips_leave();

	if (out_of_fips == AEROSPIKE_OK) {
		fips_close(&client);
	}

	if (entered) {
		assert_int_eq(in_fips, AEROSPIKE_FORBIDDEN_PASSWORD);
	}
	assert_int_eq(out_of_fips, AEROSPIKE_FORBIDDEN_PASSWORD);
}

//---------------------------------
// Admin calls
//---------------------------------

TEST(fips_admin_password_calls_refused, "password admin calls fail with 53 in FIPS mode, no bcrypt")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	aerospike client;
	as_error err;
	as_status status = fips_connect(&client, base_auth_mode(), NULL, NULL, &err);

	if (status != AEROSPIKE_OK) {
		fips_leave();
		assert_int_eq(status, AEROSPIKE_OK);
	}

	// Longer than AS_PASSWORD_SIZE allows: FIPS is checked before any length check.
	char long_password[AS_PASSWORD_SIZE + 8];
	memset(long_password, 'p', sizeof(long_password) - 1);
	long_password[sizeof(long_password) - 1] = 0;

	const char* roles[] = {"read-write"};

	bcrypt_reset();
	as_status create = aerospike_create_user(&client, &err, NULL, "fips_user", "fips_pass", roles,
		1);
	as_status create_long = aerospike_create_user(&client, &err, NULL, "fips_user", long_password,
		roles, 1);
	as_status set = aerospike_set_password(&client, &err, NULL, "fips_user", "fips_pass");
	as_status set_own = aerospike_set_password(&client, &err, NULL, NULL, "fips_pass");
	as_status change = aerospike_change_password(&client, &err, NULL, "fips_user", "fips_pass");
	as_status change_own = aerospike_change_password(&client, &err, NULL, NULL, long_password);
	bool message = strstr(err.message, "FIPS 140-3") != NULL;

	fips_close(&client);
	fips_leave();

	assert_int_eq(create, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_int_eq(create_long, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_int_eq(set, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_int_eq(set_own, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_int_eq(change, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_int_eq(change_own, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_true(message);
	assert_bcrypt(0);
}

TEST(fips_admin_create_pki_user, "create_pki_user works in FIPS mode with no bcrypt")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	aerospike client;
	as_error err;
	as_status status = fips_connect(&client, base_auth_mode(), NULL, NULL, &err);

	if (status != AEROSPIKE_OK) {
		fips_leave();
		assert_int_eq(status, AEROSPIKE_OK);
	}

	const char* roles[] = {"read-write"};

	// Left over from an earlier run that stopped early.
	if (g_security_on) {
		drop_user(&client, "fips_pki_user");
	}

	bcrypt_reset();
	as_status create = aerospike_create_pki_user(&client, &err, NULL, "fips_pki_user", roles, 1);
	bool created = true;
	bool dropped = true;

	if (create == AEROSPIKE_OK) {
		created = wait_user(&client, "fips_pki_user", true);
		dropped = drop_user(&client, "fips_pki_user");
	}

	fips_close(&client);
	fips_leave();

	// With security off, Enterprise answers 52 and Community 51. A server before 8.1 is refused in
	// the client. None of them may be the FIPS refusal.
	assert_int_ne(create, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);

	if (g_security_on) {
		assert_int_eq(create, AEROSPIKE_OK);
		assert_true(created);
		assert_true(dropped);
	}
	assert_bcrypt(0);
}

TEST(fips_no_password_hash, "the PKI user's constant hash is bcrypt(\"nopassword\")")
{
#if defined(_MSC_VER)
	// as_password_get_constant_hash() isn't exported from the DLL.
	info("skipped: no bcrypt access on Windows");
#else
	char hash[AS_PASSWORD_HASH_SIZE];
	bool hashed = as_password_get_constant_hash("nopassword", hash);

	assert_true(hashed);
	assert_string_eq(hash, AS_NO_PASSWORD_HASH);
#endif
}

TEST(fips_admin_password_calls_allowed, "outside FIPS mode, user admin calls work, passwords hash")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	aerospike client;
	as_error err;
	fips_off();
	as_status status = fips_connect(&client, base_auth_mode(), NULL, NULL, &err);

	if (status != AEROSPIKE_OK) {
		fips_leave();
		assert_int_eq(status, AEROSPIKE_OK);
	}

	const char* roles[] = {"read-write"};

	// Left over from an earlier run that stopped early.
	if (g_security_on) {
		drop_user(&client, "fips_user");
		drop_user(&client, "fips_pki_user");
	}

	bcrypt_reset();
	as_status create = aerospike_create_user(&client, &err, NULL, "fips_user", "fips_pass", roles,
		1);
	bool created = create != AEROSPIKE_OK || wait_user(&client, "fips_user", true);

	// This client didn't log in with a password, so change_password has no old hash to send. It
	// runs before set_password, because a cluster with no user takes the user set_password names.
	as_status change = aerospike_change_password(&client, &err, NULL, "fips_user", "fips_pass2");
	bool no_hash_message = strstr(err.message, "Current hashed password") != NULL;
	as_status set = aerospike_set_password(&client, &err, NULL, "fips_user", "fips_pass2");

	// A PKI user gets a constant hash, so it runs no bcrypt, in or out of FIPS mode.
	as_status create_pki = aerospike_create_pki_user(&client, &err, NULL, "fips_pki_user", roles,
		1);
	bool created_pki = create_pki != AEROSPIKE_OK || wait_user(&client, "fips_pki_user", true);

	// The client refuses create_pki_user on servers before 8.1, before anything is sent.
	bool pki_too_old = create_pki == AEROSPIKE_ERR_CLIENT &&
		strstr(err.message, "minimum version") != NULL;

	bool dropped = true;

	if (create == AEROSPIKE_OK) {
		dropped = drop_user(&client, "fips_user");
	}

	if (create_pki == AEROSPIKE_OK) {
		dropped = drop_user(&client, "fips_pki_user") && dropped;
	}

	fips_close(&client);
	fips_leave();

	assert_int_eq(create, admin_status());
	assert_true(created);
	assert_int_eq(change, AEROSPIKE_ERR_PARAM);
	assert_true(no_hash_message);
	assert_int_eq(set, admin_status());

	if (! pki_too_old) {
		assert_int_eq(create_pki, admin_status());
		assert_true(created_pki);
	}
	assert_true(dropped);

	// One bcrypt for create_user and one for set_password. None for the others.
	assert_bcrypt(2);
}

TEST(fips_change_password_allowed, "outside FIPS mode, an INTERNAL user changes its own password")
{
	// Community answers every login with a user with an error, so there is no user to log in as.
	skip_unless(! g_community, "needs Enterprise");
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	aerospike admin;
	as_error err;
	fips_off();
	as_status status = fips_connect(&admin, base_auth_mode(), NULL, NULL, &err);

	if (status != AEROSPIKE_OK) {
		fips_leave();
		assert_int_eq(status, AEROSPIKE_OK);
	}

	as_status create = AEROSPIKE_OK;

	if (g_security_on) {
		const char* roles[] = {"read-write"};

		drop_user(&admin, "fips_user");
		create = aerospike_create_user(&admin, &err, NULL, "fips_user", "fips_pass", roles, 1);

		if (create == AEROSPIKE_OK) {
			wait_user(&admin, "fips_user", true);
		}
	}

	// Log in as the user, then change its own password: one bcrypt each.
	aerospike client;
	bcrypt_reset();
	as_status login = fips_connect(&client, AS_AUTH_INTERNAL, "fips_user", "fips_pass", &err);
	as_status change = AEROSPIKE_ERR_CLIENT;
	bool hash_changed = false;

	if (login == AEROSPIKE_OK) {
		char* old_hash = cf_strdup(client.cluster->password_hash);
		change = aerospike_change_password(&client, &err, NULL, NULL, "fips_pass2");
		hash_changed = strcmp(old_hash, client.cluster->password_hash) != 0;
		cf_free(old_hash);
		fips_close(&client);
	}
#if defined(AS_TEST_BCRYPT_WRAP)
	uint32_t calls = as_load_uint32(&g_bcrypt_calls);
#endif

	// With security on, the server checks the new hash: the new password logs in, the old fails.
	as_status login_new = AEROSPIKE_ERR_CLIENT;
	as_status login_old = AEROSPIKE_ERR_CLIENT;

	if (g_security_on) {
		login_new = fips_connect(&client, AS_AUTH_INTERNAL, "fips_user", "fips_pass2", &err);

		if (login_new == AEROSPIKE_OK) {
			fips_close(&client);
		}

		login_old = fips_connect(&client, AS_AUTH_INTERNAL, "fips_user", "fips_pass", &err);

		if (login_old == AEROSPIKE_OK) {
			fips_close(&client);
		}
		drop_user(&admin, "fips_user");
	}

	fips_close(&admin);
	fips_leave();

	assert_int_eq(create, AEROSPIKE_OK);
	assert_int_eq(login, AEROSPIKE_OK);
	assert_int_eq(change, admin_status());

	// The client keeps the new hash for its next logins only when the server took it.
	assert_true(hash_changed == (change == AEROSPIKE_OK));

	if (g_security_on) {
		assert_int_eq(login_new, AEROSPIKE_OK);
		assert_int_eq(login_old, AEROSPIKE_INVALID_CREDENTIAL);
	}

	// One bcrypt for the login and one for change_password.
#if defined(AS_TEST_BCRYPT_WRAP)
	assert_int_eq(calls, 2);
#endif
}

TEST(fips_external_change_password, "EXTERNAL_INSECURE change_password gets -2, with no bcrypt")
{
	skip_unless(! g_security_on, "needs a security-off server");

	aerospike client;
	as_error err;
	as_status own = AEROSPIKE_OK;
	as_status other = AEROSPIKE_OK;
	bool named = false;

	fips_off();
	bcrypt_reset();
	as_status status = fips_connect(&client, AS_AUTH_EXTERNAL_INSECURE, "fips_user", "fips_pass",
		&err);

	if (status == AEROSPIKE_OK) {
		external_change_password(&client, &own, &other, &named);
		fips_close(&client);
	}
	fips_leave();

	assert_int_eq(status, user_login_status());
	assert_bcrypt(0);

	// Community fails the connect, so only Enterprise gets here.
	if (status == AEROSPIKE_OK) {
		assert_int_eq(own, AEROSPIKE_ERR_PARAM);
		assert_int_eq(other, AEROSPIKE_ERR_PARAM);
		assert_true(named);
	}
}

TEST(fips_wire_external_change_password, "EXTERNAL_INSECURE change_password: -2 (53 in FIPS mode)")
{
#if !defined(DISCOVERY_FAKE_SERVERS)
	info("skipped: no fake nodes on Windows");
#else
	DISCOVERY_SCOPED(fnode, node, fnode_stop);
	assert_true(fnode_start(&node, "fips_wire"));

	as_status own = AEROSPIKE_OK;
	as_status other = AEROSPIKE_OK;
	bool named = false;
	uint32_t sent = 0;

	// Outside FIPS mode: -2, nothing sent.
	fips_off();
	bcrypt_reset();
	as_status status = wire_change_password(&node, &own, &other, &named, &sent);
	fips_leave();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(own, AEROSPIKE_ERR_PARAM);
	assert_int_eq(other, AEROSPIKE_ERR_PARAM);
	assert_true(named);
	assert_int_eq(sent, 0);
	assert_bcrypt(0);

	// FIPS mode: the FIPS check comes first, so 53, and still nothing sent.
	if (! fips_enter_any()) {
		fips_leave();
		info("skipped: OpenSSL can't enter FIPS mode");
		return;
	}

	bcrypt_reset();
	status = wire_change_password(&node, &own, &other, &named, &sent);
	fips_leave();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(own, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_int_eq(other, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_int_eq(sent, 0);
	assert_bcrypt(0);
#endif
}

TEST(fips_wire_external_tls_change_password, "EXTERNAL over TLS change_password: -2, no bcrypt")
{
#if !defined(DISCOVERY_FAKE_SERVERS)
	info("skipped: no fake nodes on Windows");
#else
	DISCOVERY_SCOPED(tnode, node, tnode_stop);

	aerospike client;
	as_error err;
	as_status status = AEROSPIKE_ERR_CLIENT;
	as_status own = AEROSPIKE_OK;
	as_status other = AEROSPIKE_OK;
	bool named = false;

	fips_off();
	bcrypt_reset();
	bool started = tnode_start(&node, 0, TLS1_3_VERSION);

	if (started) {
		as_config config;
		wire_tls_config(&config, &node, AS_AUTH_EXTERNAL, "fips_user", "fips_pass", false);
		status = fips_connect_config(&client, &config, &err);
	}

	if (status == AEROSPIKE_OK) {
		external_change_password(&client, &own, &other, &named);
		fips_close(&client);
	}
	fips_leave();

	assert_true(started);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(own, AEROSPIKE_ERR_PARAM);
	assert_int_eq(other, AEROSPIKE_ERR_PARAM);
	assert_true(named);
	assert_bcrypt(0);
#endif
}

//---------------------------------
// Check once at connect
//---------------------------------

TEST(fips_snapshot, "FIPS mode is fixed at connect until the next connect")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	aerospike in_fips;
	as_error err;
	as_status status = fips_connect(&in_fips, base_auth_mode(), NULL, NULL, &err);

	if (status != AEROSPIKE_OK) {
		fips_leave();
		assert_int_eq(status, AEROSPIKE_OK);
	}

	// FIPS off after connect: the cluster made in FIPS mode still refuses password hashing.
	fips_off();

	const char* roles[] = {"read-write"};
	as_status old_cluster = aerospike_create_user(&in_fips, &err, NULL, "fips_user", "fips_pass",
		roles, 1);
	bool old_flag = in_fips.cluster->fips;

	aerospike out_of_fips;
	status = fips_connect(&out_of_fips, base_auth_mode(), NULL, NULL, &err);
	bool new_flag = status == AEROSPIKE_OK && out_of_fips.cluster->fips;
	as_status new_cluster = AEROSPIKE_OK;

	if (status == AEROSPIKE_OK) {
		if (g_security_on) {
			drop_user(&out_of_fips, "fips_user");
		}

		new_cluster = aerospike_create_user(&out_of_fips, &err, NULL, "fips_user", "fips_pass",
			roles, 1);

		if (new_cluster == AEROSPIKE_OK) {
			wait_user(&out_of_fips, "fips_user", true);
			drop_user(&out_of_fips, "fips_user");
		}
		fips_close(&out_of_fips);
	}

	fips_close(&in_fips);
	fips_leave();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(old_flag);
	assert_int_eq(old_cluster, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
	assert_false(new_flag);
	assert_int_ne(new_cluster, AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED);
}

TEST(fips_reconnect, "connect, close, connect again: FIPS mode each time")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	int first = fips_flag_at_connect();
	int second = fips_flag_at_connect();
	fips_leave();

	assert_int_eq(first, 1);
	assert_int_eq(second, 1);
}

TEST(fips_two_clusters, "two clusters in one process keep their own FIPS mode")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	aerospike in_fips;
	aerospike out_of_fips;
	as_error err;
	as_status status1 = fips_connect(&in_fips, base_auth_mode(), NULL, NULL, &err);
	fips_off();
	as_status status2 = fips_connect(&out_of_fips, base_auth_mode(), NULL, NULL, &err);
	fips_leave();

	bool flag1 = status1 == AEROSPIKE_OK && in_fips.cluster->fips;
	bool flag2 = status2 == AEROSPIKE_OK && out_of_fips.cluster->fips;

	if (status1 == AEROSPIKE_OK) {
		fips_close(&in_fips);
	}

	if (status2 == AEROSPIKE_OK) {
		fips_close(&out_of_fips);
	}

	assert_int_eq(status1, AEROSPIKE_OK);
	assert_int_eq(status2, AEROSPIKE_OK);
	assert_true(flag1);
	assert_false(flag2);
}

//---------------------------------
// Async
//---------------------------------

#if AS_EVENT_LIB_DEFINED
static as_monitor g_monitor;
static as_status g_async_status;

static void
async_put_done(as_error* err, void* udata, as_event_loop* event_loop)
{
	g_async_status = err ? err->code : AEROSPIKE_OK;
	as_monitor_notify(&g_monitor);
}

TEST(fips_async_after_login, "async commands work on a cluster connected in FIPS mode")
{
	skip_unless(base_auth_works(), "needs PKI or a security-off server");

	if (! fips_enter(true)) {
		fips_leave();
		info("skipped: no FIPS provider");
		return;
	}

	aerospike client;
	as_error err;
	as_status status = fips_connect(&client, base_auth_mode(), NULL, NULL, &err);

	if (status != AEROSPIKE_OK) {
		fips_leave();
		assert_int_eq(status, AEROSPIKE_OK);
	}

	as_key key;
	as_key_init(&key, "test", "fips", "async1");

	as_record rec;
	as_record_inita(&rec, 1);
	as_record_set_int64(&rec, "a", 1);

	as_monitor_init(&g_monitor);
	as_monitor_begin(&g_monitor);
	g_async_status = AEROSPIKE_ERR_CLIENT;
	status = aerospike_key_put_async(&client, &err, NULL, &key, &rec, async_put_done, NULL, NULL,
		NULL);

	if (status == AEROSPIKE_OK) {
		as_monitor_wait(&g_monitor);
	}

	as_monitor_destroy(&g_monitor);
	aerospike_key_remove(&client, &err, NULL, &key);
	as_key_destroy(&key);
	as_record_destroy(&rec);
	fips_close(&client);
	fips_leave();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(g_async_status, AEROSPIKE_OK);
}
#endif

//---------------------------------
// Suite
//---------------------------------

SUITE(aerospike_fips, "FIPS 140-3 auth, and what each login sends")
{
	suite_before(before);
	suite_after(after);

	// First, so the once-per-process warning hasn't been used by another test.
	suite_add(fips_detect_no_provider);
	suite_add(fips_no_provider_refuses);
	suite_add(fips_detect_off);
	suite_add(fips_detect_on);
	suite_add(fips_internal_refused);
	suite_add(fips_internal_allowed);
	suite_add(fips_internal_password_only);
	suite_add(fips_external_no_tls);
	suite_add(fips_external_insecure);
	suite_add(fips_wire_external_insecure);
	suite_add(fips_wire_internal);
	suite_add(fips_max_length_credentials);
	suite_add(fips_wire_external_tls);
	suite_add(fips_wire_pki);
	suite_add(fips_wire_external_relogin);
	suite_add(fips_wire_external_set_password);
	suite_add(fips_pki_connects);
	suite_add(fips_pki_outside_fips);
	suite_add(fips_pki_password_forbidden);
	suite_add(fips_admin_password_calls_refused);
	suite_add(fips_admin_create_pki_user);
	suite_add(fips_no_password_hash);
	suite_add(fips_admin_password_calls_allowed);
	suite_add(fips_change_password_allowed);
	suite_add(fips_external_change_password);
	suite_add(fips_wire_external_change_password);
	suite_add(fips_wire_external_tls_change_password);
	suite_add(fips_snapshot);
	suite_add(fips_reconnect);
	suite_add(fips_two_clusters);
#if AS_EVENT_LIB_DEFINED
	suite_add(fips_async_after_login);
#endif
}
