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

// Unit tests for as_tls_context_setup(): TLS protocol selection and the cipher_suite split between
// TLS 1.3 suites and older cipher lists. The tests inspect the resulting SSL_CTX (options and
// cipher lists) and the log output; no handshake takes place.

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <aerospike/as_config.h>
#include <aerospike/as_log.h>
#include <aerospike/as_tls.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <pthread.h>

#include "test.h"
#include "aerospike_test.h"

// Mirrors AS_TLS_HAS_TLS13 in as_tls.c, which is private to the library.
#if OPENSSL_VERSION_NUMBER >= 0x10101000L && defined(SSL_OP_NO_TLSv1_3) && \
	!defined(OPENSSL_NO_TLS1_3) && !defined(LIBRESSL_VERSION_NUMBER)
#define TLS_TEST_HAS_TLS13 1
#else
#define TLS_TEST_HAS_TLS13 0
#endif

#define ECDHE "ECDHE-RSA-AES256-GCM-SHA384"

//---------------------------------
// Static Functions: log capture
//---------------------------------

#define LOG_MAX 64

typedef struct {
	as_log_level level;
	char msg[512];
} log_line;

static pthread_mutex_t log_lock = PTHREAD_MUTEX_INITIALIZER;
static log_line log_lines[LOG_MAX];
static uint32_t log_lines_size;

static bool
log_capture(as_log_level level, const char* func, const char* file, uint32_t line,
	const char* fmt, ...)
{
	(void)func;
	(void)file;
	(void)line;

	if (level != AS_LOG_LEVEL_WARN && level != AS_LOG_LEVEL_INFO) {
		return true;
	}

	char msg[512];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(msg, sizeof(msg), fmt, ap);
	va_end(ap);

	// Other threads may log concurrently; keep only TLS setup lines.
	if (strncmp(msg, "TLS ", 4) != 0 && strncmp(msg, "cipher ", 7) != 0) {
		return true;
	}

	pthread_mutex_lock(&log_lock);

	if (log_lines_size < LOG_MAX) {
		log_lines[log_lines_size].level = level;
		snprintf(log_lines[log_lines_size].msg, sizeof(log_lines[0].msg), "%s", msg);
		log_lines_size++;
	}
	pthread_mutex_unlock(&log_lock);
	return true;
}

// Number of captured lines of the given level that contain needle.
static uint32_t
log_count(as_log_level level, const char* needle)
{
	uint32_t count = 0;

	pthread_mutex_lock(&log_lock);

	for (uint32_t i = 0; i < log_lines_size; i++) {
		if (log_lines[i].level == level && strstr(log_lines[i].msg, needle) != NULL) {
			count++;
		}
	}
	pthread_mutex_unlock(&log_lock);
	return count;
}

#if TLS_TEST_HAS_TLS13
// First captured line of the given level that contains needle, or "".
static const char*
log_first(as_log_level level, const char* needle)
{
	const char* found = "";

	pthread_mutex_lock(&log_lock);

	for (uint32_t i = 0; i < log_lines_size; i++) {
		if (log_lines[i].level == level && strstr(log_lines[i].msg, needle) != NULL) {
			found = log_lines[i].msg;
			break;
		}
	}
	pthread_mutex_unlock(&log_lock);
	return found;
}
#endif

//---------------------------------
// Static Functions: setup runner
//---------------------------------

typedef struct {
	as_status status;
	char msg[512];
	// Enabled protocol versions, for example "12,13" (SSL_OP_NO_* bit clear).
	char versions[32];
	// Comma-joined TLS 1.3 and older cipher names of the context.
	char c13[512];
	char legacy[4096];
	// ERR_peek_error() right after setup.
	unsigned long err_queue;
} tls_run;

static void
append(char* dst, size_t size, const char* sep, const char* s)
{
	size_t len = strlen(dst);

	if (len > 0) {
		snprintf(dst + len, size - len, "%s", sep);
		len = strlen(dst);
	}
	snprintf(dst + len, size - len, "%s", s);
}

static void
summarize(tls_run* r, SSL_CTX* ssl_ctx)
{
	uint64_t opts = (uint64_t)SSL_CTX_get_options(ssl_ctx);

	if (! (opts & SSL_OP_NO_TLSv1)) {
		append(r->versions, sizeof(r->versions), ",", "10");
	}
	if (! (opts & SSL_OP_NO_TLSv1_1)) {
		append(r->versions, sizeof(r->versions), ",", "11");
	}
	if (! (opts & SSL_OP_NO_TLSv1_2)) {
		append(r->versions, sizeof(r->versions), ",", "12");
	}
#if TLS_TEST_HAS_TLS13
	if (! (opts & SSL_OP_NO_TLSv1_3)) {
		append(r->versions, sizeof(r->versions), ",", "13");
	}
#endif

#if OPENSSL_VERSION_NUMBER >= 0x10100000L
	STACK_OF(SSL_CIPHER)* ciphers = SSL_CTX_get_ciphers(ssl_ctx);
	int n = sk_SSL_CIPHER_num(ciphers);

	for (int i = 0; i < n; i++) {
		const SSL_CIPHER* c = sk_SSL_CIPHER_value(ciphers, i);

		if (strcmp(SSL_CIPHER_get_version(c), "TLSv1.3") == 0) {
			append(r->c13, sizeof(r->c13), ",", SSL_CIPHER_get_name(c));
		}
		else {
			append(r->legacy, sizeof(r->legacy), ",", SSL_CIPHER_get_name(c));
		}
	}
#endif
}

// Runs as_tls_context_setup() with the given writable strings (which are not copied, so the
// caller can check that they stay unchanged), captures the log and destroys the context.
static void
run_buf(tls_run* r, char* protocols, char* ciphers)
{
	memset(r, 0, sizeof(*r));

	as_config_tls cfg;
	memset(&cfg, 0, sizeof(cfg));
	cfg.enable = true;
	cfg.protocols = protocols;
	cfg.cipher_suite = ciphers;

	as_tls_context ctx;
	memset(&ctx, 0, sizeof(ctx));

	as_error err;
	as_error_init(&err);

	pthread_mutex_lock(&log_lock);
	log_lines_size = 0;
	pthread_mutex_unlock(&log_lock);

	as_log_callback prev = g_as_log.callback;
	as_log_set_callback(log_capture);

	ERR_clear_error();
	r->status = as_tls_context_setup(&cfg, &ctx, &err);

	as_log_set_callback(prev);

	r->err_queue = ERR_peek_error();
	ERR_clear_error();

	snprintf(r->msg, sizeof(r->msg), "%s", err.message);

	if (r->status == AEROSPIKE_OK && ctx.ssl_ctx) {
		summarize(r, (SSL_CTX*)ctx.ssl_ctx);
	}
	as_tls_context_destroy(&ctx);
}

// Same as run_buf() for string literals: the strings are copied to writable buffers first.
static void
run(tls_run* r, const char* protocols, const char* ciphers)
{
	char pbuf[256];
	char cbuf[256];

	if (protocols) {
		snprintf(pbuf, sizeof(pbuf), "%s", protocols);
	}

	if (ciphers) {
		snprintf(cbuf, sizeof(cbuf), "%s", ciphers);
	}
	run_buf(r, protocols ? pbuf : NULL, ciphers ? cbuf : NULL);
}

static const char*
nz(const char* s)
{
	return s ? s : "(null)";
}

#if TLS_TEST_HAS_TLS13
// TLS 1.3 suites of a fresh context. The built-in defaults can be overridden by the system
// OpenSSL configuration (Ciphersuites in openssl.cnf), so the tests don't hard-code them.
static void
fresh_defaults(tls_run* d)
{
	memset(d, 0, sizeof(*d));
	SSL_CTX* ssl_ctx = SSL_CTX_new(TLS_client_method());

	if (ssl_ctx) {
		summarize(d, ssl_ctx);
		SSL_CTX_free(ssl_ctx);
	}
}
#endif

#define assert_run_ok(R, PROTOCOLS, CIPHERS) \
	assert_log((R).status != AEROSPIKE_OK, "setup of protocols '%s' ciphers '%s' failed: %s", \
		nz(PROTOCOLS), nz(CIPHERS), (R).msg)

#define assert_run_err(R, PROTOCOLS, CIPHERS, NEEDLE) \
	assert_log((R).status != AEROSPIKE_ERR_TLS_ERROR || strstr((R).msg, NEEDLE) == NULL, \
		"setup of protocols '%s' ciphers '%s': expected a TLS error containing '%s', got status %d '%s'", \
		nz(PROTOCOLS), nz(CIPHERS), NEEDLE, \
		(int)(R).status, (R).msg)

#define assert_versions(R, PROTOCOLS, EXPECTED) \
	assert_log(strcmp((R).versions, EXPECTED) != 0, "protocols '%s': offered versions '%s', expected '%s'", \
		nz(PROTOCOLS), (R).versions, EXPECTED)

#define assert_c13(R, CIPHERS, EXPECTED) \
	assert_log(strcmp((R).c13, EXPECTED) != 0, "ciphers '%s': TLS 1.3 suites '%s', expected '%s'", \
		nz(CIPHERS), (R).c13, EXPECTED)

#define assert_legacy(R, CIPHERS, EXPECTED) \
	assert_log(strcmp((R).legacy, EXPECTED) != 0, "ciphers '%s': legacy ciphers '%s', expected '%s'", \
		nz(CIPHERS), (R).legacy, EXPECTED)

#define assert_warns(NEEDLE, COUNT) \
	assert_log(log_count(AS_LOG_LEVEL_WARN, NEEDLE) != (COUNT), \
		"expected %d warning(s) containing '%s', found %u", (int)(COUNT), NEEDLE, \
		log_count(AS_LOG_LEVEL_WARN, NEEDLE))

//---------------------------------
// Tests: protocols that select no version
//---------------------------------

TEST(tls_proto_empty_selection_errors, "protocols that select no version fail setup and quote the string")
{
	const char* list[] = {
		"", " ", "\t", ",", " , ,",
		"-TLSv1.3", "-all", "all -all", "-all -TLSv1.3",
		"TLSv1.2 -TLSv1.2", "-all +TLSv1.2 -TLSv1.2", "-TLSv1.2 -TLSv1.3",
		"all -TLSv1 -TLSv1.1 -TLSv1.2 -TLSv1.3",
#if TLS_TEST_HAS_TLS13
		"TLSv1.3 -TLSv1.3",
#endif
	};

	for (uint32_t i = 0; i < sizeof(list) / sizeof(list[0]); i++) {
		char needle[128];
		snprintf(needle, sizeof(needle), "TLS protocols '%s' select no protocol version", list[i]);

		tls_run r;
		run(&r, list[i], NULL);
		assert_run_err(r, list[i], NULL, needle);
		assert_warns("TLS protocols", 0);
	}
}

TEST(tls_proto_non_empty_after_removal_ok, "selections that end non-empty after a removal still pass")
{
	struct {
		const char* protocols;
		const char* versions;
	} cases[] = {
		{"-all +TLSv1.1 -TLSv1.1 +TLSv1.2", "12"},
		{"TLSv1.2 -TLSv1.3", "12"},
		{" TLSv1.2 ", "12"},
		{"all -TLSv1 -TLSv1.1 -TLSv1.3", "12"},
	};

	for (uint32_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		tls_run r;
		run(&r, cases[i].protocols, NULL);
		assert_run_ok(r, cases[i].protocols, NULL);
		assert_versions(r, cases[i].protocols, cases[i].versions);
		assert_warns("TLS protocols", 0);
	}
}

#if TLS_TEST_HAS_TLS13

//---------------------------------
// Tests: protocols
//---------------------------------

TEST(tls_proto_default, "default protocols offer TLS 1.2 and 1.3")
{
	tls_run r;
	run(&r, NULL, NULL);
	assert_run_ok(r, NULL, NULL);
	assert_versions(r, NULL, "12,13");
}

TEST(tls_proto_all, "'all' offers TLS 1.0 to 1.3 without deprecation warning")
{
	tls_run r;
	run(&r, "all", NULL);
	assert_run_ok(r, "all", NULL);
	assert_versions(r, "all", "10,11,12,13");
	assert_warns("deprecated", 0);
}

TEST(tls_proto_only_13, "'TLSv1.3' selects only TLS 1.3")
{
	tls_run r;
	run(&r, "TLSv1.3", NULL);
	assert_run_ok(r, "TLSv1.3", NULL);
	assert_versions(r, "TLSv1.3", "13");
}

TEST(tls_proto_minus_all_plus_13, "'-all +TLSv1.3' selects only TLS 1.3")
{
	tls_run r;
	run(&r, "-all +TLSv1.3", NULL);
	assert_run_ok(r, "-all +TLSv1.3", NULL);
	assert_versions(r, "-all +TLSv1.3", "13");
}

TEST(tls_proto_comma_12_13, "comma separated TLS 1.2 and 1.3 in either order")
{
	const char* list[] = {"TLSv1.2,+TLSv1.3", "TLSv1.3,+TLSv1.2"};

	for (uint32_t i = 0; i < 2; i++) {
		tls_run r;
		run(&r, list[i], NULL);
		assert_run_ok(r, list[i], NULL);
		assert_versions(r, list[i], "12,13");
	}
}

TEST(tls_proto_mixed_separators, "spaces, tabs and commas mix freely")
{
	const char* s = "-all, +TLSv1.2 \t,+TLSv1.3";
	tls_run r;
	run(&r, s, NULL);
	assert_run_ok(r, s, NULL);
	assert_versions(r, s, "12,13");
}

TEST(tls_proto_minus_13, "'all -TLSv1.3' removes only TLS 1.3")
{
	tls_run r;
	run(&r, "all -TLSv1.3", NULL);
	assert_run_ok(r, "all -TLSv1.3", NULL);
	assert_versions(r, "all -TLSv1.3", "10,11,12");
	assert_warns("TLSv1.3 is not offered", 0);
}

TEST(tls_proto_12_disables_13, "TLS 1.3 stays disabled when only TLS 1.2 is selected")
{
	const char* list[] = {"TLSv1.2", "-all +TLSv1.2"};

	for (uint32_t i = 0; i < 2; i++) {
		tls_run r;
		run(&r, list[i], NULL);
		assert_run_ok(r, list[i], NULL);
		assert_versions(r, list[i], "12");
	}
}

TEST(tls_proto_legacy_only, "TLS 1.0 and 1.1 only leaves TLS 1.2 and 1.3 disabled")
{
	tls_run r;
	run(&r, "-all +TLSv1 +TLSv1.1", NULL);
	assert_run_ok(r, "-all +TLSv1 +TLSv1.1", NULL);
	assert_versions(r, "-all +TLSv1 +TLSv1.1", "10,11");
}

TEST(tls_proto_config_not_modified_and_reusable, "setup does not modify the config strings and can run twice")
{
	char protocols[] = "-all +TLSv1.2 +TLSv1.1";
	char ciphers[] = ECDHE ":TLS_AES_128_GCM_SHA256";

	for (uint32_t i = 0; i < 2; i++) {
		tls_run r;
		run_buf(&r, protocols, ciphers);
		assert_log(strcmp(protocols, "-all +TLSv1.2 +TLSv1.1") != 0,
			"setup %u modified the protocols string: '%s'", i, protocols);
		assert_log(strcmp(ciphers, ECDHE ":TLS_AES_128_GCM_SHA256") != 0,
			"setup %u modified the cipher_suite string: '%s'", i, ciphers);
		assert_run_ok(r, protocols, ciphers);
		assert_versions(r, protocols, "11,12");
	}
}

TEST(tls_proto_unknown_and_sslv_errors, "unknown and unsupported protocol names fail setup")
{
	struct {
		const char* protocols;
		const char* needle;
	} cases[] = {
		{"TLSv1.4", "unknown TLS protocol TLSv1.4"},
		{"TLSv1.0", "unknown TLS protocol TLSv1.0"},
		{"SSLv2", "SSLv2 not supported"},
		{"SSLv3", "SSLv3 not supported"},
		{"-SSLv3", "SSLv3 not supported"},
	};

	for (uint32_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		tls_run r;
		run(&r, cases[i].protocols, NULL);
		assert_run_err(r, cases[i].protocols, NULL, cases[i].needle);
	}
}

TEST(tls_proto_override_without_prefix, "a second protocol without +/- prefix is an error")
{
	const char* list[] = {"TLSv1.1,TLSv1.2", "TLSv1.2 TLSv1.3"};

	for (uint32_t i = 0; i < 2; i++) {
		tls_run r;
		run(&r, list[i], NULL);
		assert_run_err(r, list[i], NULL, "overrides already set parameters");
	}
}

TEST(tls_proto_gap_with_13_errors, "explicit TLSv1.3 with a missing version in between fails setup")
{
	struct {
		const char* protocols;
		const char* missing;
	} cases[] = {
		{"TLSv1,+TLSv1.3", "TLSv1.1"},
		{"-all +TLSv1 +TLSv1.2 +TLSv1.3", "TLSv1.1"},
		{"TLSv1.1,+TLSv1.3", "TLSv1.2"},
		{"-all +TLSv1 +TLSv1.1 +TLSv1.3", "TLSv1.2"},
		{"all -TLSv1.2 +TLSv1.3", "TLSv1.2"},
	};

	for (uint32_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		char needle[128];
		snprintf(needle, sizeof(needle), "allow TLSv1.3 and an older version but not %s between them",
			cases[i].missing);

		tls_run r;
		run(&r, cases[i].protocols, NULL);
		assert_run_err(r, cases[i].protocols, NULL, needle);
	}
}

TEST(tls_proto_all_minus_middle_drops_13, "TLS 1.3 from 'all' is dropped with one warning when a middle version is removed")
{
	tls_run r;
	run(&r, "all -TLSv1.2", NULL);
	assert_run_ok(r, "all -TLSv1.2", NULL);
	assert_versions(r, "all -TLSv1.2", "10,11");
	assert_warns("TLSv1.3 is not offered", 1);
	assert_log(strstr(log_first(AS_LOG_LEVEL_WARN, "TLSv1.3 is not offered"), "TLSv1.2") == NULL,
		"drop warning does not name TLSv1.2: '%s'", log_first(AS_LOG_LEVEL_WARN, "TLSv1.3 is not offered"));
	assert_warns("skip TLSv1.1", 0);
	assert_warns("deprecated", 0);

	run(&r, "all -TLSv1.2 -TLSv1", NULL);
	assert_run_ok(r, "all -TLSv1.2 -TLSv1", NULL);
	assert_versions(r, "all -TLSv1.2 -TLSv1", "11");
	assert_warns("TLSv1.3 is not offered", 1);
	assert_warns("skip TLSv1.1", 0);
}

TEST(tls_proto_all_minus_tls11_drops_13_then_legacy_gap, "'all -TLSv1.1' drops TLS 1.3 and keeps the legacy hole warning")
{
	tls_run r;
	run(&r, "all -TLSv1.1", NULL);
	assert_run_ok(r, "all -TLSv1.1", NULL);
	assert_versions(r, "all -TLSv1.1", "10,12");
	assert_warns("TLSv1.3 is not offered", 1);
	assert_log(strstr(log_first(AS_LOG_LEVEL_WARN, "TLSv1.3 is not offered"), "TLSv1.1") == NULL,
		"drop warning does not name TLSv1.1: '%s'", log_first(AS_LOG_LEVEL_WARN, "TLSv1.3 is not offered"));
	assert_warns("skip TLSv1.1", 1);
	assert_warns("deprecated", 0);
}

TEST(tls_proto_all_minus_lowest_keeps_13, "'all -TLSv1' keeps the contiguous TLS 1.1 to 1.3")
{
	tls_run r;
	run(&r, "all -TLSv1", NULL);
	assert_run_ok(r, "all -TLSv1", NULL);
	assert_versions(r, "all -TLSv1", "11,12,13");
	assert_warns("TLSv1.3 is not offered", 0);
}

TEST(tls_proto_contiguous_with_13_ok, "contiguous ranges that include TLS 1.3 are accepted")
{
	struct {
		const char* protocols;
		const char* versions;
	} cases[] = {
		{"TLSv1.1,+TLSv1.2,+TLSv1.3", "11,12,13"},
		{"-all +TLSv1 +TLSv1.1 +TLSv1.2 +TLSv1.3", "10,11,12,13"},
		{"all", "10,11,12,13"},
		{"TLSv1.3", "13"},
	};

	for (uint32_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		tls_run r;
		run(&r, cases[i].protocols, NULL);
		assert_run_ok(r, cases[i].protocols, NULL);
		assert_versions(r, cases[i].protocols, cases[i].versions);
		assert_warns("TLSv1.3 is not offered", 0);
	}
}

TEST(tls_proto_legacy_gap_warns, "TLS 1.0 plus 1.2 without 1.1 keeps its options and warns")
{
	tls_run r;
	run(&r, "-all +TLSv1 +TLSv1.2", NULL);
	assert_run_ok(r, "-all +TLSv1 +TLSv1.2", NULL);
	assert_versions(r, "-all +TLSv1 +TLSv1.2", "10,12");
	assert_warns("skip TLSv1.1", 1);
}

TEST(tls_proto_no_spurious_warnings, "configs without gaps or explicit old versions log no protocol warnings")
{
	const char* list[] = {NULL, "all", "TLSv1.2", "-all +TLSv1.1 -TLSv1.1 +TLSv1.2", "all -TLSv1"};

	for (uint32_t i = 0; i < sizeof(list) / sizeof(list[0]); i++) {
		tls_run r;
		run(&r, list[i], NULL);
		assert_run_ok(r, list[i], NULL);
		assert_warns("skip TLSv1.1", 0);
		assert_warns("deprecated", 0);
		assert_warns("TLSv1.3 is not offered", 0);
	}
}

TEST(tls_proto_deprecation_explicit, "TLSv1 and TLSv1.1 named explicitly log one deprecation warning")
{
	struct {
		const char* protocols;
		const char* needle;
	} cases[] = {
		{"-all +TLSv1.1", "name TLSv1.1, which is deprecated"},
		{"TLSv1.2,+TLSv1", "name TLSv1, which is deprecated"},
		{"-all +TLSv1 +TLSv1.1 +TLSv1.2", "name TLSv1 and TLSv1.1, which are deprecated"},
	};

	for (uint32_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		tls_run r;
		run(&r, cases[i].protocols, NULL);
		assert_run_ok(r, cases[i].protocols, NULL);
		assert_warns("deprecated", 1);
		assert_warns(cases[i].needle, 1);
	}
}

//---------------------------------
// Tests: cipher_suite
//---------------------------------

TEST(tls_cipher_none, "no cipher_suite leaves the OpenSSL defaults and logs no cipher warning")
{
	tls_run d;
	fresh_defaults(&d);
	assert_log(d.c13[0] == '\0', "fresh context has no TLS 1.3 suites");

	tls_run r;
	run(&r, NULL, NULL);
	assert_run_ok(r, NULL, NULL);
	assert_c13(r, NULL, d.c13);
	assert_warns("TLS cipher_suite", 0);
}

TEST(tls_cipher_legacy_only_default_protocols, "legacy-only cipher_suite with TLS 1.3 offered keeps default TLS 1.3 suites and warns")
{
	tls_run d;
	fresh_defaults(&d);

	tls_run r;
	run(&r, NULL, ECDHE);
	assert_run_ok(r, NULL, ECDHE);
	assert_legacy(r, ECDHE, ECDHE);
	assert_c13(r, ECDHE, d.c13);
	assert_warns("names no TLS 1.3 suite", 1);
}

TEST(tls_cipher_legacy_only_tls12, "legacy-only cipher_suite with TLS 1.2 only does not warn")
{
	tls_run r;
	run(&r, "TLSv1.2", ECDHE);
	assert_run_ok(r, "TLSv1.2", ECDHE);
	assert_legacy(r, ECDHE, ECDHE);
	assert_warns("names no TLS 1.3 suite", 0);
}

TEST(tls_cipher_legacy_rules_passthrough, "OpenSSL cipher list rules reach SSL_CTX_set_cipher_list unchanged")
{
	char ciphers[] = "HIGH:!aNULL:@STRENGTH";
	tls_run r;
	run_buf(&r, NULL, ciphers);
	assert_run_ok(r, NULL, ciphers);
	assert_log(strcmp(ciphers, "HIGH:!aNULL:@STRENGTH") != 0, "cipher_suite modified: '%s'", ciphers);
	assert_log(r.legacy[0] == '\0', "legacy cipher list is empty");
}

TEST(tls_cipher_13_only_with_12_allowed, "TLS 1.3 names only while TLS 1.2 or older is allowed fail setup")
{
	struct {
		const char* protocols;
		const char* ciphers;
	} cases[] = {
		{NULL, "TLS_AES_256_GCM_SHA384"},
		{"TLSv1.2", "TLS_AES_256_GCM_SHA384"},
		{"TLSv1.2", "TLS_BOGUS"},
	};

	for (uint32_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		tls_run r;
		run(&r, cases[i].protocols, cases[i].ciphers);
		assert_run_err(r, cases[i].protocols, cases[i].ciphers, "names no cipher for TLS 1.2 or older");
	}
}

TEST(tls_cipher_13_only_with_13_protocol, "TLS 1.3 names with a TLS 1.3 only protocol set are accepted")
{
	tls_run r;
	run(&r, "TLSv1.3", "TLS_AES_256_GCM_SHA384");
	assert_run_ok(r, "TLSv1.3", "TLS_AES_256_GCM_SHA384");
	assert_c13(r, "TLS_AES_256_GCM_SHA384", "TLS_AES_256_GCM_SHA384");
	assert_warns("TLS cipher_suite", 0);
}

TEST(tls_cipher_mixed_split, "a mixed cipher_suite is split between TLS 1.3 suites and legacy ciphers")
{
	const char* ciphers = ECDHE ":TLS_AES_128_GCM_SHA256";
	tls_run r;
	run(&r, NULL, ciphers);
	assert_run_ok(r, NULL, ciphers);
	assert_c13(r, ciphers, "TLS_AES_128_GCM_SHA256");
	assert_legacy(r, ciphers, ECDHE);
	assert_log(log_count(AS_LOG_LEVEL_INFO, "cipher 1: TLS_AES_128_GCM_SHA256") != 1,
		"info line 'cipher 1: TLS_AES_128_GCM_SHA256' not logged exactly once");
	assert_warns("names no TLS 1.3 suite", 0);
}

TEST(tls_cipher_mixed_separators, "colon, comma, space and semicolon separate cipher names")
{
	const char* list[] = {
		ECDHE ",TLS_AES_128_GCM_SHA256",
		"TLS_AES_128_GCM_SHA256 " ECDHE,
		ECDHE ";TLS_AES_128_GCM_SHA256",
	};

	for (uint32_t i = 0; i < 3; i++) {
		tls_run r;
		run(&r, NULL, list[i]);
		assert_run_ok(r, NULL, list[i]);
		assert_c13(r, list[i], "TLS_AES_128_GCM_SHA256");
		assert_legacy(r, list[i], ECDHE);
	}
}

TEST(tls_cipher_13_names_ignored_without_13, "TLS 1.3 names are ignored with a warning when TLS 1.3 is excluded")
{
	const char* ciphers = ECDHE ":TLS_AES_256_GCM_SHA384:TLS_BOGUS";
	tls_run r;
	run(&r, "TLSv1.2", ciphers);
	assert_run_ok(r, "TLSv1.2", ciphers);
	assert_warns("no effect because protocols excludes TLSv1.3", 1);
	assert_legacy(r, ciphers, ECDHE);
}

TEST(tls_cipher_13_prefix_error, "prefixed TLS 1.3 names fail setup when TLSv1.3 is named explicitly")
{
	const char* list[] = {
		"!TLS_AES_256_GCM_SHA384:" ECDHE,
		"-TLS_AES_256_GCM_SHA384:" ECDHE,
		"+TLS_AES_256_GCM_SHA384:" ECDHE,
	};
	const char* protocols[] = {"TLSv1.2,+TLSv1.3", "-all +TLSv1.3"};

	for (uint32_t p = 0; p < 2; p++) {
		for (uint32_t i = 0; i < 3; i++) {
			tls_run r;
			run(&r, protocols[p], list[i]);
			assert_run_err(r, protocols[p], list[i], "prefix, which TLS 1.3 suites don't take");
		}
	}
}

TEST(tls_cipher_13_prefix_ignored_when_not_explicit, "prefixed TLS 1.3 names are ignored with a warning when TLS 1.3 comes from the default or 'all'")
{
	tls_run d;
	fresh_defaults(&d);

	const char* protocols[] = {NULL, "all"};

	for (uint32_t p = 0; p < 2; p++) {
		// The valid suite stays, the prefixed one is ignored.
		const char* mixed = "!TLS_AES_256_GCM_SHA384:TLS_AES_128_GCM_SHA256:" ECDHE;
		tls_run r;
		run(&r, protocols[p], mixed);
		assert_run_ok(r, protocols[p], mixed);
		assert_c13(r, mixed, "TLS_AES_128_GCM_SHA256");
		assert_legacy(r, mixed, ECDHE);
		assert_warns("ignoring TLS 1.3 name '!TLS_AES_256_GCM_SHA384'", 1);
		assert_warns("names no TLS 1.3 suite", 0);

		// Nothing valid is left: same as a cipher_suite without TLS 1.3 names.
		const char* list[] = {
			"!TLS_AES_256_GCM_SHA384:" ECDHE,
			"-TLS_AES_256_GCM_SHA384:" ECDHE,
			"+TLS_AES_256_GCM_SHA384:" ECDHE,
		};

		for (uint32_t i = 0; i < 3; i++) {
			run(&r, protocols[p], list[i]);
			assert_run_ok(r, protocols[p], list[i]);
			assert_c13(r, list[i], d.c13);
			assert_legacy(r, list[i], ECDHE);
			assert_warns("ignoring TLS 1.3 name", 1);
			assert_warns("names no TLS 1.3 suite", 1);
		}
	}
}

TEST(tls_cipher_13_unknown_ignored_with_valid, "an unknown TLS 1.3 name is ignored when a valid one is present")
{
	const char* ciphers = "TLS_AES_256_GCM_SHA384:TLS_BOGUS:" ECDHE;
	tls_run r;
	run(&r, NULL, ciphers);
	assert_run_ok(r, NULL, ciphers);
	assert_c13(r, ciphers, "TLS_AES_256_GCM_SHA384");
	assert_legacy(r, ciphers, ECDHE);
	assert_warns("ignoring TLS 1.3 suite 'TLS_BOGUS'", 1);
}

TEST(tls_cipher_13_no_usable_suite, "TLS 1.3 names that are all invalid fail setup when TLSv1.3 is named explicitly")
{
	struct {
		const char* protocols;
		const char* ciphers;
	} cases[] = {
		{"TLSv1.2,+TLSv1.3", "TLS_BOGUS:" ECDHE},
		{"TLSv1.2,+TLSv1.3", "tls_aes_256_gcm_sha384:" ECDHE},
		{"TLSv1.3", "TLS_BOGUS"},
	};

	for (uint32_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
		tls_run r;
		run(&r, cases[i].protocols, cases[i].ciphers);
		assert_run_err(r, cases[i].protocols, cases[i].ciphers, "no usable TLS 1.3 cipher suite");
	}
}

TEST(tls_cipher_13_no_usable_fallback_when_not_explicit, "TLS 1.3 names that are all invalid fall back to the default suites when TLS 1.3 comes from the default or 'all'")
{
	tls_run d;
	fresh_defaults(&d);

	const char* protocols[] = {NULL, "all"};
	const char* list[] = {"TLS_BOGUS:" ECDHE, "tls_aes_256_gcm_sha384:" ECDHE};

	for (uint32_t p = 0; p < 2; p++) {
		for (uint32_t i = 0; i < 2; i++) {
			tls_run r;
			run(&r, protocols[p], list[i]);
			assert_run_ok(r, protocols[p], list[i]);
			assert_c13(r, list[i], d.c13);
			assert_legacy(r, list[i], ECDHE);
			assert_warns("ignoring TLS 1.3 suite", 1);
			assert_warns("names no TLS 1.3 suite", 1);
			assert_log(r.err_queue != 0, "OpenSSL error queue not empty after setup: %lu", r.err_queue);
		}

		// The legacy side is unchanged: TLS 1.2 still needs a cipher.
		tls_run r;
		run(&r, protocols[p], "TLS_BOGUS");
		assert_run_err(r, protocols[p], "TLS_BOGUS", "names no cipher for TLS 1.2 or older");
	}
}

TEST(tls_cipher_legacy_invalid, "an invalid legacy cipher list fails setup with or without TLS 1.2")
{
	const char* protocols[] = {NULL, "TLSv1.3"};

	for (uint32_t i = 0; i < 2; i++) {
		tls_run r;
		run(&r, protocols[i], "BOGUS");
		assert_run_err(r, protocols[i], "BOGUS", "no compatible cipher found");
	}
}

TEST(tls_cipher_error_queue_clean, "probing TLS 1.3 names leaves no stale OpenSSL errors")
{
	const char* ciphers = "TLS_AES_256_GCM_SHA384:TLS_BOGUS:" ECDHE;
	tls_run r;
	run(&r, NULL, ciphers);
	assert_run_ok(r, NULL, ciphers);
	assert_log(r.err_queue != 0, "OpenSSL error queue not empty after setup: %lu", r.err_queue);
}

SUITE(tls_setup, "TLS context setup: protocols and cipher suites")
{
	suite_add(tls_proto_default);
	suite_add(tls_proto_all);
	suite_add(tls_proto_only_13);
	suite_add(tls_proto_minus_all_plus_13);
	suite_add(tls_proto_comma_12_13);
	suite_add(tls_proto_mixed_separators);
	suite_add(tls_proto_minus_13);
	suite_add(tls_proto_12_disables_13);
	suite_add(tls_proto_legacy_only);
	suite_add(tls_proto_config_not_modified_and_reusable);
	suite_add(tls_proto_unknown_and_sslv_errors);
	suite_add(tls_proto_override_without_prefix);
	suite_add(tls_proto_gap_with_13_errors);
	suite_add(tls_proto_all_minus_middle_drops_13);
	suite_add(tls_proto_all_minus_tls11_drops_13_then_legacy_gap);
	suite_add(tls_proto_all_minus_lowest_keeps_13);
	suite_add(tls_proto_contiguous_with_13_ok);
	suite_add(tls_proto_legacy_gap_warns);
	suite_add(tls_proto_no_spurious_warnings);
	suite_add(tls_proto_deprecation_explicit);
	suite_add(tls_proto_empty_selection_errors);
	suite_add(tls_proto_non_empty_after_removal_ok);
	suite_add(tls_cipher_none);
	suite_add(tls_cipher_legacy_only_default_protocols);
	suite_add(tls_cipher_legacy_only_tls12);
	suite_add(tls_cipher_legacy_rules_passthrough);
	suite_add(tls_cipher_13_only_with_12_allowed);
	suite_add(tls_cipher_13_only_with_13_protocol);
	suite_add(tls_cipher_mixed_split);
	suite_add(tls_cipher_mixed_separators);
	suite_add(tls_cipher_13_names_ignored_without_13);
	suite_add(tls_cipher_13_prefix_error);
	suite_add(tls_cipher_13_prefix_ignored_when_not_explicit);
	suite_add(tls_cipher_13_unknown_ignored_with_valid);
	suite_add(tls_cipher_13_no_usable_suite);
	suite_add(tls_cipher_13_no_usable_fallback_when_not_explicit);
	suite_add(tls_cipher_legacy_invalid);
	suite_add(tls_cipher_error_queue_clean);
}

#else // OpenSSL without TLS 1.3 support

//---------------------------------
// Tests: OpenSSL older than 1.1.1
//---------------------------------

TEST(tls_proto_old_openssl_13_requested, "explicit TLSv1.3 fails setup and -TLSv1.3 is a no-op")
{
	tls_run r;
	run(&r, "TLSv1.3", NULL);
	assert_run_err(r, "TLSv1.3", NULL, "OpenSSL 1.1.1");

	run(&r, "all -TLSv1.3", NULL);
	assert_run_ok(r, "all -TLSv1.3", NULL);
	assert_versions(r, "all -TLSv1.3", "10,11,12");
}

TEST(tls_proto_old_openssl_defaults, "default and 'all' omit TLS 1.3 quietly")
{
	tls_run r;
	run(&r, NULL, NULL);
	assert_run_ok(r, NULL, NULL);
	assert_versions(r, NULL, "12");

	run(&r, "all", NULL);
	assert_run_ok(r, "all", NULL);
	assert_versions(r, "all", "10,11,12");
	assert_warns("TLSv1.3 is not offered", 0);
}

TEST(tls_cipher_old_openssl_13_names, "TLS 1.3 names have no effect and cannot be the only names")
{
	tls_run r;
	run(&r, NULL, "ECDHE-RSA-AES256-GCM-SHA384:TLS_AES_256_GCM_SHA384");
	assert_run_ok(r, NULL, "ECDHE-RSA-AES256-GCM-SHA384:TLS_AES_256_GCM_SHA384");
	assert_warns("no effect because this OpenSSL build", 1);

	run(&r, NULL, "TLS_AES_256_GCM_SHA384");
	assert_run_err(r, NULL, "TLS_AES_256_GCM_SHA384", "names no cipher for TLS 1.2 or older");
}

SUITE(tls_setup, "TLS context setup: protocols and cipher suites")
{
	suite_add(tls_proto_old_openssl_13_requested);
	suite_add(tls_proto_old_openssl_defaults);
	suite_add(tls_proto_empty_selection_errors);
	suite_add(tls_proto_non_empty_after_removal_ok);
	suite_add(tls_cipher_old_openssl_13_names);
}

#endif
