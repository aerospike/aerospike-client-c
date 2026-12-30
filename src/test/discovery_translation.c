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

#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <aerospike/aerospike.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_config.h>
#include <aerospike/as_config_internal.h>
#include <aerospike/as_discovery.h>
#include <aerospike/as_event.h>
#include <aerospike/as_node.h>
#include <aerospike/as_sleep.h>
#include <aerospike/as_tls.h>
#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_clock.h>

#include "test.h"
#include "aerospike_test.h"

#if !defined(_WIN32)
#include <arpa/inet.h>
#include <errno.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#include <unistd.h>

#include "discovery_fake_node.h"
#endif

// Coverage: U-7, U-8, U-9, U-10, U-13, U-15 and the FR-40/FR-45 TLS rows of the
// translation, topology and TLS commit. Component tests use loopback fake info
// servers so that no live server topology is needed; they are the local
// precursors of N-2/N-6/N-8/N-10/N-14/N-15/N-16/N-18/N-19. N-17 (CN-only
// certificates rejected) intentionally stays red until the next major release
// and the shared N-* workflows are owned by the final integration commit.
// Component rows added with the collision checks after validation:
// - U-17 FR-47 addresses that answer as a known node, skipped like shared addresses:
//   translation_known_node_alias (two aliases of one server, both orders, default and
//   pass-through), translation_known_node_skipped (an alias before the peer's own, both reply
//   orders), translation_known_node_translated (port-map, warning), translation_known_node_only
//   (nothing left collides, a failed address keeps today's warning) and the alias phase of
//   translation_collision_live_node. translation_miss_with_collision: a strict miss is reported
//   with the -26 of the peer, before and after connect.
// - U-15 FR-46 shared addresses, skipped for every translator while the peer has an address of
//   its own: translation_shared_address_skipped (no translator, info log),
//   translation_shared_address_registered (pass-through and an unchanged custom translator, info
//   log), translation_shared_address_translated (port-map and a static-map hit, warning) and
//   translation_shared_address_live_node (a live node's address plus the peer's own).
// - L1 collision fixture rows: discovery_conformance_collision in discovery_contract.c and
//   src/test/conformance/conformance_runner.c.
// - Init is not failed by collisions or strict misses: translation_collision_*,
//   translation_wrong_list_miss and translation_service_strict_miss.
// - FR-40 runtime TLS name of a translated peer: translation_peer_tls_name_runtime.
// - FR-45 warn once per full name: translation_tls_legacy_warn_once.
// - Peers parser inputs (bracketed IPv6, truncated list):
//   translation_peers_parser_inputs.

//---------------------------------
// Static Functions: shared helpers
//---------------------------------

static const char*
format(char* buf, size_t size, const char* fmt, ...)
{
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(buf, size, fmt, ap);
	va_end(ap);
	return buf;
}

static void
endpoint_init(as_endpoint* endpoint, const char* node, const char* tls, const char* host,
	uint16_t port, as_endpoint_source source)
{
	endpoint->node_name = node;
	endpoint->tls_name = tls;
	endpoint->host = host;
	endpoint->port = port;
	endpoint->source = source;
}

static int
cmp_u64(const void* a, const void* b)
{
	uint64_t x = *(const uint64_t*)a;
	uint64_t y = *(const uint64_t*)b;
	return x < y ? -1 : x > y;
}

//---------------------------------
// Static Functions: custom translators
//---------------------------------

typedef struct probe_s {
	as_endpoint_source last_source;
	uint32_t standard_calls;
	uint32_t alternate_calls;
	uint32_t destroyed;
	const char* tls_override;
	const char* miss_prefix;
} probe;

static bool
probe_translate(const as_endpoint* endpoint, as_host* out, void* udata)
{
	probe* p = udata;

	p->last_source = endpoint->source;

	if (endpoint->source == AS_ENDPOINT_SOURCE_ALTERNATE) {
		p->alternate_calls++;
	}
	else {
		p->standard_calls++;
	}

	if (p->miss_prefix && strncmp(endpoint->host, p->miss_prefix, strlen(p->miss_prefix)) == 0) {
		return false;
	}

	as_host_copy_fields(out, endpoint->host, p->tls_override, endpoint->port);
	return true;
}

static void
probe_destroy(void* udata)
{
	((probe*)udata)->destroyed++;
}

static void
probe_init(as_address_translator* translator, probe* p)
{
	memset(p, 0, sizeof(probe));
	memset(translator, 0, sizeof(as_address_translator));
	translator->size = sizeof(as_address_translator);
	translator->api_version = AS_DISCOVERY_API_VERSION;
	translator->name = "probe";
	translator->translate = probe_translate;
	translator->destroy = probe_destroy;
	translator->udata = p;
}

//---------------------------------
// Tests: port-map and pass-through translators (no I/O)
//---------------------------------

TEST(translation_port_map_grammar, "U-7 port-map grammar: IPv4, IPv6, node names and rejected entries")
{
	as_error err;
	as_address_translator translator;
	as_addr_map ok[] = {
		{"10.0.0.1:3000", "198.51.100.1:4000"},
		{"[2001:db8::1]:3000", "[2001:db8::2]:4000"},
		{"A1", "node-a.example:5000"}
	};

	assert_int_eq(as_discovery_port_map_translator(&err, ok, 3, &translator), AEROSPIKE_OK);
	assert_string_eq(translator.name, "port-map");
	assert_not_null(translator.destroy);
	translator.destroy(translator.udata);

	// A zero-length table is valid and misses everything.
	assert_int_eq(as_discovery_port_map_translator(&err, NULL, 0, &translator), AEROSPIKE_OK);
	translator.destroy(translator.udata);

	struct {
		as_addr_map entries[2];
		uint32_t size;
		const char* reason;
	} bad[] = {
		{{{"", "h:1"}}, 1, "empty key"},
		{{{"h:1", ""}}, 1, "empty value"},
		{{{NULL, "h:1"}}, 1, "null key"},
		{{{"h:1", NULL}}, 1, "null value"},
		{{{"h:3000", "h2"}}, 1, "value without port"},
		{{{"h:3000", "h2:0"}}, 1, "port 0"},
		{{{"h:3000", "h2:65536"}}, 1, "port above range"},
		{{{"h:3000", "h2:80x"}}, 1, "non numeric port"},
		{{{"h:3000", ":4000"}}, 1, "empty host"},
		{{{"::1:3000", "h2:4000"}}, 1, "unbracketed IPv6 key"},
		{{{"h:3000", "2001:db8::2:4000"}}, 1, "unbracketed IPv6 value"},
		{{{"h:0", "h2:4000"}}, 1, "key port 0"},
		{{{"h:3000", "h2:4000"}, {"h:3000", "h3:4000"}}, 2, "duplicate key"},
		{{{"A1", "h2:4000"}, {"A1", "h3:4000"}}, 2, "duplicate node name"}
	};

	for (uint32_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
		memset(&translator, 0x5a, sizeof(translator));
		as_status status = as_discovery_port_map_translator(&err, bad[i].entries, bad[i].size,
			&translator);

		if (status != AEROSPIKE_ERR_PARAM) {
			assert_log(true, "%s was accepted", bad[i].reason);
		}
		assert_int_eq(translator.size, 0x5a5a5a5a);
		assert_true(strlen(err.message) > 0);
	}
}

TEST(translation_port_map_lookup, "U-7 port-map precedence, TLS preservation and copied immutable state")
{
	char orig[2][32] = {"10.0.0.1:3000", "A1"};
	char alt[2][32] = {"198.51.100.1:4000", "node-a.example:5000"};
	as_addr_map entries[] = {{orig[0], alt[0]}, {orig[1], alt[1]}};
	as_address_translator translator;
	as_error err;
	as_endpoint endpoint;
	as_host out;

	assert_int_eq(as_discovery_port_map_translator(&err, entries, 2, &translator), AEROSPIKE_OK);

	// Later changes to the caller's strings have no effect.
	memset(orig, 'x', sizeof(orig));
	memset(alt, 'y', sizeof(alt));

	// Endpoint key wins over node name key.
	endpoint_init(&endpoint, "A1", "tls-a", "10.0.0.1", 3000, AS_ENDPOINT_SOURCE_STANDARD);
	assert_true(translator.translate(&endpoint, &out, translator.udata));
	assert_string_eq(out.name, "198.51.100.1");
	assert_int_eq(out.port, 4000);
	as_host_destroy(&out);

	// Different advertised port, same host: node name key applies.
	endpoint_init(&endpoint, "A1", "tls-a", "10.0.0.1", 3001, AS_ENDPOINT_SOURCE_STANDARD);
	assert_true(translator.translate(&endpoint, &out, translator.udata));
	assert_string_eq(out.name, "node-a.example");
	assert_int_eq(out.port, 5000);
	as_host_destroy(&out);

	// Host match is exact and case-sensitive; unknown node name is a miss.
	endpoint_init(&endpoint, "B2", "tls-b", "10.0.0.1", 3001, AS_ENDPOINT_SOURCE_STANDARD);
	assert_false(translator.translate(&endpoint, &out, translator.udata));
	endpoint_init(&endpoint, "B2", NULL, "10.0.0.1", 3000, AS_ENDPOINT_SOURCE_ALTERNATE);
	assert_true(translator.translate(&endpoint, &out, translator.udata));
	as_host_destroy(&out);

	translator.destroy(translator.udata);
}

TEST(translation_port_map_ipv6, "U-7 port-map maps bracketed IPv6 endpoints")
{
	as_addr_map entries[] = {{"[2001:db8::1]:3000", "[2001:db8::2]:4000"}};
	as_address_translator translator;
	as_error err;
	as_endpoint endpoint;
	as_host out;

	assert_int_eq(as_discovery_port_map_translator(&err, entries, 1, &translator), AEROSPIKE_OK);

	endpoint_init(&endpoint, "A1", "tls-a", "2001:db8::1", 3000, AS_ENDPOINT_SOURCE_ALTERNATE);
	assert_true(translator.translate(&endpoint, &out, translator.udata));
	assert_string_eq(out.name, "2001:db8::2");
	assert_int_eq(out.port, 4000);
	as_host_destroy(&out);

	endpoint_init(&endpoint, "A1", "tls-a", "2001:db8::3", 3000, AS_ENDPOINT_SOURCE_ALTERNATE);
	assert_false(translator.translate(&endpoint, &out, translator.udata));
	translator.destroy(translator.udata);
}

TEST(translation_translator_latency, "U-8 port-map and pass-through translate p99 is below 1 ms")
{
	enum { ENTRIES = 64, SAMPLES = 10000 };
	as_addr_map entries[ENTRIES];
	char orig[ENTRIES][40];
	char alt[ENTRIES][40];

	for (uint32_t i = 0; i < ENTRIES; i++) {
		snprintf(orig[i], sizeof(orig[i]), "10.0.0.%u:3000", i);
		snprintf(alt[i], sizeof(alt[i]), "198.51.100.%u:4000", i);
		entries[i].orig = orig[i];
		entries[i].alt = alt[i];
	}

	as_error err;
	as_address_translator translators[2];
	assert_int_eq(as_discovery_port_map_translator(&err, entries, ENTRIES, &translators[0]),
		AEROSPIKE_OK);
	as_discovery_pass_through_translator(&translators[1]);

	as_endpoint endpoint;
	endpoint_init(&endpoint, "A1", "tls", "10.0.0.63", 3000, AS_ENDPOINT_SOURCE_STANDARD);

	uint64_t* samples = malloc(sizeof(uint64_t) * SAMPLES);
	assert_not_null(samples);

	for (uint32_t t = 0; t < 2; t++) {
		for (uint32_t i = 0; i < SAMPLES; i++) {
			as_host out;
			uint64_t begin = cf_getns();
			bool mapped = translators[t].translate(&endpoint, &out, translators[t].udata);
			samples[i] = cf_getns() - begin;

			if (mapped) {
				as_host_destroy(&out);
			}
		}
		qsort(samples, SAMPLES, sizeof(uint64_t), cmp_u64);

		if (samples[SAMPLES * 99 / 100] >= 1000000) {
			free(samples);
			assert_log(true, "%s p99 is not below 1 ms", translators[t].name);
		}
	}
	free(samples);
	translators[0].destroy(translators[0].udata);
}

//---------------------------------
// Tests: central translation helper
//---------------------------------

TEST(translation_strict_error_content, "U-9 strict miss names translator, node, advertised endpoint and list")
{
	probe p;
	as_cluster cluster;
	as_error err;
	as_host out = {0};

	memset(&cluster, 0, sizeof(cluster));
	probe_init(&cluster.translator, &p);
	p.miss_prefix = "10.";
	cluster.translator_registered = true;
	cluster.translation_on_miss = AS_TRANSLATION_STRICT;

	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", "tls-b", "10.1.2.3", 3010,
		AS_ENDPOINT_SOURCE_ALTERNATE, &out), AEROSPIKE_ERR_TRANSLATION_MISS);
	assert_not_null(strstr(err.message, "probe"));
	assert_not_null(strstr(err.message, "B7"));
	assert_not_null(strstr(err.message, "10.1.2.3:3010"));
	assert_not_null(strstr(err.message, "alternate"));
	assert_not_null(strstr(err.message, "pass_through"));
	assert_null(out.name);

	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", "tls-b", "10.1.2.3", 3010,
		AS_ENDPOINT_SOURCE_STANDARD, &out), AEROSPIKE_ERR_TRANSLATION_MISS);
	assert_not_null(strstr(err.message, "standard"));

	// The default policy falls back to the advertised endpoint.
	cluster.translation_on_miss = AS_TRANSLATION_PASS_THROUGH;
	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", "tls-b", "10.1.2.3", 3010,
		AS_ENDPOINT_SOURCE_STANDARD, &out), AEROSPIKE_OK);
	assert_string_eq(out.name, "10.1.2.3");
	assert_int_eq(out.port, 3010);
	assert_string_eq(out.tls_name, "tls-b");
	as_host_destroy(&out);
}

TEST(translation_tls_name_preserved, "U-10 translation never changes the node TLS identity")
{
	probe p;
	as_cluster cluster;
	as_error err;
	as_host out;

	memset(&cluster, 0, sizeof(cluster));
	probe_init(&cluster.translator, &p);
	p.tls_override = "evil.example";
	cluster.translator_registered = true;
	cluster.translation_on_miss = AS_TRANSLATION_STRICT;

	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", "node-b.example", "10.1.2.3",
		3010, AS_ENDPOINT_SOURCE_STANDARD, &out), AEROSPIKE_OK);
	assert_string_eq(out.name, "10.1.2.3");
	assert_string_eq(out.tls_name, "node-b.example");
	as_host_destroy(&out);

	// Absent and empty TLS names stay absent and empty.
	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", NULL, "10.1.2.3", 3010,
		AS_ENDPOINT_SOURCE_STANDARD, &out), AEROSPIKE_OK);
	assert_null(out.tls_name);
	as_host_destroy(&out);

	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", "", "10.1.2.3", 3010,
		AS_ENDPOINT_SOURCE_STANDARD, &out), AEROSPIKE_OK);
	assert_string_eq(out.tls_name, "");
	as_host_destroy(&out);

	// Static map over ip_map also keeps the endpoint TLS identity.
	as_addr_map entry = {"10.1.2.3", "198.51.100.3"};
	as_vector ip_map;
	as_vector_init(&ip_map, sizeof(as_addr_map), 1);
	as_vector_append(&ip_map, &entry);
	memset(&cluster, 0, sizeof(cluster));
	cluster.ip_map = &ip_map;
	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", "node-b.example", "10.1.2.3",
		3010, AS_ENDPOINT_SOURCE_STANDARD, &out), AEROSPIKE_OK);
	assert_string_eq(out.name, "198.51.100.3");
	assert_int_eq(out.port, 3010);
	assert_string_eq(out.tls_name, "node-b.example");
	as_host_destroy(&out);
	as_vector_destroy(&ip_map);
}

TEST(translation_invalid_output, "U-9 translator output must be a usable host and port")
{
	as_cluster cluster;
	as_error err;
	as_host out;
	probe p;

	memset(&cluster, 0, sizeof(cluster));
	probe_init(&cluster.translator, &p);
	cluster.translator_registered = true;
	cluster.translation_on_miss = AS_TRANSLATION_PASS_THROUGH;

	// Port 0 cannot be connected to.
	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", "tls", "10.1.2.3", 0,
		AS_ENDPOINT_SOURCE_STANDARD, &out), AEROSPIKE_ERR_CLIENT);
	assert_not_null(strstr(err.message, "probe"));
}

TEST(translation_source_unit, "U-13 translators receive the list the endpoint was advertised from")
{
	probe p;
	as_cluster cluster;
	as_error err;
	as_host out;

	memset(&cluster, 0, sizeof(cluster));
	probe_init(&cluster.translator, &p);
	cluster.translator_registered = true;

	assert_int_eq(as_cluster_endpoint_source(&cluster), AS_ENDPOINT_SOURCE_STANDARD);
	cluster.use_services_alternate = true;
	assert_int_eq(as_cluster_endpoint_source(&cluster), AS_ENDPOINT_SOURCE_ALTERNATE);

	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", "tls", "h", 3000,
		as_cluster_endpoint_source(&cluster), &out), AEROSPIKE_OK);
	as_host_destroy(&out);
	assert_int_eq(p.last_source, AS_ENDPOINT_SOURCE_ALTERNATE);
	assert_int_eq(p.alternate_calls, 1);
	assert_int_eq(p.standard_calls, 0);

	cluster.use_services_alternate = false;
	assert_int_eq(as_cluster_translate_address(&cluster, &err, "B7", "tls", "h", 3000,
		as_cluster_endpoint_source(&cluster), &out), AEROSPIKE_OK);
	as_host_destroy(&out);
	assert_int_eq(p.last_source, AS_ENDPOINT_SOURCE_STANDARD);
	assert_int_eq(p.standard_calls, 1);
}

TEST(translation_config_helpers, "U-7 native translator helpers validate, copy and hand over ownership")
{
	as_config config;
	as_error err;
	as_addr_map bad[] = {{"h:3000", "h2"}};
	as_addr_map good[] = {{"A1", "h2:4000"}};
	as_endpoint endpoint;
	as_host out;

	as_config_init(&config);

	// An invalid table leaves the configuration untouched.
	assert_int_eq(as_config_set_port_map_translator(&config, bad, 1, &err), AEROSPIKE_ERR_PARAM);
	assert_false(config.translation.provider_registered);

	assert_int_eq(as_config_set_port_map_translator(&config, good, 1, &err), AEROSPIKE_OK);
	assert_true(config.translation.provider_registered);
	assert_string_eq(config.translation.provider.name, "port-map");

	endpoint_init(&endpoint, "A1", "tls", "h", 3000, AS_ENDPOINT_SOURCE_STANDARD);
	assert_true(config.translation.provider.translate(&endpoint, &out,
		config.translation.provider.udata));
	assert_string_eq(out.name, "h2");
	as_host_destroy(&out);

	// Replacing releases the previous table; pass-through has no state.
	assert_int_eq(as_config_set_pass_through_translator(&config, &err), AEROSPIKE_OK);
	assert_string_eq(config.translation.provider.name, "pass-through");
	assert_null(config.translation.provider.destroy);
	assert_true(config.translation.provider.translate(&endpoint, &out,
		config.translation.provider.udata));
	assert_string_eq(out.name, "h");
	as_host_destroy(&out);

	as_config_destroy(&config);
}

TEST(translation_builtin_recipes, "built-in translators are rebuilt after a close from a copy of the caller's table")
{
	as_config config;
	as_error err;
	char orig[8] = "A1";
	char alt[16] = "h2:4000";
	as_addr_map table[] = {{orig, alt}};
	as_endpoint endpoint;
	as_host out;

	as_config_init(&config);
	assert_int_eq(as_config_set_port_map_translator(&config, table, 1, &err), AEROSPIKE_OK);
	snprintf(orig, sizeof(orig), "B1");
	snprintf(alt, sizeof(alt), "x:1");

	// What the sync close does, then what the reconnect does.
	as_config_release_plugins(&config, true);
	assert_false(config.translation.provider_registered);
	assert_false(config.translation.provider_released);
	assert_int_eq(as_config_rebuild_plugins(&config, &err), AEROSPIKE_OK);
	assert_string_eq(config.translation.provider.name, "port-map");

	endpoint_init(&endpoint, "A1", "tls", "h", 3000, AS_ENDPOINT_SOURCE_STANDARD);
	assert_true(config.translation.provider.translate(&endpoint, &out,
		config.translation.provider.udata));
	assert_string_eq(out.name, "h2");
	assert_int_eq(out.port, 4000);
	as_host_destroy(&out);

	assert_int_eq(as_config_set_pass_through_translator(&config, &err), AEROSPIKE_OK);
	as_config_release_plugins(&config, true);
	assert_int_eq(as_config_rebuild_plugins(&config, &err), AEROSPIKE_OK);
	assert_string_eq(config.translation.provider.name, "pass-through");

	// A code translator has no recipe.
	as_address_translator code = config.translation.provider;
	code.name = "code";
	assert_int_eq(as_config_set_address_translator(&config, &code, &err), AEROSPIKE_OK);
	assert_null(config.translation.recipe);
	as_config_release_plugins(&config, true);
	assert_true(config.translation.provider_released);

	as_config_destroy(&config);
}

//---------------------------------
// Tests: FR-45 certificate identity matching
//---------------------------------

typedef struct san_s {
	int type;
	const char* data;
	int len;
} san;

#define DNS(s) {GEN_DNS, (s), (int)strlen(s)}
#define IP4(a, b, c, d) {GEN_IPADD, (const char[]){(char)(a), (char)(b), (char)(c), (char)(d)}, 4}
#define IP6_DB8_1 {GEN_IPADD, "\x20\x01\x0d\xb8\0\0\0\0\0\0\0\0\0\0\0\x01", 16}

static X509*
cert_create(const char* cn, const san* sans, int n_sans)
{
	X509* cert = X509_new();

	if (!cert) {
		return NULL;
	}

	if (cn) {
		X509_NAME_add_entry_by_NID(X509_get_subject_name(cert), NID_commonName, MBSTRING_ASC,
			(const unsigned char*)cn, -1, -1, 0);
	}

	if (n_sans > 0) {
		GENERAL_NAMES* names = sk_GENERAL_NAME_new_null();

		for (int i = 0; i < n_sans; i++) {
			GENERAL_NAME* name = GENERAL_NAME_new();

			if (sans[i].type == GEN_DNS) {
				ASN1_IA5STRING* s = ASN1_IA5STRING_new();
				ASN1_STRING_set(s, sans[i].data, sans[i].len);
				GENERAL_NAME_set0_value(name, GEN_DNS, s);
			}
			else {
				ASN1_OCTET_STRING* s = ASN1_OCTET_STRING_new();
				ASN1_OCTET_STRING_set(s, (const unsigned char*)sans[i].data, sans[i].len);
				GENERAL_NAME_set0_value(name, GEN_IPADD, s);
			}
			sk_GENERAL_NAME_push(names, name);
		}
		X509_add1_ext_i2d(cert, NID_subject_alt_name, names, 0, X509V3_ADD_DEFAULT);
		sk_GENERAL_NAME_pop_free(names, GENERAL_NAME_free);
	}
	return cert;
}

TEST(translation_tls_dns, "FR-45 DNS identifiers match only exact or ASCII case-insensitive dNSName")
{
	san sans[] = {DNS("Node-A.Example"), DNS("other.example")};
	X509* cert = cert_create(NULL, sans, 2);
	assert_not_null(cert);

	assert_true(as_tls_match_identity_strict(cert, "node-a.example"));
	assert_true(as_tls_match_identity_strict(cert, "NODE-A.EXAMPLE"));
	assert_true(as_tls_match_identity_strict(cert, "other.example"));
	assert_false(as_tls_match_identity_strict(cert, "node-b.example"));
	assert_false(as_tls_match_identity_strict(cert, "node-a.example.evil"));
	assert_false(as_tls_match_identity_strict(cert, "xnode-a.example"));
	assert_false(as_tls_match_identity_strict(cert, ""));
	assert_false(as_tls_match_identity_strict(cert, NULL));
	assert_int_eq(as_tls_match_identity(cert, "node-a.example"), AS_TLS_MATCH_STRICT);
	X509_free(cert);
}

TEST(translation_tls_wildcard, "FR-45 only a sole left-most label wildcard matches one non-empty label")
{
	san sans[] = {DNS("*.example.com")};
	X509* cert = cert_create(NULL, sans, 1);
	assert_not_null(cert);

	assert_true(as_tls_match_identity_strict(cert, "a.example.com"));
	assert_true(as_tls_match_identity_strict(cert, "A-1.Example.COM"));
	assert_false(as_tls_match_identity_strict(cert, "example.com"));
	assert_false(as_tls_match_identity_strict(cert, "a.b.example.com"));
	assert_false(as_tls_match_identity_strict(cert, ".example.com"));
	assert_false(as_tls_match_identity_strict(cert, "a.example.org"));
	X509_free(cert);

	const char* invalid[] = {"a*.example.com", "*a.example.com", "a.*.example.com",
		"*.*.example.com", "**.example.com", "w*w.example.com"};

	for (uint32_t i = 0; i < sizeof(invalid) / sizeof(invalid[0]); i++) {
		san bad[] = {DNS(invalid[i])};
		cert = cert_create(NULL, bad, 1);
		assert_not_null(cert);

		if (as_tls_match_identity_strict(cert, "ab.example.com") ||
			as_tls_match_identity_strict(cert, "a.b.example.com") ||
			as_tls_match_identity_strict(cert, "a.a.example.com")) {
			X509_free(cert);
			assert_log(true, "wildcard shape %s matched", invalid[i]);
		}
		X509_free(cert);
	}
}

TEST(translation_tls_ip, "FR-45 IP identifiers match only iPAddress bytes, never dNSName")
{
	san sans[] = {IP4(10, 1, 2, 3), IP6_DB8_1, DNS("10.9.9.9")};
	X509* cert = cert_create(NULL, sans, 3);
	assert_not_null(cert);

	assert_true(as_tls_match_identity_strict(cert, "10.1.2.3"));
	assert_false(as_tls_match_identity_strict(cert, "10.1.2.4"));
	assert_false(as_tls_match_identity_strict(cert, "010.1.2.3"));
	assert_false(as_tls_match_identity_strict(cert, "10.1.2"));
	assert_true(as_tls_match_identity_strict(cert, "2001:db8::1"));
	assert_true(as_tls_match_identity_strict(cert, "2001:DB8:0:0:0:0:0:1"));
	assert_false(as_tls_match_identity_strict(cert, "2001:db8::2"));

	// An IP literal in a dNSName is not an IP identity.
	assert_false(as_tls_match_identity_strict(cert, "10.9.9.9"));

	// A DNS identifier never matches an iPAddress entry.
	assert_false(as_tls_match_identity_strict(cert, "example.com"));
	X509_free(cert);
}

TEST(translation_tls_malformed, "FR-45 embedded NUL, bad IP lengths and missing SAN never match strictly")
{
	// The dNSName holds "good.example\0.evil.com".
	san nul[] = {{GEN_DNS, "good.example\0.evil.com", 21}};
	X509* cert = cert_create(NULL, nul, 1);
	assert_not_null(cert);
	assert_false(as_tls_match_identity_strict(cert, "good.example"));
	assert_false(as_tls_match_identity_strict(cert, "good.example.evil.com"));
	X509_free(cert);

	// iPAddress entries must be 4 or 16 bytes.
	san ips[] = {{GEN_IPADD, "\x0a\x01\x02\x03\x04", 5}, {GEN_IPADD, "\x0a\x01\x02", 3}};
	cert = cert_create(NULL, ips, 2);
	assert_not_null(cert);
	assert_false(as_tls_match_identity_strict(cert, "10.1.2.3"));
	assert_false(as_tls_match_identity_strict(cert, "10.1.2.3.4"));
	X509_free(cert);

	// Dotted-quad or colon-shaped invalid literals are IP identifiers that cannot match.
	san dns[] = {DNS("1.2.3.256"), DNS("1:2:3")};
	cert = cert_create(NULL, dns, 2);
	assert_not_null(cert);
	assert_false(as_tls_match_identity_strict(cert, "1.2.3.256"));
	assert_false(as_tls_match_identity_strict(cert, "1:2:3"));
	X509_free(cert);

	cert = cert_create("node-a.example", NULL, 0);
	assert_not_null(cert);
	assert_false(as_tls_match_identity_strict(cert, "node-a.example"));
	// A CN-only certificate is still accepted by the deprecated fallback (N-17 stays red).
	assert_int_eq(as_tls_match_identity(cert, "node-a.example"), AS_TLS_MATCH_LEGACY);
	assert_int_eq(as_tls_match_identity(cert, "other.example"), AS_TLS_MATCH_NONE);
	X509_free(cert);
}

TEST(translation_tls_legacy_fallback, "FR-45 legacy CN fallback is flagged, and a full mismatch is rejected")
{
	// A certificate with an unrelated SAN and a matching CN fails strict matching but is still
	// accepted by the deprecated fallback, which is reported as LEGACY so a warning is logged.
	san sans[] = {DNS("other.example")};
	X509* cert = cert_create("legacy-cn.example", sans, 1);
	assert_not_null(cert);

	assert_false(as_tls_match_identity_strict(cert, "legacy-cn.example"));
	assert_int_eq(as_tls_match_identity(cert, "legacy-cn.example"), AS_TLS_MATCH_LEGACY);
	assert_int_eq(as_tls_match_identity(cert, "other.example"), AS_TLS_MATCH_STRICT);
	assert_int_eq(as_tls_match_identity(cert, "mismatch.example"), AS_TLS_MATCH_NONE);
	X509_free(cert);

	// The verifier compares the node TLS name, so a translated transport address cannot match.
	san ip[] = {DNS("node-a.example")};
	cert = cert_create(NULL, ip, 1);
	assert_not_null(cert);
	assert_int_eq(as_tls_match_identity(cert, "node-a.example"), AS_TLS_MATCH_STRICT);
	assert_int_eq(as_tls_match_identity(cert, "198.51.100.1"), AS_TLS_MATCH_NONE);
	X509_free(cert);
}

#ifdef DISCOVERY_FAKE_SERVERS

//---------------------------------
// Static Functions: loopback fake info server
//---------------------------------

#define FAKE_MAX_CLIENTS 32

typedef struct fake_node_s {
	int listen_fd;
	uint16_t port;
	pthread_t thread;
	pthread_mutex_t lock;
	bool started;
	bool running;
	volatile bool stop;
	char name[32];
	char peers_gen[16];
	char peers_std[4096];
	char peers_alt[4096];
	char service_std[256];
	char service_alt[256];
	uint32_t peers_std_requests;
	uint32_t peers_alt_requests;
	uint32_t service_std_requests;
	uint32_t service_alt_requests;
	uint32_t accepts;
} fake_node;

static size_t
fake_node_reply(fake_node* n, char* body, char* out, size_t cap)
{
	size_t len = 0;
	char* save = NULL;

	pthread_mutex_lock(&n->lock);

	for (char* line = strtok_r(body, "\n", &save); line; line = strtok_r(NULL, "\n", &save)) {
		const char* value = "";

		if (strcmp(line, "node") == 0) {
			value = n->name;
		}
		else if (strcmp(line, "partition-generation") == 0) {
			value = "1";
		}
		else if (strcmp(line, "build") == 0) {
			value = "8.1.0.0";
		}
		else if (strcmp(line, "peers-generation") == 0) {
			value = n->peers_gen;
		}
		else if (strcmp(line, "peers-clear-std") == 0) {
			value = n->peers_std;
			n->peers_std_requests++;
		}
		else if (strcmp(line, "peers-clear-alt") == 0) {
			value = n->peers_alt;
			n->peers_alt_requests++;
		}
		else if (strcmp(line, "service-clear-std") == 0) {
			value = n->service_std;
			n->service_std_requests++;
		}
		else if (strcmp(line, "service-clear-alt") == 0) {
			value = n->service_alt;
			n->service_alt_requests++;
		}
		else if (strcmp(line, "rebalance-generation") == 0) {
			value = "0";
		}
		else if (strncmp(line, "user-agent-set", 14) == 0) {
			value = "ok";
		}

		int w = snprintf(out + len, cap - len, "%s\t%s\n", line, value);

		if (w < 0 || (size_t)w >= cap - len) {
			break;
		}
		len += (size_t)w;
	}
	pthread_mutex_unlock(&n->lock);
	return len;
}

static bool
fake_node_serve(fake_node* n, int fd)
{
	uint8_t header[8];

	if (recv(fd, header, sizeof(header), MSG_WAITALL) != (ssize_t)sizeof(header) ||
		header[0] != 2 || header[1] != 1) {
		return false;
	}

	size_t len = 0;

	for (int i = 2; i < 8; i++) {
		len = (len << 8) | header[i];
	}

	char body[4096];

	if (len >= sizeof(body) ||
		(len > 0 && recv(fd, body, len, MSG_WAITALL) != (ssize_t)len)) {
		return false;
	}
	body[len] = 0;

	uint8_t reply[8192];
	size_t reply_len = fake_node_reply(n, body, (char*)reply + 8, sizeof(reply) - 8);

	reply[0] = 2;
	reply[1] = 1;

	for (int i = 0; i < 6; i++) {
		reply[2 + i] = (uint8_t)(reply_len >> (8 * (5 - i)));
	}
	return send(fd, reply, reply_len + 8, MSG_NOSIGNAL) == (ssize_t)(reply_len + 8);
}

static void*
fake_node_run(void* arg)
{
	fake_node* n = arg;
	int clients[FAKE_MAX_CLIENTS];
	int n_clients = 0;

	while (!n->stop) {
		struct pollfd pfds[FAKE_MAX_CLIENTS + 1];
		pfds[0].fd = n->listen_fd;
		pfds[0].events = POLLIN;
		pfds[0].revents = 0;

		for (int i = 0; i < n_clients; i++) {
			pfds[i + 1].fd = clients[i];
			pfds[i + 1].events = POLLIN;
			pfds[i + 1].revents = 0;
		}

		if (poll(pfds, (nfds_t)(n_clients + 1), 20) <= 0) {
			continue;
		}

		for (int i = n_clients - 1; i >= 0; i--) {
			if (pfds[i + 1].revents && !fake_node_serve(n, clients[i])) {
				close(clients[i]);
				clients[i] = clients[--n_clients];
			}
		}

		if ((pfds[0].revents & POLLIN) && n_clients < FAKE_MAX_CLIENTS) {
			int fd = accept(n->listen_fd, NULL, NULL);

			if (fd >= 0) {
				pthread_mutex_lock(&n->lock);
				n->accepts++;
				pthread_mutex_unlock(&n->lock);

				struct timeval tv = {2, 0};
				setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
				clients[n_clients++] = fd;
			}
		}
	}

	for (int i = 0; i < n_clients; i++) {
		close(clients[i]);
	}
	return NULL;
}

static void
fake_node_set_peers_port(fake_node* n, uint32_t gen, uint16_t default_port, const char* std,
	const char* alt)
{
	pthread_mutex_lock(&n->lock);
	snprintf(n->peers_gen, sizeof(n->peers_gen), "%u", gen);
	snprintf(n->peers_std, sizeof(n->peers_std), "%u,%u,%s", gen, default_port, std ? std : "[]");
	snprintf(n->peers_alt, sizeof(n->peers_alt), "%u,%u,%s", gen, default_port, alt ? alt : "[]");
	pthread_mutex_unlock(&n->lock);
}

static void
fake_node_set_peers(fake_node* n, uint32_t gen, const char* std, const char* alt)
{
	fake_node_set_peers_port(n, gen, 3000, std, alt);
}

static void
fake_node_set_service(fake_node* n, const char* std, const char* alt)
{
	pthread_mutex_lock(&n->lock);
	snprintf(n->service_std, sizeof(n->service_std), "%s", std ? std : "");
	snprintf(n->service_alt, sizeof(n->service_alt), "%s", alt ? alt : "");
	pthread_mutex_unlock(&n->lock);
}

static uint32_t
fake_node_requests(fake_node* n, const uint32_t* counter)
{
	pthread_mutex_lock(&n->lock);
	uint32_t value = *counter;
	pthread_mutex_unlock(&n->lock);
	return value;
}

// Start a fake node bound to bind_addr (loopback when NULL) on an ephemeral port.
static bool
fake_node_start_on(fake_node* n, const char* name, const char* bind_addr)
{
	memset(n, 0, sizeof(fake_node));
	pthread_mutex_init(&n->lock, NULL);
	n->started = true;
	snprintf(n->name, sizeof(n->name), "%s", name);
	fake_node_set_peers(n, 1, NULL, NULL);
	// Alternate addresses of the node itself are only needed in alternate mode.
	fake_node_set_service(n, NULL, "0.0.0.0:1");

	n->listen_fd = socket(AF_INET, SOCK_STREAM, 0);

	if (n->listen_fd < 0) {
		return false;
	}

	int one = 1;
	setsockopt(n->listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

	struct sockaddr_in addr;
	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = 0;
	addr.sin_addr.s_addr = inet_addr(bind_addr ? bind_addr : "127.0.0.1");
	socklen_t addr_len = sizeof(addr);

	if (bind(n->listen_fd, (struct sockaddr*)&addr, sizeof(addr)) != 0 ||
		listen(n->listen_fd, 16) != 0 ||
		getsockname(n->listen_fd, (struct sockaddr*)&addr, &addr_len) != 0) {
		close(n->listen_fd);
		n->listen_fd = -1;
		return false;
	}

	n->port = ntohs(addr.sin_port);
	n->running = pthread_create(&n->thread, NULL, fake_node_run, n) == 0;
	return n->running;
}

static bool
fake_node_start(fake_node* n, const char* name)
{
	return fake_node_start_on(n, name, NULL);
}

// Does nothing for a node that is zeroed or already stopped.
static void
fake_node_stop(fake_node* n)
{
	if (!n->started) {
		return;
	}

	if (n->running) {
		n->stop = true;
		pthread_join(n->thread, NULL);
		n->running = false;
	}

	if (n->listen_fd >= 0) {
		close(n->listen_fd);
		n->listen_fd = -1;
	}
	pthread_mutex_destroy(&n->lock);
	n->started = false;
}

// Return the first up, non-loopback IPv4 address of this machine, or false.
static bool
local_non_loopback_address(char* buf, size_t size)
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

//---------------------------------
// Static Functions: client helpers
//---------------------------------

typedef struct fake_client_s {
	aerospike* as;
	as_error err;
	as_status status;
} fake_client;

static void
fake_config(as_config* config, const fake_node* seed, bool alternate)
{
	as_config_init(config);
	as_config_add_host(config, "127.0.0.1", seed->port);
	config->use_services_alternate = alternate;
	config->tender_interval = AS_TEND_INTERVAL_MIN;
	config->conn_timeout_ms = 1000;
	config->fail_if_not_connected = true;
}

static as_status
fake_client_connect(fake_client* c, as_config* config)
{
	c->as = aerospike_new(config);
	c->status = aerospike_connect(c->as, &c->err);
	return c->status;
}

void
aerospike_destroy_internal(aerospike* as);

// Close and destroy the client. Async close also destroys it; a client that never connected
// is destroyed directly so its registrations are released in every mode.
static void
fake_client_close(fake_client* c)
{
	as_error err;

	if (c->as->cluster) {
		aerospike_close(c->as, &err);

		if (as_event_loop_size == 0 || as_event_single_thread) {
			aerospike_destroy(c->as);
		}
	}
	else {
		aerospike_destroy_internal(c->as);
	}
}

static uint32_t
node_count(aerospike* client)
{
	as_nodes* nodes = as_nodes_reserve(client->cluster);
	uint32_t size = nodes->size;
	as_nodes_release(nodes);
	return size;
}

static bool
has_node(aerospike* client, const char* name)
{
	as_nodes* nodes = as_nodes_reserve(client->cluster);
	bool found = false;

	for (uint32_t i = 0; i < nodes->size; i++) {
		if (strcmp(nodes->array[i]->name, name) == 0) {
			found = true;
			break;
		}
	}
	as_nodes_release(nodes);
	return found;
}

static bool
wait_for_nodes(aerospike* client, uint32_t size, uint32_t timeout_ms)
{
	uint64_t end = cf_getms() + timeout_ms;

	while (node_count(client) != size) {
		if (cf_getms() >= end) {
			return false;
		}
		as_sleep(20);
	}
	return true;
}

// Wait until the fake node has seen at least count more peers requests than before.
static bool
wait_for_peers_requests(fake_node* n, uint32_t count, uint32_t timeout_ms)
{
	uint32_t target = fake_node_requests(n, &n->peers_std_requests) + count;
	uint64_t end = cf_getms() + timeout_ms;

	while (fake_node_requests(n, &n->peers_std_requests) < target) {
		if (cf_getms() >= end) {
			return false;
		}
		as_sleep(20);
	}
	return true;
}

//---------------------------------
// Static Functions: log capture
//---------------------------------

// The tend thread logs concurrently with the test thread. The first messages are kept, later
// ones are only counted, so early warnings are never overwritten.
#define LOG_CAPTURE_MAX 256
#define LOG_CAPTURE_TEXT (AS_ERROR_MESSAGE_MAX_SIZE + 64)
#define LOG_CAPTURE_NEEDLES 8

typedef struct log_entry_s {
	as_log_level level;
	char text[LOG_CAPTURE_TEXT];
} log_entry;

static pthread_mutex_t g_capture_lock = PTHREAD_MUTEX_INITIALIZER;
static log_entry g_capture[LOG_CAPTURE_MAX];
static uint32_t g_capture_size;
static uint32_t g_capture_overflow;
static as_log_callback g_capture_saved;

static bool
log_capture_cb(as_log_level level, const char* func, const char* file, uint32_t line,
	const char* fmt, ...)
{
	char text[LOG_CAPTURE_TEXT];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(text, sizeof(text), fmt, ap);
	va_end(ap);

	pthread_mutex_lock(&g_capture_lock);

	if (g_capture_size < LOG_CAPTURE_MAX) {
		log_entry* entry = &g_capture[g_capture_size++];
		entry->level = level;
		memcpy(entry->text, text, sizeof(text));
	}
	else {
		g_capture_overflow++;
	}

	as_log_callback saved = g_capture_saved;
	pthread_mutex_unlock(&g_capture_lock);

	// Keep the suite output complete.
	if (saved) {
		saved(level, func, file, line, "%s", text);
	}
	return true;
}

static void
log_capture_start(void)
{
	pthread_mutex_lock(&g_capture_lock);
	g_capture_saved = g_as_log.callback;
	g_capture_size = 0;
	g_capture_overflow = 0;
	pthread_mutex_unlock(&g_capture_lock);
	as_log_set_callback(log_capture_cb);
}

static void
log_capture_stop(void)
{
	pthread_mutex_lock(&g_capture_lock);
	as_log_callback saved = g_capture_saved;
	pthread_mutex_unlock(&g_capture_lock);
	as_log_set_callback(saved);
}

// Count the captured messages of a level that contain every substring of the NULL-terminated
// list.
static uint32_t
log_capture_count(as_log_level level, ...)
{
	const char* needles[LOG_CAPTURE_NEEDLES];
	uint32_t n_needles = 0;
	const char* needle;
	va_list ap;
	va_start(ap, level);

	while ((needle = va_arg(ap, const char*)) && n_needles < LOG_CAPTURE_NEEDLES) {
		needles[n_needles++] = needle;
	}
	va_end(ap);

	uint32_t count = 0;
	pthread_mutex_lock(&g_capture_lock);

	for (uint32_t i = 0; i < g_capture_size; i++) {
		if (g_capture[i].level != level) {
			continue;
		}

		bool all = true;

		for (uint32_t k = 0; k < n_needles && all; k++) {
			all = strstr(g_capture[i].text, needles[k]) != NULL;
		}

		if (all) {
			count++;
		}
	}
	pthread_mutex_unlock(&g_capture_lock);
	return count;
}

// Copy the first captured message of a level that contains needle. Return false when none does.
static bool
log_capture_copy(as_log_level level, const char* needle, char* buf, size_t size)
{
	bool found = false;
	pthread_mutex_lock(&g_capture_lock);

	for (uint32_t i = 0; i < g_capture_size; i++) {
		if (g_capture[i].level == level && strstr(g_capture[i].text, needle)) {
			snprintf(buf, size, "%s", g_capture[i].text);
			found = true;
			break;
		}
	}
	pthread_mutex_unlock(&g_capture_lock);
	return found;
}

//---------------------------------
// Tests: alternate completeness and service translation
//---------------------------------

// A peer omitted from the alternate list, or listed there with no hosts, is not an invalid host:
// it is warned on every tend and never connected, so init does not fail.
static void
alt_peer_not_listed_connects(atf_test_result* __result__, const char* alt)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));

	char std[128];
	format(std, sizeof(std), "[[B,,[127.0.0.1:%u]]]", b.port);
	fake_node_set_peers(&s, 1, std, alt);

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);

	log_capture_start();
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 1);
	assert_true(has_node(c.as, "S"));

	// The peers generation is not advanced, so every tend reports B again.
	uint64_t end = cf_getms() + 3000;

	while (log_capture_count(AS_LOG_LEVEL_WARN, "Node B", "use_services_alternate", NULL) < 2 &&
		cf_getms() < end) {
		as_sleep(20);
	}
	assert_false(has_node(c.as, "B"));
	fake_client_close(&c);
	log_capture_stop();

	// The tender has stopped, so every peers reply has been parsed: one warning per tend.
	uint32_t warnings = log_capture_count(AS_LOG_LEVEL_WARN, "Node B", "use_services_alternate",
		NULL);
	assert_true(warnings >= 2);
	assert_int_eq(warnings, fake_node_requests(&s, &s.peers_alt_requests));
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);
	assert_int_eq(fake_node_requests(&b, &b.accepts), 0);

	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_alt_peer_only_in_standard, "N-14 CT-11 peer present only in the standard list does not fail alternate init")
{
	alt_peer_not_listed_connects(__result__, "[]");
}

TEST(translation_alt_empty_host_list, "N-14 empty alternate host list of a peer does not fail alternate init")
{
	alt_peer_not_listed_connects(__result__, "[[B,,[]]]");
}

// A peer that is only omitted is not an invalid host, so the unreachable peer is the reason init
// fails and the omitted peer's -28 is not reported.
TEST(translation_alt_omitted_and_unreachable_peer, "N-14 an omitted peer next to an unreachable peer fails init with the unreachable list")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));

	fake_node_set_peers(&s, 1, "[[B,,[127.0.0.1:2]],[D,,[127.0.0.1:1]]]", "[[D,,[127.0.0.1:1]]]");

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	assert_int_eq(status, AEROSPIKE_ERR_CLIENT);
	assert_not_null(strstr(c.err.message, "Peers not reachable"));
	assert_not_null(strstr(c.err.message, "127.0.0.1:1"));
	assert_null(strstr(c.err.message, "127.0.0.1:2"));
	assert_null(strstr(c.err.message, "use_services_alternate"));
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "Node B", "use_services_alternate", NULL), 1);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);
	fake_client_close(&c);

	fake_node_stop(&s);
}

// A peer that fails its own alternate validation is an invalid host, so it still fails init with
// -28, whatever else is omitted.
TEST(translation_alt_omitted_and_failed_peer, "N-14 an omitted peer does not hide a peer that fails its alternate validation")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&d, "D"));
	fake_node_set_service(&d, "127.0.0.1:1", "");

	char std[160];
	char alt[128];
	format(std, sizeof(std), "[[B,,[127.0.0.1:2]],[D,,[127.0.0.1:%u]]]", d.port);
	format(alt, sizeof(alt), "[[D,,[127.0.0.1:%u]]]", d.port);
	fake_node_set_peers(&s, 1, std, alt);

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	assert_int_eq(status, AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING);
	assert_not_null(strstr(c.err.message, "Node D"));
	assert_not_null(strstr(c.err.message, "use_services_alternate"));
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "Failed to connect to peer",
		"AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING", "Node D", "use_services_alternate", NULL), 1);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "Node B", "use_services_alternate", NULL), 1);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);
	fake_client_close(&c);

	fake_node_stop(&d);
	fake_node_stop(&s);
}

TEST(translation_alt_empty_service, "N-14 empty service-clear-alt fails alternate init and names the setting")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	fake_node_set_service(&s, "127.0.0.1:1", "");

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	assert_int_eq(status, AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING);
	assert_not_null(strstr(c.err.message, "alternate-access-address"));
	assert_not_null(strstr(c.err.message, "use_services_alternate"));
	assert_not_null(strstr(c.err.message, "S"));
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "Seed 127.0.0.1", "use_services_alternate",
		NULL), 1);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);
	fake_client_close(&c);

	fake_node_stop(&s);
}

TEST(translation_alt_empty_service_no_fail, "N-14 without fail_if_not_connected an empty service-clear-alt connects with no nodes and warns")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	fake_node_set_service(&s, "127.0.0.1:1", "");

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);
	config.fail_if_not_connected = false;

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	char failed[64];
	format(failed, sizeof(failed), "Seed 127.0.0.1 %u failed:", s.port);

	assert_int_eq(status, AEROSPIKE_OK);
	uint32_t nodes = node_count(c.as);

	// Stop the tend thread before the checks. It re-seeds as soon as it starts, so the seed
	// warning can be logged more than once.
	fake_client_close(&c);

	uint32_t warnings = log_capture_count(AS_LOG_LEVEL_WARN, "use_services_alternate", NULL);
	uint32_t seed_warnings = log_capture_count(AS_LOG_LEVEL_WARN, failed, "use_services_alternate",
		NULL);

	assert_int_eq(nodes, 0);
	assert_true(seed_warnings >= 1);
	assert_int_eq(warnings, seed_warnings);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "Cluster seed(s) failed", NULL), 1);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);

	fake_node_stop(&s);
}

TEST(translation_alt_missing_after_init, "N-14 without fail_if_not_connected a peer missing from the alternate list is warned on every tend")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));

	char std[128];
	format(std, sizeof(std), "[[B,,[127.0.0.1:%u]]]", b.port);
	fake_node_set_peers(&s, 1, std, "[]");

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);
	config.fail_if_not_connected = false;

	log_capture_start();
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 1);
	assert_true(has_node(c.as, "S"));

	// The peers generation is not advanced, so every tend reports B again.
	uint64_t end = cf_getms() + 3000;
	uint32_t warnings = 0;

	while ((warnings = log_capture_count(AS_LOG_LEVEL_WARN, "Node B", "use_services_alternate",
		NULL)) < 2 && cf_getms() < end) {
		as_sleep(20);
	}
	log_capture_stop();

	assert_true(warnings >= 2);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);
	assert_false(has_node(c.as, "B"));
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_alt_peer_missing_others_healthy, "N-14 a peer missing from the alternate list is warned on every tend while healthy nodes connect")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));
	assert_true(fake_node_start(&d, "D"));

	char std[256], alt[128];
	format(std, sizeof(std), "[[B,,[127.0.0.1:%u]],[D,,[127.0.0.1:%u]]]", b.port, d.port);
	format(alt, sizeof(alt), "[[D,,[127.0.0.1:%u]]]", d.port);
	fake_node_set_peers(&s, 1, std, alt);

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);

	log_capture_start();
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "S"));
	assert_true(has_node(c.as, "D"));

	// The peers generation is not advanced, so every tend reports B again.
	uint64_t end = cf_getms() + 3000;
	uint32_t warnings = 0;

	while ((warnings = log_capture_count(AS_LOG_LEVEL_WARN, "Node B", "use_services_alternate",
		NULL)) < 2 && cf_getms() < end) {
		as_sleep(20);
	}
	log_capture_stop();

	assert_true(warnings >= 2);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);
	assert_false(has_node(c.as, "B"));
	fake_client_close(&c);

	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_alt_seed_missing_skipped, "N-14 a seed without an alternate address is warned once and the next seed is used")
{
	DISCOVERY_SCOPED(fake_node, a, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&a, "A"));
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));
	fake_node_set_service(&a, "127.0.0.1:1", "");

	char list[128];
	format(list, sizeof(list), "[[B,,[127.0.0.1:%u]]]", b.port);
	fake_node_set_peers(&s, 1, list, list);

	as_config config;
	fake_client c;
	fake_config(&config, &a, true);
	as_config_add_host(&config, "127.0.0.1", s.port);

	char failed[64], skipped[64];
	format(failed, sizeof(failed), "Seed 127.0.0.1 %u failed:", a.port);
	format(skipped, sizeof(skipped), "Failed to connect to seed 127.0.0.1 %u", a.port);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "S"));
	assert_true(has_node(c.as, "B"));
	assert_false(has_node(c.as, "A"));
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, failed, "use_services_alternate", NULL), 1);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, skipped, NULL), 0);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&s);
	fake_node_stop(&a);
}

TEST(translation_standard_mode_compat, "standard mode keeps the single-command peers path")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));

	char std[128];
	format(std, sizeof(std), "[[B,,[127.0.0.1:%u]]]", b.port);
	fake_node_set_peers(&s, 1, std, "[]");
	// An empty alternate service list must not matter in standard mode.
	fake_node_set_service(&s, "", "");

	as_config config;
	fake_client c;
	fake_config(&config, &s, false);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "S"));
	assert_true(has_node(c.as, "B"));
	assert_int_eq(fake_node_requests(&s, &s.peers_alt_requests), 0);
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_peers_default_port, "peer hosts without a port use the default port of the reply")
{
	for (int alternate = 0; alternate <= 1; alternate++) {
		DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
		DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
		assert_true(fake_node_start(&s, "S"));
		assert_true(fake_node_start(&b, "B"));

		// Servers omit the port of a peer host that listens on the default port.
		fake_node_set_peers_port(&s, 1, b.port, "[[B,,[127.0.0.1]]]", "[[B,,[127.0.0.2,127.0.0.1]]]");

		as_config config;
		fake_client c;
		fake_config(&config, &s, alternate);

		assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
		assert_int_eq(node_count(c.as), 2);
		assert_true(has_node(c.as, "B"));
		fake_client_close(&c);

		fake_node_stop(&b);
		fake_node_stop(&s);
	}
}

TEST(translation_alt_peer_empty_service, "N-14 a peer without alternate service addresses is an invalid host: init fails and names the setting")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));

	char list[128];
	format(list, sizeof(list), "[[B,,[127.0.0.1:%u]]]", b.port);
	fake_node_set_peers(&s, 1, list, list);
	fake_node_set_service(&b, "127.0.0.1:1", "");

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	assert_int_eq(status, AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING);
	assert_not_null(strstr(c.err.message, "Node B"));
	assert_not_null(strstr(c.err.message, "use_services_alternate"));
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "Failed to connect to peer",
		"AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING", "Node B", "use_services_alternate", NULL), 1);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_alt_translated_peer, "N-2 alternate peers are translated and complete against the standard list")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));

	char std[128], alt[128], key[64], value[64], skey[64];
	format(std, sizeof(std), "[[B,,[127.0.0.1:%u]]]", b.port);
	format(alt, sizeof(alt), "[[B,,[10.255.0.1:3000]]]");
	fake_node_set_peers(&s, 1, std, alt);

	// A strict seed must have a mapping for its own alternate address.
	format(skey, sizeof(skey), "127.0.0.1:%u", s.port);
	fake_node_set_service(&s, NULL, skey);

	format(key, sizeof(key), "10.255.0.1:3000");
	format(value, sizeof(value), "127.0.0.1:%u", b.port);
	as_addr_map entries[] = {{key, value}, {skey, skey}};

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);
	config.translation.on_miss = AS_TRANSLATION_STRICT;
	as_error err;
	assert_int_eq(as_config_set_port_map_translator(&config, entries, 2, &err), AEROSPIKE_OK);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "B"));
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_source_runtime, "U-13 peer endpoints carry the source of the selected list")
{
	for (int alternate = 0; alternate <= 1; alternate++) {
		DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
		DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
		assert_true(fake_node_start(&s, "S"));
		assert_true(fake_node_start(&b, "B"));

		char list[128];
		format(list, sizeof(list), "[[B,,[127.0.0.1:%u]]]", b.port);
		fake_node_set_peers(&s, 1, list, list);

		as_config config;
		fake_client c;
		as_address_translator translator;
		probe p;
		as_error err;
		fake_config(&config, &s, alternate);
		probe_init(&translator, &p);
		assert_int_eq(as_config_set_address_translator(&config, &translator, &err), AEROSPIKE_OK);

		assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
		assert_int_eq(node_count(c.as), 2);

		// The translator is called on the tend thread; the init tend finished before connect.
		if (alternate) {
			assert_true(p.alternate_calls > 0);
			assert_int_eq(p.standard_calls, 0);
			assert_int_eq(p.last_source, AS_ENDPOINT_SOURCE_ALTERNATE);
		}
		else {
			assert_true(p.standard_calls > 0);
			assert_int_eq(p.alternate_calls, 0);
			assert_int_eq(p.last_source, AS_ENDPOINT_SOURCE_STANDARD);
		}
		fake_client_close(&c);
		assert_int_eq(p.destroyed, 1);

		fake_node_stop(&b);
		fake_node_stop(&s);
	}
}

TEST(translation_wrong_list_miss, "U-13 a mapping for the standard address misses an alternate endpoint")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));

	char std[128], alt[128], key[64], value[64], skey[64];
	format(std, sizeof(std), "[[B,,[10.0.0.1:3000]]]");
	format(alt, sizeof(alt), "[[B,,[10.255.0.1:3000]]]");
	fake_node_set_peers(&s, 1, std, alt);

	// A strict seed must have a mapping for its own alternate address.
	format(skey, sizeof(skey), "127.0.0.1:%u", s.port);
	fake_node_set_service(&s, NULL, skey);

	// Only the standard address is mapped, but the client reads the alternate list.
	format(key, sizeof(key), "10.0.0.1:3000");
	format(value, sizeof(value), "127.0.0.1:%u", b.port);
	as_addr_map entries[] = {{key, value}, {skey, skey}};

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, true);
	config.translation.on_miss = AS_TRANSLATION_STRICT;
	assert_int_eq(as_config_set_port_map_translator(&config, entries, 2, &err), AEROSPIKE_OK);

	// A strict miss alone does not fail init. The miss is logged and retried on later tends.
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();
	uint32_t misses = log_capture_count(AS_LOG_LEVEL_WARN, "port-map", "B", "10.255.0.1:3000",
		"alternate", NULL);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 1);
	assert_true(has_node(c.as, "S"));
	assert_true(misses > 0);
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_miss_then_mapped, "N-6 a strict miss on one address is skipped when another maps")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));

	char std[128], alt[160], key[64], value[64], skey[64];
	format(std, sizeof(std), "[[B,,[127.0.0.1:%u]]]", b.port);
	format(alt, sizeof(alt), "[[B,,[10.255.0.9:3000,10.255.0.1:3000]]]");
	fake_node_set_peers(&s, 1, std, alt);

	// A strict seed must have a mapping for its own alternate address.
	format(skey, sizeof(skey), "127.0.0.1:%u", s.port);
	fake_node_set_service(&s, NULL, skey);

	format(key, sizeof(key), "10.255.0.1:3000");
	format(value, sizeof(value), "127.0.0.1:%u", b.port);
	as_addr_map entries[] = {{key, value}, {skey, skey}};

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, true);
	config.translation.on_miss = AS_TRANSLATION_STRICT;
	assert_int_eq(as_config_set_port_map_translator(&config, entries, 2, &err), AEROSPIKE_OK);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "B"));
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_miss_retry, "N-6 a strict miss does not advance the peers generation and is retried")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, c_node, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&c_node, "C"));
	assert_true(fake_node_start(&b, "B"));

	char list[256], key_c[64], key_b[64];
	char missing[] = "10.255.0.1:3000";
	format(key_c, sizeof(key_c), "127.0.0.1:%u", c_node.port);
	format(key_b, sizeof(key_b), "127.0.0.1:%u", b.port);
	as_addr_map entries[] = {{key_c, key_c}, {key_b, key_b}};

	// C is healthy so initialization succeeds. B is advertised at an unmapped address.
	format(list, sizeof(list), "[[C,,[%s]],[B,,[%s]]]", key_c, missing);
	fake_node_set_peers(&s, 5, list, NULL);

	// C references the seed so that the seed is not dropped as an unreferenced node.
	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&c_node, 1, seed_list, NULL);

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	config.translation.on_miss = AS_TRANSLATION_STRICT;
	assert_int_eq(as_config_set_port_map_translator(&config, entries, 2, &err), AEROSPIKE_OK);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);
	assert_false(has_node(c.as, "B"));

	// The peers generation is unchanged, so S keeps asking for its peers on every tend.
	assert_true(wait_for_peers_requests(&s, 3, 5000));
	assert_int_eq(node_count(c.as), 2);

	// B becomes reachable through a mapped address and joins on a later tend.
	format(list, sizeof(list), "[[C,,[%s]],[B,,[%s]]]", key_c, key_b);
	fake_node_set_peers(&s, 5, list, NULL);
	assert_true(wait_for_nodes(c.as, 3, 5000));
	assert_true(has_node(c.as, "B"));

	// With the peers generation advanced S goes quiet.
	uint32_t before = fake_node_requests(&s, &s.peers_std_requests);
	as_sleep(1200);
	assert_int_eq(fake_node_requests(&s, &s.peers_std_requests), before);
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&c_node);
	fake_node_stop(&s);
}

//---------------------------------
// Tests: collisions
//---------------------------------

typedef enum collision_kind_e {
	COLLISION_STATIC_MAP,
	COLLISION_PORT_MAP,
	COLLISION_PASS_THROUGH
} collision_kind;

// Two peers of S, B and C, translate to the same host and port. Both orders of the reply are
// tried, with and without a healthy third peer.
static const char*
run_collision(collision_kind kind, bool reversed, bool healthy_peer, as_status expected,
	uint32_t expected_nodes)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);

	if (!fake_node_start(&s, "S") || !fake_node_start(&b, "B") || !fake_node_start(&d, "D")) {
		return "cannot start fake nodes";
	}

	char b_adv[64], c_adv[64], d_adv[64], list[512], shared[64];
	format(shared, sizeof(shared), "127.0.0.1:%u", b.port);
	format(d_adv, sizeof(d_adv), "127.0.0.1:%u", d.port);

	switch (kind) {
	case COLLISION_STATIC_MAP:
		// The legacy ip_map keeps the advertised port and rewrites only the host.
		format(b_adv, sizeof(b_adv), "10.0.0.1:%u", b.port);
		format(c_adv, sizeof(c_adv), "10.0.0.2:%u", b.port);
		break;
	case COLLISION_PORT_MAP:
		format(b_adv, sizeof(b_adv), "10.0.0.1:3000");
		format(c_adv, sizeof(c_adv), "10.0.0.2:3000");
		break;
	default:
		snprintf(b_adv, sizeof(b_adv), "%s", shared);
		snprintf(c_adv, sizeof(c_adv), "%s", shared);
		break;
	}

	const char* first = reversed ? "C" : "B";
	const char* second = reversed ? "B" : "C";
	const char* first_adv = reversed ? c_adv : b_adv;
	const char* second_adv = reversed ? b_adv : c_adv;

	if (healthy_peer) {
		format(list, sizeof(list), "[[%s,,[%s]],[%s,,[%s]],[D,,[%s]]]", first, first_adv, second,
			second_adv, d_adv);
	}
	else {
		format(list, sizeof(list), "[[%s,,[%s]],[%s,,[%s]]]", first, first_adv, second, second_adv);
	}
	fake_node_set_peers(&s, 1, list, NULL);

	if (healthy_peer) {
		// D references the seed so that the seed is not dropped as an unreferenced node.
		char seed_list[128];
		format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
		fake_node_set_peers(&d, 1, seed_list, NULL);
	}

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);

	as_addr_map ip_entries[] = {{"10.0.0.1", "127.0.0.1"}, {"10.0.0.2", "127.0.0.1"}};
	as_addr_map port_entries[] = {{"B", shared}, {"C", shared}, {"D", d_adv}};

	if (kind == COLLISION_STATIC_MAP) {
		config.ip_map = ip_entries;
		config.ip_map_size = 2;
	}
	else if (kind == COLLISION_PORT_MAP) {
		as_config_set_port_map_translator(&config, port_entries, 3, &err);
	}
	else {
		as_config_set_pass_through_translator(&config, &err);
	}

	const char* translator = kind == COLLISION_STATIC_MAP ? "static-map" :
		kind == COLLISION_PORT_MAP ? "port-map" : "pass-through";

	// D advertises a distinct host for static-map so that its address is also mapped.
	const char* result = NULL;
	char by_b[96], by_c[96], named[64];
	format(by_b, sizeof(by_b), ": %s is used by B. Give each node", shared);
	format(by_c, sizeof(by_c), ": %s is used by C. Give each node", shared);
	format(named, sizeof(named), "Address translator %s left node", translator);
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();
	// One message per colliding peer, naming the other peer as the owner of the shared address.
	uint32_t b_reported = log_capture_count(AS_LOG_LEVEL_WARN,
		"left node B with no address of its own", by_c, named, NULL);
	uint32_t c_reported = log_capture_count(AS_LOG_LEVEL_WARN,
		"left node C with no address of its own", by_b, named, NULL);

	if (status != expected) {
		result = "unexpected connect status";
	}
	else if (node_count(c.as) != expected_nodes || has_node(c.as, "B") || has_node(c.as, "C") ||
		!has_node(c.as, "S") || (healthy_peer && !has_node(c.as, "D"))) {
		result = "colliding nodes were created";
	}
	else if (b_reported == 0 || c_reported == 0) {
		result = "each colliding peer is not reported with the shared address, its owner and the "
			"translator";
	}
	else if (!discovery_one_node_per_name(c.as->cluster, NULL, 0)) {
		result = "two nodes have one name";
	}

	fake_client_close(&c);
	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
	return result;
}

#define COLLISION_TEST(NAME, KIND, DESC) \
TEST(NAME, DESC) \
{ \
	for (int reversed = 0; reversed <= 1; reversed++) { \
		const char* failure = run_collision(KIND, reversed, false, AEROSPIKE_OK, 1); \
		if (failure) { assert_log(true, "reversed=%d no healthy peer: %s", reversed, failure); } \
		failure = run_collision(KIND, reversed, true, AEROSPIKE_OK, 2); \
		if (failure) { assert_log(true, "reversed=%d healthy peer: %s", reversed, failure); } \
	} \
}

COLLISION_TEST(translation_collision_static_map, COLLISION_STATIC_MAP,
	"U-15 static-map collision creates neither newcomer in either reply order")
COLLISION_TEST(translation_collision_port_map, COLLISION_PORT_MAP,
	"U-15 port-map collision creates neither newcomer in either reply order")
COLLISION_TEST(translation_collision_pass_through, COLLISION_PASS_THROUGH,
	"U-15 pass-through collision creates neither newcomer in either reply order")

TEST(translation_collision_live_node, "U-15 a newcomer colliding with a live node is not created, the live node stays")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&d, "D"));

	char d_adv[64], list[256];
	format(d_adv, sizeof(d_adv), "127.0.0.1:%u", d.port);
	format(list, sizeof(list), "[[D,,[%s]]]", d_adv);
	fake_node_set_peers(&s, 1, list, NULL);

	// D references the seed so that the seed is not dropped as an unreferenced node.
	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&d, 1, seed_list, NULL);

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	assert_int_eq(as_config_set_pass_through_translator(&config, &err), AEROSPIKE_OK);
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);

	// E is advertised at the exact address of the live node D, so the check before validation
	// rejects it.
	log_capture_start();
	format(list, sizeof(list), "[[D,,[%s]],[E,,[%s]]]", d_adv, d_adv);
	fake_node_set_peers(&s, 2, list, NULL);
	bool waited = wait_for_peers_requests(&s, 3, 5000);
	as_sleep(300);
	log_capture_stop();
	char used[96];
	format(used, sizeof(used), ": %s is used by D. Give each node", d_adv);
	uint32_t warnings = log_capture_count(AS_LOG_LEVEL_WARN,
		"Address translator pass-through left node E with no address of its own", used, NULL);

	assert_true(waited);
	assert_true(warnings > 0);
	assert_int_eq(node_count(c.as), 2);
	assert_false(has_node(c.as, "E"));

	// E is advertised at an alias of D's address. The strings differ, so only the check after
	// validation finds that the live node D is already on the socket, and E stops there (FR-47).
	char e_alias[64];
	format(e_alias, sizeof(e_alias), "localhost:%u", d.port);
	log_capture_start();
	format(list, sizeof(list), "[[D,,[%s]],[E,,[%s]]]", d_adv, e_alias);
	fake_node_set_peers(&s, 3, list, NULL);
	waited = wait_for_peers_requests(&s, 3, 5000);
	as_sleep(300);
	log_capture_stop();
	format(used, sizeof(used), ": %s is used by D. Give each node", e_alias);
	warnings = log_capture_count(AS_LOG_LEVEL_WARN,
		"Address translator pass-through left node E with no address of its own", used, NULL);
	uint32_t mismatches = log_capture_count(AS_LOG_LEVEL_WARN, "is different than actual node",
		NULL);

	assert_true(waited);
	assert_true(warnings > 0);
	assert_int_eq(mismatches, 0);
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "S"));
	assert_true(has_node(c.as, "D"));
	assert_false(has_node(c.as, "E"));
	assert_true(discovery_one_node_per_name(c.as->cluster, NULL, 0));
	fake_client_close(&c);

	fake_node_stop(&d);
	fake_node_stop(&s);
}

TEST(translation_collision_seed, "U-15 a peer advertised at the seed address is rejected before it joins")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));

	char list[128];
	format(list, sizeof(list), "[[B,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&s, 1, list, NULL);

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	assert_int_eq(as_config_set_pass_through_translator(&config, &err), AEROSPIKE_OK);

	// The collision alone does not fail init: the seed connects and B is retried.
	char used[96];
	format(used, sizeof(used), ": 127.0.0.1:%u is used by S. Give each node", s.port);
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();
	uint32_t warnings = log_capture_count(AS_LOG_LEVEL_WARN,
		"Address translator pass-through left node B with no address of its own", used, NULL);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(warnings > 0);
	assert_int_eq(node_count(c.as), 1);
	assert_true(has_node(c.as, "S"));

	assert_true(wait_for_peers_requests(&s, 3, 5000));
	assert_int_eq(node_count(c.as), 1);
	assert_false(has_node(c.as, "B"));
	assert_true(discovery_one_node_per_name(c.as->cluster, NULL, 0));
	fake_client_close(&c);

	fake_node_stop(&s);
}

TEST(translation_shared_address_skipped, "U-15 an address shared by peers is never used, peers keep their own addresses")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));
	assert_true(fake_node_start(&d, "D"));

	// Every node also advertises one common address, as with a container bridge interface and
	// no access-address. Port 1 refuses connections, so it can never validate either node.
	const char* shared = "127.0.0.1:1";
	char list[256];
	format(list, sizeof(list), "[[B,,[%s,127.0.0.1:%u]],[D,,[127.0.0.1:%u,%s]]]", shared, b.port,
		d.port, shared);
	fake_node_set_peers(&s, 1, list, NULL);

	// B and D reference the seed so that the seed is not dropped as an unreferenced node.
	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&b, 1, seed_list, NULL);
	fake_node_set_peers(&d, 1, seed_list, NULL);

	as_config config;
	fake_client c;
	fake_config(&config, &s, false);

	// No translator and no ip_map: the shared address is the servers' own, so the skip is logged
	// at info level only. Hosts are walked in order: B reaches its shared address first and logs
	// the skip, while D validates its own address first and never reaches the shared one.
	log_capture_start();
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	log_capture_stop();
	assert_int_eq(node_count(c.as), 3);
	assert_true(has_node(c.as, "B"));
	assert_true(has_node(c.as, "D"));
	assert_true(log_capture_count(AS_LOG_LEVEL_INFO, "Peer B skips address 127.0.0.1:1 because "
		"node D has the same address", NULL) > 0);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_INFO, "Peer D skips address", NULL), 0);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "gave peer", NULL), 0);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "with no address of its own", NULL), 0);

	// Nothing collided, so the peers generation advanced and S goes quiet.
	uint32_t before = fake_node_requests(&s, &s.peers_std_requests);
	as_sleep(1200);
	assert_int_eq(fake_node_requests(&s, &s.peers_std_requests), before);
	assert_int_eq(node_count(c.as), 3);
	assert_true(discovery_one_node_per_name(c.as->cluster, NULL, 0));
	fake_client_close(&c);

	// D has no address of its own left, so it collides and is not created. B still joins. With
	// nothing configured the translator is named static-map.
	format(list, sizeof(list), "[[B,,[%s,127.0.0.1:%u]],[D,,[%s]]]", shared, b.port, shared);
	fake_node_set_peers(&s, 1, list, NULL);
	fake_config(&config, &s, false);

	log_capture_start();
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	log_capture_stop();
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "B"));
	assert_false(has_node(c.as, "D"));
	assert_true(log_capture_count(AS_LOG_LEVEL_WARN, "Address translator static-map left node D "
		"with no address of its own: 127.0.0.1:1 is used by B. Give each node", NULL) > 0);

	// The collision keeps the peers generation, so it is retried on later tends.
	assert_true(wait_for_peers_requests(&s, 3, 5000));
	assert_int_eq(node_count(c.as), 2);
	assert_false(has_node(c.as, "D"));
	assert_true(discovery_one_node_per_name(c.as->cluster, NULL, 0));
	fake_client_close(&c);

	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
}

// Register pass-through, or the probe translator, which returns every address unchanged. Returns
// the translator name.
static const char*
register_unchanged_translator(as_config* config, bool custom, as_address_translator* translator,
	probe* p)
{
	as_error err;

	if (custom) {
		probe_init(translator, p);
		as_config_set_address_translator(config, translator, &err);
		return "probe";
	}
	as_config_set_pass_through_translator(config, &err);
	return "pass-through";
}

// The reply of translation_shared_address_skipped through a registered translator that returns
// every address unchanged: B reaches the shared address first and skips it at info level, D
// validates its own address first and never reaches it, and both join through their own. Then D
// advertises only the shared address and collides.
static const char*
run_shared_registered(bool custom)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);

	if (!fake_node_start(&s, "S") || !fake_node_start(&b, "B") || !fake_node_start(&d, "D")) {
		return "cannot start fake nodes";
	}

	const char* shared = "127.0.0.1:1";
	char list[256];
	format(list, sizeof(list), "[[B,,[%s,127.0.0.1:%u]],[D,,[127.0.0.1:%u,%s]]]", shared, b.port,
		d.port, shared);
	fake_node_set_peers(&s, 1, list, NULL);

	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&b, 1, seed_list, NULL);
	fake_node_set_peers(&d, 1, seed_list, NULL);

	as_config config;
	fake_client c;
	as_address_translator translator;
	probe p;
	fake_config(&config, &s, false);
	const char* name = register_unchanged_translator(&config, custom, &translator, &p);

	const char* result = NULL;
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	if (status != AEROSPIKE_OK) {
		result = "unexpected connect status";
	}
	else if (node_count(c.as) != 3 || !has_node(c.as, "B") || !has_node(c.as, "D")) {
		result = "a peer with an address of its own was not created";
	}
	else if (log_capture_count(AS_LOG_LEVEL_INFO, "Peer B skips address 127.0.0.1:1 because "
			"node D has the same address", NULL) == 0) {
		result = "the skipped address is not logged at info level";
	}
	else if (log_capture_count(AS_LOG_LEVEL_INFO, "Peer D skips address", NULL) > 0) {
		result = "D logged a shared address after the address it validated at";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, "gave peer", NULL) > 0) {
		result = "an unchanged shared address was logged as a warning";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, "with no address of its own", NULL) > 0) {
		result = "a peer with an address of its own was reported as a collision";
	}
	else {
		uint32_t before = fake_node_requests(&s, &s.peers_std_requests);
		as_sleep(1200);

		if (fake_node_requests(&s, &s.peers_std_requests) != before) {
			result = "the peers generation did not advance";
		}
	}
	fake_client_close(&c);

	if (!result) {
		// D has no address of its own left, so it collides and the generation is kept.
		format(list, sizeof(list), "[[B,,[%s,127.0.0.1:%u]],[D,,[%s]]]", shared, b.port, shared);
		fake_node_set_peers(&s, 1, list, NULL);
		fake_config(&config, &s, false);
		register_unchanged_translator(&config, custom, &translator, &p);

		char used[192];
		format(used, sizeof(used), "Address translator %s left node D with no address of its "
			"own: %s is used by B. Give each node", name, shared);
		log_capture_start();
		status = fake_client_connect(&c, &config);
		log_capture_stop();

		if (status != AEROSPIKE_OK) {
			result = "unexpected connect status with only D shared";
		}
		else if (node_count(c.as) != 2 || !has_node(c.as, "B") || has_node(c.as, "D")) {
			result = "D was created, or B was not, with only D shared";
		}
		else if (log_capture_count(AS_LOG_LEVEL_WARN, used, NULL) == 0) {
			result = "D's collision does not name the shared address, B and the translator";
		}
		else if (!wait_for_peers_requests(&s, 3, 5000)) {
			result = "the peers generation advanced after a collision";
		}
		else if (has_node(c.as, "D") || !discovery_one_node_per_name(c.as->cluster, NULL, 0)) {
			result = "D joined on a later tend";
		}
		fake_client_close(&c);
	}

	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
	return result;
}

TEST(translation_shared_address_registered, "U-15 FR-46 with a registered translator a shared address is skipped and peers keep their own")
{
	for (int custom = 0; custom <= 1; custom++) {
		const char* failure = run_shared_registered(custom);

		if (failure) {
			assert_log(true, "custom=%d: %s", custom, failure);
		}
	}
}

// B and D each advertise one address that the translator maps to 127.0.0.1:1, which refuses
// connections, and one of their own that it leaves unchanged. Each joins through its own address.
// B lists the shared address first, so its skip is a warning naming the translator; D lists its
// own first and never reaches the shared one.
static const char*
run_shared_translated(bool port_map)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);

	if (!fake_node_start(&s, "S") || !fake_node_start(&b, "B") || !fake_node_start(&d, "D")) {
		return "cannot start fake nodes";
	}

	// The static map keeps the advertised port, so its addresses advertise port 1.
	uint16_t port = port_map ? 3000 : 1;
	char list[256];
	format(list, sizeof(list), "[[B,,[10.0.0.1:%u,127.0.0.1:%u]],[D,,[127.0.0.1:%u,10.0.0.2:%u]]]",
		port, b.port, d.port, port);
	fake_node_set_peers(&s, 1, list, NULL);

	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&b, 1, seed_list, NULL);
	fake_node_set_peers(&d, 1, seed_list, NULL);

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);

	as_addr_map ip_entries[] = {{"10.0.0.1", "127.0.0.1"}, {"10.0.0.2", "127.0.0.1"}};
	as_addr_map port_entries[] = {{"10.0.0.1:3000", "127.0.0.1:1"}, {"10.0.0.2:3000", "127.0.0.1:1"}};
	const char* name;

	if (port_map) {
		as_config_set_port_map_translator(&config, port_entries, 2, &err);
		name = "port-map";
	}
	else {
		config.ip_map = ip_entries;
		config.ip_map_size = 2;
		name = "static-map";
	}

	char b_warning[160], d_warning[160];
	format(b_warning, sizeof(b_warning), "Address translator %s gave peer B the address "
		"127.0.0.1:1 of node D", name);
	format(d_warning, sizeof(d_warning), "Address translator %s gave peer D the address "
		"127.0.0.1:1 of node B", name);

	const char* result = NULL;
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	if (status != AEROSPIKE_OK) {
		result = "unexpected connect status";
	}
	else if (node_count(c.as) != 3 || !has_node(c.as, "B") || !has_node(c.as, "D")) {
		result = "a peer with an address of its own was not created";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, b_warning, NULL) == 0) {
		result = "a translated shared address is not logged as a warning naming the translator";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, d_warning, NULL) > 0) {
		result = "D logged a shared address after the address it validated at";
	}
	else if (log_capture_count(AS_LOG_LEVEL_INFO, "skips address", NULL) > 0) {
		result = "a translated shared address was logged at info level";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, "with no address of its own", NULL) > 0) {
		result = "a peer with an address of its own was reported as a collision";
	}
	else {
		uint32_t before = fake_node_requests(&s, &s.peers_std_requests);
		as_sleep(1200);

		if (fake_node_requests(&s, &s.peers_std_requests) != before) {
			result = "the peers generation did not advance";
		}
	}

	fake_client_close(&c);
	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
	return result;
}

TEST(translation_shared_address_translated, "U-15 FR-46 a shared address the translator produced is skipped with a warning")
{
	for (int port_map = 0; port_map <= 1; port_map++) {
		const char* failure = run_shared_translated(port_map);

		if (failure) {
			assert_log(true, "port_map=%d: %s", port_map, failure);
		}
	}
}

static uint16_t
node_port(aerospike* client, const char* name)
{
	as_nodes* nodes = as_nodes_reserve(client->cluster);
	uint16_t port = 0;

	for (uint32_t i = 0; i < nodes->size; i++) {
		if (strcmp(nodes->array[i]->name, name) == 0) {
			as_address* address = as_node_get_address(nodes->array[i]);
			port = as_address_port((struct sockaddr*)&address->addr);
			break;
		}
	}
	as_nodes_release(nodes);
	return port;
}

TEST(translation_shared_address_live_node, "U-15 FR-46 a newcomer with a live node's address and its own joins through its own")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, e, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&d, "D"));
	assert_true(fake_node_start(&e, "E"));

	char d_adv[64], e_adv[64], list[256];
	format(d_adv, sizeof(d_adv), "127.0.0.1:%u", d.port);
	format(e_adv, sizeof(e_adv), "127.0.0.1:%u", e.port);
	format(list, sizeof(list), "[[D,,[%s]]]", d_adv);
	fake_node_set_peers(&s, 1, list, NULL);

	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&d, 1, seed_list, NULL);
	fake_node_set_peers(&e, 1, seed_list, NULL);

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	assert_int_eq(as_config_set_pass_through_translator(&config, &err), AEROSPIKE_OK);
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);

	// E advertises the live node D's address first, then its own.
	char skip[160];
	format(skip, sizeof(skip), "Peer E skips address %s because node D has the same address",
		d_adv);
	log_capture_start();
	format(list, sizeof(list), "[[D,,[%s]],[E,,[%s,%s]]]", d_adv, d_adv, e_adv);
	fake_node_set_peers(&s, 2, list, NULL);
	bool joined = wait_for_nodes(c.as, 3, 5000);
	as_sleep(300);
	log_capture_stop();

	assert_true(joined);
	assert_true(has_node(c.as, "D"));
	assert_true(has_node(c.as, "E"));
	assert_int_eq(node_port(c.as, "D"), d.port);
	assert_int_eq(node_port(c.as, "E"), e.port);
	assert_true(log_capture_count(AS_LOG_LEVEL_INFO, skip, NULL) > 0);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "with no address of its own", NULL), 0);
	assert_true(discovery_one_node_per_name(c.as->cluster, NULL, 0));
	fake_client_close(&c);

	fake_node_stop(&e);
	fake_node_stop(&d);
	fake_node_stop(&s);
}

// Two peers, B and C, are advertised at different strings that reach the one server B. The
// strings differ, so only the check after validation finds that C's address answers as B, which
// is known either as a newcomer or as a listed peer (FR-47). B is created and C has nothing left.
static const char*
run_known_alias(bool reversed, bool pass_through)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);

	if (!fake_node_start(&s, "S") || !fake_node_start(&b, "B")) {
		return "cannot start fake nodes";
	}

	char b_adv[64], c_adv[64], list[256];
	format(b_adv, sizeof(b_adv), "localhost:%u", b.port);
	format(c_adv, sizeof(c_adv), "127.0.0.1:%u", b.port);

	if (reversed) {
		format(list, sizeof(list), "[[C,,[%s]],[B,,[%s]]]", c_adv, b_adv);
	}
	else {
		format(list, sizeof(list), "[[B,,[%s]],[C,,[%s]]]", b_adv, c_adv);
	}
	fake_node_set_peers(&s, 1, list, NULL);

	// B references the seed so that the seed is not dropped as an unreferenced node.
	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&b, 1, seed_list, NULL);

	// B gets its min connections when it joins. Later tends only validate C again.
	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	config.min_conns_per_node = 2;
#if AS_EVENT_LIB_DEFINED
	config.async_min_conns_per_node = 2;
	uint32_t slack = 2;
#else
	uint32_t slack = 0;
#endif

	if (pass_through) {
		as_config_set_pass_through_translator(&config, &err);
	}

	char used[192];
	format(used, sizeof(used), "Address translator %s left node C with no address of its own: "
		"%s is used by B. Give each node", pass_through ? "pass-through" : "static-map", c_adv);
	const char* result = NULL;
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();
	uint32_t warnings = log_capture_count(AS_LOG_LEVEL_WARN, used, NULL);
	uint32_t mismatches = log_capture_count(AS_LOG_LEVEL_WARN, "is different than actual node",
		NULL);

	if (status != AEROSPIKE_OK) {
		result = "unexpected connect status";
	}
	else if (node_count(c.as) != 2 || !has_node(c.as, "S") || !has_node(c.as, "B") ||
		has_node(c.as, "C")) {
		result = "B is not the only peer created";
	}
	else if (warnings == 0) {
		result = "C is not reported with its address and B as the owner";
	}
	else if (mismatches != 0) {
		result = "the alias was reported as a mismatch";
	}
	else {
		// The tender keeps running, so the counters that bound are read on the lenient side.
		uint32_t requests1 = fake_node_requests(&s, &s.peers_std_requests);
		uint32_t accepts1 = fake_node_requests(&b, &b.accepts);

		if (!wait_for_peers_requests(&s, 3, 5000)) {
			result = "the seed was not tended";
		}
		else if (has_node(c.as, "C") || node_count(c.as) != 2) {
			result = "C joined on a later tend";
		}
		else {
			// Each later peers reply of S makes at most one validation connection to B, for C.
			uint32_t accepts2 = fake_node_requests(&b, &b.accepts);
			uint32_t requests2 = fake_node_requests(&s, &s.peers_std_requests);

			if (accepts2 - accepts1 > requests2 - requests1 + slack) {
				result = "C opened more than one connection to B per tend";
			}
			else if (!discovery_one_node_per_name(c.as->cluster, NULL, 0)) {
				result = "two nodes have one name";
			}
		}
	}

	fake_client_close(&c);
	fake_node_stop(&b);
	fake_node_stop(&s);
	return result;
}

TEST(translation_known_node_alias, "U-17 FR-47 of two peers that reach one server through aliases, only the node's own is created")
{
	for (int pass_through = 0; pass_through <= 1; pass_through++) {
		for (int reversed = 0; reversed <= 1; reversed++) {
			const char* failure = run_known_alias(reversed, pass_through);

			if (failure) {
				assert_log(true, "pass_through=%d reversed=%d: %s", pass_through, reversed, failure);
			}
		}
	}
}

// Start S, B and D, with B and D listing only the seed.
static bool
start_known_nodes(fake_node* s, fake_node* b, fake_node* d)
{
	if (!fake_node_start(s, "S") || !fake_node_start(b, "B") || !fake_node_start(d, "D")) {
		return false;
	}

	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s->port);
	fake_node_set_peers(b, 1, seed_list, NULL);
	fake_node_set_peers(d, 1, seed_list, NULL);
	return true;
}

// Return NULL when, within 1200 ms, S is not asked for its peers again.
static const char*
generation_advanced(fake_node* s)
{
	uint32_t before = fake_node_requests(s, &s->peers_std_requests);
	as_sleep(1200);
	return fake_node_requests(s, &s->peers_std_requests) == before ? NULL :
		"the peers generation did not advance";
}

// D advertises an alias of B's address and its own. Order 0 lists B first, order 1 D first, and
// order 2 lists D's own address before the alias. In order 0 B is validated first, so D's alias
// reaches B's own socket and D stops there (FR-47, Java findSocketOwner): D is not created, its
// own address is not tried and the generation is kept. In orders 1 and 2 D joins at its own
// address on the first tend: in order 1 the alias answers as the listed peer B, which is not yet
// on a socket, so it is skipped.
static const char*
run_known_first(int order)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);

	if (!start_known_nodes(&s, &b, &d)) {
		return "cannot start fake nodes";
	}

	char alias[64], b_own[64], d_own[64], d_list[160], list[256];
	format(alias, sizeof(alias), "localhost:%u", b.port);
	format(b_own, sizeof(b_own), "127.0.0.1:%u", b.port);
	format(d_own, sizeof(d_own), "127.0.0.1:%u", d.port);

	if (order == 2) {
		format(d_list, sizeof(d_list), "%s,%s", d_own, alias);
	}
	else {
		format(d_list, sizeof(d_list), "%s,%s", alias, d_own);
	}

	if (order == 1) {
		format(list, sizeof(list), "[[D,,[%s]],[B,,[%s]]]", d_list, b_own);
	}
	else {
		format(list, sizeof(list), "[[B,,[%s]],[D,,[%s]]]", b_own, d_list);
	}
	fake_node_set_peers(&s, 1, list, NULL);

	as_config config;
	fake_client c;
	fake_config(&config, &s, false);

	char skip[160], stopped[256];
	format(skip, sizeof(skip), "Peer D skips address %s because it answers as node B", alias);
	format(stopped, sizeof(stopped), "Address translator static-map left node D with no address "
		"of its own: %s is used by B. Not tried: %s. Give each node its own reachable address or "
		"mapping", alias, d_own);
	const char* result = NULL;
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();
	uint32_t skips = log_capture_count(AS_LOG_LEVEL_INFO, skip, NULL);
	uint32_t collisions = log_capture_count(AS_LOG_LEVEL_WARN, "with no address of its own", NULL);

	if (status != AEROSPIKE_OK) {
		result = "unexpected connect status";
	}
	else if (order == 0) {
		if (node_count(c.as) != 2 || !has_node(c.as, "B") || has_node(c.as, "D")) {
			result = "D was created at B's socket, or B was not created";
		}
		else if (node_port(c.as, "B") != b.port) {
			result = "B is not at its own address";
		}
		else if (log_capture_count(AS_LOG_LEVEL_WARN, stopped, NULL) == 0) {
			result = "D's -26 does not name the alias, B and the untried own address";
		}
		else if (skips != 0 || log_capture_count(AS_LOG_LEVEL_INFO, "skips address", NULL) != 0) {
			result = "the collided address was logged as a skip";
		}
		else if (log_capture_count(AS_LOG_LEVEL_WARN, "Failed to connect to peer", NULL) > 0) {
			result = "D's own address was tried";
		}
		else if (!wait_for_peers_requests(&s, 3, 5000)) {
			result = "the peers generation advanced after a collision";
		}
		else if (has_node(c.as, "D") || !has_node(c.as, "B")) {
			result = "D joined, or B left, on a later tend";
		}
	}
	else if (node_count(c.as) != 3 || !has_node(c.as, "B") || !has_node(c.as, "D")) {
		result = "B and D did not both join on the first tend";
	}
	else if (node_port(c.as, "B") != b.port || node_port(c.as, "D") != d.port) {
		result = "a peer is not at its own address";
	}
	else if (order == 2 ? skips != 0 : skips == 0) {
		result = order == 2 ? "D's own address came first, yet the alias was skipped" :
			"the skipped alias is not logged at info level";
	}
	else if (collisions > 0) {
		result = "a peer with an address of its own was reported as a collision";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, "is different than actual node", NULL) > 0) {
		result = "the alias was reported as a mismatch";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, "Failed to connect to peer", NULL) > 0) {
		result = "the alias was reported as a failure";
	}
	else {
		result = generation_advanced(&s);
	}

	if (!result && !discovery_one_node_per_name(c.as->cluster, NULL, 0)) {
		result = "two nodes have one name";
	}

	fake_client_close(&c);
	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
	return result;
}

TEST(translation_known_node_skipped, "U-17 FR-47 an address that answers as a known node is skipped and the peer joins at its own; at the known node's socket the peer stops")
{
	for (int order = 0; order <= 2; order++) {
		const char* failure = run_known_first(order);

		if (failure) {
			assert_log(true, "order=%d: %s", order, failure);
		}
	}
}

// Port-map sends D's first address to B's socket under another string than B advertises. With
// D first, B is not on a socket yet, so D skips the address with a warning naming the translator
// and joins at its own address. With B first, B is already on that socket, so D stops there: the
// -26 names port-map and D's own address as not tried. On the next tend B is a cluster node at
// that address, so the address is shared before any connect (FR-46) and D joins at its own.
static const char*
run_known_translated(bool d_first)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);

	if (!start_known_nodes(&s, &b, &d)) {
		return "cannot start fake nodes";
	}

	char b_adv[64], d_list[128], list[256];
	format(b_adv, sizeof(b_adv), "localhost:%u", b.port);
	format(d_list, sizeof(d_list), "10.0.0.4:3000,127.0.0.1:%u", d.port);

	if (d_first) {
		format(list, sizeof(list), "[[D,,[%s]],[B,,[%s]]]", d_list, b_adv);
	}
	else {
		format(list, sizeof(list), "[[B,,[%s]],[D,,[%s]]]", b_adv, d_list);
	}
	fake_node_set_peers(&s, 1, list, NULL);

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);

	char target[64];
	format(target, sizeof(target), "127.0.0.1:%u", b.port);
	as_addr_map entries[] = {{"10.0.0.4:3000", target}};

	if (as_config_set_port_map_translator(&config, entries, 1, &err) != AEROSPIKE_OK) {
		fake_node_stop(&d);
		fake_node_stop(&b);
		fake_node_stop(&s);
		return "cannot set the port-map translator";
	}

	char warning[192], stopped[256], shared[192], at_b[64];
	format(warning, sizeof(warning), "Address translator port-map gave peer D the address %s, "
		"which answers as node B. The peer skips it", target);
	format(stopped, sizeof(stopped), "Address translator port-map left node D with no address of "
		"its own: %s is used by B. Not tried: 127.0.0.1:%u. Give each node its own reachable "
		"address or mapping", target, d.port);
	format(shared, sizeof(shared), "Address translator port-map gave peer D the address %s of "
		"node B. The peer uses its other addresses", target);
	format(at_b, sizeof(at_b), "Add node D %s", target);
	const char* result = NULL;
	bool joined = false;
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);

	// The tend thread runs the next tend as soon as it starts, so with B first one capture covers
	// both tends.
	if (status == AEROSPIKE_OK && !d_first) {
		joined = wait_for_nodes(c.as, 3, 5000);
	}
	log_capture_stop();

	if (status != AEROSPIKE_OK) {
		result = "unexpected connect status";
	}
	else if (!d_first) {
		if (log_capture_count(AS_LOG_LEVEL_INFO, at_b, NULL) > 0) {
			result = "D was created at B's socket";
		}
		else if (!joined || !has_node(c.as, "D") || node_port(c.as, "D") != d.port) {
			result = "D did not join at its own address on a later tend";
		}
		else if (log_capture_count(AS_LOG_LEVEL_WARN, stopped, NULL) == 0) {
			result = "D's -26 does not name port-map, B and the untried own address";
		}
		else if (log_capture_count(AS_LOG_LEVEL_WARN, warning, NULL) > 0 ||
			log_capture_count(AS_LOG_LEVEL_INFO, "skips address", NULL) > 0) {
			result = "the collided address was logged as a skip";
		}
		else if (log_capture_count(AS_LOG_LEVEL_WARN, shared, NULL) == 0) {
			result = "the address shared with the cluster node B is not logged as a warning";
		}
	}
	else if (node_count(c.as) != 3 || !has_node(c.as, "B") || !has_node(c.as, "D")) {
		result = "B and D did not both join on the first tend";
	}
	else if (node_port(c.as, "D") != d.port) {
		result = "D is not at its own address";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, warning, NULL) == 0) {
		result = "the translated address is not logged as a warning naming the translator";
	}
	else if (log_capture_count(AS_LOG_LEVEL_INFO, "skips address", NULL) > 0) {
		result = "the translated address was logged at info level";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, "with no address of its own", NULL) > 0) {
		result = "a peer with an address of its own was reported as a collision";
	}
	else {
		result = generation_advanced(&s);
	}

	fake_client_close(&c);
	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
	return result;
}

TEST(translation_known_node_translated, "U-17 FR-47 a translated address that answers as a known node is skipped with a warning, and stops the peer on the known node's socket")
{
	for (int d_first = 0; d_first <= 1; d_first++) {
		const char* failure = run_known_translated(d_first);

		if (failure) {
			assert_log(true, "d_first=%d: %s", d_first, failure);
		}
	}
}

// Variants of run_known_only().
typedef enum known_only_e {
	// D advertises only an alias of B's address.
	KNOWN_ONLY_ALIAS,

	// D advertises the alias, then an address that refuses connections.
	KNOWN_ONLY_ALIAS_REFUSED,

	// D advertises an impostor that answers as B on another socket, then an address that refuses
	// connections.
	KNOWN_ONLY_IMPOSTOR_REFUSED
} known_only;

// B is validated first. D's alias reaches B's socket, so D stops there on every tend and the
// generation is kept: alone, the -26 lists nothing as not tried; followed by a refused address,
// that address is not tried, so no connect failure is logged. An impostor on another socket that
// answers as B is only skipped (FR-47): with a refused address after it, the failure is reported
// as today and D is not reported as a collision.
static const char*
run_known_only(known_only variant)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, impostor, fake_node_stop);

	if (!start_known_nodes(&s, &b, &d) || !fake_node_start(&impostor, "B")) {
		return "cannot start fake nodes";
	}

	char first[64], list[256];

	if (variant == KNOWN_ONLY_IMPOSTOR_REFUSED) {
		format(first, sizeof(first), "127.0.0.1:%u", impostor.port);
	}
	else {
		format(first, sizeof(first), "localhost:%u", b.port);
	}
	format(list, sizeof(list), "[[B,,[127.0.0.1:%u]],[D,,[%s%s]]]", b.port, first,
		variant == KNOWN_ONLY_ALIAS ? "" : ",127.0.0.1:1");
	fake_node_set_peers(&s, 1, list, NULL);

	as_config config;
	fake_client c;
	fake_config(&config, &s, false);

	char used[256];

	if (variant == KNOWN_ONLY_ALIAS_REFUSED) {
		format(used, sizeof(used), "Address translator static-map left node D with no address of "
			"its own: %s is used by B. Not tried: 127.0.0.1:1. Give each node its own reachable "
			"address or mapping", first);
	}
	else {
		format(used, sizeof(used), "Address translator static-map left node D with no address of "
			"its own: %s is used by B. Give each node its own reachable address or mapping", first);
	}

	const char* result = NULL;
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();
	uint32_t collisions = log_capture_count(AS_LOG_LEVEL_WARN, used, NULL);
	uint32_t any_collision = log_capture_count(AS_LOG_LEVEL_WARN, "with no address of its own",
		NULL);
	uint32_t failures = log_capture_count(AS_LOG_LEVEL_WARN, "Failed to connect to peer", NULL);
	bool collides = variant != KNOWN_ONLY_IMPOSTOR_REFUSED;

	if (status != AEROSPIKE_OK) {
		result = "unexpected connect status";
	}
	else if (node_count(c.as) != 2 || !has_node(c.as, "B") || has_node(c.as, "D")) {
		result = "D was created, or B was not";
	}
	else if (collides ? collisions == 0 : any_collision != 0) {
		result = collides ? "D is not reported with its first address, B and what was not tried" :
			"a peer with a failed address was reported as a collision";
	}
	else if (collides ? failures != 0 : failures == 0) {
		result = collides ? "an address after the collision was tried" :
			"the failed address is not reported";
	}
	else if (!collides && log_capture_count(AS_LOG_LEVEL_INFO, "Peer D skips address", first,
		"because it answers as node B", NULL) == 0) {
		result = "the impostor is not logged as a skip";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, "is different than actual node", NULL) > 0) {
		result = "the alias was reported as a mismatch";
	}
	else {
		log_capture_start();
		bool tended = wait_for_peers_requests(&s, 3, 5000);
		log_capture_stop();

		if (!tended) {
			result = "the peers generation advanced";
		}
		else if (has_node(c.as, "D")) {
			result = "D joined on a later tend";
		}
		else if (collides && log_capture_count(AS_LOG_LEVEL_WARN, used, NULL) == 0) {
			result = "the collision is not reported again on later tends";
		}
		else if (!discovery_one_node_per_name(c.as->cluster, NULL, 0)) {
			result = "two nodes have one name";
		}
	}

	fake_client_close(&c);
	fake_node_stop(&impostor);
	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
	return result;
}

TEST(translation_known_node_only, "U-17 FR-47 a peer whose only address reaches a known node's socket collides; one that only answers as a known node keeps today's failure warning")
{
	for (int variant = KNOWN_ONLY_ALIAS; variant <= KNOWN_ONLY_IMPOSTOR_REFUSED; variant++) {
		const char* failure = run_known_only((known_only)variant);

		if (failure) {
			assert_log(true, "variant=%d: %s", variant, failure);
		}
	}
}

// D advertises an address that strict port-map misses and one that it maps to B: one of B's
// strings, so D collides before connect, or with after_connect an alias of B, so D's address
// answers as B. Before connect B also advertises the alias, so B keeps an address of its own.
// Both the -26 and the miss are reported.
static const char*
run_miss_with_collision(bool after_connect)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);

	if (!start_known_nodes(&s, &b, &d)) {
		return "cannot start fake nodes";
	}

	char b_own[64], alias[64], b_list[160], list[256];
	format(b_own, sizeof(b_own), "127.0.0.1:%u", b.port);
	format(alias, sizeof(alias), "localhost:%u", b.port);
	char* target = after_connect ? alias : b_own;

	if (after_connect) {
		format(b_list, sizeof(b_list), "%s", b_own);
	}
	else {
		format(b_list, sizeof(b_list), "%s,%s", b_own, alias);
	}
	format(list, sizeof(list), "[[B,,[%s]],[D,,[10.255.0.1:3000,10.255.0.3:3000]]]", b_list);
	fake_node_set_peers(&s, 1, list, NULL);

	as_addr_map entries[] = {{b_own, b_own}, {alias, alias}, {"10.255.0.3:3000", target}};
	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	config.translation.on_miss = AS_TRANSLATION_STRICT;

	if (as_config_set_port_map_translator(&config, entries, 3, &err) != AEROSPIKE_OK) {
		return "cannot set the port-map translator";
	}

	char used[192];
	format(used, sizeof(used), "Address translator port-map left node D with no address of its "
		"own: %s is used by B. Give each node", target);
	const char* result = NULL;
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	if (status != AEROSPIKE_OK) {
		result = "unexpected connect status";
	}
	else if (node_count(c.as) != 2 || !has_node(c.as, "B") || has_node(c.as, "D")) {
		result = "D was created, or B was not";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, used, NULL) == 0) {
		result = "D's collision is not reported";
	}
	else if (log_capture_count(AS_LOG_LEVEL_WARN, "has no mapping for node D advertised address "
		"10.255.0.1:3000", NULL) == 0) {
		result = "D's strict miss is not reported";
	}

	fake_client_close(&c);
	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
	return result;
}

TEST(translation_miss_with_collision, "N-6 FR-46 FR-47 a strict miss of a peer that also collides is reported with the collision")
{
	for (int after_connect = 0; after_connect <= 1; after_connect++) {
		const char* failure = run_miss_with_collision(after_connect);

		if (failure) {
			assert_log(true, "after_connect=%d: %s", after_connect, failure);
		}
	}
}

TEST(translation_live_node_socket_first_stops, "U-17 FR-47 a peer whose first address reaches a live node's socket stops there, its own address is not tried and the live node stays")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, l, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, p, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&l, "L"));
	assert_true(fake_node_start(&p, "P"));

	char l_own[64], p_own[64], l_alias[64], list[256];
	format(l_own, sizeof(l_own), "127.0.0.1:%u", l.port);
	format(p_own, sizeof(p_own), "127.0.0.1:%u", p.port);
	format(l_alias, sizeof(l_alias), "localhost:%u", l.port);
	format(list, sizeof(list), "[[L,,[%s]]]", l_own);
	fake_node_set_peers(&s, 1, list, NULL);

	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&l, 1, seed_list, NULL);
	fake_node_set_peers(&p, 1, seed_list, NULL);

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	assert_int_eq(as_config_set_pass_through_translator(&config, &err), AEROSPIKE_OK);
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "L"));

	// P lists an alias of the live node L's socket, which answers as L, before its own address.
	char stopped[256];
	format(stopped, sizeof(stopped), "Address translator pass-through left node P with no address "
		"of its own: %s is used by L. Not tried: %s. Give each node its own reachable address or "
		"mapping", l_alias, p_own);
	log_capture_start();
	format(list, sizeof(list), "[[L,,[%s]],[P,,[%s,%s]]]", l_own, l_alias, p_own);
	fake_node_set_peers(&s, 2, list, NULL);
	bool waited = wait_for_peers_requests(&s, 3, 5000);
	as_sleep(300);
	log_capture_stop();

	assert_true(waited);
	assert_true(log_capture_count(AS_LOG_LEVEL_WARN, stopped, NULL) > 0);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_INFO, "skips address", NULL), 0);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "is different than actual node", NULL), 0);
	assert_int_eq(fake_node_requests(&p, &p.accepts), 0);
	assert_int_eq(node_count(c.as), 2);
	assert_false(has_node(c.as, "P"));
	assert_true(has_node(c.as, "L"));
	assert_int_eq(node_port(c.as, "L"), l.port);

	as_nodes* nodes = as_nodes_reserve(c.as->cluster);
	bool active = false;

	for (uint32_t i = 0; i < nodes->size; i++) {
		if (strcmp(nodes->array[i]->name, "L") == 0) {
			active = nodes->array[i]->active;
		}
	}
	as_nodes_release(nodes);
	assert_true(active);
	assert_true(discovery_one_node_per_name(c.as->cluster, NULL, 0));
	fake_client_close(&c);

	fake_node_stop(&p);
	fake_node_stop(&l);
	fake_node_stop(&s);
}

// D lists hosts in the order of hosts, B lists b_own first and then the shared strings. Return
// the -26 logged for D in out, or NULL with the failure.
static const char*
run_in_order(const char* d_hosts, const char* b_shared, char* out, size_t size)
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);

	if (!start_known_nodes(&s, &b, &d)) {
		return "cannot start fake nodes";
	}

	char list[512], hosts[256];
	format(hosts, sizeof(hosts), d_hosts, b.port);
	format(list, sizeof(list), "[[B,,[127.0.0.1:%u,%s]],[D,,[%s]]]", b.port, b_shared, hosts);
	fake_node_set_peers(&s, 1, list, NULL);

	as_config config;
	fake_client c;
	fake_config(&config, &s, false);

	const char* result = NULL;
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	if (status != AEROSPIKE_OK) {
		result = "unexpected connect status";
	}
	else if (node_count(c.as) != 2 || !has_node(c.as, "B") || has_node(c.as, "D")) {
		result = "D was created, or B was not";
	}
	else if (!log_capture_copy(AS_LOG_LEVEL_WARN, "left node D with no address of its own", out,
		size)) {
		result = "D's -26 is not logged";
	}
	else if (log_capture_count(AS_LOG_LEVEL_INFO, "Peer B skips address", NULL) > 0) {
		result = "B logged a shared address after the address it validated at";
	}

	fake_client_close(&c);
	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
	return result;
}

TEST(translation_collision_in_order, "U-15 U-17 hosts are walked in order: the -26 lists the skips up to the socket collision in host order, then the hosts not tried")
{
	char text[LOG_CAPTURE_TEXT];
	char expected[512];

	// Three hosts shared with B by string, then B's socket through an alias, then two hosts that
	// are never resolved or dialed.
	const char* failure = run_in_order("10.254.0.1:3000,10.254.0.2:3000,10.254.0.3:3000,"
		"localhost:%u,10.255.0.11:3000,10.255.0.12:3000",
		"10.254.0.1:3000,10.254.0.2:3000,10.254.0.3:3000", text, sizeof(text));

	if (failure) {
		assert_log(true, "shared first: %s", failure);
	}
	assert_string_eq(text, "Address translator static-map left node D with no address of its "
		"own: 10.254.0.1:3000 is used by B, 10.254.0.2:3000 is used by B, 10.254.0.3:3000 is used "
		"by B and 1 more. Not tried: 10.255.0.11:3000, 10.255.0.12:3000. Give each node its own "
		"reachable address or mapping");
	assert_true(log_capture_count(AS_LOG_LEVEL_INFO, "Peer D skips address 10.254.0.3:3000 "
		"because node B has the same address", NULL) > 0);

	// The socket first: a shared host after it is not reached, so it is not logged and is listed
	// as not tried.
	failure = run_in_order("localhost:%u,10.254.0.1:3000", "10.254.0.1:3000", text, sizeof(text));

	if (failure) {
		assert_log(true, "socket first: %s", failure);
	}
	char* port = strstr(text, "localhost:");
	assert_not_null(port);
	unsigned b_port = (unsigned)strtoul(port + strlen("localhost:"), NULL, 10);
	format(expected, sizeof(expected), "Address translator static-map left node D with no address "
		"of its own: localhost:%u is used by B. Not tried: 10.254.0.1:3000. Give each node its own "
		"reachable address or mapping", b_port);
	assert_string_eq(text, expected);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_INFO, "Peer D skips address", NULL), 0);
}

TEST(translation_collision_truncated, "U-17 a -26 longer than the error buffer cuts its host list with ... and keeps the advice")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
	assert_true(start_known_nodes(&s, &b, &d));

	// Six untried hosts of 200 characters each are never resolved or dialed.
	char hosts[2048];
	int len = snprintf(hosts, sizeof(hosts), "localhost:%u", b.port);

	for (int i = 0; i < 6; i++) {
		char name[201];
		memset(name, 'a' + i, 196);
		strcpy(name + 196, ".inv");
		len += snprintf(hosts + len, sizeof(hosts) - (size_t)len, ",%s:3000", name);
	}

	char list[2560];
	format(list, sizeof(list), "[[B,,[127.0.0.1:%u]],[D,,[%s]]]", b.port, hosts);
	assert_true(strlen(list) < sizeof(s.peers_std) - 32);
	fake_node_set_peers(&s, 1, list, NULL);

	as_config config;
	fake_client c;
	fake_config(&config, &s, false);
	log_capture_start();
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	log_capture_stop();

	char text[LOG_CAPTURE_TEXT];
	assert_true(log_capture_copy(AS_LOG_LEVEL_WARN, "left node D with no address of its own", text,
		sizeof(text)));
	info("truncated -26: %zu bytes", strlen(text));

	const char* suffix = ". Give each node its own reachable address or mapping";
	size_t text_len = strlen(text);
	size_t suffix_len = strlen(suffix);
	assert_true(text_len < AS_ERROR_MESSAGE_MAX_SIZE);
	assert_true(text_len > AS_ERROR_MESSAGE_MAX_SIZE - 256);
	assert_true(text_len > suffix_len);
	assert_string_eq(text + text_len - suffix_len, suffix);
	assert_not_null(strstr(text, " is used by B. Not tried: aaaa"));
	assert_not_null(strstr(text, ".... Give each node"));
	assert_null(strstr(text, "ffff"));
	assert_int_eq(node_count(c.as), 2);
	assert_false(has_node(c.as, "D"));
	fake_client_close(&c);

	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_collision_long_translator_name, "U-17 a translator name with 2000 characters is cut in the -26, which still names the node and keeps the advice")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));

	char list[128];
	format(list, sizeof(list), "[[D,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&s, 1, list, NULL);

	char name[2001];
	memset(name, 'T', sizeof(name) - 1);
	name[sizeof(name) - 1] = 0;

	as_config config;
	fake_client c;
	as_error err;
	as_address_translator translator;
	probe p;
	fake_config(&config, &s, false);
	probe_init(&translator, &p);
	translator.name = name;
	assert_int_eq(as_config_set_address_translator(&config, &translator, &err), AEROSPIKE_OK);

	// D's only address is the seed's, so D collides before any connect.
	log_capture_start();
	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	log_capture_stop();

	char text[LOG_CAPTURE_TEXT];
	assert_true(log_capture_copy(AS_LOG_LEVEL_WARN, "left node D with no address of its own:",
		text, sizeof(text)));

	char expected[512];
	format(expected, sizeof(expected), "Address translator %.128s... left node D with no address "
		"of its own: 127.0.0.1:%u is used by S. Give each node its own reachable address or "
		"mapping", name, s.port);
	assert_string_eq(text, expected);
	assert_int_eq(node_count(c.as), 1);
	assert_false(has_node(c.as, "D"));
	fake_client_close(&c);

	fake_node_stop(&s);
}

TEST(translation_miss_long_translator_name, "U-9 a translator name over 128 bytes is cut in the strict-miss and invalid-host messages, without splitting a UTF-8 character, so the node and the advice are kept")
{
	char name[2001];
	memset(name, 'T', sizeof(name) - 1);
	name[sizeof(name) - 1] = 0;

	as_endpoint endpoint = {
		.node_name = "BB9020011AC4202",
		.tls_name = NULL,
		.host = "10.0.0.1",
		.port = 3000,
		.source = AS_ENDPOINT_SOURCE_STANDARD
	};
	as_error err;
	as_host out = {0};
	char expected[512];

	assert_int_eq(as_discovery_complete_translation(&err, name, AS_TRANSLATION_STRICT, &endpoint,
		false, NULL, &out), AEROSPIKE_ERR_TRANSLATION_MISS);
	format(expected, sizeof(expected), "Address translator %.128s... has no mapping for node "
		"BB9020011AC4202 advertised address 10.0.0.1:3000 in the standard list. Add a mapping for "
		"that endpoint or node, or set translation.on_miss to pass_through", name);
	assert_string_eq(err.message, expected);
	assert_null(out.name);

	as_host mapped = {.name = cf_strdup("198.51.100.1"), .tls_name = NULL, .port = 0};
	assert_int_eq(as_discovery_complete_translation(&err, name, AS_TRANSLATION_PASS_THROUGH,
		&endpoint, true, &mapped, &out), AEROSPIKE_ERR_CLIENT);
	format(expected, sizeof(expected), "Address translator %.128s... returned an invalid host or "
		"port for node BB9020011AC4202 advertised address 10.0.0.1:3000 in the standard list", name);
	assert_string_eq(err.message, expected);
	assert_null(mapped.name);

	// A two-byte character across the 128-byte boundary is dropped whole.
	name[127] = (char)0xC3;
	name[128] = (char)0xA9;
	assert_int_eq(as_discovery_complete_translation(&err, name, AS_TRANSLATION_STRICT, &endpoint,
		false, NULL, &out), AEROSPIKE_ERR_TRANSLATION_MISS);
	format(expected, sizeof(expected), "Address translator %.127s... has no mapping for node "
		"BB9020011AC4202", name);
	assert_not_null(strstr(err.message, expected));

	// A name of exactly 128 bytes is shown whole.
	memset(name, 'T', 128);
	name[128] = 0;
	assert_int_eq(as_discovery_complete_translation(&err, name, AS_TRANSLATION_STRICT, &endpoint,
		false, NULL, &out), AEROSPIKE_ERR_TRANSLATION_MISS);
	format(expected, sizeof(expected), "Address translator %s has no mapping for node "
		"BB9020011AC4202", name);
	assert_not_null(strstr(err.message, expected));
}

TEST(translation_distinct_ports_one_host, "U-15 peers on one host with distinct ports do not collide")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));
	assert_true(fake_node_start(&d, "D"));

	char list[256];
	format(list, sizeof(list), "[[B,,[127.0.0.1:%u]],[D,,[127.0.0.1:%u]]]", b.port, d.port);
	fake_node_set_peers(&s, 1, list, NULL);

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	assert_int_eq(as_config_set_pass_through_translator(&config, &err), AEROSPIKE_OK);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 3);
	assert_true(discovery_one_node_per_name(c.as->cluster, NULL, 0));
	fake_client_close(&c);

	fake_node_stop(&d);
	fake_node_stop(&b);
	fake_node_stop(&s);
}

//---------------------------------
// Tests: TLS identity at runtime and peers parsing
//---------------------------------

#define WARN_ONCE_NAMES 20

TEST(translation_tls_legacy_warn_once, "FR-45 the legacy name check warns once per full name, without a limit")
{
	// The names are distinct from the names that earlier tests already warned about.
	char names[WARN_ONCE_NAMES][64];
	as_tls_match_kind kinds[WARN_ONCE_NAMES][2];
	san sans[] = {DNS("other.example")};

	log_capture_start();

	for (uint32_t i = 0; i < WARN_ONCE_NAMES; i++) {
		format(names[i], sizeof(names[i]), "warn-once-%u.example", i + 1);
		X509* cert = cert_create(names[i], sans, 1);
		kinds[i][0] = cert ? as_tls_match_identity(cert, names[i]) : AS_TLS_MATCH_NONE;
		kinds[i][1] = cert ? as_tls_match_identity(cert, names[i]) : AS_TLS_MATCH_NONE;
		X509_free(cert);
	}
	log_capture_stop();

	for (uint32_t i = 0; i < WARN_ONCE_NAMES; i++) {
		char quoted[80];
		format(quoted, sizeof(quoted), "'%s'", names[i]);

		assert_int_eq(kinds[i][0], AS_TLS_MATCH_LEGACY);
		assert_int_eq(kinds[i][1], AS_TLS_MATCH_LEGACY);
		assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "legacy name check", quoted, NULL), 1);
	}
}

TEST(translation_peer_tls_name_runtime, "FR-40 a translated peer keeps the TLS name advertised in peers")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));

	fake_node_set_peers(&s, 1, "[[B,b.tls,[10.0.0.1:3000]]]", NULL);

	char seed_list[128], value[64];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&b, 1, seed_list, NULL);

	format(value, sizeof(value), "127.0.0.1:%u", b.port);
	as_addr_map entries[] = {{"10.0.0.1:3000", value}};

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	assert_int_eq(as_config_set_port_map_translator(&config, entries, 1, &err), AEROSPIKE_OK);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);

	// The node keeps its TLS name even though the socket is clear.
	as_nodes* nodes = as_nodes_reserve(c.as->cluster);
	as_node* node = NULL;

	for (uint32_t i = 0; i < nodes->size; i++) {
		if (strcmp(nodes->array[i]->name, "B") == 0) {
			node = nodes->array[i];
		}
	}

	bool tls_name = node && node->tls_name && strcmp(node->tls_name, "b.tls") == 0;
	uint16_t port = node ?
		as_address_port((struct sockaddr*)&as_node_get_address(node)->addr) : 0;
	as_nodes_release(nodes);

	assert_true(tls_name);
	assert_int_eq(port, b.port);
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&s);
}

TEST(translation_peers_parser_inputs, "bracketed IPv6 peer hosts are translated, truncated peers fail the seed")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&b, "B"));

	// The peers parser and the port-map key parser both remove the brackets.
	fake_node_set_peers(&s, 1, "[[B,,[[2001:db8::1]:3000]]]", NULL);

	char seed_list[128], value[64];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&b, 1, seed_list, NULL);

	format(value, sizeof(value), "127.0.0.1:%u", b.port);
	as_addr_map entries[] = {{"[2001:db8::1]:3000", value}};

	as_config config;
	fake_client c;
	as_error err;
	fake_config(&config, &s, false);
	assert_int_eq(as_config_set_port_map_translator(&config, entries, 1, &err), AEROSPIKE_OK);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "B"));
	fake_client_close(&c);

	// The peers list is missing its closing bracket, so the only seed is dropped.
	fake_node_set_peers(&s, 1, "[[B,,[127.0.0.1:1]]", NULL);
	fake_config(&config, &s, false);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_ERR_CLIENT);
	fake_client_close(&c);

	fake_node_stop(&b);
	fake_node_stop(&s);
}

//---------------------------------
// Tests: service translation for load balancer seeds
//---------------------------------

// Loopback seeds are never treated as load balancers, so these tests need a routable local
// address. They are skipped, loudly, where the machine has none.
static bool
service_seed_start(fake_node* seed, fake_node* real, char* seed_host, size_t size)
{
	if (!local_non_loopback_address(seed_host, size)) {
		info("skipped: no non-loopback IPv4 address for a load balancer seed");
		return false;
	}
	return fake_node_start_on(seed, "N", seed_host) && fake_node_start(real, "N");
}

TEST(translation_service_translated, "N-8 translated service address replaces a load balancer seed")
{
	DISCOVERY_SCOPED(fake_node, seed, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, real, fake_node_stop);
	char seed_host[64];
	memset(&seed, 0, sizeof(seed));

	if (!service_seed_start(&seed, &real, seed_host, sizeof(seed_host))) {
		return;
	}

	char adv[64], key[64], value[64];
	format(adv, sizeof(adv), "10.1.1.1:%u", real.port);
	fake_node_set_service(&seed, adv, NULL);
	fake_node_set_service(&real, adv, NULL);

	format(key, sizeof(key), "%s", adv);
	format(value, sizeof(value), "127.0.0.1:%u", real.port);
	as_addr_map entries[] = {{key, value}};

	as_config config;
	fake_client c;
	as_error err;
	as_config_init(&config);
	as_config_add_host(&config, seed_host, seed.port);
	config.tender_interval = AS_TEND_INTERVAL_MIN;
	config.conn_timeout_ms = 1000;
	config.translation.on_miss = AS_TRANSLATION_STRICT;
	assert_int_eq(as_config_set_port_map_translator(&config, entries, 1, &err), AEROSPIKE_OK);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 1);

	as_nodes* nodes = as_nodes_reserve(c.as->cluster);
	as_address* address = as_node_get_address(nodes->array[0]);
	assert_int_eq(as_address_port((struct sockaddr*)&address->addr), real.port);
	as_nodes_release(nodes);
	fake_client_close(&c);

	fake_node_stop(&real);
	fake_node_stop(&seed);
}

TEST(translation_service_strict_miss, "N-8 strict service misses are skipped; a seed whose addresses all miss is rejected with -25")
{
	DISCOVERY_SCOPED(fake_node, seed, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, real, fake_node_stop);
	char seed_host[64];
	memset(&seed, 0, sizeof(seed));

	if (!service_seed_start(&seed, &real, seed_host, sizeof(seed_host))) {
		return;
	}

	char adv[160], key[64], value[64];
	format(key, sizeof(key), "10.1.1.1:%u", real.port);
	format(value, sizeof(value), "127.0.0.1:%u", real.port);
	as_addr_map entries[] = {{key, value}};

	// The first advertised address misses, the second maps.
	format(adv, sizeof(adv), "10.9.9.9:1,%s", key);
	fake_node_set_service(&seed, adv, NULL);
	fake_node_set_service(&real, adv, NULL);

	as_config config;
	fake_client c;
	as_error err;
	as_config_init(&config);
	as_config_add_host(&config, seed_host, seed.port);
	config.tender_interval = AS_TEND_INTERVAL_MIN;
	config.conn_timeout_ms = 1000;
	config.translation.on_miss = AS_TRANSLATION_STRICT;
	assert_int_eq(as_config_set_port_map_translator(&config, entries, 1, &err), AEROSPIKE_OK);

	// A partial miss keeps the seed logic: the mapped address is used and no seed is rejected.
	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();
	uint32_t rejected = log_capture_count(AS_LOG_LEVEL_WARN, "Seed ", "failed:", NULL);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(rejected, 0);
	as_nodes* nodes = as_nodes_reserve(c.as->cluster);
	as_address* address = as_node_get_address(nodes->array[0]);
	assert_int_eq(as_address_port((struct sockaddr*)&address->addr), real.port);
	as_nodes_release(nodes);
	fake_client_close(&c);

	// Every advertised address misses: the seed is not used and is rejected once, with the
	// first miss.
	fake_node_set_service(&seed, "10.9.9.9:1,10.9.9.8:1", NULL);
	as_config_init(&config);
	as_config_add_host(&config, seed_host, seed.port);
	config.tender_interval = AS_TEND_INTERVAL_MIN;
	config.conn_timeout_ms = 1000;
	config.translation.on_miss = AS_TRANSLATION_STRICT;
	assert_int_eq(as_config_set_port_map_translator(&config, entries, 1, &err), AEROSPIKE_OK);

	char seed_needle[96];
	format(seed_needle, sizeof(seed_needle), "Seed %s %u failed:", seed_host, seed.port);

	log_capture_start();
	status = fake_client_connect(&c, &config);
	log_capture_stop();
	rejected = log_capture_count(AS_LOG_LEVEL_WARN, seed_needle, "10.9.9.9:1", "port-map", NULL);
	uint32_t per_address = log_capture_count(AS_LOG_LEVEL_WARN, "Failed to connect to seed", NULL);
	uint32_t infos = log_capture_count(AS_LOG_LEVEL_INFO, "access-address is probably not configured",
		NULL);

	assert_int_eq(status, AEROSPIKE_ERR_TRANSLATION_MISS);
	assert_not_null(strstr(c.err.message, "port-map"));
	assert_not_null(strstr(c.err.message, "node N"));
	assert_not_null(strstr(c.err.message, "10.9.9.9:1"));
	assert_not_null(strstr(c.err.message, "standard"));
	assert_int_eq(rejected, 1);
	assert_int_eq(per_address, 0);
	assert_int_eq(infos, 0);
	fake_client_close(&c);

	fake_node_stop(&real);
	fake_node_stop(&seed);
}

//---------------------------------
// Tests: seed rejected by a strict translation miss
//---------------------------------

// A strict config for fake seeds on loopback. second may be NULL.
static as_status
strict_seeds_config(as_config* config, const fake_node* first, const fake_node* second,
	bool alternate, const as_addr_map* entries, uint32_t size)
{
	as_error err;
	fake_config(config, first, alternate);

	if (second) {
		as_config_add_host(config, "127.0.0.1", second->port);
	}
	config->translation.on_miss = AS_TRANSLATION_STRICT;
	return as_config_set_port_map_translator(config, entries, size, &err);
}

static void
seed_failed_needle(char* buf, size_t size, const fake_node* n)
{
	format(buf, size, "Seed 127.0.0.1 %u failed:", n->port);
}

// Wait until the captured WARN messages that contain needle reach count.
static bool
wait_for_warn_count(const char* needle, uint32_t count, uint32_t timeout_ms)
{
	uint64_t end = cf_getms() + timeout_ms;

	while (log_capture_count(AS_LOG_LEVEL_WARN, needle, NULL) < count) {
		if (cf_getms() >= end) {
			return false;
		}
		as_sleep(20);
	}
	return true;
}

TEST(translation_seed_strict_all_miss, "FR-44 a loopback seed whose advertised addresses all miss is rejected with -25 and one warning")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	fake_node_set_service(&s, "10.9.9.9:1,10.9.9.8:1", NULL);

	as_addr_map entries[] = {{"10.1.1.1:1", "127.0.0.1:1"}};
	as_config config;
	fake_client c;
	assert_int_eq(strict_seeds_config(&config, &s, NULL, false, entries, 1), AEROSPIKE_OK);

	char needle[64];
	seed_failed_needle(needle, sizeof(needle), &s);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	uint32_t rejected = log_capture_count(AS_LOG_LEVEL_WARN, needle, "no mapping for node S",
		"10.9.9.9:1", "port-map", NULL);
	uint32_t per_address = log_capture_count(AS_LOG_LEVEL_WARN, "Failed to connect to seed", NULL);

	assert_int_eq(status, AEROSPIKE_ERR_TRANSLATION_MISS);
	assert_not_null(strstr(c.err.message, "port-map"));
	assert_not_null(strstr(c.err.message, "node S"));
	assert_not_null(strstr(c.err.message, "10.9.9.9:1"));
	assert_not_null(strstr(c.err.message, "standard"));
	assert_not_null(strstr(c.err.message, "pass_through"));
	assert_int_eq(rejected, 1);
	assert_int_eq(per_address, 0);
	assert_true(fake_node_requests(&s, &s.service_std_requests) >= 1);
	assert_null(c.as->cluster);
	fake_client_close(&c);

	fake_node_stop(&s);
}

TEST(translation_seed_strict_next_seed, "FR-44 a rejected seed is skipped and the next seed connects")
{
	DISCOVERY_SCOPED(fake_node, a, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, c_node, fake_node_stop);
	assert_true(fake_node_start(&a, "A"));
	assert_true(fake_node_start(&b, "B"));
	assert_true(fake_node_start(&c_node, "C"));

	char key_b[64], key_c[64], list[128];
	format(key_b, sizeof(key_b), "127.0.0.1:%u", b.port);
	format(key_c, sizeof(key_c), "127.0.0.1:%u", c_node.port);
	fake_node_set_service(&a, "10.9.9.9:1", NULL);
	fake_node_set_service(&b, key_b, NULL);

	// Each of B and C lists the other, so neither is dropped as unreferenced.
	format(list, sizeof(list), "[[C,,[%s]]]", key_c);
	fake_node_set_peers(&b, 1, list, NULL);
	format(list, sizeof(list), "[[B,,[%s]]]", key_b);
	fake_node_set_peers(&c_node, 1, list, NULL);

	as_addr_map entries[] = {{key_b, key_b}, {key_c, key_c}};
	as_config config;
	fake_client c;
	assert_int_eq(strict_seeds_config(&config, &a, &b, false, entries, 2), AEROSPIKE_OK);

	char needle_a[64], needle_b[64];
	seed_failed_needle(needle_a, sizeof(needle_a), &a);
	seed_failed_needle(needle_b, sizeof(needle_b), &b);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();

	uint32_t rejected_a = log_capture_count(AS_LOG_LEVEL_WARN, needle_a, NULL);
	uint32_t rejected_b = log_capture_count(AS_LOG_LEVEL_WARN, needle_b, NULL);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 2);
	assert_true(has_node(c.as, "B"));
	assert_true(has_node(c.as, "C"));
	assert_false(has_node(c.as, "A"));
	assert_int_eq(rejected_a, 1);
	assert_int_eq(rejected_b, 0);
	fake_client_close(&c);

	fake_node_stop(&c_node);
	fake_node_stop(&b);
	fake_node_stop(&a);
}

TEST(translation_seed_strict_fallback, "FR-44 a fallback seed wins over a rejected seed")
{
	// With fail_if_not_connected one node would be left with a rejected host, which fails init
	// as for any failed seed, so the fallback is checked without it.
	for (int rejected_first = 0; rejected_first <= 1; rejected_first++) {
		DISCOVERY_SCOPED(fake_node, a, fake_node_stop);
		DISCOVERY_SCOPED(fake_node, b, fake_node_stop);
		assert_true(fake_node_start(&a, "A"));
		assert_true(fake_node_start(&b, "B"));

		char key_b[64];
		format(key_b, sizeof(key_b), "127.0.0.1:%u", b.port);
		fake_node_set_service(&a, "10.9.9.9:1", NULL);
		fake_node_set_service(&b, key_b, NULL);

		as_addr_map entries[] = {{key_b, key_b}};
		as_config config;
		fake_client c;
		const fake_node* first = rejected_first ? &a : &b;
		const fake_node* second = rejected_first ? &b : &a;
		assert_int_eq(strict_seeds_config(&config, first, second, false, entries, 1),
			AEROSPIKE_OK);
		config.fail_if_not_connected = false;

		char needle[64];
		seed_failed_needle(needle, sizeof(needle), &a);

		log_capture_start();
		as_status status = fake_client_connect(&c, &config);
		log_capture_stop();
		uint32_t rejected = log_capture_count(AS_LOG_LEVEL_WARN, needle, NULL);

		assert_int_eq(status, AEROSPIKE_OK);
		assert_int_eq(node_count(c.as), 1);
		assert_true(has_node(c.as, "B"));
		assert_int_eq(rejected, 1);
		fake_client_close(&c);

		fake_node_stop(&b);
		fake_node_stop(&a);
	}
}

TEST(translation_seed_strict_partial_and_empty, "FR-44 a seed with one mapped address, or an empty service reply, keeps the seed")
{
	for (int empty = 0; empty <= 1; empty++) {
		DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
		assert_true(fake_node_start(&s, "S"));

		char key[64], adv[128];
		format(key, sizeof(key), "127.0.0.1:%u", s.port);

		if (empty) {
			fake_node_set_service(&s, NULL, NULL);
		}
		else {
			format(adv, sizeof(adv), "10.9.9.9:1,%s", key);
			fake_node_set_service(&s, adv, NULL);
		}

		as_addr_map entries[] = {{key, key}};
		as_addr_map miss_entries[] = {{"10.1.1.1:1", "127.0.0.1:1"}};
		as_config config;
		fake_client c;
		assert_int_eq(strict_seeds_config(&config, &s, NULL, false,
			empty ? miss_entries : entries, 1), AEROSPIKE_OK);

		log_capture_start();
		as_status status = fake_client_connect(&c, &config);
		log_capture_stop();
		uint32_t rejected = log_capture_count(AS_LOG_LEVEL_WARN, "Seed ", "failed:", NULL);

		assert_int_eq(status, AEROSPIKE_OK);
		assert_int_eq(node_count(c.as), 1);
		assert_int_eq(rejected, 0);
		assert_true(fake_node_requests(&s, &s.service_std_requests) >= 1);
		fake_client_close(&c);

		fake_node_stop(&s);
	}
}

TEST(translation_seed_pass_through_no_service, "FR-44 a pass-through loopback seed sends no service request")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	fake_node_set_service(&s, "10.9.9.9:1", "0.0.0.0:1");

	as_config config;
	fake_client c;
	fake_config(&config, &s, false);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();
	uint32_t rejected = log_capture_count(AS_LOG_LEVEL_WARN, "Seed ", "failed:", NULL);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 1);
	assert_int_eq(fake_node_requests(&s, &s.service_std_requests), 0);
	assert_int_eq(fake_node_requests(&s, &s.service_alt_requests), 0);
	assert_int_eq(rejected, 0);
	fake_client_close(&c);

	fake_node_stop(&s);
}

TEST(translation_seed_strict_reseed_warns, "FR-44 with fail_if_not_connected false the rejected seed is logged at init and on every re-seed")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	fake_node_set_service(&s, "10.9.9.9:1", NULL);

	as_addr_map entries[] = {{"10.1.1.1:1", "127.0.0.1:1"}};
	as_config config;
	fake_client c;
	assert_int_eq(strict_seeds_config(&config, &s, NULL, false, entries, 1), AEROSPIKE_OK);
	config.fail_if_not_connected = false;

	char needle[64];
	seed_failed_needle(needle, sizeof(needle), &s);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);

	// The init attempt logs one warning and the tend thread logs one more for each re-seed. The
	// third warning is logged only after the tend of the first re-seed has ended.
	bool reseeded = status == AEROSPIKE_OK && wait_for_warn_count(needle, 3, 5000);
	log_capture_stop();

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 0);
	assert_true(reseeded);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "Tend error", NULL), 0);
	fake_client_close(&c);

	fake_node_stop(&s);
}

TEST(translation_alt_seed_reseed_warns_once, "N-14 with fail_if_not_connected false a seed without an alternate address is logged once on init and on every re-seed")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	fake_node_set_service(&s, "127.0.0.1:1", "");

	as_config config;
	fake_client c;
	fake_config(&config, &s, true);
	config.fail_if_not_connected = false;

	char needle[64];
	seed_failed_needle(needle, sizeof(needle), &s);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	bool reseeded = status == AEROSPIKE_OK && wait_for_warn_count(needle, 3, 5000);
	log_capture_stop();

	uint32_t seed_warnings = log_capture_count(AS_LOG_LEVEL_WARN, needle, "use_services_alternate",
		NULL);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(node_count(c.as), 0);
	assert_true(reseeded);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "use_services_alternate", NULL),
		seed_warnings);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "Tend error", NULL), 0);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "Cluster seed(s) failed", NULL), 1);
	assert_int_eq(log_capture_count(AS_LOG_LEVEL_ERROR, "use_services_alternate", NULL), 0);
	fake_client_close(&c);

	fake_node_stop(&s);
}

TEST(translation_seed_strict_force_single_node, "FR-44 force_single_node with a strict all-miss seed returns -25")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	fake_node_set_service(&s, "10.9.9.9:1", NULL);

	as_addr_map entries[] = {{"10.1.1.1:1", "127.0.0.1:1"}};
	as_config config;
	fake_client c;
	assert_int_eq(strict_seeds_config(&config, &s, NULL, false, entries, 1), AEROSPIKE_OK);
	config.force_single_node = true;

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_ERR_TRANSLATION_MISS);
	assert_not_null(strstr(c.err.message, "node S"));
	assert_not_null(strstr(c.err.message, "10.9.9.9:1"));
	fake_client_close(&c);

	fake_node_stop(&s);
}

TEST(translation_alt_strict_seed_miss, "FR-44 an alternate-mode strict seed whose alternate address misses is rejected")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));

	char skey[64];
	format(skey, sizeof(skey), "127.0.0.1:%u", s.port);
	fake_node_set_service(&s, NULL, skey);

	// The alternate list is not empty, but its only address has no mapping.
	as_addr_map entries[] = {{"10.1.1.1:1", "127.0.0.1:1"}};
	as_config config;
	fake_client c;
	assert_int_eq(strict_seeds_config(&config, &s, NULL, true, entries, 1), AEROSPIKE_OK);

	char needle[64];
	seed_failed_needle(needle, sizeof(needle), &s);

	log_capture_start();
	as_status status = fake_client_connect(&c, &config);
	log_capture_stop();
	uint32_t rejected = log_capture_count(AS_LOG_LEVEL_WARN, needle, NULL);

	assert_int_eq(status, AEROSPIKE_ERR_TRANSLATION_MISS);
	assert_not_null(strstr(c.err.message, "alternate"));
	assert_not_null(strstr(c.err.message, "port-map"));
	assert_not_null(strstr(c.err.message, "node S"));
	assert_int_eq(rejected, 1);
	assert_true(fake_node_requests(&s, &s.service_alt_requests) >= 1);
	fake_client_close(&c);

	fake_node_stop(&s);
}

//---------------------------------
// Tests: view change notification
//---------------------------------

typedef struct view_s {
	volatile uint32_t calls;
	volatile uint32_t last_generation;
	volatile uint32_t out_of_sequence;
	volatile bool thread_set;
	volatile bool thread_changed;
	pthread_t thread;
	uint32_t destroyed;
} view;

static bool
view_translate(const as_endpoint* endpoint, as_host* out, void* udata)
{
	(void)udata;
	as_host_copy_fields(out, endpoint->host, NULL, endpoint->port);
	return true;
}

static void
view_changed(uint32_t generation, void* udata)
{
	view* v = udata;
	pthread_t self = pthread_self();

	if (generation != v->last_generation + 1) {
		v->out_of_sequence++;
	}
	v->last_generation = generation;

	if (!v->thread_set) {
		v->thread = self;
		v->thread_set = true;
	}
	else if (!pthread_equal(v->thread, self)) {
		v->thread_changed = true;
	}
	v->calls++;
}

static void
view_destroy(void* udata)
{
	((view*)udata)->destroyed++;
}

static void
view_init(as_address_translator* translator, view* v, bool with_callback)
{
	memset(v, 0, sizeof(view));
	memset(translator, 0, sizeof(as_address_translator));
	translator->size = sizeof(as_address_translator);
	translator->api_version = AS_DISCOVERY_API_VERSION;
	translator->name = "view";
	translator->translate = view_translate;
	translator->on_cluster_view_changed = with_callback ? view_changed : NULL;
	translator->destroy = view_destroy;
	translator->udata = v;
}

// Wait until the view callback has been called count times, or give up.
static bool
wait_for_view_calls(view* v, uint32_t count, uint32_t timeout_ms)
{
	uint64_t end = cf_getms() + timeout_ms;

	while (v->calls < count) {
		if (cf_getms() >= end) {
			return false;
		}
		as_sleep(20);
	}
	return true;
}

TEST(translation_view_notifications, "view changes notify once per tend, never at init or on a no-op")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, e, fake_node_stop);
	DISCOVERY_SCOPED(fake_node, f, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	assert_true(fake_node_start(&d, "D"));
	assert_true(fake_node_start(&e, "E"));
	assert_true(fake_node_start(&f, "F"));

	char d_adv[64], e_adv[64], f_adv[64], list[512];
	format(d_adv, sizeof(d_adv), "127.0.0.1:%u", d.port);
	format(e_adv, sizeof(e_adv), "127.0.0.1:%u", e.port);
	format(f_adv, sizeof(f_adv), "127.0.0.1:%u", f.port);
	format(list, sizeof(list), "[[D,,[%s]]]", d_adv);
	fake_node_set_peers(&s, 1, list, NULL);

	// Every peer references the seed so that it is not dropped as an unreferenced node.
	char seed_list[128];
	format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
	fake_node_set_peers(&d, 1, seed_list, NULL);
	fake_node_set_peers(&e, 1, seed_list, NULL);
	fake_node_set_peers(&f, 1, seed_list, NULL);

	as_config config;
	fake_client c;
	as_address_translator translator;
	view v;
	as_error err;
	fake_config(&config, &s, false);
	view_init(&translator, &v, true);
	assert_int_eq(as_config_set_address_translator(&config, &translator, &err), AEROSPIKE_OK);

	assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
	assert_true(c.as->cluster->translation_view_callback);
	assert_int_eq(node_count(c.as), 2);

	// Initialization never notifies, and neither does a quiet tend.
	assert_int_eq(v.calls, 0);
	as_sleep(1000);
	assert_int_eq(v.calls, 0);

	// A new peers generation with the same view is not a view change.
	fake_node_set_peers(&s, 2, list, NULL);
	as_sleep(1000);
	assert_int_eq(v.calls, 0);

	// Node added.
	format(list, sizeof(list), "[[D,,[%s]],[E,,[%s]]]", d_adv, e_adv);
	fake_node_set_peers(&s, 3, list, NULL);
	assert_true(wait_for_view_calls(&v, 1, 5000));
	as_sleep(1000);
	assert_int_eq(v.calls, 1);
	assert_int_eq(v.last_generation, 1);
	assert_int_eq(node_count(c.as), 3);
	assert_int_eq(c.as->cluster->translation_view_generation, 1);

	// Advertised address change only: the node set is the same.
	char d_two[128];
	format(d_two, sizeof(d_two), "%s,10.9.9.9:3000", d_adv);
	format(list, sizeof(list), "[[D,,[%s]],[E,,[%s]]]", d_two, e_adv);
	fake_node_set_peers(&s, 4, list, NULL);
	assert_true(wait_for_view_calls(&v, 2, 5000));
	as_sleep(1000);
	assert_int_eq(v.calls, 2);
	assert_int_eq(node_count(c.as), 3);

	// Several changes in one reply produce one notification: F joins and E's address changes.
	char e_two[128];
	format(e_two, sizeof(e_two), "%s,10.9.9.8:3000", e_adv);
	format(list, sizeof(list), "[[D,,[%s]],[E,,[%s]],[F,,[%s]]]", d_two, e_two, f_adv);
	fake_node_set_peers(&s, 5, list, NULL);
	assert_true(wait_for_view_calls(&v, 3, 5000));
	as_sleep(1000);
	assert_int_eq(v.calls, 3);
	assert_int_eq(node_count(c.as), 4);

	// Node removed.
	format(list, sizeof(list), "[[D,,[%s]],[E,,[%s]]]", d_two, e_two);
	fake_node_set_peers(&s, 6, list, NULL);
	assert_true(wait_for_view_calls(&v, 4, 5000));
	as_sleep(1000);
	assert_int_eq(v.calls, 4);
	assert_int_eq(node_count(c.as), 3);

	// Generations are consecutive and always delivered on the tend thread.
	assert_int_eq(v.out_of_sequence, 0);
	assert_int_eq(v.last_generation, 4);
	assert_true(v.thread_set);
	assert_false(v.thread_changed);
	assert_false(pthread_equal(v.thread, pthread_self()));

	fake_client_close(&c);
	assert_int_eq(v.destroyed, 1);

	fake_node_stop(&f);
	fake_node_stop(&e);
	fake_node_stop(&d);
	fake_node_stop(&s);
}

TEST(translation_view_not_tracked, "no snapshots or notifications without a callback")
{
	for (int custom = 0; custom <= 1; custom++) {
		DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
		DISCOVERY_SCOPED(fake_node, d, fake_node_stop);
		DISCOVERY_SCOPED(fake_node, e, fake_node_stop);
		assert_true(fake_node_start(&s, "S"));
		assert_true(fake_node_start(&d, "D"));
		assert_true(fake_node_start(&e, "E"));

		char d_adv[64], e_adv[64], list[256];
		format(d_adv, sizeof(d_adv), "127.0.0.1:%u", d.port);
		format(e_adv, sizeof(e_adv), "127.0.0.1:%u", e.port);
		format(list, sizeof(list), "[[D,,[%s]]]", d_adv);
		fake_node_set_peers(&s, 1, list, NULL);

		char seed_list[128];
		format(seed_list, sizeof(seed_list), "[[S,,[127.0.0.1:%u]]]", s.port);
		fake_node_set_peers(&d, 1, seed_list, NULL);
		fake_node_set_peers(&e, 1, seed_list, NULL);

		as_config config;
		fake_client c;
		as_address_translator translator;
		view v;
		as_error err;
		fake_config(&config, &s, false);

		if (custom) {
			view_init(&translator, &v, false);
			assert_int_eq(as_config_set_address_translator(&config, &translator, &err),
				AEROSPIKE_OK);
		}

		assert_int_eq(fake_client_connect(&c, &config), AEROSPIKE_OK);
		assert_false(c.as->cluster->translation_view_callback);

		format(list, sizeof(list), "[[D,,[%s]],[E,,[%s]]]", d_adv, e_adv);
		fake_node_set_peers(&s, 2, list, NULL);
		assert_true(wait_for_nodes(c.as, 3, 5000));
		assert_int_eq(c.as->cluster->translation_view_generation, 0);

		as_nodes* nodes = as_nodes_reserve(c.as->cluster);

		for (uint32_t i = 0; i < nodes->size; i++) {
			assert_null(nodes->array[i]->advertised_hosts);
		}
		as_nodes_release(nodes);
		fake_client_close(&c);

		fake_node_stop(&e);
		fake_node_stop(&d);
		fake_node_stop(&s);
	}
}

TEST(translation_ip_map_ignored, "ip_map is ignored and a warning logged while a translator is registered")
{
	DISCOVERY_SCOPED(fake_node, s, fake_node_stop);
	assert_true(fake_node_start(&s, "S"));
	as_error err;

	// The seed is not rewritten: nothing listens on 127.0.0.2.
	{
		as_addr_map map[] = {{"127.0.0.1", "127.0.0.2"}};
		as_config config;
		fake_client c;
		fake_config(&config, &s, false);
		assert_int_eq(as_config_set_pass_through_translator(&config, &err), AEROSPIKE_OK);
		config.ip_map = map;
		config.ip_map_size = 1;

		log_capture_start();
		as_status status = fake_client_connect(&c, &config);
		log_capture_stop();

		assert_int_eq(status, AEROSPIKE_OK);
		assert_true(has_node(c.as, "S"));
		assert_null(c.as->cluster->ip_map);
		assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "ip_map is ignored", "pass-through",
			NULL), 1);
		fake_client_close(&c);
	}

	// Without a translator ip_map rewrites the seed, which is never resolved, and nothing warns.
	{
		as_addr_map map[] = {{"seed.invalid", "127.0.0.1"}};
		as_config config;
		fake_client c;
		as_config_init(&config);
		as_config_add_host(&config, "seed.invalid", s.port);
		config.tender_interval = AS_TEND_INTERVAL_MIN;
		config.conn_timeout_ms = 1000;
		config.fail_if_not_connected = true;
		config.ip_map = map;
		config.ip_map_size = 1;

		log_capture_start();
		as_status status = fake_client_connect(&c, &config);
		log_capture_stop();

		assert_int_eq(status, AEROSPIKE_OK);
		assert_true(has_node(c.as, "S"));
		assert_not_null(c.as->cluster->ip_map);
		assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "ip_map", NULL), 0);
		fake_client_close(&c);
	}

	// An empty ip_map is not reported.
	{
		as_addr_map map[] = {{"127.0.0.1", "127.0.0.2"}};
		as_config config;
		fake_client c;
		fake_config(&config, &s, false);
		assert_int_eq(as_config_set_pass_through_translator(&config, &err), AEROSPIKE_OK);
		config.ip_map = map;
		config.ip_map_size = 0;

		log_capture_start();
		as_status status = fake_client_connect(&c, &config);
		log_capture_stop();

		assert_int_eq(status, AEROSPIKE_OK);
		assert_null(c.as->cluster->ip_map);
		assert_int_eq(log_capture_count(AS_LOG_LEVEL_WARN, "ip_map", NULL), 0);
		fake_client_close(&c);
	}

	fake_node_stop(&s);
}

#endif // DISCOVERY_FAKE_SERVERS

//---------------------------------
// Test Suite
//---------------------------------

SUITE(discovery_translation, "pluggable discovery translation, topology and TLS tests")
{
	suite_add(translation_port_map_grammar);
	suite_add(translation_port_map_lookup);
	suite_add(translation_port_map_ipv6);
	suite_add(translation_translator_latency);
	suite_add(translation_strict_error_content);
	suite_add(translation_tls_name_preserved);
	suite_add(translation_invalid_output);
	suite_add(translation_source_unit);
	suite_add(translation_config_helpers);
	suite_add(translation_builtin_recipes);
	suite_add(translation_tls_dns);
	suite_add(translation_tls_wildcard);
	suite_add(translation_tls_ip);
	suite_add(translation_tls_malformed);
	suite_add(translation_tls_legacy_fallback);

#ifdef DISCOVERY_FAKE_SERVERS
	suite_add(translation_alt_peer_only_in_standard);
	suite_add(translation_alt_empty_host_list);
	suite_add(translation_alt_omitted_and_unreachable_peer);
	suite_add(translation_alt_omitted_and_failed_peer);
	suite_add(translation_alt_empty_service);
	suite_add(translation_alt_empty_service_no_fail);
	suite_add(translation_alt_missing_after_init);
	suite_add(translation_alt_peer_missing_others_healthy);
	suite_add(translation_alt_seed_missing_skipped);
	suite_add(translation_standard_mode_compat);
	suite_add(translation_peers_default_port);
	suite_add(translation_alt_peer_empty_service);
	suite_add(translation_alt_translated_peer);
	suite_add(translation_source_runtime);
	suite_add(translation_wrong_list_miss);
	suite_add(translation_miss_then_mapped);
	suite_add(translation_miss_retry);
	suite_add(translation_collision_static_map);
	suite_add(translation_collision_port_map);
	suite_add(translation_collision_pass_through);
	suite_add(translation_collision_live_node);
	suite_add(translation_collision_seed);
	suite_add(translation_shared_address_skipped);
	suite_add(translation_shared_address_registered);
	suite_add(translation_shared_address_translated);
	suite_add(translation_shared_address_live_node);
	suite_add(translation_known_node_alias);
	suite_add(translation_known_node_skipped);
	suite_add(translation_known_node_translated);
	suite_add(translation_known_node_only);
	suite_add(translation_miss_with_collision);
	suite_add(translation_live_node_socket_first_stops);
	suite_add(translation_collision_in_order);
	suite_add(translation_collision_truncated);
	suite_add(translation_collision_long_translator_name);
	suite_add(translation_miss_long_translator_name);
	suite_add(translation_distinct_ports_one_host);
	suite_add(translation_tls_legacy_warn_once);
	suite_add(translation_peer_tls_name_runtime);
	suite_add(translation_peers_parser_inputs);
	suite_add(translation_service_translated);
	suite_add(translation_service_strict_miss);
	suite_add(translation_seed_strict_all_miss);
	suite_add(translation_seed_strict_next_seed);
	suite_add(translation_seed_strict_fallback);
	suite_add(translation_seed_strict_partial_and_empty);
	suite_add(translation_seed_pass_through_no_service);
	suite_add(translation_seed_strict_reseed_warns);
	suite_add(translation_alt_seed_reseed_warns_once);
	suite_add(translation_seed_strict_force_single_node);
	suite_add(translation_alt_strict_seed_miss);
	suite_add(translation_view_notifications);
	suite_add(translation_view_not_tracked);
	suite_add(translation_ip_map_ignored);
#endif
}
