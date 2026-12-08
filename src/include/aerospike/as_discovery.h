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

/**
 * @defgroup discovery_api Pluggable Discovery
 *
 * Seed discovery and address translation plugins.
 *
 * A seed provider returns the hosts the client seeds from at initialization and when no node
 * is active; an address translator rewrites each endpoint a server advertises into the host and
 * port the client connects to. Built-ins: the static provider (default), DNS
 * (as_config_set_dns_seed_provider()), AWS EC2 tags (as_config_set_aws_seed_provider()), the
 * static map over as_config.ip_map (default), port-map and pass-through. Custom plugins are
 * registered with as_config_set_seed_provider() and as_config_set_address_translator(), language
 * bindings with as_config_set_binding_seed_provider(). The same built-ins can be selected from
 * the YAML config file under static.client.discovery and static.client.translation. Factories
 * registered under a name with as_config_register_seed_provider() and
 * as_config_register_address_translator() are selected by that name, from the file or from code
 * (as_config_select_seed_provider(), as_config_select_address_translator()).
 *
 * Plugin guide (execution modes, thread context, merge policies, TLS identity, AWS, load
 * balancers): https://github.com/aerospike/aerospike-client-c/blob/master/docs/discovery-plugin-guide.md
 *
 * YAML reference: https://github.com/aerospike/aerospike-client-c/blob/master/docs/yaml-config-discovery.md
 *
 * Plugins run in-process with no isolation. A crash, hang or memory error in
 * plugin code is a crash, hang or memory error in the client. Plugins must not
 * create threads, tasks, timers or any other scheduling resource of their own;
 * the client owns all scheduling.
 *
 * The client owns each registered provider and translator from registration
 * until the registration ends (see as_seed_provider.destroy). Results belong to
 * the client once returned.
 */

#include <aerospike/as_error.h>
#include <aerospike/as_host.h>
#include <aerospike/as_map.h>
#include <aerospike/as_vector.h>

#ifdef __cplusplus
extern "C" {
#endif

//---------------------------------
// Macros
//---------------------------------

/**
 * Function table version understood by this client.
 */
#define AS_DISCOVERY_API_VERSION 1

/**
 * Default port of hosts resolved by the DNS seed provider from A and AAAA records.
 */
#define AS_DNS_DEFAULT_PORT 3000

/**
 * Total time in milliseconds of one DNS seed provider refresh when
 * as_dns_seed_provider_config.timeout_ms is 0 and discovery runs with
 * AS_DISCOVERY_EXECUTION_THREAD, or when the provider is called directly before
 * any aerospike_connect() has validated it.
 */
#define AS_DNS_DEFAULT_THREAD_TIMEOUT_MS 2000

/**
 * Total time in milliseconds of one DNS seed provider refresh when
 * as_dns_seed_provider_config.timeout_ms is 0 and discovery runs with
 * AS_DISCOVERY_EXECUTION_TEND.
 */
#define AS_DNS_DEFAULT_TEND_TIMEOUT_MS 80

/**
 * Default port of a DNS resolver.
 */
#define AS_DNS_DEFAULT_SERVER_PORT 53

/**
 * Default port of hosts returned by the AWS EC2 seed provider.
 */
#define AS_AWS_DEFAULT_PORT 3000

/**
 * Default total time in milliseconds of one AWS EC2 seed provider refresh.
 */
#define AS_AWS_DEFAULT_TIMEOUT_MS 5000

//---------------------------------
// Types
//---------------------------------

struct as_addr_map_s;

/**
 * Source list from which a server advertised an endpoint.
 *
 * @ingroup discovery_api
 */
typedef enum as_endpoint_source_e {
	AS_ENDPOINT_SOURCE_STANDARD,
	AS_ENDPOINT_SOURCE_ALTERNATE
} as_endpoint_source;

/**
 * How configured (static) seeds and discovered seeds are combined. Duplicate
 * hosts (same name and port) are removed, keeping the first occurrence.
 *
 * For every policy an empty merged list at initialization is a discovery
 * failure (AEROSPIKE_ERR_SEED_DISCOVERY_FAILED), whether the provider failed
 * or returned no hosts, except for an empty answer from the built-in static
 * provider.
 *
 * Default: AS_SEED_MERGE
 *
 * @ingroup discovery_api
 */
typedef enum as_seed_merge_policy_e {
	/**
	 * Static seeds first, then discovered seeds. Use for migration, resilience
	 * and to keep a known-good endpoint while discovery catches up.
	 */
	AS_SEED_MERGE,

	/**
	 * At initialization behave as AS_SEED_MERGE. After initialization the
	 * discovered seeds of each successful refresh replace the seed list. A
	 * successful empty result after initialization is published as an empty
	 * list; a failed refresh keeps the previous list. Use for greenfield
	 * deployments where the static seeds are legacy.
	 */
	AS_SEED_REPLACE,

	/**
	 * Discovered seeds only. Static seeds are used when discovery returns an
	 * empty result, and at initialization also when it fails. A failed refresh
	 * after initialization keeps the previous seeds. Use when the static seeds
	 * are an emergency fallback.
	 */
	AS_SEED_DISCOVERY_ONLY
} as_seed_merge_policy;

/**
 * Behavior when a translator has no mapping for an advertised endpoint. Any
 * other value fails aerospike_connect() with AEROSPIKE_ERR_PARAM.
 *
 * Default: AS_TRANSLATION_PASS_THROUGH
 *
 * @ingroup discovery_api
 */
typedef enum as_translation_miss_policy_e {
	/**
	 * Use the advertised endpoint unchanged.
	 */
	AS_TRANSLATION_PASS_THROUGH,

	/**
	 * Drop the endpoint; the node can still be reached through its other
	 * endpoints. A peer that cannot be added is not created: the miss is logged
	 * at warning level as an AEROSPIKE_ERR_TRANSLATION_MISS message naming the
	 * translator, the node, the advertised host:port and the source list, and
	 * the peer is retried on every tend. A miss on a peer address alone does not
	 * fail aerospike_connect(). When initialization fails for another reason,
	 * such as no reachable seed, a recorded translation error is returned
	 * instead of the generic connection error.
	 *
	 * A seed whose own advertised addresses all miss is not used, also when the
	 * seed is a local address: the miss is logged at warning level as
	 * "Seed <host> <port> failed: <message>" on every seed attempt and the next
	 * seed is tried. aerospike_connect() fails with
	 * AEROSPIKE_ERR_TRANSLATION_MISS only when no seed is left and
	 * fail_if_not_connected is true; force_single_node returns it directly. A
	 * seed with at least one translated address keeps working, a server that
	 * returns no service address is kept, and AS_TRANSLATION_PASS_THROUGH never
	 * rejects a seed.
	 */
	AS_TRANSLATION_STRICT
} as_translation_miss_policy;

/**
 * Context in which a seed provider is periodically refreshed. The mode matters only for a
 * provider that needs periodic refresh: any other provider, except a binding provider, is
 * called once on the connecting thread in either mode, and no thread starts.
 *
 * Per built-in: the static provider is not periodic, so neither mode adds work. The DNS
 * provider supports both. The AWS EC2 provider and binding providers are thread-only. A custom
 * provider may use AS_DISCOVERY_EXECUTION_TEND only when supports_deadline returns true.
 *
 * Default: AS_DISCOVERY_EXECUTION_THREAD
 *
 * @ingroup discovery_api
 */
typedef enum as_discovery_execution_mode_e {
	/**
	 * One client-owned discovery thread, started when the provider needs
	 * periodic refresh or is a binding provider. Refresh never runs on the tend
	 * thread. Required by the AWS EC2 provider, whose calls can take several
	 * hundred milliseconds, and by binding providers; the default for DNS and
	 * custom providers.
	 */
	AS_DISCOVERY_EXECUTION_THREAD,

	/**
	 * Refresh runs on the tend thread every refresh_interval_ms / tender_interval
	 * tends, after that tend's reseed attempt. Only providers whose
	 * supports_deadline returns true are eligible. The deadline is measured, not
	 * enforced: a refresh that takes longer than tend_refresh_deadline_ms, counted
	 * in whole milliseconds, delays that tend. A late call that succeeded is still
	 * published, a warning is logged and the overrun is counted; a late call that
	 * returns an error keeps the previous seeds. After three consecutive overruns
	 * the provider is no longer refreshed and the last published seeds are kept
	 * until the client is recreated. An on-time refresh resets the count; a late
	 * one does not. Allowed for the DNS provider, whose timeout_ms must then not
	 * exceed tend_refresh_deadline_ms, and for custom providers whose
	 * supports_deadline returns true.
	 */
	AS_DISCOVERY_EXECUTION_TEND
} as_discovery_execution_mode;

/**
 * Built-in translator kinds understood by as_discovery_conformance_translate().
 *
 * @ingroup discovery_api
 */
typedef enum as_translator_kind_e {
	AS_TRANSLATOR_STATIC_MAP,
	AS_TRANSLATOR_PORT_MAP,
	AS_TRANSLATOR_PASS_THROUGH
} as_translator_kind;

/**
 * DNS record type queried by the DNS seed provider for each name.
 *
 * Default: AS_DNS_RECORD_A
 *
 * @ingroup discovery_api
 */
typedef enum as_dns_record_type_e {
	/**
	 * A and AAAA records: one host per address with as_dns_seed_provider_config.port.
	 * All A addresses come first, then all AAAA addresses, each family in sorted order.
	 * At most the first 256 addresses of each family are used; a warning is logged
	 * when an answer has more.
	 */
	AS_DNS_RECORD_A,

	/**
	 * SRV records: one host per record with the record's port, ordered by priority
	 * (lowest first), then weight (highest first), then target and port. At most
	 * the first 256 records in that order are used; a warning is logged when an
	 * answer has more. Each target is resolved within the same refresh to one
	 * address: the first sorted A record of the target in the additional section
	 * of the SRV answer, otherwise an A query, then an AAAA query when the target
	 * has no A record. AAAA records in the additional section are not used. A
	 * target that does not resolve is dropped and logged at warning level; targets
	 * left without time for a query are logged together. When every resolver is
	 * silent, each target lookup uses up to 3/4 of the time left, so only the
	 * first few such targets are queried. Records with port 0 are dropped; the
	 * first is logged, and the rest are counted in one line.
	 */
	AS_DNS_RECORD_SRV
} as_dns_record_type;

/**
 * Configuration of the built-in DNS seed provider. Initialize it with
 * as_dns_seed_provider_config_init(), then set names and any other field.
 * Every string and array is copied when the provider is created; the caller
 * keeps ownership of them and may change or release them afterwards.
 *
 * @ingroup discovery_api
 */
typedef struct as_dns_seed_provider_config_s {
	/**
	 * DNS names to resolve, queried in order. Required: one or more names, no
	 * duplicates (compared case-insensitively). A name is queried as an absolute
	 * name; a trailing dot is optional. No search domain is appended.
	 */
	const char* const* names;

	/**
	 * Number of names.
	 */
	uint32_t names_size;

	/**
	 * Default: AS_DNS_RECORD_A
	 */
	as_dns_record_type record_type;

	/**
	 * Port of hosts resolved from A and AAAA records. Ignored for
	 * AS_DNS_RECORD_SRV, which uses each record's port. Must be > 0.
	 * Default: AS_DNS_DEFAULT_PORT
	 */
	uint16_t port;

	/**
	 * TLS name set on every returned host. NULL leaves the TLS name to be
	 * defaulted the same way as for configured seeds. Must not be empty.
	 * Default: NULL
	 */
	const char* tls_name;

	/**
	 * Total time in milliseconds of one refresh, across every name, record type,
	 * SRV target, resolver and UDP or TCP exchange. 0 (default) selects the mode
	 * default: 2000 (AS_DNS_DEFAULT_THREAD_TIMEOUT_MS) in thread mode, 80
	 * (AS_DNS_DEFAULT_TEND_TIMEOUT_MS) in tend mode. The mode default is
	 * resolved at each aerospike_connect() whose discovery settings pass
	 * validation, for that client's mode, even if the connect fails later, for
	 * example because no seed answers. A connect that fails the validation, with
	 * AEROSPIKE_ERR_PARAM, leaves it unchanged. A provider called directly uses
	 * 2000 until a connect has resolved it; after that it keeps the mode
	 * default of the last connect that did.
	 * A built provider belongs to one as_config. Registering it in two configs
	 * is not supported. The value must not exceed
	 * discovery.tend_refresh_deadline_ms with AS_DISCOVERY_EXECUTION_TEND, or
	 * discovery.refresh_timeout_ms with AS_DISCOVERY_EXECUTION_THREAD;
	 * otherwise aerospike_connect() fails with AEROSPIKE_ERR_PARAM. With the
	 * default tend deadline of 100 ms only a local resolver answers reliably in
	 * time.
	 * In thread mode with the default, an unresponsive resolver holds the first
	 * refresh of aerospike_connect(), and aerospike_close() while a refresh is
	 * in flight, for up to about 2000 ms.
	 * Default: 0 (mode default)
	 */
	uint32_t timeout_ms;

	/**
	 * Resolver addresses. Each query tries them in order, starting with the one
	 * that last answered in the same refresh; see as_discovery_dns_seed_provider().
	 * Each is a numeric IP address with an optional port: "ip[:port]", with an
	 * IPv6 address in brackets when a port is given ("[2001:db8::1]:53"). The port
	 * defaults to AS_DNS_DEFAULT_SERVER_PORT.
	 * When none is given, the system resolvers are read once when the provider is
	 * created: the nameserver entries of /etc/resolv.conf, or the DNS servers of
	 * the active network adapters on Windows.
	 * Default: NULL (system resolvers)
	 */
	const char* const* servers;

	/**
	 * Number of servers.
	 */
	uint32_t servers_size;
} as_dns_seed_provider_config;

/**
 * EC2 instance field returned as the seed address by the AWS EC2 seed provider.
 *
 * Default: AS_AWS_ADDRESS_PRIVATE_IP
 *
 * @ingroup discovery_api
 */
typedef enum as_aws_address_field_e {
	/**
	 * Primary private IPv4 address (privateIpAddress).
	 */
	AS_AWS_ADDRESS_PRIVATE_IP,

	/**
	 * Public IPv4 address (ipAddress).
	 */
	AS_AWS_ADDRESS_PUBLIC_IP,

	/**
	 * Private DNS name (privateDnsName). The client resolves it when it seeds.
	 */
	AS_AWS_ADDRESS_PRIVATE_DNS,

	/**
	 * Public DNS name (dnsName). The client resolves it when it seeds.
	 */
	AS_AWS_ADDRESS_PUBLIC_DNS
} as_aws_address_field;

/**
 * One EC2 DescribeInstances filter. An instance matches when it matches one of the values of
 * every filter.
 *
 * @ingroup discovery_api
 */
typedef struct as_aws_filter_s {
	/**
	 * Filter name, passed to EC2 as given: "tag:<key>" or any other EC2 filter name. Must not be
	 * empty, must not be "instance-state-name", which the provider sets to running, and must not
	 * repeat an earlier filter name (compared case-sensitively).
	 */
	const char* name;

	/**
	 * Filter values. Required: one or more non-empty values.
	 */
	const char* const* values;

	/**
	 * Number of values.
	 */
	uint32_t values_size;
} as_aws_filter;

/**
 * AWS credentials returned by an as_aws_credentials_hook. The fields are owned by the client
 * and read-only for the hook: set them only with as_aws_credentials_set(), which copies its
 * arguments and is the only allocator the client frees them with.
 *
 * @ingroup discovery_api
 */
typedef struct as_aws_credentials_s {
	/**
	 * AWS access key id. Letters and digits only.
	 */
	char* access_key_id;

	/**
	 * AWS secret access key. Visible ASCII characters only.
	 */
	char* secret_access_key;

	/**
	 * Session token of temporary credentials, or NULL. Visible ASCII characters only.
	 */
	char* session_token;

	/**
	 * Expiry in milliseconds since the epoch (UTC), or 0 when the credentials do not expire.
	 */
	uint64_t expiration_ms;
} as_aws_credentials;

/**
 * Source of AWS credentials that replaces the built-in credential chain of the AWS EC2 seed
 * provider, for example to wrap the application's own AWS SDK credentials provider (SSO,
 * credential_process, role_arn profiles, cross-account roles). The hook is present when any of
 * get, destroy or udata is set; a present hook requires get. See as_discovery_aws_seed_provider()
 * for the contract.
 *
 * @ingroup discovery_api
 */
typedef struct as_aws_credentials_hook_s {
	/**
	 * Fill credentials with as_aws_credentials_set() and return AEROSPIKE_OK, or return another
	 * status with a message in err. Runs on the discovery thread. timeout_ms is the time left of
	 * the refresh's timeout_ms (at least 1); the DescribeInstances requests share what is left
	 * after the hook returns. The message in err must not contain a secret.
	 */
	as_status (*get)(as_error* err, uint32_t timeout_ms, as_aws_credentials* credentials,
		void* udata);

	/**
	 * Release udata, or NULL. Called exactly once, possibly on the discovery thread, so it must
	 * not block or wait for another thread. For a provider built by
	 * as_discovery_aws_seed_provider(), when that provider is destroyed. For
	 * as_config_set_aws_seed_provider(), whose instances a sync aerospike_close() destroys and
	 * aerospike_connect() rebuilds with the same hook, when the registration ends and the last
	 * of its instances is destroyed, which can be after aerospike_destroy() returns.
	 */
	void (*destroy)(void* udata);

	/**
	 * Passed to get and destroy. A successful provider construction takes ownership of it.
	 */
	void* udata;
} as_aws_credentials_hook;

/**
 * Configuration of the built-in AWS EC2 seed provider. Initialize it with
 * as_aws_seed_provider_config_init(), then set region, filters and any other field. Every
 * string and array is copied when the provider is created; the caller keeps ownership of them
 * and may change or release them afterwards. The exception is credentials_hook.udata, which a
 * successful construction takes over.
 *
 * @ingroup discovery_api
 */
typedef struct as_aws_seed_provider_config_s {
	/**
	 * AWS region of the instances and of the default endpoint, such as "us-east-1". Required;
	 * must match [a-z0-9]+(-[a-z0-9]+)+.
	 */
	const char* region;

	/**
	 * DescribeInstances filters, sent in order. Required: one or more filters.
	 */
	const as_aws_filter* filters;

	/**
	 * Number of filters.
	 */
	uint32_t filters_size;

	/**
	 * Instance field returned as the seed address.
	 * Default: AS_AWS_ADDRESS_PRIVATE_IP
	 */
	as_aws_address_field address_field;

	/**
	 * Port set on every returned host. Must be > 0.
	 * Default: AS_AWS_DEFAULT_PORT
	 */
	uint16_t port;

	/**
	 * TLS name set on every returned host. NULL leaves the TLS name to be defaulted the same way
	 * as for configured seeds. Must not be empty.
	 * Default: NULL
	 */
	const char* tls_name;

	/**
	 * Total time in milliseconds of one refresh, across every connect, TLS handshake, write, read
	 * and page. Must be > 0, and must not exceed discovery.refresh_timeout_ms, otherwise
	 * aerospike_connect() fails with AEROSPIKE_ERR_PARAM.
	 * Default: AS_AWS_DEFAULT_TIMEOUT_MS
	 */
	uint32_t timeout_ms;

	/**
	 * EC2 endpoint URL, such as a VPC interface endpoint: "http" or "https", a host (an IPv6
	 * address in brackets), an optional port and path, and no query, fragment or userinfo.
	 * NULL uses the regional endpoint https://ec2.&lt;region&gt;.amazonaws.com, or
	 * https://ec2.&lt;region&gt;.amazonaws.com.cn for cn-* regions.
	 * Default: NULL
	 */
	const char* endpoint;

	/**
	 * PEM file of the certificate authorities trusted for HTTPS endpoints: EC2, STS and an https
	 * ECS full URI. A file that holds only a private CA, for example for an EC2 VPC endpoint,
	 * therefore also breaks web identity credentials unless it includes the public roots. When
	 * ca_file and ca_path are both NULL, the OpenSSL default verify paths are trusted, which
	 * honour the SSL_CERT_FILE and SSL_CERT_DIR environment variables. When neither variable is
	 * set and the default certificate file of the OpenSSL build does not exist, as happens with
	 * an OpenSSL bundled into a prebuilt package, the first existing system bundle among
	 * /etc/ssl/certs/ca-certificates.crt, /etc/pki/tls/certs/ca-bundle.crt,
	 * /etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem, /etc/ssl/ca-bundle.pem,
	 * /etc/ssl/cert.pem and /usr/local/etc/ssl/cert.pem is also trusted. On Windows the OpenSSL
	 * defaults are not the system certificate store, so set ca_file (or SSL_CERT_FILE) there.
	 * The file is loaded for any endpoint scheme. Must not be empty. A C client extension.
	 * Default: NULL
	 */
	const char* ca_file;

	/**
	 * Directory of hashed certificate authority files (see openssl rehash) trusted for HTTPS
	 * endpoints, with or instead of ca_file. Must not be empty. A C client extension.
	 * Default: NULL
	 */
	const char* ca_path;

	/**
	 * AWS access key id of static credentials, the first source of the credential chain. Set
	 * both access_key_id and secret_access_key or neither, and neither with credentials_hook.
	 * Letters and digits only.
	 * Default: NULL
	 */
	const char* access_key_id;

	/**
	 * AWS secret access key of static credentials; see access_key_id. Visible ASCII characters
	 * only. Never logged or put in a message.
	 * Default: NULL
	 */
	const char* secret_access_key;

	/**
	 * Session token of static temporary credentials, sent as x-amz-security-token. NULL or empty
	 * for none; otherwise only with access_key_id and secret_access_key, and visible ASCII
	 * characters only. Never logged or put in a message.
	 * Default: NULL
	 */
	const char* session_token;

	/**
	 * Credentials hook that replaces the credential chain. Cannot be combined with
	 * access_key_id, secret_access_key or session_token.
	 * Default: none (all members NULL)
	 */
	as_aws_credentials_hook credentials_hook;
} as_aws_seed_provider_config;

/**
 * An endpoint advertised by a server. All strings are read-only, owned by the
 * client and valid only for the duration of the call that receives them.
 *
 * @ingroup discovery_api
 */
typedef struct as_endpoint_s {
	/**
	 * Server node name.
	 */
	const char* node_name;

	/**
	 * TLS identity of the node. NULL when absent. Translation never changes it.
	 */
	const char* tls_name;

	/**
	 * Advertised host name or IP address.
	 */
	const char* host;

	/**
	 * Advertised port.
	 */
	uint16_t port;

	/**
	 * List from which the endpoint was advertised.
	 */
	as_endpoint_source source;
} as_endpoint;

/**
 * Read-only context supplied to a seed provider refresh callback. All fields are
 * owned by the client and valid only for the duration of the call.
 *
 * @ingroup discovery_api
 */
typedef struct as_seed_candidate_context_s {
	/**
	 * Configured cluster name. NULL when not configured.
	 */
	const char* cluster_name;

	/**
	 * Configured seeds (as_host elements).
	 */
	const as_vector* configured_seeds;

	/**
	 * Monotonic tend iteration. Zero at client initialization and incremented
	 * once per tend after it, whether or not the tend succeeded.
	 */
	uint64_t tend_iteration;
} as_seed_candidate_context;

/**
 * Client-owned output container for seed candidates. The client allocates it;
 * the provider adds hosts with as_seed_candidates_append(), which copies every
 * string. Hosts are in preference order: the first is tried first.
 *
 * @ingroup discovery_api
 */
typedef struct as_seed_candidates_s {
	/**
	 * Copied candidates (as_host elements).
	 */
	as_vector* hosts;
} as_seed_candidates;

/**
 * Versioned seed provider function table.
 *
 * Required: refresh, needs_periodic_refresh.
 * Optional (NULL): supports_deadline defaults to false, destroy to a no-op.
 *
 * The table is copied at registration and the client takes ownership of udata.
 * name is copied. A failed registration leaves udata owned by the caller.
 *
 * @ingroup discovery_api
 */
typedef struct as_seed_provider_s {
	/**
	 * Set to sizeof(as_seed_provider).
	 */
	uint32_t size;

	/**
	 * Set to AS_DISCOVERY_API_VERSION.
	 */
	uint32_t api_version;

	/**
	 * Stable, non-empty plugin name used in log and error messages.
	 */
	const char* name;

	/**
	 * Fill candidates with copied hosts using as_seed_candidates_append().
	 * Return AEROSPIKE_OK (an empty result is a valid answer) or an error set
	 * on err; on error the previous seeds are kept. A result with an empty
	 * host name, a host name over 255 bytes or port 0 is an error too, except
	 * for a configured seed returned as given. An error at
	 * initialization falls back to the configured seeds;
	 * aerospike_connect() fails with AEROSPIKE_ERR_SEED_DISCOVERY_FAILED only
	 * when none are configured. An empty result at initialization with no
	 * configured seed fails the same way, except for the built-in static
	 * provider. Later errors are logged and never stop tend.
	 *
	 * Context: a non-binding provider whose needs_periodic_refresh returns false
	 * runs once, at initialization, on the application thread that connects.
	 * In AS_DISCOVERY_EXECUTION_THREAD with a periodic provider, and for every
	 * binding provider, every call (including the initial one) runs on the
	 * client-owned discovery thread, and aerospike_connect() waits at most
	 * refresh_timeout_ms for the initial result. In AS_DISCOVERY_EXECUTION_TEND
	 * the initial call runs on the connecting thread and later calls on the
	 * tend thread, where it must return within tend_refresh_deadline_ms.
	 * A call on the connecting thread has no time limit: aerospike_connect()
	 * returns only after refresh does, and refresh_timeout_ms does not apply.
	 *
	 * Within one aerospike object no two refresh calls ever overlap, including
	 * across close, re-registration (same or different udata) and reconnect. A
	 * udata registered on several configs or aerospike objects is called by
	 * each client independently, so those calls can overlap.
	 *
	 * Close: aerospike_close() waits at most refresh_timeout_ms for an
	 * in-progress thread-mode refresh. A failed aerospike_connect() shares one
	 * budget with its initial wait: connect waits at most refresh_timeout_ms in
	 * total for provider calls, measured from the start of the initial call.
	 * After that they return, and the call finishes on the discovery thread.
	 *
	 * Reconnect: when a refresh left running by a previous connection of the
	 * same aerospike object has not returned, aerospike_connect() waits at most
	 * refresh_timeout_ms for it. This applies whichever provider is registered
	 * now, including one registered while the old call was still running. If
	 * the old call is still running, connect fails with AEROSPIKE_ERR_CLIENT,
	 * names the provider in the message and starts nothing.
	 */
	as_status (*refresh)(as_error* err, const as_seed_candidate_context* context,
		as_seed_candidates* candidates, void* udata);

	/**
	 * Return true if candidates can change and must be refreshed periodically.
	 * When false, no periodic work is scheduled, and no discovery thread is
	 * started unless the provider is a binding provider (which runs its single
	 * call there). Called synchronously once per connect on the application
	 * thread that connects the client, with no time limit, so it must return
	 * without blocking or waiting for another thread. A binding provider sets
	 * it in its factory and it must be pure C.
	 */
	bool (*needs_periodic_refresh)(void* udata);

	/**
	 * Return true if refresh does no I/O or bounds all I/O so that it returns
	 * within a caller-supplied deadline. Only such providers may use
	 * AS_DISCOVERY_EXECUTION_TEND. Called synchronously once per connect on the
	 * application thread that connects the client, with no time limit, so it
	 * must return without blocking or waiting for another thread. Optional.
	 */
	bool (*supports_deadline)(void* udata);

	/**
	 * Release udata: C's counterpart of close() in other clients' seed provider
	 * SPI. The client never frees plugin memory itself; this callback releases
	 * the plugin's own udata. Called exactly once per instance, after its last
	 * call has returned, when the instance ends. For a rebuilt instance it ends
	 * only that connection's instance:
	 * - at a sync aerospike_close();
	 * - at aerospike_destroy() or as_config_destroy();
	 * - on async aerospike_close() of a connected or an unconnected client;
	 * - on replacement whenever registration is unlocked: before the first
	 *   connect, after a failed connect, or after a sync aerospike_close().
	 *   While an instance is registered, registering a table directly with the
	 *   same non-NULL udata destroys nothing; an instance built by a factory
	 *   is always destroyed when it is replaced.
	 *
	 * After a sync aerospike_close(), aerospike_connect() builds a new instance
	 * of a provider set by a built-in setter (as_config_set_dns_seed_provider(),
	 * as_config_set_aws_seed_provider()), by the config file or by
	 * as_config_select_seed_provider(), with the same configuration or options.
	 * A rebuilt DNS provider reads the system resolvers again, and a rebuilt
	 * aws-tags provider loads its CA files and resolves its credentials again.
	 * as_config_set_seed_provider_factory() and as_config_set_binding_seed_provider()
	 * keep their factory, so aerospike_connect() calls it again and the provider
	 * is rebuilt too; the factory udata is released by the registration, not by
	 * an instance destroy.
	 * An instance registered directly, with as_config_set_seed_provider()
	 * (including one built by a low-level constructor such as
	 * as_discovery_dns_seed_provider()), cannot be rebuilt:
	 * aerospike_connect() fails with AEROSPIKE_ERR_PARAM until a provider is
	 * registered again.
	 *
	 * When a refresh is still running at that point, destroy runs on the
	 * discovery thread once it returns. So destroy may run on any client
	 * thread, and may run after aerospike_close(), aerospike_destroy() or
	 * as_config_destroy() has returned; none of them waits for it. A binding's
	 * destroy must therefore stay safe while its runtime shuts down.
	 *
	 * destroy is otherwise called synchronously by the thread that ends the
	 * registration (aerospike_destroy(), as_config_destroy(), a replacing
	 * setter, or aerospike_close()), so it must never block or wait for another
	 * thread, because that thread may be the caller. For Node.js this means
	 * releasing a thread-safe function or queueing work, never calling into JS
	 * and waiting. Optional.
	 */
	void (*destroy)(void* udata);

	/**
	 * Plugin state passed to every callback.
	 */
	void* udata;
} as_seed_provider;

/**
 * Versioned address translator function table.
 *
 * Required: translate.
 * Optional (NULL): on_cluster_view_changed and destroy default to no-ops.
 *
 * The table is copied at registration and the client takes ownership of udata.
 * name is copied. A failed registration leaves udata owned by the caller.
 *
 * @ingroup discovery_api
 */
typedef struct as_address_translator_s {
	/**
	 * Set to sizeof(as_address_translator).
	 */
	uint32_t size;

	/**
	 * Set to AS_DISCOVERY_API_VERSION.
	 */
	uint32_t api_version;

	/**
	 * Stable, non-empty plugin name used in log and error messages.
	 */
	const char* name;

	/**
	 * Translate an advertised endpoint. On a mapping, fill out with a copied
	 * transport host and port (as_host_copy_fields() with a NULL tls_name) and
	 * return true; the client owns and destroys out. Return false for a miss,
	 * leaving out untouched; the miss is handled by as_translation_config.on_miss.
	 * The TLS identity always remains endpoint->tls_name; any out->tls_name is
	 * ignored.
	 *
	 * Context: the tend thread or the application thread during cluster
	 * initialization. Must be synchronous, in-memory, perform no I/O and not
	 * block (target p99 below 1 ms).
	 */
	bool (*translate)(const as_endpoint* endpoint, as_host* out, void* udata);

	/**
	 * Notification that the cluster view changed. generation is a client-wide
	 * counter. Same context and restrictions as translate. Optional.
	 */
	void (*on_cluster_view_changed)(uint32_t generation, void* udata);

	/**
	 * Release udata: C's counterpart of close() in other clients' address
	 * translator SPI. Same timing and rules as as_seed_provider.destroy: called
	 * exactly once per instance, after the last translate or
	 * on_cluster_view_changed call has returned, and it must never block or
	 * wait for another thread. After a sync aerospike_close(),
	 * aerospike_connect() builds a new instance of a translator set by
	 * as_config_set_port_map_translator(), as_config_set_pass_through_translator(),
	 * as_config_set_address_translator_factory(), the config file or
	 * as_config_select_address_translator(); one registered with
	 * as_config_set_address_translator() must be registered again.
	 * Optional.
	 */
	void (*destroy)(void* udata);

	/**
	 * Plugin state passed to every callback.
	 */
	void* udata;
} as_address_translator;

/**
 * Seed provider factory registered under a name with as_config_register_seed_provider() or
 * as_config_register_binding_seed_provider(), or set without a name with
 * as_config_set_seed_provider_factory() or as_config_set_binding_seed_provider(), which call it
 * at once with an empty options map.
 * A named factory is called when the name is selected, from code with
 * as_config_select_seed_provider() or in the config file with
 * static.client.discovery.provider, on the thread that selects it or loads the file. A sync
 * aerospike_close() destroys the instance; aerospike_connect() then calls the factory again,
 * with the same options, on the thread that connects. A binding factory selected by the file
 * in tend mode is first called by aerospike_connect() in thread mode; see
 * as_config_register_binding_seed_provider().
 *
 * Fill provider, which the client zeroes before the call, with a function table as for
 * as_config_set_seed_provider(), and return AEROSPIKE_OK. The client validates and copies the
 * table, including name, and takes ownership of provider->udata. When the table is invalid the
 * client calls its destroy (if set) and the selection fails with "factory returned an invalid
 * provider". On any other status the factory has released everything it built, the client
 * calls nothing, and the selection fails with "factory failed: <err message>".
 *
 * Each call must return a new instance whose destroy releases its own udata (or a NULL udata);
 * it must never be the factory udata. An instance's destroy can run after the factory udata
 * was destroyed (see as_seed_provider.destroy), so an instance that shares state with the
 * factory udata or with other instances must hold its own reference to that state, for
 * example a reference count. Instances may share one udata pointer that way; the client still
 * destroys each instance once, also when a new instance with the same pointer replaces it.
 *
 * options is a client-owned map (an as_orderedmap) of the settings that select the factory,
 * valid only for the call. To keep it, take a reference with as_val_reserve() and release it
 * with as_val_destroy(). Iteration order is not part of the contract.
 *
 * From the config file, options holds every key of the block except provider and the built-in
 * sections, typed as the Java client's YAML parser (SnakeYAML) types them: as_nil, as_boolean,
 * as_integer, as_double, as_string, as_arraylist, or as_orderedmap with string or integer
 * keys. A timestamp, or an integer outside the int64 range, is an as_string. See "Option values"
 * in docs/yaml-config-discovery.md.
 *
 * @ingroup discovery_api
 */
typedef as_status (*as_seed_provider_factory)(as_error* err, const as_map* options,
	as_seed_provider* provider, void* udata);

/**
 * Address translator factory registered under a name with
 * as_config_register_address_translator(), or set without a name with
 * as_config_set_address_translator_factory(). Selected from code with
 * as_config_select_address_translator() or in the config file with
 * static.client.translation.provider. Same contract as as_seed_provider_factory, with
 * "factory returned an invalid translator" for an invalid table.
 *
 * @ingroup discovery_api
 */
typedef as_status (*as_address_translator_factory)(as_error* err, const as_map* options,
	as_address_translator* translator, void* udata);

struct as_seed_inflight_s;
struct as_plugin_registry_s;
struct as_plugin_recipe_s;

/**
 * Seed discovery configuration owned by as_config. Register a provider with
 * as_config_set_seed_provider(), as_config_set_seed_provider_factory() or
 * as_config_set_binding_seed_provider(); when none is registered the static
 * configured-seed provider is used.
 *
 * Adding this structure changes the size of the public by-value as_config and
 * aerospike structures, so applications must be recompiled.
 *
 * @ingroup discovery_api
 */
typedef struct as_discovery_config_s {
	/**
	 * Registered provider. Do not set directly.
	 */
	as_seed_provider provider;

	/**
	 * Default: AS_SEED_MERGE
	 */
	as_seed_merge_policy merge_policy;

	/**
	 * Default: AS_DISCOVERY_EXECUTION_THREAD
	 */
	as_discovery_execution_mode execution_mode;

	/**
	 * Periodic refresh interval in milliseconds. When the provider needs
	 * periodic refresh it must be at least as_config.tender_interval, otherwise
	 * aerospike_connect() fails with AEROSPIKE_ERR_PARAM. In
	 * AS_DISCOVERY_EXECUTION_TEND the provider is refreshed every
	 * refresh_interval_ms / tender_interval tends.
	 * Default: 30000
	 */
	uint32_t refresh_interval_ms;

	/**
	 * Bound on one refresh in AS_DISCOVERY_EXECUTION_THREAD, in milliseconds:
	 * the longest aerospike_connect() waits for the initial refresh before it
	 * continues with the configured seeds. A refresh that takes longer is
	 * logged. Must be > 0 when a discovery thread runs: for a provider that
	 * needs periodic refresh in AS_DISCOVERY_EXECUTION_THREAD, and for every
	 * binding provider. With the built-in DNS or AWS EC2 seed provider it must be
	 * >= that provider's timeout_ms. It does not bound a call on the connecting
	 * thread, such as the single call to a non-periodic, non-binding provider.
	 * Default: 10000
	 */
	uint32_t refresh_timeout_ms;

	/**
	 * Deadline for one refresh in AS_DISCOVERY_EXECUTION_TEND, in milliseconds.
	 * Must be > 0 and <= as_config.tender_interval / 2 for a provider that needs
	 * periodic refresh.
	 * Default: 100
	 */
	uint32_t tend_refresh_deadline_ms;

	/**
	 * True when a provider is registered. Do not set directly.
	 */
	bool provider_registered;

	/**
	 * True after aerospike_close() destroyed a provider that aerospike_connect()
	 * cannot build again: an instance registered directly, released by a sync
	 * close, or any provider, released by the close of an unconnected async
	 * client. aerospike_connect() fails until a provider is registered again.
	 * Do not set directly.
	 */
	bool provider_released;

	/**
	 * True when the registered provider is a binding seed callback, set by
	 * as_config_set_binding_seed_provider() or selected by name from a factory
	 * registered with as_config_register_binding_seed_provider(), from code or
	 * the config file. Restricted to AS_DISCOVERY_EXECUTION_THREAD. False while
	 * no instance is built: after a sync aerospike_close(), or after the config
	 * file selected the name in tend mode. Do not set directly.
	 */
	bool binding_provider;

	/**
	 * True while a cluster created from this config is active. Provider and
	 * translator registration is rejected while set. Do not set directly.
	 */
	bool registration_locked;

	/**
	 * Tracks a discovery-thread refresh that can outlive the connection that
	 * started it. Created by the first connect that starts a discovery thread
	 * and released by as_config_destroy(). Do not set directly.
	 */
	struct as_seed_inflight_s* inflight;

	/**
	 * @private
	 * Seed provider factories registered with as_config_register_seed_provider() or
	 * as_config_register_binding_seed_provider(). Released by as_config_destroy(). Do not set
	 * directly.
	 */
	struct as_plugin_registry_s* registry;

	/**
	 * @private
	 * How aerospike_connect() builds the provider again after a sync aerospike_close() released
	 * it, or builds a binding provider the config file selected in tend mode: set by the
	 * built-in setters, the config file and as_config_select_seed_provider(),
	 * NULL for a provider registered as an instance. Do not set directly.
	 */
	struct as_plugin_recipe_s* recipe;
} as_discovery_config;

/**
 * Address translation configuration owned by as_config. Register a translator
 * with as_config_set_address_translator(); when none is registered the static
 * map over as_config.ip_map is used; while one is registered ip_map is ignored.
 *
 * @ingroup discovery_api
 */
typedef struct as_translation_config_s {
	/**
	 * Registered translator. Do not set directly.
	 */
	as_address_translator provider;

	/**
	 * Default: AS_TRANSLATION_PASS_THROUGH
	 */
	as_translation_miss_policy on_miss;

	/**
	 * True when a translator is registered. Do not set directly.
	 */
	bool provider_registered;

	/**
	 * True after aerospike_close() destroyed a translator that aerospike_connect()
	 * cannot build again: an instance registered directly, released by a sync
	 * close, or any translator, released by the close of an unconnected async
	 * client. aerospike_connect() fails until a translator is registered again.
	 * Do not set directly.
	 */
	bool provider_released;

	/**
	 * @private
	 * ip_map entries allocated by the config file; as_config_destroy() frees them. Do not set
	 * directly.
	 */
	struct as_addr_map_s* file_ip_map;

	/**
	 * @private
	 * Number of file_ip_map entries.
	 */
	uint32_t file_ip_map_size;

	/**
	 * @private
	 * Address translator factories registered with as_config_register_address_translator().
	 * Released by as_config_destroy(). Do not set directly.
	 */
	struct as_plugin_registry_s* registry;

	/**
	 * @private
	 * How aerospike_connect() builds the translator again after a sync aerospike_close()
	 * released it: set by the built-in setters, the config file and
	 * as_config_select_address_translator(), NULL for a translator registered as an instance.
	 * Do not set directly.
	 */
	struct as_plugin_recipe_s* recipe;
} as_translation_config;

/**
 * Input for one conformance translate row.
 *
 * @ingroup discovery_api
 */
typedef struct as_conformance_translation_s {
	/**
	 * Built-in translator to evaluate.
	 */
	as_translator_kind kind;

	/**
	 * Miss policy applied when the translator has no mapping.
	 */
	as_translation_miss_policy on_miss;

	/**
	 * Translator map entries. For AS_TRANSLATOR_STATIC_MAP: host to host,
	 * which is also the default translator built over as_config.ip_map.
	 * For AS_TRANSLATOR_PORT_MAP: orig is an advertised host:port or a node
	 * name and alt is the host:port to connect to (see
	 * as_discovery_port_map_translator()). Ignored for
	 * AS_TRANSLATOR_PASS_THROUGH.
	 */
	const struct as_addr_map_s* map;

	/**
	 * Number of map entries.
	 */
	uint32_t map_size;
} as_conformance_translation;

/**
 * Result of one conformance collision row (see as_discovery_conformance_collision()).
 * Every string and array is owned by the client; release them with
 * as_conformance_collisions_destroy().
 *
 * @ingroup discovery_api
 */
typedef struct as_conformance_collisions_s {
	/**
	 * Node names of the peers that become nodes, in input order.
	 */
	char** nodes;

	/**
	 * Number of nodes.
	 */
	uint32_t nodes_size;

	/**
	 * One AEROSPIKE_ERR_TRANSLATION_COLLISION message per colliding peer, in input order.
	 */
	char** errors;

	/**
	 * Number of errors.
	 */
	uint32_t errors_size;
} as_conformance_collisions;

//---------------------------------
// Functions
//---------------------------------

/**
 * Initialize a client-owned candidate container.
 *
 * @ingroup discovery_api
 */
AS_EXTERN bool
as_seed_candidates_init(as_seed_candidates* candidates, uint32_t capacity);

/**
 * Release a candidate container and every copied host in it.
 *
 * @ingroup discovery_api
 */
AS_EXTERN void
as_seed_candidates_destroy(as_seed_candidates* candidates);

/**
 * Append a copy of name and, if not NULL, tls_name. An empty tls_name is the
 * same as NULL. The caller keeps ownership of its strings. Returns false on
 * invalid arguments or allocation failure.
 *
 * @ingroup discovery_api
 */
AS_EXTERN bool
as_seed_candidates_append(as_seed_candidates* candidates, const char* name,
	const char* tls_name, uint16_t port);

/**
 * Fill provider with the default static seed provider: refresh copies the
 * configured seeds in order, needs_periodic_refresh is false, supports_deadline
 * is true, and it has no state and no destroy callback.
 *
 * @ingroup discovery_api
 */
AS_EXTERN void
as_discovery_static_seed_provider(as_seed_provider* provider);

/**
 * Copy the configured seeds from context into candidates, in order.
 *
 * @ingroup discovery_api
 */
AS_EXTERN as_status
as_discovery_static_seed_refresh(as_error* err, const as_seed_candidate_context* context,
	as_seed_candidates* candidates);

/**
 * Translate through an exact, case-sensitive, host-only static map; this is the
 * legacy as_config.ip_map rule. On a mapping, out receives a copied host, the
 * endpoint port and a NULL tls_name, and true is returned. A false result is a
 * miss and leaves out untouched.
 *
 * @ingroup discovery_api
 */
AS_EXTERN bool
as_discovery_static_map_translate(const struct as_addr_map_s* entries, uint32_t size,
	const as_endpoint* endpoint, as_host* out);

/**
 * Fill translator with the built-in port-map translator named "port-map".
 *
 * Each entry maps orig to alt. orig is an advertised host:port, or, when it
 * contains no ':', a node name. alt is the host:port to connect to. IPv6 hosts
 * must be written in brackets in both ([2001:db8::1]:3000). Ports are decimal
 * and in the range 1 to 65535. A lookup tries the advertised host:port first
 * (exact, case-sensitive host) and the advertised node name second. The mapped
 * endpoint keeps the advertised TLS name.
 *
 * The entries are validated and copied once; later changes to them have no
 * effect. Null or empty keys or values, empty hosts, a missing or invalid port,
 * an unbracketed IPv6 host and duplicate keys return AEROSPIKE_ERR_PARAM with a
 * message naming the entry; translator is then left untouched.
 *
 * On success the caller owns translator->udata until it is registered with
 * as_config_set_address_translator(), which then takes ownership; release an
 * unregistered table with translator->destroy(translator->udata). Most callers
 * should use as_config_set_port_map_translator().
 * @ingroup discovery_api
 */
AS_EXTERN as_status
as_discovery_port_map_translator(as_error* err, const struct as_addr_map_s* entries,
	uint32_t size, as_address_translator* translator);

/**
 * Fill translator with the built-in pass-through translator named
 * "pass-through". It returns the advertised host and port as a mapping, so it
 * succeeds even when as_translation_config.on_miss is AS_TRANSLATION_STRICT.
 * It has no state and no destroy callback.
 * @ingroup discovery_api
 */
AS_EXTERN void
as_discovery_pass_through_translator(as_address_translator* translator);

/**
 * Initialize a DNS seed provider configuration with its defaults: no names,
 * AS_DNS_RECORD_A, AS_DNS_DEFAULT_PORT, no TLS name, timeout_ms 0 and the
 * system resolvers. A timeout_ms of 0 selects the mode default: 2000 in thread
 * mode, 80 in tend mode. In thread mode an unresponsive resolver then holds the
 * first refresh, and aerospike_close() while a refresh is in flight, for up to
 * about 2000 ms.
 *
 * @ingroup discovery_api
 */
AS_EXTERN void
as_dns_seed_provider_config_init(as_dns_seed_provider_config* config);

/**
 * Fill provider with the built-in DNS seed provider named "dns", which resolves
 * the configured names on every refresh.
 *
 * Every returned host is a numeric IPv4 or IPv6 address, never a host name, so
 * the client does no further name resolution when it seeds from the result.
 * Queries use classic DNS over UDP, retried over TCP when an answer is
 * truncated; the system resolver library and getaddrinfo() are not used.
 * Each query asks every resolver at most once, in order, except that within one
 * refresh the resolver that last answered (with records, an empty answer or
 * NXDOMAIN) is asked first; every refresh starts with the first resolver. As in
 * the Java client, each exchange gets 1/(2 * resolvers) of the time left when
 * the query starts, at least 1 ms, and a TCP retry of a truncated answer gets
 * the same share again, so a silent resolver delays a query by one share. No
 * query starts with less than 1 ms left. When every resolver is silent, one A
 * and AAAA lookup uses up to 3/4 of the time left, so names and SRV targets
 * after the first few get no query and fail with a timeout. All I/O of one
 * refresh is bounded by timeout_ms. An answer with more than 32 CNAME records
 * is treated as malformed. Hosts are deduplicated by address and port, keeping
 * the first occurrence, and returned in the same order for the same DNS answers.
 *
 * needs_periodic_refresh and supports_deadline return true. The provider
 * creates no thread; it runs in the context selected by
 * discovery.execution_mode. timeout_ms must not exceed
 * discovery.tend_refresh_deadline_ms in AS_DISCOVERY_EXECUTION_TEND, or
 * discovery.refresh_timeout_ms in AS_DISCOVERY_EXECUTION_THREAD.
 *
 * When some names resolve, their hosts are returned and each failed name is
 * logged at warning level. When no name yields a host (NXDOMAIN, SERVFAIL,
 * REFUSED, timeout, an empty or malformed answer, or no resolvable SRV target),
 * refresh returns AEROSPIKE_ERR_CLIENT naming each name and its failure, and
 * the client keeps its previous seeds.
 *
 * The configuration is validated and copied, and the system resolvers are read,
 * once per provider; later changes to the configuration or to the system
 * resolvers have no effect on it. An invalid value returns AEROSPIKE_ERR_PARAM
 * with a message naming it, as does finding no usable system resolver when
 * servers is empty; provider is then left untouched.
 *
 * On success the caller owns provider->udata until it is registered with
 * as_config_set_seed_provider(), which then takes ownership; release an
 * unregistered table with provider->destroy(provider->udata). A table
 * registered this way is a direct instance: a sync aerospike_close() destroys
 * it and it is not rebuilt. Most callers should use
 * as_config_set_dns_seed_provider(), whose provider aerospike_connect() builds
 * again after a sync close, reading the system resolvers again.
 *
 * @ingroup discovery_api
 */
AS_EXTERN as_status
as_discovery_dns_seed_provider(as_error* err, const as_dns_seed_provider_config* config,
	as_seed_provider* provider);

/**
 * Initialize an AWS EC2 seed provider configuration with its defaults: no region, filters or
 * credentials, AS_AWS_ADDRESS_PRIVATE_IP, AS_AWS_DEFAULT_PORT, no TLS name,
 * AS_AWS_DEFAULT_TIMEOUT_MS, the regional endpoint and the OpenSSL default trust.
 *
 * @ingroup discovery_api
 */
AS_EXTERN void
as_aws_seed_provider_config_init(as_aws_seed_provider_config* config);

/**
 * Fill provider with the built-in AWS EC2 seed provider named "aws-tags", which lists the
 * running EC2 instances matching the configured filters, usually a tag, and returns one seed
 * host per instance. Use it for a self-managed Aerospike cluster on EC2 whose nodes carry a
 * known tag. It sees only the instances of the credentials' own account and region, so it is
 * for self-managed clusters on EC2, not Aerospike Cloud.
 *
 * Each refresh sends one SigV4-signed EC2 Query API DescribeInstances request (API version
 * 2016-11-15) with the filters in order plus instance-state-name=running, and follows NextToken
 * pagination. It returns one host per instance with a non-empty address_field, with port and
 * tls_name, sorted by address and deduplicated. Instances without that field, or whose value is
 * longer than 255 bytes or contains whitespace or control characters, are skipped and counted
 * at debug level. An empty result is a success; at initialization with no configured seed,
 * aerospike_connect() then fails with AEROSPIKE_ERR_SEED_DISCOVERY_FAILED. Any failed page, HTTP
 * error, timeout, response whose root element is not DescribeInstancesResponse or allocation
 * failure fails the refresh with AEROSPIKE_ERR_CLIENT and a message that starts with
 * "AWS EC2 seed provider: " and includes the AWS error code and request id when EC2 returns
 * them; the client then keeps its previous seeds. Seeds returned by a seed provider are used as
 * returned, unless one equals a configured seed by name and port, so rewriting provider seeds
 * needs an address translator. The secret access key, the session token and request
 * signatures are never logged or put in a message.
 *
 * Minimum IAM policy of the credentials:
 * @code
 * {
 *   "Version": "2012-10-17",
 *   "Statement": [
 *     {"Effect": "Allow", "Action": ["ec2:DescribeInstances"], "Resource": "*"}
 *   ]
 * }
 * @endcode
 *
 * Credentials: credentials_hook, when set, replaces the credential chain. Otherwise the first
 * source found, in this order, is used:
 * - access_key_id, secret_access_key and session_token of the configuration;
 * - the environment variables AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN;
 * - the static keys (aws_access_key_id, aws_secret_access_key, aws_session_token) of profile
 *   AWS_PROFILE (default "default") in the shared credentials file AWS_SHARED_CREDENTIALS_FILE
 *   (a leading "~/" is expanded) or &lt;home&gt;/.aws/credentials; a missing, unreadable or
 *   non-regular file, or a profile without both keys, is skipped;
 * - EKS web identity, when AWS_WEB_IDENTITY_TOKEN_FILE and AWS_ROLE_ARN are set: STS
 *   AssumeRoleWithWebIdentity on https://sts.&lt;region&gt;.amazonaws.com (.com.cn for cn-*
 *   regions), with RoleSessionName AWS_ROLE_SESSION_NAME or "aerospike-client-<epoch ms>";
 * - ECS container credentials, when AWS_CONTAINER_CREDENTIALS_RELATIVE_URI (appended to
 *   http://169.254.170.2; it must start with "/") or AWS_CONTAINER_CREDENTIALS_FULL_URI is
 *   set, sending AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE's contents, else
 *   AWS_CONTAINER_AUTHORIZATION_TOKEN, as the authorization header;
 * - the EC2 instance profile through IMDSv2 on http://169.254.169.254 (a session token, the
 *   role name, then the role credentials), unless AWS_EC2_METADATA_DISABLED is "true" (any
 *   case).
 *
 * The home directory is HOME, or the passwd entry of the process user when HOME is unset or
 * empty (POSIX), or USERPROFILE (Windows). The environment variables and the home directory are
 * read once, when the provider is created, and only when neither static keys nor a hook are
 * configured; later changes have no effect. Token files are read at each load and the shared
 * credentials file once; credential files must be regular files of at most 1 MiB. Tokens and
 * IMDS responses are trimmed. Access key ids must be letters and digits, secret access keys and
 * tokens visible ASCII characters (the ECS authorization token may also contain spaces, as in
 * "Bearer <token>"), and the IMDS role name IAM role-name characters, otherwise the load fails.
 * A section header of the shared credentials file may be followed by a '#' or ';' comment. SSO,
 * credential_process, role_arn profiles and cross-account roles are not in the chain; use the
 * hook, which may wrap the application's own AWS SDK credentials provider.
 *
 * The chain resolves at the first refresh and later refreshes reuse the source that answered;
 * a failed resolution is retried at the next refresh. The source is logged once at info level
 * as "AWS EC2 seed provider credentials from <label>" (config, environment, profile,
 * web-identity, ecs, imds or hook); no key, token or role name is logged. STS, ECS and IMDS
 * credentials must carry an Expiration. Credentials are cached and reloaded on the refreshing
 * thread, never on a timer, when they are within five minutes of their expiry; when a reload
 * fails while they are still unexpired, a warning is logged and they are used until they
 * expire. Credentials without an expiry (config, environment, profile, or a hook result with
 * expiration_ms 0) are used for the life of the provider.
 *
 * Credentials hook: get runs on the discovery thread with timeout_ms, the time left of
 * timeout_ms for this refresh (at least 1), which DescribeInstances then shares; it should
 * return well within it, and a binding uses it to bound its wait on its own runtime. get fills
 * credentials only with as_aws_credentials_set(): the fields are owned by the client and freed
 * with its allocator, so strings assigned by the hook would be freed by another allocator. It
 * may call as_aws_credentials_set() more than once; the last value wins. An error is returned as
 * a status other than AEROSPIKE_OK with a message in err, a local error the provider resets
 * before the call; the refresh fails with "AWS EC2 seed provider: credentials hook failed:
 * <message>" (known secrets redacted), so the message must not contain a secret. A get that
 * returns after the time is up fails the refresh with "credentials hook timed out after
 * <timeout_ms>ms", but a successful result is still cached for the next refresh. A hook that
 * rotates keys must set an expiry: without one, get is not called again. A get that never
 * returns blocks the discovery thread; aerospike_close() then waits at most
 * discovery.refresh_timeout_ms. destroy, when set, runs exactly once when the provider is
 * destroyed, possibly on the discovery thread when a refresh is still running, so it follows
 * the as_seed_provider destroy rules: it must not block or wait for another thread. A
 * successful construction takes ownership of udata, so one config's hook must construct one
 * provider only (destroy would otherwise run twice); a failed construction leaves udata with the
 * caller.
 *
 * Threads and timeouts: a cold EC2 call takes several hundred milliseconds, more than a tend
 * can give, so the provider is thread-only: needs_periodic_refresh returns true and
 * supports_deadline false. With AS_DISCOVERY_EXECUTION_TEND,
 * as_config_set_aws_seed_provider() and aerospike_connect() fail with AEROSPIKE_ERR_PARAM, the
 * latter before any request. timeout_ms bounds every connect, TLS handshake, write, read and
 * page of one refresh and must not exceed discovery.refresh_timeout_ms; aerospike_connect()
 * fails with AEROSPIKE_ERR_PARAM otherwise. The endpoint host name is resolved with the system
 * resolver (getaddrinfo()), which timeout_ms cannot bound; every resolved address is tried in
 * order within the same timeout_ms, so an address that never answers uses up the time left for
 * the next ones. The provider creates no thread, timer or pooled connection: each request uses
 * a new connection that is closed when the response is read. No HTTP proxy is used and
 * redirects are not followed.
 *
 * HTTPS: TLS 1.2 or later with SNI, the peer certificate verified against ca_file and ca_path
 * when either is set, otherwise against the OpenSSL default verify paths (and SSL_CERT_FILE or
 * SSL_CERT_DIR) plus, when those find no certificate file, the first existing system CA bundle
 * (see as_aws_seed_provider_config.ca_file), and the endpoint host matched against its subject
 * alternative names. On Windows the OpenSSL defaults are not the system certificate store; set
 * ca_file there. The TLS context is created, ca_file and ca_path loaded, and SIGPIPE set to
 * SIG_IGN process-wide when it still has the default handler (as cluster TLS does, because
 * OpenSSL can raise it while writing) for any endpoint scheme, including http.
 *
 * The provider keeps state across refreshes, so a provider value belongs to exactly one
 * registration: register it with one config only.
 *
 * The configuration is validated and copied, the endpoint parsed and the TLS context created
 * once; later changes to the configuration have no effect. An invalid value returns
 * AEROSPIKE_ERR_PARAM with a message naming it, an unreadable ca_file or ca_path
 * AEROSPIKE_ERR_TLS_ERROR, and an allocation failure AEROSPIKE_ERR_CLIENT; provider is then
 * left untouched. The credential messages are, checked in this order:
 * "Invalid AWS EC2 seed provider credentials: access_key_id is empty" (a secret without a key),
 * "...: secret_access_key is empty" (a key without a secret),
 * "...: session_token requires access_key_id and secret_access_key",
 * "...: static keys and credentials_hook cannot both be set",
 * "Invalid AWS EC2 seed provider credentials_hook: get is required", then the character checks
 * of access_key_id, secret_access_key and session_token.
 *
 * On success the caller owns provider->udata until it is registered with
 * as_config_set_seed_provider(), which then takes ownership; release an unregistered table with
 * provider->destroy(provider->udata), which also runs the hook destroy. On failure the caller
 * keeps credentials_hook.udata. A table registered this way is a direct instance: a sync
 * aerospike_close() destroys it, with its hook, and it is not rebuilt. Most callers should use
 * as_config_set_aws_seed_provider(), which is.
 *
 * @ingroup discovery_api
 */
AS_EXTERN as_status
as_discovery_aws_seed_provider(as_error* err, const as_aws_seed_provider_config* config,
	as_seed_provider* provider);

/**
 * Set the credentials a credentials hook returns. access_key_id (letters and digits) and
 * secret_access_key (visible ASCII characters) are required; session_token may be NULL or
 * empty for none, otherwise visible ASCII characters. expiration_ms is the expiry in
 * milliseconds since the epoch, or 0 for none. Every string is copied, and any value set
 * before is cleansed and released, so the hook may call this more than once.
 *
 * Returns false on invalid input or allocation failure, leaving the earlier value unchanged.
 *
 * @ingroup discovery_api
 */
AS_EXTERN bool
as_aws_credentials_set(as_aws_credentials* credentials, const char* access_key_id,
	const char* secret_access_key, const char* session_token, uint64_t expiration_ms);

/**
 * Complete one translation: apply the miss policy, validate the mapping and
 * produce the effective endpoint. This is the single implementation shared by
 * the cluster and the conformance entry point.
 *
 * If mapped is true, mapped_host holds the translator output; it is always
 * consumed (destroyed) by this call, and any tls_name in it is ignored. If
 * mapped is false it is a miss: AS_TRANSLATION_PASS_THROUGH uses the advertised
 * host and port, AS_TRANSLATION_STRICT returns AEROSPIKE_ERR_TRANSLATION_MISS
 * naming translator_name, the node, the advertised host:port and the source
 * list. The cluster rejects a seed under strict when every address it
 * advertises misses.
 *
 * On AEROSPIKE_OK, out receives a copy of the effective host and port with a
 * copy of endpoint->tls_name; the caller destroys it with as_host_destroy().
 * An invalid mapped host or port (empty, over-long, port zero) returns
 * AEROSPIKE_ERR_CLIENT.
 * @ingroup discovery_api
 */
AS_EXTERN as_status
as_discovery_complete_translation(as_error* err, const char* translator_name,
	as_translation_miss_policy on_miss, const as_endpoint* endpoint, bool mapped,
	as_host* mapped_host, as_host* out);

/**
 * Merge static and discovered hosts per policy into output, which must be
 * initialized by the caller and receives copies. init is true for the result
 * obtained at client initialization and false for later refreshes. Duplicates
 * (same name and port) are removed, keeping the first occurrence. An empty
 * output after initialization is published as an empty seed list.
 *
 * @ingroup discovery_api
 */
AS_EXTERN bool
as_discovery_merge_hosts(as_seed_merge_policy policy, bool init, const as_vector* static_hosts,
	const as_vector* discovery_hosts, as_seed_candidates* output);

/**
 * Conformance entry point for one translate row, evaluated against the C
 * built-ins without a cluster. On AEROSPIKE_OK, out receives the copied
 * effective endpoint the client would connect to: the translated or (on a
 * pass-through miss) advertised host and port, with the endpoint tls_name. The
 * caller destroys out with as_host_destroy().
 *
 * Returns AEROSPIKE_ERR_TRANSLATION_MISS for a strict miss and
 * AEROSPIKE_ERR_PARAM for invalid input, including an invalid port-map entry.
 * AEROSPIKE_ERR_UNSUPPORTED_FEATURE is reserved for translator kinds the build
 * does not implement.
 *
 * @ingroup discovery_api
 */
AS_EXTERN as_status
as_discovery_conformance_translate(as_error* err, const as_conformance_translation* translation,
	const as_endpoint* endpoint, as_host* out);

/**
 * Conformance entry point for one merge row. results[0] is the discovery result
 * at initialization and each later entry is a periodic refresh; a NULL entry is
 * a failed refresh. snapshots must have results_size elements; on AEROSPIKE_OK
 * each is initialized with the seed snapshot published after the corresponding
 * result, and the caller destroys each with as_seed_candidates_destroy(). A
 * failed refresh keeps the previous snapshot. On error no snapshot is left
 * allocated.
 *
 * @ingroup discovery_api
 */
AS_EXTERN as_status
as_discovery_conformance_merge(as_error* err, as_seed_merge_policy policy,
	const as_vector* static_hosts, const as_vector* const* results, uint32_t results_size,
	as_seed_candidates* snapshots);

/**
 * Conformance entry point for one collision row: peers is the ordered list of
 * endpoints advertised in one peers reply, each translated as by
 * as_discovery_conformance_translate() and then checked by the same collision
 * code and message the cluster uses when it parses a peers reply. Consecutive
 * endpoints with the same node_name are the hosts of one peer, in order, and
 * share its tls_name.
 *
 * A translated host and port that another peer also has is shared: hostnames
 * compare case-insensitively and nothing is resolved. Every shared host of the
 * reply is found before any peer is checked. A shared host is never used, so a peer
 * that still has a host of its own becomes a node, and a peer whose every host
 * is shared collides and does not. Each colliding peer is reported once, with
 * an AEROSPIKE_ERR_TRANSLATION_COLLISION message naming the peer, its shared
 * hosts as it advertised them after translation with the peer that owns each
 * (the first three, then how many more) and the translator. A strict miss
 * drops only that host, and a peer left without hosts is neither a node nor in
 * a collision. Every peer is a newcomer: collisions with the refreshing node,
 * live nodes and nodes validated earlier in a tend, and hosts that answer as
 * another node after connect, are not modeled.
 *
 * On AEROSPIKE_OK, out receives copies of the node names and messages; release
 * them with as_conformance_collisions_destroy(). On error out is zeroed and
 * nothing is left allocated.
 *
 * Returns AEROSPIKE_ERR_PARAM for invalid input: NULL arguments, no peers, an
 * endpoint without a node name or host, a node name repeated after another
 * peer, two TLS names or a host and port repeated (hostnames compared
 * case-insensitively) within one peer, endpoints from both the standard and
 * alternate lists, or an invalid translation (including an invalid port-map
 * entry). Returns AEROSPIKE_ERR_CLIENT on allocation failure.
 *
 * @ingroup discovery_api
 */
AS_EXTERN as_status
as_discovery_conformance_collision(as_error* err, const as_conformance_translation* translation,
	const as_endpoint* peers, uint32_t peers_size, as_conformance_collisions* out);

/**
 * Release the strings and arrays of a conformance collision result and zero it.
 * A zeroed result is accepted.
 *
 * @ingroup discovery_api
 */
AS_EXTERN void
as_conformance_collisions_destroy(as_conformance_collisions* out);

#ifdef __cplusplus
} // end extern "C"
#endif
