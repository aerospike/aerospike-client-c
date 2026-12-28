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

#include <aerospike/as_error.h>
#include <aerospike/as_discovery.h>
#include <aerospike/as_host.h>
#include <aerospike/as_policy.h>
#include <aerospike/as_password.h>
#include <aerospike/as_vector.h>

#ifdef __cplusplus
extern "C" {
#endif

//---------------------------------
// Macros
//---------------------------------

#ifdef __linux__
/**
 * Default path to the user UDF files.
 */
#define AS_CONFIG_LUA_USER_PATH "/opt/aerospike/client/usr/udf/lua"
#endif

#if defined(__APPLE__) || defined(__FreeBSD__)
#define AS_CONFIG_LUA_USER_PATH "/usr/local/aerospike/client/usr/udf/lua"
#endif

#if defined(_MSC_VER)
#define AS_CONFIG_LUA_USER_PATH "C:/aerospike/client/usr/udf/lua"
#endif

/**
 * The size of path strings
 */
#define AS_CONFIG_PATH_MAX_SIZE 256

/**
 * The maximum string length of path strings
 */
#define AS_CONFIG_PATH_MAX_LEN 	(AS_CONFIG_PATH_MAX_SIZE - 1)

/**
 * Max clear text password size.
 */
#define AS_PASSWORD_SIZE 64

/**
 * Minimum tend interval in milliseconds.
 */
#define AS_TEND_INTERVAL_MIN 250

/**
 * Idle time in seconds after which a pooled connection above the minimum connection count is
 * trimmed when max_socket_idle is 0.
 */
#define AS_CLUSTER_IDLE_TRIM_DEFAULT_SEC 55

/**
 * Number of tend iterations between connection balancing runs, which trim idle connections.
 * In libevent single-thread mode async connections are balanced instead by a fixed 30 second
 * timer in each event loop registered with as_event_loop_register_aerospike().
 */
#define AS_CLUSTER_BALANCE_TENDS 30

/**
 * Default interval in milliseconds between dynamic configuration check for file modifications.
 */
#define AS_CONFIG_PROVIDER_INTERVAL_DEFAULT 5000

//---------------------------------
// Types
//---------------------------------

/**
 * IP translation table.
 *
 * @relates as_config
 */
typedef struct as_addr_map_s {
	
	/**
	 * Original hostname or IP address in string format.
	 */
    char* orig;
	
	/**
	 * Use this IP address instead.
	 */
    char* alt;
	
} as_addr_map;

/**
 * Authentication mode.
 *
 * In FIPS 140-3 mode the client never runs bcrypt. The client is in FIPS 140-3 mode when OpenSSL
 * requires FIPS. If no FIPS provider is loaded, the client still runs in FIPS 140-3 mode and logs
 * a warning once per process. FIPS 140-3 mode is checked once, in aerospike_connect().
 *
 * @relates as_config
 */
typedef enum as_auth_mode_e {
	/**
	 * Use internal authentication when user/password defined. Hashed password is stored
	 * on the server. Do not send clear password. This is the default.
	 *
	 * Not allowed in FIPS 140-3 mode, because the client hashes the password with bcrypt.
	 * aerospike_connect() returns AEROSPIKE_SECURITY_SCHEME_NOT_SUPPORTED when a user is set.
	 */
	AS_AUTH_INTERNAL,

	/**
	 * Use external authentication (like LDAP) when user/password defined. Specific external
	 * authentication is configured on server. If TLS defined, send clear password on node
	 * login via TLS. Return error if TLS is not defined.
	 *
	 * Node login sends only the user and the clear password, in or out of FIPS 140-3 mode, so
	 * connecting runs no bcrypt. aerospike_change_password() is not supported.
	 */
	AS_AUTH_EXTERNAL,

	/**
	 * Use external authentication (like LDAP) when user/password defined. Specific external
	 * authentication is configured on server.  Send clear password on node login whether or
	 * not TLS is defined. This mode should only be used for testing purposes because it is
	 * not secure authentication.
	 *
	 * Node login sends only the user and the clear password, in or out of FIPS 140-3 mode, so
	 * connecting runs no bcrypt. aerospike_change_password() is not supported.
	 */
	AS_AUTH_EXTERNAL_INSECURE,

	/**
	 * Authentication and authorization based on a certificate.  No user name or
	 * password needs to be configured.  Requires TLS and a client certificate.
	 *
	 * Node login sends no credentials, so connecting runs no bcrypt.
	 */
	AS_AUTH_PKI
} as_auth_mode;

/**
 * Cluster event notification type.
 *
 * @relates as_config
 */
typedef enum as_cluster_event_type_e {
	/**
	 * Node was added to cluster.
	 */
	AS_CLUSTER_ADD_NODE = 0,

	/**
	 * Node was removed fron cluster.
	 */
	AS_CLUSTER_REMOVE_NODE = 1,

	/**
	 * There are no active nodes in the cluster.
	 */
	AS_CLUSTER_DISCONNECTED = 2
} as_cluster_event_type;

/**
 * Cluster event notification data.
 *
 * @relates as_config
 */
typedef struct as_cluster_event_s {
	/**
	 * Node name.
	 */
	const char* node_name;

	/**
	 * Node IP address in string format.
	 */
	const char* node_address;

	/**
	 * User defined data.
	 */
	void* udata;

	/**
	 * Cluster event notification type.
	 */
	as_cluster_event_type type;
} as_cluster_event;

/**
 * Cluster event notification callback function.
 * as_cluster_event is placed on the stack before calling.
 * Do not free node_name or node_address.
 *
 * @relates as_config
 */
typedef void (*as_cluster_event_callback) (as_cluster_event* event);

/**
 * lua module config
 *
 * @relates as_config
 */
typedef struct as_config_lua_s {

	/**
	 * Enable caching of UDF files in the client
	 * application.
	 */
	bool cache_enabled;

	/**
	 * The path to user's UDF files.
	 * Default location defined in: AS_CONFIG_LUA_USER_PATH
	 */
	char user_path[AS_CONFIG_PATH_MAX_SIZE];

} as_config_lua;

/**
 * TLS module config
 *
 * Server identity: each node is authenticated as its TLS name, which comes from the seed
 * (as_host.tls_name, defaulting to cluster_name or the host name) or from the server's peers
 * reply. Seed discovery and address translation change only the transport host and port, never
 * the TLS name. The name is matched per RFC 9525: an IP address against a SAN iPAddress entry,
 * any other name against a SAN dNSName entry, compared case-insensitively, with at most one
 * left-most wildcard label matching exactly one label. A name shaped like an IP address that is
 * not a valid one (it contains a colon, or only digits and dots, such as 010.0.0.1) matches no
 * entry. The subject CN is not an identifier.
 *
 * Deprecated: when that match fails, the previous matching is still accepted as a fallback: a
 * match against the subject CN (even when SAN entries are present), or a TLS name that is an IP
 * address or shaped like one, matched as text against a SAN dNSName entry or the CN. A fallback
 * match logs a warning once per TLS name per process. The fallback will be removed in a future
 * major release; issue certificates with a matching SAN dNSName or iPAddress entry. See
 * https://github.com/aerospike/aerospike-client-c/blob/master/docs/discovery-plugin-guide.md
 *
 * @relates as_config
 */
typedef struct as_config_tls_s {

	/**
	 * Enable TLS on connections.
     * By default TLS is disabled.
	 */
	bool enable;

	/**
	 * Path to a trusted CA certificate file.
	 * By default TLS will use system standard trusted CA certificates.
	 * Use as_config_tls_set_cafile() to set this field.
	 * If cafile is populated, castring is ignored.
	 */
	char* cafile;

	/**
	 * String containing trusted CA certificate(s).
	 * Use as_config_tls_set_castring() to set this field.
	 * If cafile is populated, castring is ignored.
	 */
	char* castring;

	/**
	 * Path to a directory of trusted certificates.
	 * See the OpenSSL SSL_CTX_load_verify_locations manual page for
	 * more information about the format of the directory.
	 * Use as_config_tls_set_capath() to set this field.
	 */
	char* capath;

	/**
	 * Specifies enabled protocols.
	 *
	 * This format is the same as Apache's SSLProtocol documented
	 * at https://httpd.apache.org/docs/current/mod/mod_ssl.html#sslprotocol
	 *
	 * Versions can be separated by spaces, tabs or commas, for example
	 * "TLSv1.2,+TLSv1.3". The names are TLSv1, TLSv1.1, TLSv1.2, TLSv1.3 and
	 * all (TLS 1.0 to 1.3). SSLv2 and SSLv3 are rejected.
	 * A string that selects no version (empty, only spaces or commas, "-all",
	 * "-TLSv1.3", "TLSv1.2 -TLSv1.2", ...) fails with AEROSPIKE_ERR_TLS_ERROR when
	 * the cluster is created. Use NULL for the default.
	 *
	 * If not specified (NULL) the client will use "-all +TLSv1.2 +TLSv1.3".
	 * Built with OpenSSL older than 1.1.1, the default is TLS 1.2 only.
	 *
	 * TLS 1.3 requires OpenSSL 1.1.1 or later. With an older OpenSSL, "all" and
	 * the default quietly leave TLS 1.3 out, while naming TLSv1.3 fails with an
	 * error when the cluster is created.
	 *
	 * When TLSv1.3 is named together with an older version, every version in
	 * between must be selected too (for example "TLSv1.2,+TLSv1.3", not
	 * "TLSv1,+TLSv1.3"); otherwise the cluster fails to start. When TLS 1.3
	 * comes only from "all" and an older selected version does not connect to
	 * it (for example "all -TLSv1.2"), TLS 1.3 is not offered and a warning is
	 * logged; the offered versions are then the same as in earlier client
	 * releases. Two older versions with a version missing between them (for
	 * example "-all +TLSv1 +TLSv1.2") keep OpenSSL's behavior of using only
	 * the lowest contiguous run of versions, with a warning.
	 *
	 * TLSv1 and TLSv1.1 are deprecated and will be removed in a future major
	 * release. A warning is logged when they are named explicitly (not when
	 * they only come from "all").
	 *
	 * A server that requires TLS 1.3 works only once every node and client of
	 * that TLS port supports it. For strong-consistency namespaces, upgrade
	 * the clients before enabling TLS 1.3 on the servers.
	 *
	 * If you are not sure what protocols to select this option is
	 * best left unspecified (NULL).
	 *
	 * Use as_config_tls_set_protocols() to set this field.
	 */
	char* protocols;
	
	/**
	 * Specifies enabled cipher suites.
	 *
	 * One string holds the names for both kinds of cipher suites, separated by
	 * colons (commas, spaces and semicolons also work):
	 *
	 * - TLS 1.2 and older: the format is the same as OpenSSL's Cipher List
	 *   Format documented at https://www.openssl.org/docs/manmaster/apps/ciphers.html
	 * - TLS 1.3: names that start with "TLS_", for example
	 *   "TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256". These take no
	 *   '!', '-' or '+' prefix and the order sets the preference. TLS 1.3
	 *   names need OpenSSL 1.1.1 or later.
	 *
	 * If not specified the OpenSSL default cipher suite described in
	 * the ciphers documentation will be used.
	 *
	 * If the string names no TLS 1.3 suite while TLS 1.3 is enabled, TLS 1.3
	 * uses OpenSSL's default suites and a warning is logged. To restrict
	 * TLS 1.3, name the suites to allow. If the string names only TLS 1.3
	 * suites while TLS 1.2 or older is enabled, creating the cluster fails;
	 * add a cipher for the older versions or remove them from protocols.
	 * TLS 1.3 names are ignored, with a warning, when TLS 1.3 is not enabled.
	 *
	 * Unknown TLS 1.3 names are ignored with a warning. TLS 1.3 names with a
	 * '!', '-' or '+' prefix are ignored with a warning, unless "TLSv1.3" is
	 * named in protocols, where they fail the cluster creation. If no usable
	 * TLS 1.3 suite is left:
	 * - when "TLSv1.3" is named in protocols, creating the cluster fails (the
	 *   server does the same);
	 * - when TLS 1.3 is only enabled by the default or by "all", so that
	 *   strings written before TLS 1.3 support keep working, the cluster is
	 *   created, a warning is logged and TLS 1.3 uses OpenSSL's default suites
	 *   as if the string named no TLS 1.3 suite.
	 *
	 * If you are not sure what cipher suite to select this option
	 * is best left unspecified (NULL).
	 *
	 * Use as_config_tls_set_cipher_suite() to set this field.
	 */
	char* cipher_suite;
	
	/**
	 * Path to a certificate blacklist file.
	 * The file should contain one line for each blacklisted certificate.
	 * Each line starts with the certificate serial number expressed in hex.
	 * Each entry may optionally specify the issuer name of the
	 * certificate (serial numbers are only required to be unique per
	 * issuer).  Example records:
	 * 867EC87482B2 /C=US/ST=CA/O=Acme/OU=Engineering/CN=Test Chain CA
	 * E2D4B0E570F9EF8E885C065899886461
	 *
	 * Use as_config_tls_set_cert_blacklist() to set this field.
	 */
	char* cert_blacklist;

	/**
	 * Path to the client's key for mutual authentication.
	 * By default mutual authentication is disabled.
	 * Use as_config_tls_set_keyfile() to set this field.
	 * If keyfile is populated, keystring is ignored.
	 */
	char* keyfile;

	/**
	 * Decryption password for the client's key for mutual authentication.
	 * By default the key is assumed not to be encrypted.
	 *
	 * Use as_config_tls_set_keyfile_pw() to set this field.
	 */
	char* keyfile_pw;

	/**
	 * Client's key string for mutual authentication.
	 * By default mutual authentication is disabled.
	 * Use as_config_tls_set_keystring() to set this field.
	 * If keyfile is populated, keystring is ignored.
	 */
	char* keystring;

	/**
	 * Path to the client's certificate chain file for mutual authentication.
	 * By default mutual authentication is disabled.
	 * Use as_config_tls_set_certfile() to set this field.
	 * If certfile is populated, certstring is ignored.
	 */
	char* certfile;

	/**
	 * Client's certificate chain file string for mutual authentication.
	 * By default mutual authentication is disabled.
	 * Use as_config_tls_set_certstring() to set this field.
	 * If certfile is populated, certstring is ignored.
	 */
	char* certstring;

	/**
	 * Enable CRL checking for the certificate chain leaf certificate.
	 * An error occurs if a suitable CRL cannot be found.
	 * By default CRL checking is disabled.
	 */
	bool crl_check;

	/**
	 * Enable CRL checking for the entire certificate chain.
	 * An error occurs if a suitable CRL cannot be found.
	 * By default CRL checking is disabled.
	 */
	bool crl_check_all;

	/**
	 * Log session information for each connection.
	 */
	bool log_session_info;

	/**
	 * Use TLS connections only for login authentication.
	 * All other communication with the server will be done with non-TLS connections.
	 * Default: false (Use TLS connections for all communication with server.)
	 */
	bool for_login_only;

} as_config_tls;

/**
 * Dynamic configuration provider. Determines how to retrieve cluster policies.
 *
 * @relates as_config
 */
typedef struct as_config_provider_s {

	/**
	 * Dynamic configuration file path. If set, cluster policies will be read from the yaml file at cluster
	 * initialization and whenever the file changes. The policies fields in the file
	 * override all command policies.
	 *
	 * Use as_config_provider_set_path() to set this field.
	 * Default: NULL
	 */
	char* path;

	/**
	 * Interval in milliseconds between dynamic configuration check for file modifications.
	 * The value must be greater than or equal to the tend interval.
	 *
	 * Default: 5000
	 */
	uint32_t interval;

} as_config_provider;

/**
 * The `as_config` contains the settings for the `aerospike` client. Including
 * default policies, seed hosts in the cluster and other settings.
 *
 * ## Initialization
 *
 * Before using as_config, you must first initialize it. This will setup the 
 * default values.
 *
 * @code
 * as_config config;
 * as_config_init(&config);
 * @endcode
 *
 * Once initialized, you can populate the values.
 *
 * ## Seed Hosts
 * 
 * The client will require at least one seed host defined in the 
 * configuration. The seed host is defined in `as_config.hosts`. 
 *
 * @code
 * as_config_add_host(&config, "127.0.0.1", 3000);
 * @endcode
 *
 * The client will iterate over the list until it connects with one of the hosts.
 *
 * ## Policies
 *
 * The configuration also defines default policies for the application. The 
 * `as_config_init()` function already presets default values for the policies.
 * 
 * Policies define the behavior of the client, which can be global across
 * operations, global to a single operation, or local to a single use of an
 * operation.
 * 
 * Each database operation accepts a policy for that operation as an a argument.
 * This is considered a local policy, and is a single use policy. This policy
 * supersedes any global policy defined.
 * 
 * If a value of the policy is not defined, then the rule is to fallback to the
 * global policy for that operation. If the global policy for that operation is
 * undefined, then the global default value will be used.
 *
 * If you find that you have behavior that you want every use of an operation
 * to utilize, then you can specify the default policy in as_config.policies.
 *
 * For example, the `aerospike_key_put()` operation takes an `as_policy_write`
 * policy. If you find yourself setting the `key` policy value for every call 
 * to `aerospike_key_put()`, then you may find it beneficial to set the global
 * `as_policy_write` in `as_policies.write`, which all write operations will use.
 *
 * @code
 * config.policies.write.key = AS_POLICY_KEY_SEND;
 * @endcode
 *
 * Global operation policies:
 * - as_policies.read
 * - as_policies.write
 * - as_policies.operate
 * - as_policies.remove
 * - as_policies.query
 * - as_policies.scan
 * - as_policies.info
 *
 * ## User-Defined Function Settings
 * 
 * If you are using user-defined functions (UDF) for processing query 
 * results (i.e aggregations), then you will find it useful to set the 
 * `mod_lua` settings. Of particular importance is the `mod_lua.user_path`, 
 * which allows you to define a path to where the client library will look for
 * Lua files for processing.
 * 
 * @code
 * strcpy(config.mod_lua.user_path, "/home/me/lua");
 * @endcode
 *
 * @ingroup client_objects
 */
typedef struct as_config_s {
	/**
	 * Seed hosts. Populate with one or more hosts in the cluster that you intend to connect with.
	 * Do not set directly.  Use as_config_add_hosts() or as_config_add_host() to add seed hosts.
	 * May be left empty when a seed provider is registered (see discovery).
	 */
	as_vector* hosts;
	
	/**
	 * User authentication to cluster.  Leave empty for clusters running without restricted access.
	 */
	char user[AS_USER_SIZE];
	
	/**
	 * Password authentication to cluster.  Leave empty for clusters running without restricted access.
	 */
	char password[AS_PASSWORD_SIZE];
	
	/**
	 * Expected cluster name.  If populated, the cluster_name must match the cluster-name field
	 * in the service section in each server configuration.  This ensures that the specified
	 * seed nodes belong to the expected cluster on startup.  If not, the client will refuse
	 * to add the node to the client's view of the cluster.
	 *
	 * Use as_config_set_cluster_name() to set this field.
	 *
	 * Default: NULL
	 */
	char* cluster_name;
	
	/**
	 * Application identifier. Use as_config_set_app_id() to set this field.
	 *
	 * Default: NULL
	 */
	char* app_id;

	/**
	 * Cluster event function that will be called when nodes are added/removed from the cluster.
	 *
	 * Default: NULL (no callback will be made)
	 */
	as_cluster_event_callback event_callback;

	/**
	 * Cluster event user data that will be passed back to event_callback.
	 *
	 * Default: NULL
	 */
	void* event_callback_udata;

	/**
	 * A IP translation table is used in cases where different clients use different server
	 * IP addresses.  This may be necessary when using clients from both inside and outside
	 * a local area network.  Default is no translation.
	 *
	 * The key is the IP address returned from friend info requests to other servers.  The
	 * value is the real IP address used to connect to the server.
	 *
	 * The match is exact and host-only, and the port is unchanged. It applies to
	 * configured seeds, as_cluster_add_seed() hosts, node addresses used to reseed,
	 * and advertised peer and service addresses. Seeds returned by a seed provider
	 * are used as returned, unless one equals a configured seed by name and port.
	 *
	 * Ignored while an address translator is registered, configured seeds included;
	 * aerospike_connect() then logs a warning.
	 *
	 * The YAML config file keys static.client.ip_map and
	 * static.client.translation.static_map replace it as a whole.
	 *
	 * A deep copy of ip_map is performed in aerospike_connect().  The caller is
	 * responsible for memory deallocation of the original data structure.
	 *
	 * When the config file sets ip_map, aerospike_init() points ip_map at a
	 * client-owned copy that aerospike_destroy() frees. Free only the array you
	 * assigned, never aerospike.config.ip_map.
	 */
	as_addr_map* ip_map;
	
	/**
	 * Length of ip_map array.
	 * Default: 0
	 */
	uint32_t ip_map_size;

	/**
	 * Pluggable seed discovery configuration. When no provider is registered
	 * the static provider over the configured seeds is used, which adds no
	 * thread and no periodic work.
	 *
	 * The provider supplies the hosts used to bootstrap and, when the cluster
	 * has no active node, to reseed. Cluster membership still comes from the
	 * servers. Its result is merged with hosts per merge_policy; hosts may be
	 * empty when a provider is registered. Discovered hosts without a TLS name
	 * get the same default as configured hosts when TLS is enabled.
	 */
	as_discovery_config discovery;

	/**
	 * Pluggable address translation configuration. When no translator is
	 * registered the static map over ip_map is used, including for configured
	 * seeds.
	 *
	 * A registered translator is invoked for every peer and service endpoint a
	 * server advertises, never for configured seeds. While a translator is
	 * registered, ip_map is ignored and configured seeds are used as configured.
	 */
	as_translation_config translation;
	
	/**
	 * Minimum number of synchronous connections allowed per server node.  Preallocate min
	 * connections on client node creation.  The client will periodically allocate new connections
	 * if count falls below min connections.
	 *
	 * Server proto-fd-idle-ms and client max_socket_idle should be set to zero (no reap) if
	 * min_conns_per_node is greater than zero.  Reaping connections can defeat the purpose
	 * of keeping connections in reserve for a future burst of activity.  Behind a load
	 * balancer that drops idle flows, set max_socket_idle below its idle timeout instead.
	 *
	 * Servers 8.1+ have deprecated proto-fd-idle-ms. When proto-fd-idle-ms is ultimately removed,
	 * the server will stop automatically reaping based on socket idle timeouts.
	 *
	 * Default: 0
	 */
	uint32_t min_conns_per_node;

	/**
	 * Maximum number of synchronous connections allowed per server node.  Synchronous commands
	 * will go through retry logic and potentially fail with error code
	 * "AEROSPIKE_ERR_NO_MORE_CONNECTIONS" if the maximum number of connections would be exceeded.
	 * 
	 * The number of connections used per node depends on how many concurrent threads issue
	 * database commands plus sub-threads used for parallel multi-node commands (batch, scan,
	 * and query). One connection will be used for each thread.
	 *
	 * Default: 100
	 */
	uint32_t max_conns_per_node;
	
	/**
	 * Minimum number of asynchronous connections allowed per server node.  Preallocate min
	 * connections on client node creation.  The client will periodically allocate new connections
	 * if count falls below min connections.
	 *
	 * Server proto-fd-idle-ms and client max_socket_idle should be set to zero (no reap) if
	 * async_min_conns_per_node is greater than zero.  Reaping connections can defeat the purpose
	 * of keeping connections in reserve for a future burst of activity.  Behind a load
	 * balancer that drops idle flows, set max_socket_idle below its idle timeout instead.
	 *
	 * Servers 8.1+ have deprecated proto-fd-idle-ms. When proto-fd-idle-ms is ultimately removed,
	 * the server will stop automatically reaping based on socket idle timeouts.
	 *
	 * Default: 0
	 */
	uint32_t async_min_conns_per_node;

	/**
	 * Maximum number of asynchronous (non-pipeline) connections allowed for each node.
	 * This limit will be enforced at the node/event loop level.  If the value is 100 and 2 event
	 * loops are created, then each node/event loop asynchronous (non-pipeline) connection pool 
	 * will have a limit of 50. Async commands will be rejected if the limit would be exceeded.
	 * This variable is ignored if asynchronous event loops are not created.
	 *
	 * Default: 100
	 */
	uint32_t async_max_conns_per_node;

	/**
	 * Maximum number of pipeline connections allowed for each node.
	 * This limit will be enforced at the node/event loop level.  If the value is 100 and 2 event
	 * loops are created, then each node/event loop pipeline connection pool will have a limit of 50. 
	 * Async commands will be rejected if the limit would be exceeded.
	 * This variable is ignored if asynchronous event loops are not created.
	 *
	 * Default: 64
	 */
	uint32_t pipe_max_conns_per_node;
	
	/**
	 * Number of synchronous connection pools used for each node.  Machines with 8 cpu cores or
	 * less usually need just one connection pool per node.  Machines with a large number of cpu
	 * cores may have their synchronous performance limited by contention for pooled connections.
	 * Contention for pooled connections can be reduced by creating multiple mini connection pools
	 * per node.
	 *
	 * Default: 1
	 */
	uint32_t conn_pools_per_node;

	/**
	 * Cluster tend info command timeout in milliseconds. Also bounds the TCP connect of a clear text
	 * tend or seed connection before login (login uses login_timeout_ms). A new peer connection is
	 * bounded by conn_timeout_ms, or by login_timeout_ms when a user is set, and by tender_interval.
	 *
	 * Default: 1000
	 */
	uint32_t conn_timeout_ms;

	/**
	 * Node login timeout in milliseconds. The login of a new peer also ends within
	 * tender_interval, so with fail_if_not_connected, a cluster whose logins take longer
	 * than tender_interval can fail to connect, because only the seed's login keeps this
	 * timeout. Raise tender_interval in that case.
	 * Default: 5000
	 */
	uint32_t login_timeout_ms;

	/**
	 * Maximum socket idle in seconds.  Connection pools will discard sockets that have been 
	 * idle longer than the maximum.
	 *
	 * Connection pools are now implemented by a LIFO stack.  Connections at the tail of the
	 * stack will always be the least used.  These connections are checked for max_socket_idle
	 * once every AS_CLUSTER_BALANCE_TENDS tend iterations (usually 30 seconds, scaling with
	 * tender_interval).  In libevent single-thread mode, async connections are checked instead
	 * every 30 seconds by a timer in each event loop registered with
	 * as_event_loop_register_aerospike().
	 *
	 * If server's proto-fd-idle-ms is greater than zero, then max_socket_idle should be
	 * at least a few seconds less than the server's proto-fd-idle-ms, so the client does not
	 * attempt to use a socket that has already been reaped by the server.
	 *
	 * If server's proto-fd-idle-ms is zero (no reap), then max_socket_idle should also be zero.
	 * Connections retrieved from a pool in commands will not be checked for max_socket_idle
	 * when max_socket_idle is zero.  Idle connections will still be trimmed down from peak
	 * connections to min connections (min_conns_per_node and async_min_conns_per_node) using an
	 * AS_CLUSTER_IDLE_TRIM_DEFAULT_SEC (55 second) limit, on the schedule above.  Pipeline
	 * connections are not trimmed.
	 *
	 * Behind a load balancer or endpoint that drops idle flows (an AWS Network Load Balancer or
	 * PrivateLink endpoint drops them after 350 seconds by default), max_socket_idle should be
	 * below its idle timeout, for example 340, when min connections are above zero, when
	 * pipelining is used, when the timeout is lower than about 85 seconds, when
	 * tender_interval is above about 9.8 seconds, or in libevent single-thread mode without
	 * as_event_loop_register_aerospike() in every event loop.  With the other defaults, idle
	 * connections are closed within about 85 seconds.  See
	 * https://github.com/aerospike/aerospike-client-c/blob/master/docs/discovery-plugin-guide.md
	 *
	 * Servers 8.1+ have deprecated proto-fd-idle-ms. When proto-fd-idle-ms is ultimately removed,
	 * the server will stop automatically reaping based on socket idle timeouts.
	 *
	 * Default: 0 seconds
	 */
	uint32_t max_socket_idle;

	/**
	 * Maximum number of errors allowed per node per error_rate_window before backoff
	 * algorithm returns AEROSPIKE_MAX_ERROR_RATE for database commands to that node.
	 * If max_error_rate is zero, there is no error limit.
	 *
	 * The counted error types are any error that causes the connection to close (socket errors
	 * and client timeouts), server device overload and server timeouts.
	 *
	 * The application should backoff or reduce the command load until AEROSPIKE_MAX_ERROR_RATE
	 * stops being returned.
	 *
	 * Default: 100
	 */
	uint32_t max_error_rate;

	/**
	 * The number of cluster tend iterations that defines the window for max_error_rate.
	 * One tend iteration is defined as tender_interval plus the time to tend all nodes.
	 * At the end of the window, the error count is reset to zero and backoff state is removed
	 * on all nodes.
	 *
	 * Default: 1
	 */
	uint32_t error_rate_window;

	/**
	 * Polling interval in milliseconds for cluster tender
	 * Default: 1000
	 */
	uint32_t tender_interval;

	/**
	 * Number of threads stored in underlying thread pool used by synchronous batch/scan/query commands.
	 * These commands are often sent to multiple server nodes in parallel threads.  A thread pool 
	 * improves performance because threads do not have to be created/destroyed for each command.
	 * Calculate your value using the following formula:
	 *
	 * thread_pool_size = (concurrent synchronous batch/scan/query commands) * (server nodes)
	 *
	 * If your application only uses async commands, this field can be set to zero.
	 * Default: 16
	 */
	uint32_t thread_pool_size;

	/**
	 * Assign tend thread to this specific CPU ID.
	 * Default: -1 (Any CPU).
	 */
	int tend_thread_cpu;

	/**
	 * Client policies
	 */
	as_policies policies;

	/**
	 * Dynamic configuration provider.
	 */
	as_config_provider config_provider;

	/**
	 * lua config.  This is a global config even though it's located here in cluster config.
	 * This config has been left here to avoid breaking the API.
	 *
	 * The global lua config will only be changed once on first cluster initialization.
	 * A better method for initializing lua configuration is to leave this field alone and
	 * instead call aerospike_init_lua():
	 *
	 * @code
	 * // Get default global lua configuration.
	 * as_config_lua lua;
	 * as_config_lua_init(&lua);
	 *
	 * // Optionally modify lua defaults.
	 * lua.cache_enabled = <enable lua cache>;
	 * strcpy(lua.user_path, <lua user directory>);
	 *
	 * // Initialize global lua configuration.
	 * aerospike_init_lua(&lua);
	 * @endcode
	 */
	as_config_lua lua;

	/**
	 * TLS configuration parameters.
	 */
	as_config_tls tls;

	/**
	 * Authentication mode.
	 * Default: AS_AUTH_INTERNAL
	 */
	as_auth_mode auth_mode;

	/**
	 * Should cluster instantiation fail if the client fails to connect to a seed or
	 * all the seed's peers.
	 *
	 * If true, return an error if all seed connections fail or a seed is valid,
	 * but all peers from that seed are not reachable.
	 *
	 * If false, a partial cluster will be created and the client will automatically connect
	 * to the remaining nodes when they become available.
	 */
	bool fail_if_not_connected;
	
	/**
	 * Flag to signify if alternate IP address discovery info commands should be used.
	 *
	 * If false, use:
	 * IP address: service-clear-std
	 * TLS IP address: service-tls-std
	 * Peers addresses: peers-clear-std
	 * Peers TLS addresses: peers-tls-std
	 *
	 * If true, use:
	 * IP address: service-clear-alt
	 * TLS IP address: service-tls-alt
	 * Peers addresses: peers-clear-alt
	 * Peers TLS addresses: peers-tls-alt
	 *
	 * When true, every node must have an alternate address:
	 * - A seed whose service-*-alt reply is empty is not used. If no seed is
	 *   usable, aerospike_connect() fails with
	 *   AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING when fail_if_not_connected is
	 *   true; otherwise it logs a warning and connects with no nodes. Each such
	 *   seed host is logged once at warning level on every seed attempt.
	 * - A peer that is missing from the alternate peers list, or listed with no
	 *   hosts, is not added. It is logged at warning level on every tend until it
	 *   is fixed. It does not fail aerospike_connect(), even when
	 *   fail_if_not_connected is true.
	 * - A peer that answers but has no alternate service address is an
	 *   unreachable peer: with fail_if_not_connected, when only the seed node is
	 *   found, connect fails with AEROSPIKE_ERR_ALTERNATE_ADDRESS_MISSING.
	 *
	 * Each such error names use_services_alternate and alternate-access-address.
	 *
	 * Default: false
	 */
	bool use_services_alternate;

	/**
	 * For testing purposes only.  Do not modify.
	 *
	 * Should the aerospike instance communicate with the first seed node only
	 * instead of using the data partition map to determine which node to send the
	 * database command.
	 *
	 * Default: false
	 */
	bool force_single_node;

	/**
	 * Track server rack data.  This field is useful when directing read commands to 
	 * the server node that contains the key and exists on the same rack as the client.
	 * This serves to lower cloud provider costs when nodes are distributed across different
	 * racks/data centers.
	 *
	 * rack_id or rack_ids, AS_POLICY_REPLICA_PREFER_RACK and server rack configuration must
	 * also be set to enable this functionality.
	 *
	 * Default: false
	 */
	bool rack_aware;

	/**
	 * Rack where this client instance resides. If rack_ids is set, rack_id is ignored.
	 *
	 * rack_aware, AS_POLICY_REPLICA_PREFER_RACK and server rack configuration must also be
	 * set to enable this functionality.
	 *
	 * Default: 0
	 */
	int rack_id;

	/**
	 * List of preferred racks in order of preference. If rack_ids is set, rack_id is ignored.
	 * Do not set directly. Use multiple as_config_add_rack_id() calls to add rack ids.
	 *
	 * rack_aware, AS_POLICY_REPLICA_PREFER_RACK and server rack configuration must also be
	 * set to enable this functionality.
	 *
	 * Default: NULL
	 */
	 as_vector* rack_ids;

	/**
	 * Indicates if shared memory should be used for cluster tending.  Shared memory
	 * is useful when operating in single threaded mode with multiple client processes.
	 * This model is used by wrapper languages such as PHP and Python.  When enabled, 
	 * the data partition maps are maintained by only one process and all other processes 
	 * use these shared memory maps.
	 *
	 * Shared memory should not be enabled for multi-threaded programs.
	 * Default: false
	 */
	bool use_shm;

	/**
	 * Identifier for the shared memory segment associated with the target Aerospike cluster.
	 * Each shared memory segment contains state for one Aerospike cluster.  If there are
	 * multiple Aerospike clusters, a different shm_key must be defined for each cluster.
	 * 
	 * Default: 0xAC000000
	 */
	int shm_key;
	
	/**
	 * Shared memory maximum number of server nodes allowed.  This value is used to size
	 * the fixed shared memory segment.  Leave a cushion between actual server node
	 * count and shm_max_nodes so new nodes can be added without having to reboot the client.
	 * Default: 16
	 */
	uint32_t shm_max_nodes;
	
	/**
	 * Shared memory maximum number of namespaces allowed.  This value is used to size
	 * the fixed shared memory segment.  Leave a cushion between actual namespaces
	 * and shm_max_namespaces so new namespaces can be added without having to reboot the client.
	 * Default: 8
	 */
	uint32_t shm_max_namespaces;
	
	/**
	 * Take over shared memory cluster tending if the cluster hasn't been tended by this
	 * threshold in seconds.
	 * Default: 30
	 */
	uint32_t shm_takeover_threshold_sec;
} as_config;

//---------------------------------
// Functions
//---------------------------------

/**
 * Initialize the configuration to default values.
 *
 * You should do this to ensure the configuration has valid values, before 
 * populating it with custom options.
 *
 * @code
 * as_config config;
 * as_config_init(&config);
 * as_config_add_host(&config, "127.0.0.1", 3000);
 * @endcode
 * 
 * @relates as_config
 */
AS_EXTERN as_config*
as_config_init(as_config* config);

/**
 * Destroy configuration.
 *
 * Do not call as_config_destroy() after calling aerospike_init() or aerospike_new() because
 * ownership of config fields is transferred to the aerospike instance.
 *
 * @relates as_config
 */
AS_EXTERN void
as_config_destroy(as_config* config);

/**
 * Register a seed provider. The function table is validated (size, version,
 * non-empty name, refresh and needs_periodic_refresh) and copied, including
 * name. On success the config takes ownership of provider->udata and destroys
 * it exactly once (see as_seed_provider.destroy); a previous registration is
 * destroyed, unless it has the same udata (below). On failure ownership stays
 * with the caller.
 *
 * Registering the non-NULL udata that is registered on this config right now
 * destroys nothing; the registration is replaced and keeps that udata, and the
 * new destroy replaces the previous one. While it stays registered, udata is
 * destroyed once per distinct pointer, not once per registration: a caller that
 * takes a reference for each registration must not take another when
 * registering the same udata again. A udata registered on several configs is
 * owned by each of them: each calls it independently and each destroys it once.
 *
 * The client cannot build this instance again, so a sync aerospike_close()
 * destroys it, and aerospike_connect() then fails with AEROSPIKE_ERR_PARAM until
 * a provider is registered again (as_discovery_config.provider_released); the
 * same udata may be registered again then, as a new registration. A successful
 * registration also ends a release by aerospike_close() of an unconnected async
 * client. Providers set by the built-in setters, the config file,
 * as_config_select_seed_provider() or as_config_set_seed_provider_factory() are
 * rebuilt by aerospike_connect() instead; register a factory with the latter to
 * keep the provider across close and reconnect.
 *
 * Returns AEROSPIKE_ERR_PARAM for an invalid table or while a client created
 * from this config is connected.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_set_seed_provider(as_config* config, const as_seed_provider* provider, as_error* err);

/**
 * Register an address translator. The function table is validated (size,
 * version, non-empty name and translate) and copied, including name. On
 * success the config takes ownership of translator->udata and destroys it
 * exactly once (see as_address_translator.destroy); a previous registration is
 * destroyed, unless it has the same udata (below). On failure ownership stays
 * with the caller.
 *
 * Registering the non-NULL udata that is registered on this config right now
 * destroys nothing; the registration is replaced and keeps that udata, and the
 * new destroy replaces the previous one. While it stays registered, udata is
 * destroyed once per distinct pointer, not once per registration: a caller that
 * takes a reference for each registration must not take another when
 * registering the same udata again. A udata registered on several configs is
 * owned by each of them: each calls it independently and each destroys it once.
 *
 * The client cannot build this instance again, so a sync aerospike_close()
 * destroys it, and aerospike_connect() then fails with AEROSPIKE_ERR_PARAM until
 * a translator is registered again (as_translation_config.provider_released). A
 * successful registration also ends a release by aerospike_close() of an
 * unconnected async client. Translators set by the built-in setters, the config
 * file, as_config_select_address_translator() or
 * as_config_set_address_translator_factory() are rebuilt by aerospike_connect()
 * instead; register a factory with the latter to keep the translator across
 * close and reconnect.
 *
 * While a translator is registered, as_config.ip_map is ignored, configured
 * seeds included.
 *
 * Returns AEROSPIKE_ERR_PARAM for an invalid table or while a client created
 * from this config is connected.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_set_address_translator(as_config* config, const as_address_translator* translator,
	as_error* err);

/**
 * Register a seed provider built by factory, which the client keeps to build the provider
 * again: a sync aerospike_close() destroys the instance, and the next aerospike_connect() on
 * the same aerospike object calls the factory again, so the provider need not be registered
 * again after each close. This is as_config_set_seed_provider() for a provider that can be
 * rebuilt, and as_config_register_seed_provider() followed by as_config_select_seed_provider()
 * without a name the config file could select.
 *
 * The factory fills the function table as described for as_seed_provider_factory, and receives
 * an empty client-owned options map. It is called once here, on the registering thread, and
 * again on the thread that calls aerospike_connect() after each sync aerospike_close(). A
 * factory failure then fails that connect with "Failed to rebuild the seed provider: factory
 * failed: ...", and the next connect calls the factory again.
 *
 * Ownership: on success the registration owns udata and calls destroy(udata) (optional) once,
 * when the registration ends: it is replaced, as_config_destroy() or aerospike_destroy() runs,
 * or aerospike_close() of an async client ends it. destroy(udata) runs once per successful
 * registration, also when the same udata is registered again, so a caller that registers a
 * udata again needs a reference for each registration. Each instance holds its own reference
 * to the state it shares with udata, as as_seed_provider_factory requires, because the instance
 * destroy ends only that connection's instance and may run after destroy(udata). Replacing the
 * registration destroys its instance, also when the new instance has the same udata pointer.
 * On failure the caller keeps udata and the previous registration is unchanged.
 *
 * An async client releases every registration at aerospike_close(), so aerospike_connect() on
 * the same aerospike object then fails until a provider is registered again.
 *
 * Returns AEROSPIKE_ERR_PARAM for a NULL config or factory, while a client created from this
 * config is connected, or when the factory returns an invalid table ("factory returned an
 * invalid provider"), the factory's status ("factory failed: ...") when it fails, and
 * AEROSPIKE_ERR_CLIENT when memory runs out.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_set_seed_provider_factory(as_config* config, as_seed_provider_factory factory,
	void (*destroy)(void* udata), void* udata, as_error* err);

/**
 * Register an address translator built by factory, which the client keeps to build the
 * translator again after a sync aerospike_close(). Same rules as
 * as_config_set_seed_provider_factory(), with "Failed to rebuild the address translator: ..."
 * at reconnect and "factory returned an invalid translator" for an invalid table. As with
 * as_config_set_address_translator(), ip_map is then ignored.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_set_address_translator_factory(as_config* config,
	as_address_translator_factory factory, void (*destroy)(void* udata), void* udata,
	as_error* err);

/**
 * Register the built-in port-map translator. entries maps an advertised
 * host:port, or a node name, to the host:port to connect to; see
 * as_discovery_port_map_translator() for the grammar. The entries are
 * validated and copied; the caller keeps ownership of its strings. As with
 * as_config_set_address_translator(), ip_map is then ignored. A sync
 * aerospike_close() destroys the translator and aerospike_connect() builds it
 * again from the copied entries.
 *
 * Returns AEROSPIKE_ERR_PARAM for an invalid entry (the message names it) or
 * while a client created from this config is connected. On failure the
 * previous registration is unchanged.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_set_port_map_translator(as_config* config, const as_addr_map* entries, uint32_t size,
	as_error* err);

/**
 * Register the built-in pass-through translator, which returns every advertised
 * endpoint unchanged as a successful mapping, so it succeeds even with
 * translation.on_miss set to AS_TRANSLATION_STRICT. As with
 * as_config_set_address_translator(), ip_map is then ignored. Rebuilt by
 * aerospike_connect() after a sync aerospike_close().
 *
 * Returns AEROSPIKE_ERR_PARAM while a client created from this config is
 * connected.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_set_pass_through_translator(as_config* config, as_error* err);

/**
 * Register the built-in DNS seed provider; see as_discovery_dns_seed_provider()
 * for its behavior. The configuration is validated and copied, and the system
 * resolvers are read when servers is empty; the caller keeps ownership of dns
 * and its strings. A sync aerospike_close() destroys the provider and
 * aerospike_connect() builds it again from the copied configuration, reading
 * the system resolvers again when servers is empty; a rebuild failure fails
 * that connect.
 *
 * Returns AEROSPIKE_ERR_PARAM for an invalid configuration (the message names
 * the value), when no system resolver is usable and servers is empty, or while
 * a client created from this config is connected. On failure the previous
 * registration is unchanged.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_set_dns_seed_provider(as_config* config, const as_dns_seed_provider_config* dns,
	as_error* err);

/**
 * Register the built-in AWS EC2 seed provider; see as_discovery_aws_seed_provider() for its
 * behavior. The configuration is validated and copied and the TLS context created; the caller
 * keeps ownership of aws and its strings. A sync aerospike_close() destroys the provider and
 * aerospike_connect() builds it again from the copied configuration, loading ca_file and
 * ca_path and resolving credentials again; a rebuild failure fails that connect.
 *
 * On success the registration owns aws->credentials_hook.udata, which every rebuilt provider
 * shares. The hook destroy runs once, when the registration has ended (it is replaced, or the
 * config is destroyed) and the last provider built from it is destroyed. A provider whose get
 * is still running is destroyed when get returns, so the hook destroy can run on the discovery
 * thread after aerospike_destroy() returns. On any failure the caller keeps udata.
 *
 * The provider is thread-only: registration fails while discovery.execution_mode is
 * AS_DISCOVERY_EXECUTION_TEND, and aerospike_connect() fails if execution_mode is changed to it
 * afterwards. Set execution_mode before registering.
 *
 * Returns AEROSPIKE_ERR_PARAM for an invalid configuration (the message names the value), in
 * tend mode, or while a client created from this config is connected,
 * AEROSPIKE_ERR_TLS_ERROR when ca_file or ca_path cannot be loaded, and AEROSPIKE_ERR_CLIENT
 * when memory runs out. On failure the previous registration is unchanged.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_set_aws_seed_provider(as_config* config, const as_aws_seed_provider_config* aws,
	as_error* err);

/**
 * Register a seed provider implemented by a language binding (Python, Node.js), built by
 * factory. Factory, ownership, replacement, rebuild and error rules are those of
 * as_config_set_seed_provider_factory(), so close followed by aerospike_connect() works on the
 * same aerospike object.
 *
 * factory fills the whole function table: name, refresh, needs_periodic_refresh, destroy and
 * udata. needs_periodic_refresh is pure C and must not enter the runtime, so the client never
 * calls into the binding to decide it. The factory may enter the runtime the way refresh does
 * (Python: aerospike_connect() runs with the GIL released, so the factory acquires it).
 * Node.js runs with async event loops, where aerospike_close() ends the registration, so its
 * factory is only called here, on the registering thread.
 *
 * The registration is only valid with AS_DISCOVERY_EXECUTION_THREAD: it fails while
 * execution_mode is AS_DISCOVERY_EXECUTION_TEND and aerospike_connect() fails if
 * execution_mode is changed to it afterwards, also for a rebuilt provider.
 *
 * Every refresh call, including the initial one, runs on the client-owned
 * discovery thread, periodic or not, and never on the connecting or tend
 * thread. aerospike_connect() waits at most discovery.refresh_timeout_ms for
 * the initial result; as_seed_provider.refresh states the close and reconnect
 * bounds. refresh must enter the runtime safely (for example acquire the Python
 * GIL) and return hosts copied with as_seed_candidates_append(), or a non-OK
 * as_status with err set; the client then keeps the previous seeds. Only
 * refresh and the factory may wait for the runtime thread: the instance destroy
 * must not (see as_seed_provider.destroy).
 *
 * The thread that calls aerospike_connect(), aerospike_close() or
 * aerospike_destroy() must not hold anything the callback needs:
 * - Node.js: call aerospike_connect() from a worker thread (for example an
 *   AsyncWorker), not the JS main thread. Otherwise every connect waits up to
 *   refresh_timeout_ms and continues without the result (it then uses the
 *   configured seeds and fails if there are none). aerospike_close() and
 *   aerospike_destroy() may run on the JS main thread while its loop is the
 *   registered event loop: close then waits for a running refresh on a client
 *   thread, which also completes the destroy.
 * - Python: release the GIL around connect, close and destroy.
 *
 * A binding translate callback is not supported. To let the config file or
 * as_config_select_seed_provider() select a binding provider by name, register its factory with
 * as_config_register_binding_seed_provider() instead.
 *
 * Returns what as_config_set_seed_provider_factory() returns, and AEROSPIKE_ERR_PARAM in tend
 * mode. On failure the previous registration is unchanged.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_set_binding_seed_provider(as_config* config, as_seed_provider_factory factory,
	void (*destroy)(void* udata), void* udata, as_error* err);

/**
 * Register a seed provider factory under name, so that static.client.discovery.provider in the
 * config file or as_config_select_seed_provider() can select it. Names are case-sensitive and
 * separate from the address translator names. Registering does not call the factory; see
 * as_seed_provider_factory for its contract.
 *
 * The config file is loaded by aerospike_init() or aerospike_new() from a copy of config, so a
 * factory the file names must be registered on config before that call; otherwise the file is
 * invalid and ignored as a whole. Registrations are carried into the aerospike object with the
 * rest of config.
 *
 * On success the config owns udata and calls destroy(udata) (optional) exactly once, when the
 * config is destroyed (aerospike_destroy(), as_config_destroy()) or released by
 * aerospike_close() of an unconnected async client. On failure udata stays with the caller.
 *
 * Returns AEROSPIKE_ERR_PARAM for a NULL config, a NULL or empty name ("Invalid seed provider
 * name: <name>"), a built-in name such as dns ("... '<name>': built-in name"), a name already
 * registered ("... '<name>': already registered"), a NULL factory, or while a client created
 * from this config is connected.
 *
 * A factory implemented by a language binding is registered with
 * as_config_register_binding_seed_provider() instead.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_register_seed_provider(as_config* config, const char* name,
	as_seed_provider_factory factory, void (*destroy)(void* udata), void* udata, as_error* err);

/**
 * Register a seed provider factory implemented by a language binding (Python, Node.js) under
 * name, so that static.client.discovery.provider in the config file or
 * as_config_select_seed_provider() can select it. Name, ownership and error rules are those of
 * as_config_register_seed_provider(); binding and other factories share one set of names.
 * Registering does not call the factory.
 *
 * A selected instance is a binding provider (as_discovery_config.binding_provider) and follows
 * the threading, blocking and timeout rules of as_config_set_binding_seed_provider(): every
 * refresh call, including the initial one, runs on the client-owned discovery thread, periodic
 * or not, and never on the connecting or tend thread; aerospike_connect() waits at most
 * discovery.refresh_timeout_ms for the initial result, which must be > 0. A sync
 * aerospike_close() destroys the instance and the rebuilt instance is a binding provider too.
 *
 * The provider is only valid with AS_DISCOVERY_EXECUTION_THREAD, and the factory is never called
 * in AS_DISCOVERY_EXECUTION_TEND. Registration does not check execution_mode, since the config
 * file sets it after the registration. In tend mode:
 * - as_config_select_seed_provider() fails with AEROSPIKE_ERR_PARAM.
 * - The config file keeps the selection without building it, and its other keys apply.
 *   aerospike_connect() fails with AEROSPIKE_ERR_PARAM ("Binding seed provider requires thread
 *   execution mode"). After execution_mode is set to AS_DISCOVERY_EXECUTION_THREAD, connect
 *   calls the factory, so a factory error shows there and not at init.
 * - aerospike_connect() fails the same way when execution_mode is changed to tend after a
 *   selection, also after a sync aerospike_close().
 *
 * The factory may enter the runtime the way refresh does. It is called on the thread that calls
 * as_config_select_seed_provider(), on the thread that calls aerospike_init() or
 * aerospike_new() when the config file selects it in thread mode, and on the thread that calls
 * aerospike_connect() after each sync aerospike_close() or after a selection by the file in
 * tend mode:
 * - Python: aerospike_connect() runs with the GIL released, so the factory acquires it.
 * - Node.js: with async event loops aerospike_close() ends the registration, so only connect
 *   after a selection by the file in tend mode calls the factory, on the connecting worker
 *   thread. A factory called from aerospike_new() or a select on the JS main thread runs on
 *   that thread, so it must not wait for it.
 *
 * Returns what as_config_register_seed_provider() returns.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_register_binding_seed_provider(as_config* config, const char* name,
	as_seed_provider_factory factory, void (*destroy)(void* udata), void* udata, as_error* err);

/**
 * Register an address translator factory under name, so that
 * static.client.translation.provider in the config file or
 * as_config_select_address_translator() can select it. Same rules as
 * as_config_register_seed_provider(); the built-in names are static-map, port-map and
 * pass-through.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_register_address_translator(as_config* config, const char* name,
	as_address_translator_factory factory, void (*destroy)(void* udata), void* udata,
	as_error* err);

/**
 * Select a registered seed provider factory from code: call it with options and register the
 * instance it returns as with as_config_set_seed_provider(), except that a sync
 * aerospike_close() destroys the instance and aerospike_connect() calls the factory again with
 * the same options, which the client keeps until the selection is replaced or the config is
 * destroyed. A factory error on that call fails the connect.
 *
 * options may be NULL (an empty map). It is copied before the call, so the caller keeps it and
 * may destroy it, or let a stack map go, right after this returns. The copy is a msgpack round
 * trip: every map arrives as an as_orderedmap, an as_pair as a two-element list, and a value
 * that cannot be packed (an as_rec) fails the selection with "Invalid options: cannot copy".
 *
 * Returns AEROSPIKE_ERR_PARAM for a NULL config, a NULL or unregistered name, a built-in name
 * (use its own setter), options that cannot be copied, an invalid table returned by the
 * factory, or while a client created from this config is connected; a factory error returns
 * the factory's status. The message names the selected name. On failure the previous
 * registration is unchanged. Built-in requirements such as the thread execution mode of the
 * AWS provider do not apply here; aerospike_connect() validates every provider. The exception
 * is a factory registered with as_config_register_binding_seed_provider(): in
 * AS_DISCOVERY_EXECUTION_TEND the selection fails with AEROSPIKE_ERR_PARAM ("Invalid seed
 * provider '<name>': Binding seed provider requires thread execution mode") before the factory
 * is called.
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_select_seed_provider(as_config* config, const char* name, const as_map* options,
	as_error* err);

/**
 * Select a registered address translator factory from code: call it with options and register
 * the instance it returns as with as_config_set_address_translator(). Same rules as
 * as_config_select_seed_provider().
 *
 * @relates as_config
 */
AS_EXTERN as_status
as_config_select_address_translator(as_config* config, const char* name,
	const as_map* options, as_error* err);

/**
 * Add seed host(s) from a string with format: hostname1[:tlsname1][:port1],...
 * Hostname may also be an IP address in the following formats.
 *
 * @code
 * IPv4: xxx.xxx.xxx.xxx
 * IPv6: [xxxx:xxxx:xxxx:xxxx:xxxx:xxxx:xxxx:xxxx]
 * IPv6: [xxxx::xxxx]
 * @endcode
 *
 * The host addresses will be copied.
 * The caller is responsible for the original string.
 *
 * An empty TLS name is the same as none: with TLS enabled, the host gets the
 * default TLS name (cluster_name, or the host name). See as_config_tls for how
 * the TLS name is matched against the server certificate.
 *
 * @code
 * as_config config;
 * as_config_init(&config);
 * as_config_add_hosts(&config, "host1,host2:3010,192.168.20.1:3020,[2001::1000]:3030", 3000);
 * @endcode
 *
 * @relates as_config
 */
AS_EXTERN bool
as_config_add_hosts(as_config* config, const char* string, uint16_t default_port);
	
/**
 * Add host to seed the cluster.
 * The host address will be copied.
 * The caller is responsible for the original address string.
 *
 * @code
 * as_config config;
 * as_config_init(&config);
 * as_config_add_host(&config, "127.0.0.1", 3000);
 * @endcode
 *
 * @relates as_config
 */
AS_EXTERN void
as_config_add_host(as_config* config, const char* address, uint16_t port);

/**
 * Remove all hosts.
 *
 * @relates as_config
 */
AS_EXTERN void
as_config_clear_hosts(as_config* config);

/**
 * User authentication for servers with restricted access.  The password will be stored by the
 * client. INTERNAL login sends a bcrypt hash of it, and EXTERNAL or EXTERNAL_INSECURE login
 * sends it in clear.
 *
 * Returns false if user or password is null/empty, or if user/password exceed the storage limits
 * (AS_USER_SIZE/AS_PASSWORD_SIZE). On a false return, config->user and config->password are left
 * completely untouched.
 *
 * @code
 * 	as_config config;
 * 	as_config_init(&config);
 * 	as_config_set_user(&config, "charlie", "mypassword");
 * @endcode
 *
 * @relates as_config
 */
AS_EXTERN bool
as_config_set_user(as_config* config, const char* user, const char* password);

/**
 * Free existing string if not null and copy value to string.
 */
AS_EXTERN void
as_config_set_string(char** str, const char* value);

/**
 * Set expected cluster name.
 *
 * @relates as_config
 */
static inline void
as_config_set_cluster_name(as_config* config, const char* cluster_name)
{
	as_config_set_string(&config->cluster_name, cluster_name);
}

/**
 * Set application identifier.
 *
 * @relates as_config
 */
static inline void
as_config_set_app_id(as_config* config, const char* app_id)
{
	as_config_set_string(&config->app_id, app_id);
}

/**
 * Set cluster event callback and user data.
 *
 * @relates as_config
 */
static inline void
as_config_set_cluster_event_callback(as_config* config, as_cluster_event_callback callback, void* udata)
{
	config->event_callback = callback;
	config->event_callback_udata = udata;
}

/**
 * Initialize global lua configuration to defaults.
 *
 * @relates as_config
 */
static inline void
as_config_lua_init(as_config_lua* lua)
{
	lua->cache_enabled = false;
	strcpy(lua->user_path, AS_CONFIG_LUA_USER_PATH);
}

/**
 * Set TLS path to a trusted CA certificate file.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_cafile(as_config* config, const char* cafile)
{
	as_config_set_string(&config->tls.cafile, cafile);
}

/**
 * Set string containing trusted CA certificate(s).
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_castring(as_config* config, const char* castring)
{
	as_config_set_string(&config->tls.castring, castring);
}

/**
 * Set TLS path to a directory of trusted certificates.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_capath(as_config* config, const char* capath)
{
	as_config_set_string(&config->tls.capath, capath);
}

/**
 * Set TLS enabled protocols.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_protocols(as_config* config, const char* protocols)
{
	as_config_set_string(&config->tls.protocols, protocols);
}

/**
 * Set TLS enabled cipher suites.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_cipher_suite(as_config* config, const char* cipher_suite)
{
	as_config_set_string(&config->tls.cipher_suite, cipher_suite);
}

/**
 * Set TLS path to a certificate blacklist file.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_cert_blacklist(as_config* config, const char* cert_blacklist)
{
	as_config_set_string(&config->tls.cert_blacklist, cert_blacklist);
}

/**
 * Set TLS path to the client's key for mutual authentication.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_keyfile(as_config* config, const char* keyfile)
{
	as_config_set_string(&config->tls.keyfile, keyfile);
}

/**
 * Set decryption password for the client's key.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_keyfile_pw(as_config* config, const char* pw)
{
	as_config_set_string(&config->tls.keyfile_pw, pw);
}

/**
 * Set client's key string for mutual authentication.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_keystring(as_config* config, const char* keystring)
{
	as_config_set_string(&config->tls.keystring, keystring);
}

/**
 * Set TLS path to the client's certificate chain file for mutual authentication.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_certfile(as_config* config, const char* certfile)
{
	as_config_set_string(&config->tls.certfile, certfile);
}

/**
 * Set client's certificate chain file string for mutual authentication.
 *
 * @relates as_config
 */
static inline void
as_config_tls_set_certstring(as_config* config, const char* certstring)
{
	as_config_set_string(&config->tls.certstring, certstring);
}

/**
 * Add TLS host to seed the cluster.
 * The host address and TLS name will be copied.
 * The caller is responsible for the original address string.
 *
 * An empty TLS name is the same as none: with TLS enabled, the host gets the
 * default TLS name (cluster_name, or the host name). See as_config_tls for how
 * the TLS name is matched against the server certificate.
 *
 * @code
 * as_config config;
 * as_config_init(&config);
 * as_config_tls_add_host(&config, "127.0.0.1", "node1.test.org", 3000);
 * @endcode
 *
 * @relates as_config
 */
AS_EXTERN void
as_config_tls_add_host(as_config* config, const char* address, const char* tls_name, uint16_t port);

/**
 * Set dynamic configuration file path.
 *
 * An altenate way to set the path is to set environment variable AEROSPIKE_CLIENT_CONFIG_URL
 * before running the application.
 *
 * @relates as_config
 */
static inline void
as_config_provider_set_path(as_config* config, const char* path)
{
	as_config_set_string(&config->config_provider.path, path);
}

/**
 * Set dynamic configuration file path and file modification check interval.
 * The interval is the number of cluster tend iterations.
 *
 * @relates as_config
 */
static inline void
as_config_provider_set(as_config* config, const char* path, uint32_t interval)
{
	as_config_provider_set_path(config, path);
	config->config_provider.interval = interval;
}

/**
 * Add rack id to list of server racks in order of preference. Only add racks that
 * are close to the client rack. Do not add racks that are far away from the client.
 * The client will still direct commands to far away racks if nodes on closer racks are not
 * available.
 *
 * rack_aware, AS_POLICY_REPLICA_PREFER_RACK and server rack configuration must also be
 * set to enable this functionality.
 *
 * @code
 * as_config config;
 * as_config_init(&config);
 * // Rack 4 is where the client machine is located.
 * as_config_add_rack_id(&config, 4);
 * // Rack 2 is located in same datacenter complex (maybe in a close by building).
 * as_config_add_rack_id(&config, 2);
 * // All other racks are far enough away that they are equally not preferred, so do not include
 * // them here.
 * @endcode
 *
 * @relates as_config
 */
AS_EXTERN void
as_config_add_rack_id(as_config* config, int rack_id);

/**
 * Convert string into as_auth_mode enum.
 */
AS_EXTERN bool
as_auth_mode_from_string(as_auth_mode* auth, const char* str);

/**
 * @private
 * Validate and modify max_error_rate and error_rate_window if not within bounds.
 */
void
as_config_massage_error_rate(as_config* config);

#ifdef __cplusplus
} // end extern "C"
#endif
