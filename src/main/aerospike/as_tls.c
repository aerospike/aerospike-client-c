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
#include <aerospike/as_tls.h>
#include <aerospike/as_atomic.h>
#include <aerospike/as_log_macros.h>
#include <aerospike/as_poll.h>
#include <aerospike/ssl_util.h>
#include <citrusleaf/cf_clock.h>
#include <openssl/conf.h>
#include <openssl/crypto.h>
#if OPENSSL_VERSION_NUMBER < 0x30000000L && !defined(OPENSSL_NO_ENGINE)
#include <openssl/engine.h>
#endif
#include <openssl/err.h>
#include <openssl/ssl.h>
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
#include <openssl/evp.h>
#include <openssl/provider.h>
#endif
#include <ctype.h>
#include <string.h>
#include <pthread.h>
#include <signal.h>

// Verify result of a certificate rejected for its TLS name.
#if defined(X509_V_ERR_HOSTNAME_MISMATCH)
#define AS_TLS_NAME_REJECTED X509_V_ERR_HOSTNAME_MISMATCH
#else
#define AS_TLS_NAME_REJECTED X509_V_ERR_APPLICATION_VERIFICATION
#endif

static void* cert_blacklist_read(const char * path);
static bool cert_blacklist_check(void* cert_blacklist,
								 const char* snhex,
								 const char* issuer_name);
static void cert_blacklist_destroy(void* cert_blacklist);

static void manage_sigpipe(void);

static bool s_tls_inited = false;
static pthread_mutex_t s_tls_init_mutex = PTHREAD_MUTEX_INITIALIZER;
static int s_ex_name_index = -1;
static int s_ex_ctxt_index = -1;

// TLS 1.3 needs OpenSSL 1.1.1 (SSL_OP_NO_TLSv1_3, SSL_CTX_set_ciphersuites).
#if OPENSSL_VERSION_NUMBER >= 0x10101000L && defined(SSL_OP_NO_TLSv1_3) && \
	!defined(OPENSSL_NO_TLS1_3) && !defined(LIBRESSL_VERSION_NUMBER)
#define AS_TLS_HAS_TLS13 1
#define AS_TLS_TLS13_BIT (1<<5)
#else
#define AS_TLS_HAS_TLS13 0
#define AS_TLS_TLS13_BIT 0
#endif

typedef enum as_tls_protocol_e {
	// SSLv2 is always disabled per RFC 6176, we maintain knowledge of
	// it so we can give helpful error messages ...
	
	AS_TLS_PROTOCOL_SSLV2	= (1<<0),
	AS_TLS_PROTOCOL_SSLV3	= (1<<1),
	AS_TLS_PROTOCOL_TLSV1	= (1<<2),
	AS_TLS_PROTOCOL_TLSV1_1	= (1<<3),
	AS_TLS_PROTOCOL_TLSV1_2	= (1<<4),
	AS_TLS_PROTOCOL_TLSV1_3	= (1<<5),

	AS_TLS_PROTOCOL_NONE	= 0x00,

	// TLS versions before 1.3.
	AS_TLS_PROTOCOL_LEGACY	= (AS_TLS_PROTOCOL_TLSV1 |
							   AS_TLS_PROTOCOL_TLSV1_1 |
							   AS_TLS_PROTOCOL_TLSV1_2),

	// "all" and the default only contain TLS 1.3 when OpenSSL supports it.
	AS_TLS_PROTOCOL_ALL		= (AS_TLS_PROTOCOL_LEGACY | AS_TLS_TLS13_BIT),

	AS_TLS_PROTOCOL_DEFAULT	= (AS_TLS_PROTOCOL_TLSV1_2 | AS_TLS_TLS13_BIT),
	
} as_tls_protocol;

typedef struct as_tls_protocol_info_s {
	// Selected protocols (as_tls_protocol bits).
	uint16_t protocols;

	// TLSv1 and TLSv1.1 named explicitly (not through "all" or "-").
	uint16_t explicit_old;

	// TLSv1.3 was named in the protocols string (not only supplied by "all" or the default).
	bool explicit_13;

	// TLS 1.3 came only from "all" and was dropped because "missing" lies
	// between it and an older selected version.
	bool dropped_13;
	const char* missing;
} as_tls_protocol_info;

// OpenSSL's cipher list separators.
#define AS_TLS_CIPHER_DELIM ": ,;"

// Parses a copy of the protocols string (strtok_r writes into its input).
static as_status
protocols_parse_copy(char* copy, const char* original, as_tls_protocol_info* info,
					 as_error* errp)
{
	uint16_t protocols = AS_TLS_PROTOCOL_NONE;
	uint16_t explicit_old = AS_TLS_PROTOCOL_NONE;
	bool explicit_13 = false;

	// Versions can be separated by spaces, tabs or commas.
	char const* delim = " \t,";
	char* saveptr = NULL;
	for (char* tok = strtok_r(copy, delim, &saveptr);
		 tok != NULL;
		 tok = strtok_r(NULL, delim, &saveptr)) {
		char act = '\0';
		uint16_t current;

		// Is there a +/- prefix?
		if ((*tok == '+') || (*tok == '-')) {
			act = *tok;
			++tok;
		}
		
		if (strcasecmp(tok, "SSLv2") == 0) {
			return as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
										"SSLv2 not supported (RFC 6176)");
		}
		else if (strcasecmp(tok, "SSLv3") == 0) {
			return as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
										"SSLv3 not supported");
		}
		else if (strcasecmp(tok, "TLSv1") == 0) {
			current = AS_TLS_PROTOCOL_TLSV1;
		}
		else if (strcasecmp(tok, "TLSv1.1") == 0) {
			current = AS_TLS_PROTOCOL_TLSV1_1;
		}
		else if (strcasecmp(tok, "TLSv1.2") == 0) {
			current = AS_TLS_PROTOCOL_TLSV1_2;
		}
		else if (strcasecmp(tok, "TLSv1.3") == 0) {
#if ! AS_TLS_HAS_TLS13
			// Removing TLS 1.3 is a no-op when it can't be selected anyway.
			if (act != '-') {
				return as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
									   "TLSv1.3 requires OpenSSL 1.1.1 or later built with "
									   "TLS 1.3 support; this client was built with %s",
									   OPENSSL_VERSION_TEXT);
			}
#endif
			current = AS_TLS_PROTOCOL_TLSV1_3;
			explicit_13 = (act != '-');
		}
		else if (strcasecmp(tok, "all") == 0) {
			current = AS_TLS_PROTOCOL_ALL;
		}
		else {
			return as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
								   "unknown TLS protocol %s", tok);
		}

		if (act != '-' &&
			(current == AS_TLS_PROTOCOL_TLSV1 || current == AS_TLS_PROTOCOL_TLSV1_1)) {
			explicit_old |= current;
		}

		if (act == '-') {
			protocols &= ~current;
		}
		else if (act == '+') {
			protocols |= current;
		}
		else {
			if (protocols != AS_TLS_PROTOCOL_NONE) {
				return as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
						   "TLS protocol %s overrides already set parameters."
									   "Check if a +/- prefix is missing ...",
									   tok);
			}
			protocols = current;
		}
	}

	// Nothing selected, for example "", "-all" or "-TLSv1.3": every handshake would fail.
	if (protocols == AS_TLS_PROTOCOL_NONE) {
		return as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
				"TLS protocols '%s' select no protocol version - name at least one "
				"(for example TLSv1.2 or TLSv1.3), or leave protocols unset (NULL) "
				"for the default", original);
	}

	// A version that was added and then removed is not selected.
	explicit_old &= protocols;
	explicit_13 = explicit_13 && (protocols & AS_TLS_PROTOCOL_TLSV1_3) != 0;

	info->dropped_13 = false;
	info->missing = NULL;

	// TLS 1.3 together with an older version needs every version in between.
	if ((protocols & AS_TLS_PROTOCOL_TLSV1_3) && (protocols & AS_TLS_PROTOCOL_LEGACY)) {
		static const struct {
			uint16_t bit;
			const char* name;
		} older[] = {
			{AS_TLS_PROTOCOL_TLSV1, "TLSv1"},
			{AS_TLS_PROTOCOL_TLSV1_1, "TLSv1.1"},
			{AS_TLS_PROTOCOL_TLSV1_2, "TLSv1.2"},
		};

		const char* missing = NULL;
		bool found_lowest = false;

		for (uint32_t i = 0; i < sizeof(older) / sizeof(older[0]); i++) {
			if (protocols & older[i].bit) {
				found_lowest = true;
			}
			else if (found_lowest) {
				missing = older[i].name;
				break;
			}
		}

		if (missing) {
			if (explicit_13) {
				return as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
						"TLS protocols '%s' allow TLSv1.3 and an older version but not "
						"%s between them - add %s or remove the older version",
						original, missing, missing);
			}

			// TLS 1.3 only came from "all" (for example "all -TLSv1.2"): keep
			// offering the versions that earlier client releases offered.
			protocols &= ~AS_TLS_PROTOCOL_TLSV1_3;
			info->dropped_13 = true;
			info->missing = missing;
		}
	}

	info->protocols = protocols;
	info->explicit_old = explicit_old;
	info->explicit_13 = explicit_13;
	return AEROSPIKE_OK;
}

static as_status
protocols_parse(const as_config_tls* tlscfg, as_tls_protocol_info* info, as_error* errp)
{
	// In case we don't make it all the way through ...
	memset(info, 0, sizeof(*info));
	info->protocols = AS_TLS_PROTOCOL_NONE;

	// If no protocol_spec is provided, use a default value.
	if (! tlscfg->protocols) {
		info->protocols = AS_TLS_PROTOCOL_DEFAULT;
		return AEROSPIKE_OK;
	}

	char* copy = cf_strdup(tlscfg->protocols);
	as_status status = protocols_parse_copy(copy, tlscfg->protocols, info, errp);
	cf_free(copy);
	return status;
}

static int
wait_socket(as_socket_fd fd, uint32_t socket_timeout, uint64_t deadline, bool read)
{
	as_poll poll;
	as_poll_init(&poll, fd);

	uint32_t timeout;
	int rv;

	while (true) {
		if (deadline > 0) {
			uint64_t now = cf_getms();

			if (now >= deadline) {
				rv = 1;  // timeout
				break;
			}

			timeout = (uint32_t)(deadline - now);

			if (socket_timeout > 0 && socket_timeout < timeout) {
				timeout = socket_timeout;
			}
		}
		else {
			timeout = socket_timeout;
		}

		rv = as_poll_socket(&poll, fd, timeout, read);

		if (rv > 0) {
			rv = 0;  // success
			break;
		}

		if (rv == 0) {
			rv = 1;  // timeout
			break;
		}

		if (rv < 0) {
			break;  // error
		}
	}

	as_poll_destroy(&poll);
	return rv;
}

#if OPENSSL_VERSION_NUMBER < 0x10100000L && !defined USE_XDR
static pthread_mutex_t *lock_cs;

static void
pthreads_locking_callback(int mode, int type, const char *file, int line)
{
	if (mode & CRYPTO_LOCK) {
		pthread_mutex_lock(&(lock_cs[type]));
	}
	else {
		pthread_mutex_unlock(&(lock_cs[type]));
	}
}

static void
pthreads_thread_id(CRYPTO_THREADID *tid)
{
#if !defined(_MSC_VER)
	CRYPTO_THREADID_set_numeric(tid, (unsigned long)pthread_self());
#else
	CRYPTO_THREADID_set_pointer(tid, pthread_self().p);
#endif
}

static void
threading_setup(void)
{
	int i;

	lock_cs = cf_malloc(CRYPTO_num_locks() * sizeof(pthread_mutex_t));
	for (i = 0; i < CRYPTO_num_locks(); i++) {
		pthread_mutex_init(&(lock_cs[i]), NULL);
	}

	CRYPTO_THREADID_set_callback(pthreads_thread_id);
	CRYPTO_set_locking_callback(pthreads_locking_callback);
}

static void
threading_cleanup(void)
{
	int i;

	CRYPTO_set_locking_callback(NULL);
	for (i = 0; i < CRYPTO_num_locks(); i++) {
		pthread_mutex_destroy(&(lock_cs[i]));
	}
	cf_free(lock_cs);
}
#endif

void
as_tls_check_init(void)
{
	// Bail if we've already initialized.
	if (s_tls_inited) {
		return;
	}

	// Acquire the initialization mutex.
	pthread_mutex_lock(&s_tls_init_mutex);

	// Check the flag again, in case we lost a race.
	if (! s_tls_inited) {
#if OPENSSL_VERSION_NUMBER < 0x10100000L && !defined USE_XDR
		OpenSSL_add_all_algorithms();
		ERR_load_BIO_strings();
		ERR_load_crypto_strings();
		SSL_load_error_strings();
		SSL_library_init();

		threading_setup();

		// Install an atexit handler to cleanup.
		atexit(as_tls_cleanup);
#endif

		s_ex_name_index = SSL_get_ex_new_index(0, NULL, NULL, NULL, NULL);
		s_ex_ctxt_index = SSL_get_ex_new_index(0, NULL, NULL, NULL, NULL);
				
		s_tls_inited = true;
	}

	pthread_mutex_unlock(&s_tls_init_mutex);
}

void
as_tls_manage_sigpipe(void)
{
	manage_sigpipe();
}

bool
as_fips_mode(void)
{
	as_tls_check_init();

#if OPENSSL_VERSION_NUMBER >= 0x30000000L
	// Check the provider first. On a host that requires FIPS but has no FIPS module, Ubuntu 26.04's
	// OpenSSL falls back to normal mode at the first provider activation and clears the request.
	bool provider = OSSL_PROVIDER_available(NULL, "fips") == 1;
	bool requested = EVP_default_properties_is_fips_enabled(NULL) == 1;

	if (requested && ! provider) {
		static uint8_t warned = 0;

		if (as_cas_uint8(&warned, 0, 1)) {
			as_log_warn("OpenSSL requires FIPS mode, but no FIPS provider is loaded. The client "
				"still runs in FIPS mode: no bcrypt, and INTERNAL auth is refused. Load a FIPS "
				"provider or stop requiring FIPS mode.");
		}
	}
	return requested;
#elif !defined(LIBRESSL_VERSION_NUMBER)
	return FIPS_mode() != 0;
#else
	return false;
#endif
}

void
as_tls_cleanup(void)
{
	// Skip if we were never initialized.
	if (! s_tls_inited) {
		return;
	}

#if !defined USE_XDR
	// Cleanup global OpenSSL state, must be after all other OpenSSL
	// API calls, of course ...

#if OPENSSL_VERSION_NUMBER < 0x10100000L
	threading_cleanup();
#endif

	// https://wiki.openssl.org/index.php/Library_Initialization#Cleanup
	//
#if OPENSSL_VERSION_NUMBER < 0x10100000L
	FIPS_mode_set(0);
#elif OPENSSL_VERSION_NUMBER == 0x10100000L
	FIPS_module_mode_set(0);
#endif
#if OPENSSL_VERSION_NUMBER < 0x30000000L && !defined(OPENSSL_NO_ENGINE)
	ENGINE_cleanup();
#endif
	CONF_modules_unload(1);
	EVP_cleanup();
	as_tls_thread_cleanup();
	CRYPTO_cleanup_all_ex_data();
	ERR_free_strings();

	// http://stackoverflow.com/questions/29845527/how-to-properly-uninitialize-openssl
	STACK_OF(SSL_COMP) *ssl_comp_methods = SSL_COMP_get_compression_methods();
	if (ssl_comp_methods != NULL) {
		sk_SSL_COMP_free(ssl_comp_methods);
	}
#endif
}

void
as_tls_thread_cleanup(void)
{
	// Skip if we were never initialized.
	if (! s_tls_inited) {
		return;
	}
#if OPENSSL_VERSION_NUMBER < 0x10100000L
	ERR_remove_state(0);
#endif
}

//---------------------------------
// Certificate identity matching
//---------------------------------

static inline unsigned char
tls_ascii_lower(unsigned char c)
{
	return (c >= 'A' && c <= 'Z') ? (unsigned char)(c + ('a' - 'A')) : c;
}

static bool
tls_ascii_equals(const char* a, size_t a_len, const char* b, size_t b_len)
{
	if (a_len != b_len) {
		return false;
	}

	for (size_t i = 0; i < a_len; i++) {
		if (tls_ascii_lower((unsigned char)a[i]) != tls_ascii_lower((unsigned char)b[i])) {
			return false;
		}
	}
	return true;
}

// Strict dotted-quad parse. Rejects leading zeros, missing octets and values above 255.
static bool
tls_parse_ipv4(const char* s, uint8_t* out)
{
	for (int i = 0; i < 4; i++) {
		if (*s < '0' || *s > '9') {
			return false;
		}

		const char* start = s;
		uint32_t val = 0;

		while (*s >= '0' && *s <= '9') {
			val = val * 10 + (uint32_t)(*s - '0');

			if (val > 255) {
				return false;
			}
			s++;
		}

		if (s - start > 1 && *start == '0') {
			return false;
		}

		out[i] = (uint8_t)val;

		if (i < 3) {
			if (*s != '.') {
				return false;
			}
			s++;
		}
	}
	return *s == 0;
}

typedef enum {
	TLS_ID_DNS,
	TLS_ID_IP,
	TLS_ID_INVALID_IP
} tls_id_kind;

// Classify the reference identifier without resolving it. A dotted or colon shaped identifier
// that is not a valid literal is an IP identifier that can never match.
static tls_id_kind
tls_classify_identifier(const char* id, uint8_t* ip, int* ip_len)
{
	if (tls_parse_ipv4(id, ip)) {
		*ip_len = 4;
		return TLS_ID_IP;
	}

	if (strchr(id, ':')) {
		if (inet_pton(AF_INET6, id, ip) == 1) {
			*ip_len = 16;
			return TLS_ID_IP;
		}
		return TLS_ID_INVALID_IP;
	}

	bool digits_and_dots = *id != 0;

	for (const char* p = id; *p; p++) {
		if ((*p < '0' || *p > '9') && *p != '.') {
			digits_and_dots = false;
			break;
		}
	}
	return (digits_and_dots && strchr(id, '.')) ? TLS_ID_INVALID_IP : TLS_ID_DNS;
}

static bool
tls_match_dns_san(const char* pattern, size_t plen, const char* id)
{
	if (plen == 0 || memchr(pattern, 0, plen) != NULL) {
		return false;
	}

	size_t id_len = strlen(id);

	if (id_len == 0) {
		return false;
	}

	const char* star = memchr(pattern, '*', plen);

	if (! star) {
		return tls_ascii_equals(pattern, plen, id, id_len);
	}

	// Only a sole '*' as the whole left-most label is allowed.
	if (star != pattern || plen < 3 || pattern[1] != '.' || memchr(pattern + 1, '*', plen - 1) != NULL) {
		return false;
	}

	// The wildcard matches exactly one non-empty label.
	const char* dot = strchr(id, '.');

	if (! dot || dot == id) {
		return false;
	}
	return tls_ascii_equals(pattern + 1, plen - 1, dot, id_len - (size_t)(dot - id));
}

bool
as_tls_match_identity_strict(X509* cert, const char* identifier)
{
	if (! cert || ! identifier || *identifier == 0) {
		return false;
	}

	uint8_t ip[16];
	int ip_len = 0;
	tls_id_kind kind = tls_classify_identifier(identifier, ip, &ip_len);

	if (kind == TLS_ID_INVALID_IP) {
		return false;
	}

	GENERAL_NAMES* sans = X509_get_ext_d2i(cert, NID_subject_alt_name, NULL, NULL);

	if (! sans) {
		return false;
	}

	bool matched = false;
	int n = sk_GENERAL_NAME_num(sans);

	for (int i = 0; i < n && ! matched; i++) {
		GENERAL_NAME* gn = sk_GENERAL_NAME_value(sans, i);

		if (kind == TLS_ID_IP) {
			if (gn->type == GEN_IPADD) {
				ASN1_OCTET_STRING* addr = gn->d.iPAddress;
#if OPENSSL_VERSION_NUMBER < 0x10100000L
				const unsigned char* data = ASN1_STRING_data(addr);
#else
				const unsigned char* data = ASN1_STRING_get0_data(addr);
#endif
				matched = ASN1_STRING_length(addr) == ip_len && memcmp(data, ip, (size_t)ip_len) == 0;
			}
		}
		else if (gn->type == GEN_DNS) {
			ASN1_IA5STRING* dns = gn->d.dNSName;
#if OPENSSL_VERSION_NUMBER < 0x10100000L
			const char* data = (const char*)ASN1_STRING_data(dns);
#else
			const char* data = (const char*)ASN1_STRING_get0_data(dns);
#endif
			int len = ASN1_STRING_length(dns);
			matched = len > 0 && tls_match_dns_san(data, (size_t)len, identifier);
		}
	}
	GENERAL_NAMES_free(sans);
	return matched;
}

// Names already warned about. The set lives for the process.
static pthread_mutex_t s_legacy_lock = PTHREAD_MUTEX_INITIALIZER;
static char** s_legacy_warned = NULL;
static uint32_t s_legacy_warned_size = 0;
static uint32_t s_legacy_warned_capacity = 0;

static void
tls_warn_legacy_once(const char* identifier)
{
	pthread_mutex_lock(&s_legacy_lock);

	for (uint32_t i = 0; i < s_legacy_warned_size; i++) {
		if (strcmp(s_legacy_warned[i], identifier) == 0) {
			pthread_mutex_unlock(&s_legacy_lock);
			return;
		}
	}

	if (s_legacy_warned_size == s_legacy_warned_capacity) {
		s_legacy_warned_capacity = s_legacy_warned_capacity ? s_legacy_warned_capacity * 2 : 16;
		s_legacy_warned = cf_realloc(s_legacy_warned, s_legacy_warned_capacity * sizeof(char*));
	}
	s_legacy_warned[s_legacy_warned_size++] = cf_strdup(identifier);
	pthread_mutex_unlock(&s_legacy_lock);

	as_log_warn("TLS certificate matched '%s' only through the legacy name check, which is not "
		"RFC 9525 compliant (for example CN matching or non-conforming wildcards). This "
		"fallback is deprecated and will be rejected in a future major release. Issue a "
		"certificate with a matching SAN dNSName or iPAddress entry", identifier);
}

as_tls_match_kind
as_tls_match_identity(X509* cert, const char* identifier)
{
	if (as_tls_match_identity_strict(cert, identifier)) {
		return AS_TLS_MATCH_STRICT;
	}

	// Deprecated compatibility fallback, identical to the matching before FR-45.
	if (cert && identifier && as_tls_match_name(cert, identifier, true)) {
		tls_warn_legacy_once(identifier);
		return AS_TLS_MATCH_LEGACY;
	}
	return AS_TLS_MATCH_NONE;
}

static int verify_callback(int preverify_ok, X509_STORE_CTX* ctx)
{
	// If the cert has already failed we're done.
	if (! preverify_ok) {
		return preverify_ok;
	}

	SSL* ssl = X509_STORE_CTX_get_ex_data(
					ctx, SSL_get_ex_data_X509_STORE_CTX_idx());

	// The verify callback is called for each cert in the chain.
	
	X509* current_cert = X509_STORE_CTX_get_current_cert(ctx);

	as_tls_context* asctxt = SSL_get_ex_data(ssl, s_ex_ctxt_index);
	if (! asctxt) {
		as_log_warn("Missing as_tls_context in TLS verify callback");
		return 0;
	}

	pthread_mutex_lock(&asctxt->lock);

	if (asctxt->cert_blacklist) {
		// Is this cert blacklisted?
		char name[256];
		// OpenSSL 4.0 made X509_get_issuer_name() return a const pointer.
		// X509_NAME_oneline() accepts a const pointer, so use const from
		// OpenSSL 3.0 onward to cover both 3.x and 4.x.
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
		const X509_NAME* iname = X509_get_issuer_name(current_cert);
#else
		X509_NAME* iname = X509_get_issuer_name(current_cert);
#endif
		X509_NAME_oneline(iname, name, sizeof(name));
		
		ASN1_INTEGER* sn = X509_get_serialNumber(current_cert);
		BIGNUM* snbn = ASN1_INTEGER_to_BN(sn, NULL);
		char* snhex = BN_bn2hex(snbn);

		as_log_info("CERT: %s %s", snhex, name);

		bool blacklisted =
			cert_blacklist_check(asctxt->cert_blacklist, snhex, name);

		OPENSSL_free(snhex);
		BN_free(snbn);

		if (blacklisted) {
			as_log_warn("CERT: BLACKLISTED");
			pthread_mutex_unlock(&asctxt->lock);
			return 0;
		}
	}

	pthread_mutex_unlock(&asctxt->lock);

	// If this is the peer cert, check the name
#if OPENSSL_VERSION_NUMBER >= 0x10100000L
	X509* cert = X509_STORE_CTX_get0_cert(ctx);
#else
	X509* cert = ctx->cert;
#endif

	if (current_cert == cert) {
		char * hostname = SSL_get_ex_data(ssl, s_ex_name_index);

		if (! hostname) {
			as_log_warn("Missing hostname in TLS verify callback");
			return 0;
		}

		bool matched = as_tls_match_identity(cert, hostname) != AS_TLS_MATCH_NONE;

		if (! matched) {
			// Marks the rejection for as_tls_rejected_name().
			X509_STORE_CTX_set_error(ctx, AS_TLS_NAME_REJECTED);
			as_log_warn("Invalid TLS name: %s", hostname);
			return 0;
		}

		as_log_debug("TLS name '%s' matches", hostname);
		return 1;
	}

	// If we make it here we are a root or chain cert and are not
	// blacklisted.
	return 1;
}

static int
password_cb(char* buf, int size, int rwflag, void* udata)
{
	char* pw = udata;

	if (pw == NULL) {
		return 0;
	}

	int pw_len = (int)strlen(pw);

	if (pw_len > size) {
		return 0;
	}

	memcpy(buf, pw, pw_len);
	return pw_len;
}

static bool
as_tls_load_ca_str(SSL_CTX* ctx, char* cert_str)
{
	BIO* cert_bio = BIO_new_mem_buf(cert_str, -1);

	if (cert_bio == NULL) {
		return false;
	}

	X509* cert;
	int count = 0;

	while ((cert = PEM_read_bio_X509(cert_bio, NULL, 0, NULL)) != NULL) {
		X509_STORE* store = SSL_CTX_get_cert_store(ctx);
		int rv = X509_STORE_add_cert(store, cert);

		if (rv == 1) {
			count++;
		}
		else {
			as_log_warn("Failed to add TLS certificate from string");
		}

		X509_free(cert);
	}

	// Above loop always ends with an error - clear it so it doesn't affect
	// subsequent SSL calls in this thread.
	ERR_clear_error();
	BIO_vfree(cert_bio);

	if (count == 0) {
		return false;
	}
	return true;
}

static bool
as_tls_load_cert_chain_str(SSL_CTX* ctx, char* cert_str)
{
	BIO* cert_bio = BIO_new_mem_buf(cert_str, -1);

	if (cert_bio == NULL) {
		return false;
	}

	STACK_OF(X509_INFO)* inf = PEM_X509_INFO_read_bio(cert_bio, NULL, NULL, NULL);

	if (!inf) {
		BIO_free(cert_bio);
		return false;
	}

	/* Iterate over contents of the PEM buffer, and add certs. */
	bool first = true;

	for (int i = 0; i < sk_X509_INFO_num(inf); i++) {
		X509_INFO* itmp = sk_X509_INFO_value(inf, i);

		if (itmp->x509) {
			/* First cert is server cert. Remaining, if any, are intermediate certs. */
			if (first) {
				first = false;

				/*
				 * Set server certificate. Note that this operation increments the
				 * reference count, which means that it is okay for cleanup to free it.
				 */
				if (!SSL_CTX_use_certificate(ctx, itmp->x509)) {
					goto Error;
				}

				if (ERR_peek_error() != 0) {
					goto Error;
				}

				/* Get ready to store intermediate certs, if any. */
				SSL_CTX_clear_chain_certs(ctx);
			}
			else
			{
				/* Add intermediate cert to chain. */
				if (!SSL_CTX_add0_chain_cert(ctx, itmp->x509)) {
					goto Error;
				}

				/*
				 * Above function doesn't increment cert reference count. NULL the info
				 * reference to it in order to prevent it from being freed during cleanup.
				 */
				itmp->x509 = NULL;
			}
		}
	}

	sk_X509_INFO_pop_free(inf, X509_INFO_free);
	BIO_free(cert_bio);
	return true;

Error:
	sk_X509_INFO_pop_free(inf, X509_INFO_free);
	BIO_free(cert_bio);
	return false;
}

static as_status
as_tls_read_private_key(as_tls_context* ctx, BIO* bio, const char* password, as_error* err)
{
	EVP_PKEY* pkey = PEM_read_bio_PrivateKey(bio, NULL, password_cb, (void*)password);

	if (!pkey) {
		unsigned long errcode = ERR_get_error();

		if (ERR_GET_REASON(errcode) == PEM_R_BAD_PASSWORD_READ) {
			if (password == NULL) {
				return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
					"Private key password is required: %u", errcode);
			}
			else {
				return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
					"Private key password is invalid: %u", errcode);
			}
		}

		if (ERR_GET_REASON(errcode) == EVP_R_BAD_DECRYPT) {
			return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
				"Failed to decrypt private key: %u", errcode);
		}

		char errbuf[1024];
        ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
		return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
			"PEM_read_bio_PrivateKey failed: %s", errbuf);
	}

	ctx->pkey = pkey;
	int rv = SSL_CTX_use_PrivateKey(ctx->ssl_ctx, pkey);

	if (rv != 1) {
		return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
			"SSL_CTX_use_PrivateKey failed: %d", rv);
	}
	return AEROSPIKE_OK;
}

static as_status
as_tls_read_private_key_string(as_config_tls* tlscfg, as_tls_context* ctx, as_error* err)
{
	BIO* bio = BIO_new_mem_buf(tlscfg->keystring, -1);

	if (!bio) {
		return as_error_set_message(err, AEROSPIKE_ERR_TLS_ERROR, "BIO_new_mem_buf failed");
	}

	as_status status = as_tls_read_private_key(ctx, bio, tlscfg->keyfile_pw, err);
	BIO_free(bio);
	return status;
}

static as_status
as_tls_read_private_key_file(as_config_tls* tlscfg, as_tls_context* ctx, as_error* err)
{
	BIO* bio = BIO_new_file(tlscfg->keyfile, "r");

	if (!bio) {
		return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
			"Failed to open key file %s: %s", tlscfg->keyfile);
	}

	as_status status = as_tls_read_private_key(ctx, bio, tlscfg->keyfile_pw, err);
	BIO_free(bio);
	return status;
}

static void
protocols_log_warnings(const as_config_tls* tlscfg, const as_tls_protocol_info* pinfo)
{
	const char* spec = tlscfg->protocols;

	if (pinfo->dropped_13) {
		as_log_warn("TLS protocols '%s' include TLSv1.3 only through 'all' and leave out %s "
					"between it and the older versions, so TLSv1.3 is not offered (the "
					"offered versions are the same as in earlier client releases) - "
					"add %s to offer TLSv1.3",
					spec, pinfo->missing, pinfo->missing);
	}

#if OPENSSL_VERSION_NUMBER >= 0x10100000L
	// OpenSSL only uses the lowest contiguous run of enabled versions.
	if (pinfo->protocols == (AS_TLS_PROTOCOL_TLSV1 | AS_TLS_PROTOCOL_TLSV1_2)) {
		as_log_warn("TLS protocols '%s' skip TLSv1.1, so OpenSSL uses only the lowest "
					"contiguous run of enabled versions (TLSv1, unless the system OpenSSL "
					"configuration sets a higher minimum)", spec);
	}
#endif

	if (pinfo->explicit_old) {
		bool both = pinfo->explicit_old == (AS_TLS_PROTOCOL_TLSV1 | AS_TLS_PROTOCOL_TLSV1_1);
		const char* names = both ? "TLSv1 and TLSv1.1" :
			(pinfo->explicit_old == AS_TLS_PROTOCOL_TLSV1 ? "TLSv1" : "TLSv1.1");

		as_log_warn("TLS protocols '%s' name %s, which %s deprecated and will be removed in "
					"a future major release", spec, names, both ? "are" : "is");
	}
}

// TLS 1.3 suite names start with "TLS_" (case-insensitive, like the server), optionally
// behind a '!', '-' or '+' that only cipher list rules use.
static bool
is_tls13_name(const char* tok, bool* prefixed)
{
	*prefixed = (*tok == '!' || *tok == '-' || *tok == '+');

	if (*prefixed) {
		tok++;
	}
	return strncasecmp(tok, "TLS_", 4) == 0;
}

static void
append_name(char* dst, const char* name)
{
	if (*dst != '\0') {
		strcat(dst, ":");
	}
	strcat(dst, name);
}

static void
warn_default_tls13_suites(void)
{
	as_log_warn("TLS cipher_suite names no TLS 1.3 suite, so TLS 1.3 uses "
				"OpenSSL's default suites");
}

#if AS_TLS_HAS_TLS13
// Accepts a TLS 1.3 suite only if OpenSSL takes it and lists it. The check is needed because
// OpenSSL 3.x ignores unknown names in a list.
static bool
tls13_suite_usable(SSL_CTX* ssl_ctx, const char* name)
{
	bool usable = false;

	if (SSL_CTX_set_ciphersuites(ssl_ctx, name) == 1) {
		STACK_OF(SSL_CIPHER)* ciphers = SSL_CTX_get_ciphers(ssl_ctx);
		int n = sk_SSL_CIPHER_num(ciphers);

		for (int i = 0; i < n; i++) {
			const SSL_CIPHER* c = sk_SSL_CIPHER_value(ciphers, i);

			if (strcmp(SSL_CIPHER_get_version(c), "TLSv1.3") == 0 &&
				strcmp(SSL_CIPHER_get_name(c), name) == 0) {
				usable = true;
				break;
			}
		}
	}

	// Failed calls leave entries in the thread's error queue.
	ERR_clear_error();
	return usable;
}

// Joins the TLS 1.3 suites of the context, in order, with ':'.
static void
tls13_suites_get(SSL_CTX* ssl_ctx, char* buf, size_t size)
{
	STACK_OF(SSL_CIPHER)* ciphers = SSL_CTX_get_ciphers(ssl_ctx);
	int n = sk_SSL_CIPHER_num(ciphers);
	size_t len = 0;
	buf[0] = '\0';

	for (int i = 0; i < n; i++) {
		const SSL_CIPHER* c = sk_SSL_CIPHER_value(ciphers, i);

		if (strcmp(SSL_CIPHER_get_version(c), "TLSv1.3") == 0) {
			len += (size_t)snprintf(buf + len, size - len, "%s%s", len > 0 ? ":" : "",
									SSL_CIPHER_get_name(c));

			if (len >= size) {
				break;
			}
		}
	}
}

// Applies the TLS 1.3 names of list. When TLSv1.3 is named in protocols (strict), prefixed names
// and a list without any usable suite are errors, as in the server. When TLS 1.3 comes only from
// "all" or the default, such names are ignored with a warning and OpenSSL's default TLS 1.3
// suites stay in use, so that cipher_suite strings that predate TLS 1.3 support keep working.
static as_status
tls13_suites_setup(SSL_CTX* ssl_ctx, const char* list, bool strict, as_error* errp)
{
	char* copy = cf_strdup(list);
	char* valid = cf_malloc(strlen(list) + 1);
	valid[0] = '\0';

	// Probing replaces the context's TLS 1.3 suites, so keep the defaults for the fallback.
	char defaults[512];
	tls13_suites_get(ssl_ctx, defaults, sizeof(defaults));

	char* saveptr = NULL;
	for (char* tok = strtok_r(copy, AS_TLS_CIPHER_DELIM, &saveptr);
		 tok != NULL;
		 tok = strtok_r(NULL, AS_TLS_CIPHER_DELIM, &saveptr)) {
		bool prefixed;

		if (! is_tls13_name(tok, &prefixed)) {
			continue;
		}

		if (prefixed) {
			if (strict) {
				as_status status = as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
						"TLS cipher_suite: TLS 1.3 suite '%s' has a '!', '-', or '+' prefix, "
						"which TLS 1.3 suites don't take - list the TLS 1.3 suites to allow, "
						"in order of preference", tok);
				cf_free(valid);
				cf_free(copy);
				return status;
			}

			as_log_warn("TLS cipher_suite: ignoring TLS 1.3 name '%s', which has a '!', '-', "
						"or '+' prefix that TLS 1.3 suites don't take - list the TLS 1.3 "
						"suites to allow, in order of preference", tok);
			continue;
		}

		if (tls13_suite_usable(ssl_ctx, tok)) {
			append_name(valid, tok);
		}
		else {
			as_log_warn("TLS cipher_suite: ignoring TLS 1.3 suite '%s', which OpenSSL does "
						"not know or cannot use here", tok);
		}
	}

	as_status status = AEROSPIKE_OK;

	if (valid[0] == '\0') {
		if (strict) {
			status = as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
					"TLS cipher_suite: no usable TLS 1.3 cipher suite");
		}
		else {
			// Same as a cipher_suite without TLS 1.3 names.
			if (SSL_CTX_set_ciphersuites(ssl_ctx, defaults) != 1) {
				ERR_clear_error();
				status = as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
						"TLS cipher_suite: bad TLS 1.3 cipher suites");
			}
			else {
				warn_default_tls13_suites();
			}
		}
	}
	else if (SSL_CTX_set_ciphersuites(ssl_ctx, valid) != 1) {
		ERR_clear_error();
		status = as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
				"TLS cipher_suite: bad TLS 1.3 cipher suites");
	}

	cf_free(valid);
	cf_free(copy);
	return status;
}
#endif

// Applies cipher_suite: TLS 1.3 names go to SSL_CTX_set_ciphersuites() and the rest to
// SSL_CTX_set_cipher_list(), because each only understands its own kind of names.
static as_status
cipher_suite_setup(const as_config_tls* tlscfg, SSL_CTX* ssl_ctx, uint16_t protocols,
				   bool explicit_13, as_error* errp)
{
	const char* cipher_suite = tlscfg->cipher_suite;
	bool tls13_selected = (protocols & AS_TLS_PROTOCOL_TLSV1_3) != 0;
	size_t len = strlen(cipher_suite);

	// Split the names. Without TLS 1.3 names the string goes to OpenSSL unchanged.
	char* copy = cf_strdup(cipher_suite);
	char* legacy = cf_malloc(len + 1);
	legacy[0] = '\0';
	uint32_t n13 = 0;

	char* saveptr = NULL;
	for (char* tok = strtok_r(copy, AS_TLS_CIPHER_DELIM, &saveptr);
		 tok != NULL;
		 tok = strtok_r(NULL, AS_TLS_CIPHER_DELIM, &saveptr)) {
		bool prefixed;

		if (is_tls13_name(tok, &prefixed)) {
			n13++;
		}
		else {
			append_name(legacy, tok);
		}
	}
	cf_free(copy);

	as_status status = AEROSPIKE_OK;

	if (n13 == 0) {
		if (SSL_CTX_set_cipher_list(ssl_ctx, cipher_suite) != 1) {
			status = as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
										  "no compatible cipher found");
		}
		else if (tls13_selected) {
			warn_default_tls13_suites();
		}
		cf_free(legacy);
		return status;
	}

	if (! tls13_selected) {
#if AS_TLS_HAS_TLS13
		as_log_warn("TLS cipher_suite has TLS 1.3 names that have no effect because "
					"protocols excludes TLSv1.3");
#else
		as_log_warn("TLS cipher_suite has TLS 1.3 names that have no effect because "
					"this OpenSSL build (%s) does not support TLS 1.3", OPENSSL_VERSION_TEXT);
#endif
	}
#if AS_TLS_HAS_TLS13
	else {
		status = tls13_suites_setup(ssl_ctx, cipher_suite, explicit_13, errp);

		if (status != AEROSPIKE_OK) {
			cf_free(legacy);
			return status;
		}
	}
#endif

	if (legacy[0] == '\0') {
		// Only TLS 1.3 names: fine if TLS 1.3 is the only version, otherwise
		// TLS 1.2 and older would have no cipher.
		if (protocols & AS_TLS_PROTOCOL_LEGACY) {
			status = as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
					"TLS cipher_suite names no cipher for TLS 1.2 or older, which protocols "
					"allow - add one, or remove those versions from protocols");
		}
	}
	else if (SSL_CTX_set_cipher_list(ssl_ctx, legacy) != 1) {
		status = as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
									  "no compatible cipher found");
	}

	cf_free(legacy);
	return status;
}

as_status
as_tls_context_setup(as_config_tls* tlscfg, as_tls_context* ctx, as_error* errp)
{
	// Clear the destination, in case we don't make it.
	ctx->ssl_ctx = NULL;
	ctx->pkey = NULL;
	ctx->cert_blacklist = NULL;
	ctx->log_session_info = tlscfg->log_session_info;
	ctx->for_login_only = tlscfg->for_login_only;

	as_tls_check_init();
	pthread_mutex_init(&ctx->lock, NULL);

	if (tlscfg->cert_blacklist) {
		ctx->cert_blacklist = cert_blacklist_read(tlscfg->cert_blacklist);

		if (! ctx->cert_blacklist) {
			// as_tls_context_destroy() will be called in as_cluster_destroy()
			// if an error is returned in this function.
			return as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
								   "Failed to read certificate blacklist: %s",
								   tlscfg->cert_blacklist);
		}
	}
	
	as_tls_protocol_info pinfo;
	as_status status = protocols_parse(tlscfg, &pinfo, errp);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	uint16_t protocols = pinfo.protocols;
	protocols_log_warnings(tlscfg, &pinfo);

	const SSL_METHOD* method = NULL;

	// If the selected protocol set is a single protocol we can use a specific method.
	if (protocols == AS_TLS_PROTOCOL_TLSV1) {
#if OPENSSL_VERSION_NUMBER >= 0x10100000L
		method = TLS_client_method();
#else
		method = TLSv1_client_method();
#endif
	}
	else if (protocols == AS_TLS_PROTOCOL_TLSV1_1) {
#if OPENSSL_VERSION_NUMBER >= 0x10100000L
		method = TLS_client_method();
#else
		method = TLSv1_1_client_method();
#endif
	}
	else if (protocols == AS_TLS_PROTOCOL_TLSV1_2) {
#if OPENSSL_VERSION_NUMBER >= 0x10100000L
		method = TLS_client_method();
#else
		method = TLSv1_2_client_method();
#endif
	}
	else {
		// Multiple protocols are enabled, use a flexible method.
#if OPENSSL_VERSION_NUMBER >= 0x10100000L
		method = TLS_client_method();
#else
		method = SSLv23_client_method();
#endif
	}

	ctx->ssl_ctx = SSL_CTX_new(method);

	if (ctx->ssl_ctx == NULL) {
		unsigned long errcode = ERR_get_error();
		char errbuf[1024];
		ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
		return as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
							   "Failed to create new TLS context: %s", errbuf);
	}

	/* always disable SSLv2, as per RFC 6176 */
	SSL_CTX_set_options(ctx->ssl_ctx, SSL_OP_NO_SSLv2);
	SSL_CTX_set_options(ctx->ssl_ctx, SSL_OP_NO_SSLv3);

	// Turn off non-enabled protocols.
	if (! (protocols & AS_TLS_PROTOCOL_TLSV1)) {
		SSL_CTX_set_options(ctx->ssl_ctx, SSL_OP_NO_TLSv1);
	}
	if (! (protocols & AS_TLS_PROTOCOL_TLSV1_1)) {
		SSL_CTX_set_options(ctx->ssl_ctx, SSL_OP_NO_TLSv1_1);
	}
	if (! (protocols & AS_TLS_PROTOCOL_TLSV1_2)) {
		SSL_CTX_set_options(ctx->ssl_ctx, SSL_OP_NO_TLSv1_2);
	}

#if AS_TLS_HAS_TLS13
	if (! (protocols & AS_TLS_PROTOCOL_TLSV1_3)) {
		SSL_CTX_set_options(ctx->ssl_ctx, SSL_OP_NO_TLSv1_3);
	}
#endif

	if (tlscfg->cafile || tlscfg->capath) {
		int rv = SSL_CTX_load_verify_locations(ctx->ssl_ctx, tlscfg->cafile, tlscfg->capath);

		if (rv != 1) {
			char errbuf[1024];
			unsigned long errcode = ERR_get_error();

			if (errcode != 0) {
				ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
				return as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
									   "Failed to load CAFile: %s", errbuf);
			}
			return as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
										"Unknown failure loading CAFile");
		}
	}
	else if (tlscfg->castring) {
		if (! as_tls_load_ca_str(ctx->ssl_ctx, tlscfg->castring)) {
			return as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
				"Failed to add any TLS certificates from castring");
		}
	}

	if (tlscfg->certfile) {
		int rv = SSL_CTX_use_certificate_chain_file(ctx->ssl_ctx, tlscfg->certfile);

		if (rv != 1) {
			// We seem to be seeing this bug:
			// https://groups.google.com/
			//          forum/#!topic/mailing.openssl.users/nRvRzmKnEQA
			// If the rv is not 1 check the error stack; if it doesn't have an
			// error assume we are OK.
			//
			unsigned long errcode = ERR_peek_error();

			if (errcode != SSL_ERROR_NONE) {
				// There *was* an error after all.
				unsigned long errcode = ERR_get_error();
				char errbuf[1024];
				ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
				return as_error_update(errp, AEROSPIKE_ERR_TLS_ERROR,
									   "SSL_CTX_use_certificate_chain_file failed: %s",
									   errbuf);
			}
		}
	}
	else if (tlscfg->certstring) {
		if (! as_tls_load_cert_chain_str(ctx->ssl_ctx, tlscfg->certstring)) {
			return as_error_set_message(errp, AEROSPIKE_ERR_TLS_ERROR,
				"Failed to add any TLS certificate chains from certstrings");
		}
	}

	if (tlscfg->keyfile) {
		as_status status = as_tls_read_private_key_file(tlscfg, ctx, errp);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}
	else if (tlscfg->keystring) {
		as_status status = as_tls_read_private_key_string(tlscfg, ctx, errp);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}

	if (tlscfg->cipher_suite) {
		status = cipher_suite_setup(tlscfg, ctx->ssl_ctx, protocols, pinfo.explicit_13, errp);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		// It's bogus that we have to create an SSL just to get the
		// cipher list, but SSL_CTX_get_ciphers doesn't appear to
		// exist ...
		SSL* ssl = SSL_new(ctx->ssl_ctx);

		for (int prio = 0; true; ++prio) {
			char const * cipherstr = SSL_get_cipher_list(ssl, prio);
			if (!cipherstr) {
				break;
			}
			as_log_info("cipher %d: %s", prio+1, cipherstr);
		}
		SSL_free(ssl);
	}

	if (tlscfg->crl_check || tlscfg->crl_check_all) {
		X509_VERIFY_PARAM* param = X509_VERIFY_PARAM_new();
		unsigned long flags = X509_V_FLAG_CRL_CHECK;

		if (tlscfg->crl_check_all) {
			flags |= X509_V_FLAG_CRL_CHECK_ALL;
		}

		X509_VERIFY_PARAM_set_flags(param, flags);
		SSL_CTX_set1_param(ctx->ssl_ctx, param);
		X509_VERIFY_PARAM_free(param);
	}

	SSL_CTX_set_verify(ctx->ssl_ctx, SSL_VERIFY_PEER, verify_callback);
	manage_sigpipe();
	return AEROSPIKE_OK;
}

void
as_tls_context_destroy(as_tls_context* ctx)
{
	if (ctx->cert_blacklist) {
		cert_blacklist_destroy(ctx->cert_blacklist);
	}

	if (ctx->pkey) {
		EVP_PKEY_free(ctx->pkey);
	}
	
	if (ctx->ssl_ctx) {
		SSL_CTX_free(ctx->ssl_ctx);
	}
	pthread_mutex_destroy(&ctx->lock);
}

as_status
as_tls_config_reload(as_config_tls* tlscfg, as_tls_context* ctx,
		as_error *err)
{
	if (ctx == NULL || ctx->ssl_ctx == NULL) {
		return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
				"TLS not enabled");
	}

	pthread_mutex_lock(&ctx->lock);

	if (tlscfg->certfile &&
			SSL_CTX_use_certificate_chain_file(ctx->ssl_ctx,
					tlscfg->certfile) != 1 &&
			ERR_peek_error() != SSL_ERROR_NONE) {
		pthread_mutex_unlock(&ctx->lock);

		char buff[1000];
		ERR_error_string_n(ERR_get_error(), buff, sizeof(buff));

		return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
				"Failed to reload certificate file %s: %s",
				tlscfg->certfile, buff);
	}

	if (tlscfg->keyfile &&
#if OPENSSL_VERSION_NUMBER < 0x30000000L
		SSL_CTX_use_RSAPrivateKey_file(ctx->ssl_ctx, tlscfg->keyfile,
									   SSL_FILETYPE_PEM) != 1) {
#else
		SSL_CTX_use_PrivateKey_file(ctx->ssl_ctx, tlscfg->keyfile,
									   SSL_FILETYPE_PEM) != 1) {
#endif
		pthread_mutex_unlock(&ctx->lock);

		char buff[1000];
		ERR_error_string_n(ERR_get_error(), buff, sizeof(buff));

		return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
				"Failed to reload private key file %s: %s",
				tlscfg->keyfile, buff);
	}

	if (tlscfg->cert_blacklist) {
		void *new_cbl = cert_blacklist_read(tlscfg->cert_blacklist);

		if (! new_cbl) {
			pthread_mutex_unlock(&ctx->lock);
			return as_error_update(err, AEROSPIKE_ERR_TLS_ERROR,
					"Failed to reload certificate blacklist %s",
					tlscfg->cert_blacklist);
		}

		cert_blacklist_destroy(ctx->cert_blacklist);
		ctx->cert_blacklist = new_cbl;
	}

	pthread_mutex_unlock(&ctx->lock);
	return AEROSPIKE_OK;
}

int
as_tls_wrap(as_tls_context* ctx, as_socket* sock, const char* tls_name)
{
	sock->tls = ctx;
	sock->tls_name = tls_name;

	pthread_mutex_lock(&ctx->lock);
	sock->ssl = SSL_new(ctx->ssl_ctx);
	pthread_mutex_unlock(&ctx->lock);

	if (sock->ssl == NULL)
		return -1;

	SSL_set_fd(sock->ssl, (int)sock->fd);

	// Note - it's tempting to try and point at the as_socket with the
	// SSL ex_data instead of pointing at it's fields.  It doesn't
	// work because the socket is copied by value (ie memcpy) in
	// multiple places ...
	
	SSL_set_ex_data(sock->ssl, s_ex_name_index, (void*)sock->tls_name);
	SSL_set_ex_data(sock->ssl, s_ex_ctxt_index, ctx);
	
	return 0;
}

const char*
as_tls_rejected_name(SSL* ssl)
{
	if (! ssl || SSL_get_verify_result(ssl) != AS_TLS_NAME_REJECTED) {
		return NULL;
	}
	return SSL_get_ex_data(ssl, s_ex_name_index);
}

void
as_tls_set_name(as_socket* sock, const char* tls_name)
{
	sock->tls_name = tls_name;
	SSL_set_ex_data(sock->ssl, s_ex_name_index, (void*)tls_name);
}

void
as_tls_set_context_name(struct ssl_st* ssl, as_tls_context* ctx, const char* tls_name)
{
	SSL_set_ex_data(ssl, s_ex_name_index, (char*)tls_name);
	SSL_set_ex_data(ssl, s_ex_ctxt_index, ctx);
}

static void
log_session_info(as_socket* sock)
{
	if (! sock->tls->log_session_info)
		return;
	
	as_log_info("TLS version: %s", SSL_get_version(sock->ssl));

	SSL_CIPHER const* cipher = SSL_get_current_cipher(sock->ssl);
	if (cipher) {
		char desc[1024];
		SSL_CIPHER_description(cipher, desc, sizeof(desc));
		size_t len = strlen(desc);
		if (len > 0) {
			desc[len-1] = '\0';	// Trim trailing \n
		}
		as_log_info("TLS cipher: %s", desc);
	}
	else {
		as_log_warn("TLS no current cipher");
	}
}

static void
log_verify_details(as_socket* sock)
{
	long vr = SSL_get_verify_result(sock->ssl);
	if (vr != X509_V_OK) {
		as_log_info("TLS verify result: %s", X509_verify_cert_error_string(vr));
	}
}

int
as_tls_connect_once(as_socket* sock)
{
	int rv = SSL_connect(sock->ssl);
	if (rv == 1) {
		log_session_info(sock);
		return 1;
	}

	int sslerr = SSL_get_error(sock->ssl, rv);
	unsigned long errcode;
	char errbuf[1024];
	switch (sslerr) {
	case SSL_ERROR_WANT_READ:
		return -1;
	case SSL_ERROR_WANT_WRITE:
		return -2;
	case SSL_ERROR_SSL:
		log_verify_details(sock);
		errcode = ERR_get_error();
		ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
		as_log_warn("SSL_connect_once failed: %s", errbuf);
		return -3;
	case SSL_ERROR_SYSCALL:
		errcode = ERR_get_error();
		if (errcode != 0) {
			ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
			as_log_warn("SSL_connect_once I/O error: %s", errbuf);
		}
		else {
			if (rv == 0) {
				as_log_warn("SSL_connect_once I/O error: unexpected EOF");
			}
			else {
				as_log_warn("SSL_connect_once I/O error: %d", as_last_error());
			}
		}
		return -4;
	default:
		as_log_warn("SSL_connect_once: unexpected ssl error: %d", sslerr);
		return -5;
		break;
	}
}

int
as_tls_connect(as_socket* sock, uint64_t deadline)
{
	int rv;

#if defined(_MSC_VER)
	// Windows SSL_connect() will fail with SSL_ERROR_SYSCALL if non-blocking
	// socket has not completed TCP connect.  Wait on socket before calling
	// SSL_connect() when on Windows.
	rv = wait_socket(sock->fd, 0, deadline, false);
	if (rv != 0) {
		as_log_warn("wait_writable failed: %d", rv);
		return rv;
	}
#endif

	while (true) {
		rv = SSL_connect(sock->ssl);
		if (rv == 1) {
			log_session_info(sock);
			return 0;
		}

		int sslerr = SSL_get_error(sock->ssl, rv);
		unsigned long errcode;
		char errbuf[1024];
		switch (sslerr) {
		case SSL_ERROR_WANT_READ:
			rv = wait_socket(sock->fd, 0, deadline, true);
			if (rv != 0) {
				as_log_warn("wait_readable failed: %d", rv);
				return rv;
			}
			// loop back around and retry
			break;
		case SSL_ERROR_WANT_WRITE:
			rv = wait_socket(sock->fd, 0, deadline, false);
			if (rv != 0) {
				as_log_warn("wait_writable failed: %d", rv);
				return rv;
			}
			// loop back around and retry
			break;
		case SSL_ERROR_SSL:
			log_verify_details(sock);
			errcode = ERR_get_error();
			ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
			as_log_warn("SSL_connect failed: %s", errbuf);
			return -1;
		case SSL_ERROR_SYSCALL:
			errcode = ERR_get_error();
			if (errcode != 0) {
				ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
				as_log_warn("SSL_connect I/O error: %s", errbuf);
			}
			else {
				if (rv == 0) {
					as_log_warn("SSL_connect I/O error: unexpected EOF");
				}
				else {
					as_log_warn("SSL_connect I/O error: %d", as_last_error());
				}
			}
			return -2;
		default:
			as_log_warn("SSL_connect: unexpected ssl error: %d", sslerr);
			return -3;
			break;
		}
	}
}

int
as_tls_read_pending(as_socket* sock)
{
	// Return the number of pending bytes in the TLS encryption
	// buffer.  If we aren't using TLS return 0.
	//
	return sock->tls ? SSL_pending(sock->ssl) : 0;
}

int
as_tls_read_once(as_socket* sock, void* buf, size_t len)
{
	if (! sock->tls_received) {
		// A stale entry of this thread must not be classified as a rejection.
		ERR_clear_error();
	}

	int rv = SSL_read(sock->ssl, buf, (int)len);
	if (rv > 0) {
		sock->tls_received = true;
		return rv;
	}
	else {
		int sslerr = SSL_get_error(sock->ssl, rv);
		unsigned long errcode;
		char errbuf[1024];
		switch (sslerr) {
		case SSL_ERROR_WANT_READ:
			return -1;
		case SSL_ERROR_WANT_WRITE:
			return -2;
		case SSL_ERROR_SSL:
			log_verify_details(sock);
			errcode = ERR_get_error();
			ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
			as_log_warn("SSL_read_once failed: %s", errbuf);

			// A rejection alert before any application data: see as_tls_rejection_alert().
			if (! sock->tls_received) {
				sock->tls_alert = as_tls_rejection_alert(errcode);
			}
			ERR_clear_error();
			return -3;
		case SSL_ERROR_SYSCALL:
			errcode = ERR_get_error();
			if (errcode != 0) {
				ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
				as_log_warn("SSL_read_once I/O error: %s", errbuf);
			}
			else {
				if (rv == 0) {
					as_log_warn("SSL_read_once I/O error: unexpected EOF");
				}
				else {
					as_log_warn("SSL_read_once I/O error: %d", as_last_error());
				}
			}
			return -4;
		case SSL_ERROR_ZERO_RETURN:
			as_log_debug("SSL_read_once: server closed connection");
			return -5;
		default:
			as_log_warn("SSL_read_once: unexpected ssl error: %d", sslerr);
			return -6;
		}
	}
}

int
as_tls_read(
	as_socket* sock, void* bufp, size_t len, uint32_t socket_timeout, uint64_t deadline,
	as_socket_context* ctx
	)
{
	uint8_t* buf = (uint8_t*)bufp;
	size_t pos = 0;

	if (! sock->tls_received) {
		// A stale entry of this thread must not be classified as a rejection.
		ERR_clear_error();
	}

	while (true) {
		int rv = SSL_read(sock->ssl, buf + pos, (int)(len - pos));
		if (rv > 0) {
			sock->tls_received = true;
			pos += rv;
			if (pos >= len) {
				return 0;
			}
		}
		else /* if (rv <= 0) */ {
			int sslerr;
			// Avoid the expensive call to SSL_get_error() in the most common case.
			BIO* bio = SSL_get_rbio(sock->ssl);
			if (SSL_want_read(sock->ssl) && BIO_should_read(bio) && BIO_should_retry(bio)) {
				sslerr = SSL_ERROR_WANT_READ;
			}
			else {
				sslerr = SSL_get_error(sock->ssl, rv);
			}
			unsigned long errcode;
			char errbuf[1024];
			switch (sslerr) {
			case SSL_ERROR_WANT_READ:
				rv = wait_socket(sock->fd, socket_timeout, deadline, true);
				if (rv != 0) {
					if (ctx) {
						ctx->offset = pos;
					}
					return rv;
				}
				// loop back around and retry
				break;
			case SSL_ERROR_WANT_WRITE:
				rv = wait_socket(sock->fd, socket_timeout, deadline, false);
				if (rv != 0) {
					if (ctx) {
						ctx->offset = pos;
					}
					return rv;
				}
				// loop back around and retry
				break;
			case SSL_ERROR_SSL:
				log_verify_details(sock);
				errcode = ERR_get_error();
				ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
				as_log_warn("SSL_read failed: %s", errbuf);

				// A rejection alert before any application data: see as_tls_rejection_alert().
				if (! sock->tls_received) {
					sock->tls_alert = as_tls_rejection_alert(errcode);
				}
				ERR_clear_error();
				return -1;
			case SSL_ERROR_SYSCALL:
				errcode = ERR_get_error();
				if (errcode != 0) {
					ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
					as_log_warn("SSL_read I/O error: %s", errbuf);
				}
				else {
					if (rv == 0) {
						as_log_warn("SSL_read I/O error: unexpected EOF");
					}
					else {
						as_log_warn("SSL_read I/O error: %d", as_last_error());
					}
				}
				return -1;
			default:
				as_log_warn("SSL_read: unexpected ssl error: %d", sslerr);
				return -1;
				break;
			}
		}
	}
}

int
as_tls_read_non_blocking(as_socket* sock, void* bufp, size_t len)
{
	uint8_t* buf = (uint8_t*)bufp;
	int pos = 0;

	while (true) {
		int rv = SSL_read(sock->ssl, buf + pos, (int)(len - pos));
		if (rv > 0) {
			sock->tls_received = true;
			pos += rv;
			if (pos >= len) {
				return pos;
			}
		}
		else {
			int sslerr;
			// Avoid the expensive call to SSL_get_error() in the most common case.
			BIO* bio = SSL_get_rbio(sock->ssl);
			if (SSL_want_read(sock->ssl) && BIO_should_read(bio) && BIO_should_retry(bio)) {
				sslerr = SSL_ERROR_WANT_READ;
			}
			else {
				sslerr = SSL_get_error(sock->ssl, rv);
			}

			switch (sslerr) {
			case SSL_ERROR_WANT_READ:
			case SSL_ERROR_WANT_WRITE:
				return pos;
			default:
				ERR_clear_error();
				return -1;
			}
		}
	}
}

uint8_t
as_tls_rejection_alert(unsigned long errcode)
{
	// With TLS 1.3 the client finishes its handshake before the server verifies the client
	// certificate. A rejection arrives as a fatal alert on the first read. OpenSSL reports a
	// received alert as an SSL library error with reason SSL_AD_REASON_OFFSET (1000) + alert number.
	if (errcode == 0 || ERR_GET_LIB(errcode) != ERR_LIB_SSL) {
		return 0;
	}

	int reason = ERR_GET_REASON(errcode) - 1000;

	switch (reason) {
	case 40: // handshake_failure
	case 42: // bad_certificate
	case 43: // unsupported_certificate
	case 44: // certificate_revoked
	case 45: // certificate_expired
	case 46: // certificate_unknown
	case 48: // unknown_ca
	case 49: // access_denied
	case 116: // certificate_required
		return (uint8_t)reason;

	default:
		// internal_error, decrypt_error, close_notify and everything else are not a certificate
		// rejection.
		return 0;
	}
}

const char*
as_tls_alert_name(uint8_t alert)
{
	switch (alert) {
	case 40: return "handshake_failure";
	case 42: return "bad_certificate";
	case 43: return "unsupported_certificate";
	case 44: return "certificate_revoked";
	case 45: return "certificate_expired";
	case 46: return "certificate_unknown";
	case 48: return "unknown_ca";
	case 49: return "access_denied";
	case 116: return "certificate_required";
	default: return "";
	}
}

bool
as_tls_validate(as_socket* sock)
{
	// Process pending protocol records (TLS 1.3 NewSessionTicket, KeyUpdate) without consuming
	// application data: SSL_peek leaves application bytes for the next SSL_read.
	char b;
	ERR_clear_error();

	int rv = SSL_peek(sock->ssl, &b, 1);

	if (rv > 0) {
		// Unexpected application data on an idle connection.
		return false;
	}

	int sslerr = SSL_get_error(sock->ssl, rv);

	if (sslerr == SSL_ERROR_WANT_READ || sslerr == SSL_ERROR_WANT_WRITE) {
		ERR_clear_error();

#if OPENSSL_VERSION_NUMBER >= 0x10100000L && !defined(LIBRESSL_VERSION_NUMBER)
		// A partly received record is not an idle connection.
		if (SSL_has_pending(sock->ssl)) {
			return false;
		}
#endif
		return true;
	}

	if (sslerr == SSL_ERROR_SSL && ! sock->tls_received) {
		sock->tls_alert = as_tls_rejection_alert(ERR_peek_error());
	}
	ERR_clear_error();
	return false;
}

int
as_tls_write_once(as_socket* sock, void* buf, size_t len)
{
	int rv = SSL_write(sock->ssl, buf, (int)len);
	if (rv > 0) {
		return rv;
	}
	else {
		int sslerr = SSL_get_error(sock->ssl, rv);
		unsigned long errcode;
		char errbuf[1024];
		switch (sslerr) {
		case SSL_ERROR_WANT_READ:
			return -1;
		case SSL_ERROR_WANT_WRITE:
			return -2;
		case SSL_ERROR_SSL:
			log_verify_details(sock);
			errcode = ERR_get_error();
			ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
			as_log_warn("SSL_write_once failed: %s", errbuf);
			return -3;
		case SSL_ERROR_SYSCALL:
			errcode = ERR_get_error();
			if (errcode != 0) {
				ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
				as_log_warn("SSL_write_once I/O error: %s", errbuf);
			}
			else {
				if (rv == 0) {
					as_log_warn("SSL_write_once I/O error: unexpected EOF");
				}
				else {
					as_log_warn("SSL_write_once I/O error: %d", as_last_error());
				}
			}
			return -4;
		default:
			as_log_warn("SSL_write_once: unexpected ssl error: %d", sslerr);
			return -5;
		}
	}
}

int
as_tls_write(as_socket* sock, void* bufp, size_t len, uint32_t socket_timeout, uint64_t deadline)
{
	uint8_t* buf = (uint8_t *) bufp;
	size_t pos = 0;

	while (true) {
		int rv = SSL_write(sock->ssl, buf + pos, (int)(len - pos));
		if (rv > 0) {
			pos += rv;
			if (pos >= len) {
				return 0;
			}
		}
		else /* if (rv <= 0) */ {
			int sslerr = SSL_get_error(sock->ssl, rv);
			unsigned long errcode;
			char errbuf[1024];
			switch (sslerr) {
			case SSL_ERROR_WANT_READ:
				rv = wait_socket(sock->fd, socket_timeout, deadline, true);
				if (rv != 0) {
					return rv;
				}
				// loop back around and retry
				break;
			case SSL_ERROR_WANT_WRITE:
				rv = wait_socket(sock->fd, socket_timeout, deadline, false);
				if (rv != 0) {
					return rv;
				}
				// loop back around and retry
				break;
			case SSL_ERROR_SSL:
				log_verify_details(sock);
				errcode = ERR_get_error();
				ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
				as_log_warn("SSL_write failed: %s", errbuf);
				return -1;
			case SSL_ERROR_SYSCALL:
				errcode = ERR_get_error();
				if (errcode != 0) {
					ERR_error_string_n(errcode, errbuf, sizeof(errbuf));
					as_log_warn("SSL_write I/O error: %s", errbuf);
				}
				else {
					if (rv == 0) {
						as_log_warn("SSL_write I/O error: unexpected EOF");
					}
					else {
						as_log_warn("SSL_write I/O error: %d", as_last_error());
					}
				}
				return -1;
			default:
				as_log_warn("SSL_write: unexpected ssl error: %d", sslerr);
				return -1;
				break;
			}
		}
	}
}

typedef struct cert_spec_s {
	char const* hex_serial;
	char const* issuer_name;
} cert_spec;

typedef struct cert_blacklist_s {
	size_t ncerts;
	cert_spec certs[];
} cert_blacklist;

static int
cert_spec_compare(const void* ptr1, const void* ptr2)
{
	const cert_spec* csp1 = (const cert_spec*) ptr1;
	const cert_spec* csp2 = (const cert_spec*) ptr2;

	int rv = strcmp(csp1->hex_serial, csp2->hex_serial);
	if (rv != 0) {
		return rv;
	}

	if (csp1->issuer_name == NULL && csp2->issuer_name == NULL) {
		return 0;
	}
	
	if (csp1->issuer_name == NULL) {
		return -1;
	}

	if (csp2->issuer_name == NULL) {
		return 1;
	}

	return strcmp(csp1->issuer_name, csp2->issuer_name);
}

static void* cert_blacklist_read(const char * path)
{
	FILE* fp = fopen(path, "r");
	if (fp == NULL) {
		as_log_warn("Failed to open cert blacklist '%s': %s",
					path, strerror(errno));
		return NULL;
	}

	size_t capacity = 32;
	size_t sz = sizeof(cert_blacklist) + (capacity * sizeof(cert_spec));
	cert_blacklist* cbp = cf_malloc(sz);
	cbp->ncerts = 0;

	char buffer[1024];
	while (true) {
		char* line = fgets(buffer, sizeof(buffer), fp);
		if (! line) {
			break;
		}

		// Lines begining with a '#' are comments.
		if (line[0] == '#') {
			continue;
		}
		
		char* saveptr = NULL;
		char* hex_serial = strtok_r(line, " \t\r\n", &saveptr);
		if (! hex_serial) {
			continue;
		}

		// Skip all additional whitespace.
		while (isspace(*saveptr)) {
			++saveptr;
		}

		// Everything to the end of the line is issuer name.  Note we
		// do not consider whitespace a separator anymore.
		char* issuer_name = strtok_r(NULL, "\r\n", &saveptr);

		// Do we need more room?
		if (cbp->ncerts == capacity) {
			capacity *= 2;
			size_t sz = sizeof(cert_blacklist) + (capacity * sizeof(cert_spec));
			cbp = cf_realloc(cbp, sz);
		}

		cbp->certs[cbp->ncerts].hex_serial = cf_strdup(hex_serial);
		cbp->certs[cbp->ncerts].issuer_name =
			issuer_name ? cf_strdup(issuer_name) : NULL;

		cbp->ncerts++;
	}

	qsort(cbp->certs, cbp->ncerts, sizeof(cert_spec), cert_spec_compare);

	fclose(fp);
	
	return cbp;
}

static bool cert_blacklist_check(void* cbl,
								 const char* hex_serial,
								 const char* issuer_name)
{
	cert_blacklist* cbp = (cert_blacklist*) cbl;

	cert_spec key;

	// First check for just the serial number.
	key.hex_serial = hex_serial;
	key.issuer_name = NULL;
	if (bsearch(&key, cbp->certs,
				cbp->ncerts, sizeof(cert_spec), cert_spec_compare)) {
		return true;
	}

	// Then check for an exact match w/ issuer name as well.
	key.hex_serial = hex_serial;
	key.issuer_name = issuer_name;
	if (bsearch(&key, cbp->certs,
				cbp->ncerts, sizeof(cert_spec), cert_spec_compare)) {
		return true;
	}

	return false;
}

static void cert_blacklist_destroy(void* cbl)
{
	cert_blacklist* cbp = (cert_blacklist*) cbl;
	if (! cbp) {
		return;
	}
	
	for (size_t ii = 0; ii < cbp->ncerts; ++ii) {
		cert_spec* csp = &cbp->certs[ii];
		cf_free((void*) csp->hex_serial);
		if (csp->issuer_name) {
			cf_free((void*) csp->issuer_name);
		}
	}

	cf_free(cbp);
}

static void manage_sigpipe(void)
{
#if !defined(_MSC_VER)
	// OpenSSL can encounter a SIGPIPE in the SSL_shutdown sequence.
	// The default behavior is to terminate the program.
	//
	// 1) We can't fix this by calling send with MSG_NOSIGNAL because
	// the call is deep inside OpenSSL and there doesn't appear to be
	// any way to get the flag set there.
	//
	// 2) We can't set SO_NOSIGNAL on the socket because linux doesn't
	// support it.
	//
	// 3) Instead, we specify alternate global signal handling
	// behavior ONLY if the user hasn't already set the SIGPIPE signal
	// handler.  See the accepted answer to the following thread for
	// inspiration:
	// http://stackoverflow.com/questions/25144550/is-it-possible-to-force-openssl-to-not-generate-sigpipe-without-global-signal-ha?rq=1

	struct sigaction old_handler;
	int rv = sigaction(SIGPIPE, NULL, &old_handler);
	if (rv != 0) {
		as_log_warn("sigaction failed to read old handler for SIGPIPE: %s",
					strerror(errno));
		return;
	}

	// Was there already an signal handler installed?
	if (old_handler.sa_handler != SIG_DFL) {
		// Yes, leave it alone ...
		return;
	}

	struct sigaction new_handler;
	memset(&new_handler, 0, sizeof(new_handler));
	new_handler.sa_handler = SIG_IGN;
	rv = sigaction(SIGPIPE, &new_handler, NULL);
	if (rv != 0) {
		as_log_warn("sigaction failed to set SIGPIPE to SIG_IGN: %s",
					strerror(errno));
		return;
	}
#endif
}
