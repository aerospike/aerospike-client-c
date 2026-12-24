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
#include "tls_node.h"

#ifdef DISCOVERY_FAKE_SERVERS

#include <aerospike/as_atomic.h>
#include <aerospike/as_sleep.h>
#include <aerospike/as_status.h>
#include <citrusleaf/cf_b64.h>
#include <citrusleaf/cf_clock.h>

#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509v3.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

#define TNODE_NAME "tnode1"
#define TNODE_BODY_MAX 65536

typedef struct tnode_conn_s {
	tnode* n;
	int fd;
	tnode_mode mode;
	int verify_error;
	bool auth;
	uint32_t reply_delay_ms;
	int version;
} tnode_conn;

static int tnode_conn_index = -1;

//---------------------------------
// Static Functions: certificates
//---------------------------------

static EVP_PKEY*
cert_key(void)
{
	EVP_PKEY* key = NULL;
	EVP_PKEY_CTX* ctx = EVP_PKEY_CTX_new_id(EVP_PKEY_EC, NULL);

	if (ctx && EVP_PKEY_keygen_init(ctx) == 1 &&
		EVP_PKEY_CTX_set_ec_paramgen_curve_nid(ctx, NID_X9_62_prime256v1) == 1) {
		EVP_PKEY_keygen(ctx, &key);
	}
	EVP_PKEY_CTX_free(ctx);
	return key;
}

static bool
cert_ext(X509* cert, X509* issuer, int nid, const char* value)
{
	X509V3_CTX ctx;
	X509V3_set_ctx_nodb(&ctx);
	X509V3_set_ctx(&ctx, issuer, cert, NULL, NULL, 0);

	X509_EXTENSION* ext = X509V3_EXT_conf_nid(NULL, &ctx, nid, (char*)value);

	if (!ext) {
		return false;
	}

	bool ok = X509_add_ext(cert, ext, -1) == 1;
	X509_EXTENSION_free(ext);
	return ok;
}

// A CA certificate when issuer is NULL (self-signed), otherwise a leaf certificate with the given
// extended key usage and, when not NULL, subject alternative name.
static X509*
cert_make(EVP_PKEY* key, const char* cn, X509* issuer, EVP_PKEY* issuer_key, const char* san,
	const char* eku, long serial)
{
	X509* cert = X509_new();

	if (!cert) {
		return NULL;
	}

	X509_set_version(cert, 2);
	ASN1_INTEGER_set(X509_get_serialNumber(cert), serial);
	X509_gmtime_adj(X509_getm_notBefore(cert), -3600);
	X509_gmtime_adj(X509_getm_notAfter(cert), 86400);
	X509_set_pubkey(cert, key);

	X509_NAME* name = X509_get_subject_name(cert);
	X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, (const unsigned char*)cn, -1, -1, 0);
	X509_set_issuer_name(cert, issuer ? X509_get_subject_name(issuer) : name);

	X509* signer = issuer ? issuer : cert;
	bool ok = cert_ext(cert, signer, NID_subject_key_identifier, "hash");

	if (issuer) {
		ok = ok && cert_ext(cert, signer, NID_basic_constraints, "CA:FALSE") &&
			cert_ext(cert, signer, NID_key_usage, "critical,digitalSignature") &&
			cert_ext(cert, signer, NID_ext_key_usage, eku);

		if (san) {
			ok = ok && cert_ext(cert, signer, NID_subject_alt_name, san);
		}
	}
	else {
		ok = ok && cert_ext(cert, signer, NID_basic_constraints, "critical,CA:TRUE") &&
			cert_ext(cert, signer, NID_key_usage, "critical,keyCertSign,cRLSign");
	}

	if (!ok || X509_sign(cert, issuer_key ? issuer_key : key, EVP_sha256()) <= 0) {
		X509_free(cert);
		return NULL;
	}
	return cert;
}

static bool
write_cert(const char* path, X509* cert)
{
	FILE* f = fopen(path, "w");

	if (!f) {
		return false;
	}

	bool ok = PEM_write_X509(f, cert) == 1;
	return fclose(f) == 0 && ok;
}

static bool
write_key(const char* path, EVP_PKEY* key)
{
	FILE* f = fopen(path, "w");

	if (!f) {
		return false;
	}

	bool ok = PEM_write_PrivateKey(f, key, NULL, NULL, 0, NULL, NULL) == 1;
	return fclose(f) == 0 && ok;
}

// Generate the CAs and certificates into n->dir and set up n->ctx with the server certificate.
static bool
tnode_certs(tnode* n)
{
	snprintf(n->dir, sizeof(n->dir), "/tmp/as-tnode-XXXXXX");

	if (!mkdtemp(n->dir)) {
		n->dir[0] = 0;
		return false;
	}

	snprintf(n->ca_file, sizeof(n->ca_file), "%s/ca.pem", n->dir);
	snprintf(n->client_cert, sizeof(n->client_cert), "%s/client.pem", n->dir);
	snprintf(n->client_key, sizeof(n->client_key), "%s/client.key", n->dir);
	snprintf(n->bad_cert, sizeof(n->bad_cert), "%s/bad.pem", n->dir);
	snprintf(n->bad_key, sizeof(n->bad_key), "%s/bad.key", n->dir);

	char server_cert[320];
	char server_key[320];
	snprintf(server_cert, sizeof(server_cert), "%s/server.pem", n->dir);
	snprintf(server_key, sizeof(server_key), "%s/server.key", n->dir);

	EVP_PKEY* ca_key = cert_key();
	EVP_PKEY* other_key = cert_key();
	EVP_PKEY* srv_key = cert_key();
	EVP_PKEY* cli_key = cert_key();
	EVP_PKEY* bad_key = cert_key();
	bool ok = ca_key && other_key && srv_key && cli_key && bad_key;
	X509* ca = ok ? cert_make(ca_key, "tnode CA", NULL, NULL, NULL, NULL, 1) : NULL;
	X509* other = ok ? cert_make(other_key, "tnode other CA", NULL, NULL, NULL, NULL, 2) : NULL;
	ok = ok && ca && other;

	X509* srv = ok ? cert_make(srv_key, "tnode", ca, ca_key, "IP:127.0.0.1,IP:::1,DNS:localhost",
		"serverAuth", 10) : NULL;
	X509* cli = ok ? cert_make(cli_key, "tnode client", ca, ca_key, NULL, "clientAuth", 11) : NULL;
	X509* bad = ok ? cert_make(bad_key, "tnode bad client", other, other_key, NULL, "clientAuth",
		12) : NULL;
	ok = ok && srv && cli && bad && write_cert(n->ca_file, ca) &&
		write_cert(n->client_cert, cli) && write_key(n->client_key, cli_key) &&
		write_cert(n->bad_cert, bad) && write_key(n->bad_key, bad_key) &&
		write_cert(server_cert, srv) && write_key(server_key, srv_key);

	if (ok) {
		n->ctx = SSL_CTX_new(TLS_server_method());
		ok = n->ctx &&
			SSL_CTX_use_certificate_file(n->ctx, server_cert, SSL_FILETYPE_PEM) == 1 &&
			SSL_CTX_use_PrivateKey_file(n->ctx, server_key, SSL_FILETYPE_PEM) == 1 &&
			SSL_CTX_load_verify_locations(n->ctx, n->ca_file, NULL) == 1;
	}

	unlink(server_cert);
	unlink(server_key);

	X509_free(ca);
	X509_free(other);
	X509_free(srv);
	X509_free(cli);
	X509_free(bad);
	EVP_PKEY_free(ca_key);
	EVP_PKEY_free(other_key);
	EVP_PKEY_free(srv_key);
	EVP_PKEY_free(cli_key);
	EVP_PKEY_free(bad_key);
	ERR_clear_error();
	return ok;
}

static void
tnode_cleanup_files(tnode* n)
{
	if (!n->dir[0]) {
		return;
	}

	unlink(n->ca_file);
	unlink(n->client_cert);
	unlink(n->client_key);
	unlink(n->bad_cert);
	unlink(n->bad_key);
	rmdir(n->dir);
	n->dir[0] = 0;
}

//---------------------------------
// Static Functions: protocol
//---------------------------------

static int
tnode_verify(X509_STORE_CTX* sctx, void* arg)
{
	(void)arg;
	SSL* ssl = X509_STORE_CTX_get_ex_data(sctx, SSL_get_ex_data_X509_STORE_CTX_idx());
	tnode_conn* c = ssl ? SSL_get_ex_data(ssl, tnode_conn_index) : NULL;

	if (c && c->mode == TNODE_REJECT) {
		X509_STORE_CTX_set_error(sctx, c->verify_error);
		return 0;
	}

	if (c && c->mode == TNODE_VERIFY) {
		return X509_verify_cert(sctx);
	}
	return 1;
}

static bool
tnode_stopping(tnode* n)
{
	return as_load_uint8(&n->stop) != 0;
}

// Read exactly size bytes. A receive timeout (want read) retries until the node stops.
static bool
tnode_read(tnode* n, SSL* ssl, uint8_t* buf, size_t size)
{
	size_t pos = 0;

	while (pos < size) {
		int rv = SSL_read(ssl, buf + pos, (int)(size - pos));

		if (rv > 0) {
			pos += (size_t)rv;
			continue;
		}

		if (SSL_get_error(ssl, rv) == SSL_ERROR_WANT_READ && !tnode_stopping(n)) {
			continue;
		}
		return false;
	}
	return true;
}

static bool
tnode_write(SSL* ssl, const uint8_t* buf, size_t size)
{
	size_t pos = 0;

	while (pos < size) {
		int rv = SSL_write(ssl, buf + pos, (int)(size - pos));

		if (rv <= 0) {
			return false;
		}
		pos += (size_t)rv;
	}
	return true;
}

// One replica of all 4096 partitions of namespace test.
static void
tnode_replicas(char* out, size_t size)
{
	uint8_t bitmap[4096 / 8];
	memset(bitmap, 0xff, sizeof(bitmap));

	int len = snprintf(out, size, "test:0,1,");
	uint32_t b64_len = cf_b64_encoded_len(sizeof(bitmap));

	if (len < 0 || (size_t)len + b64_len + 2 > size) {
		out[0] = 0;
		return;
	}
	cf_b64_encode(bitmap, sizeof(bitmap), out + len);
	out[len + b64_len] = ';';
	out[len + b64_len + 1] = 0;
}

static size_t
tnode_info_reply(char* body, char* out, size_t cap)
{
	size_t len = 0;
	char* save = NULL;
	char replicas[800];

	for (char* line = strtok_r(body, "\n", &save); line; line = strtok_r(NULL, "\n", &save)) {
		const char* value = "";

		if (strcmp(line, "node") == 0) {
			value = TNODE_NAME;
		}
		else if (strcmp(line, "partition-generation") == 0) {
			value = "1";
		}
		else if (strcmp(line, "build") == 0) {
			value = "8.1.0.0";
		}
		else if (strcmp(line, "peers-generation") == 0) {
			value = "1";
		}
		else if (strncmp(line, "peers-", 6) == 0) {
			value = "1,3000,[]";
		}
		else if (strcmp(line, "replicas") == 0) {
			tnode_replicas(replicas, sizeof(replicas));
			value = replicas;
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
	return len;
}

static void
put_proto(uint8_t* p, uint8_t type, size_t size)
{
	p[0] = 2;
	p[1] = type;

	for (int i = 0; i < 6; i++) {
		p[2 + i] = (uint8_t)(size >> (8 * (5 - i)));
	}
}

static bool
tnode_serve_info(tnode_conn* c, SSL* ssl, char* body, size_t len)
{
	(void)len;
	as_incr_uint32(&c->n->counters[TNODE_INFOS]);

	uint8_t reply[8192];
	size_t reply_len = tnode_info_reply(body, (char*)reply + 8, sizeof(reply) - 8);
	put_proto(reply, 1, reply_len);
	return tnode_write(ssl, reply, reply_len + 8);
}

// LOGIN is admin command 20. The 16 byte admin header follows the 8 byte proto; the result code
// is its byte 1, the command byte 2 and the field count byte 3.
static bool
tnode_serve_admin(tnode_conn* c, SSL* ssl, const uint8_t* body, size_t len)
{
	bool login = len >= 16 && body[2] == 20;

	pthread_mutex_lock(&c->n->lock);
	fake_logins_add(&c->n->login_fields, body, len);
	pthread_mutex_unlock(&c->n->lock);

	uint8_t reply[64];
	memset(reply, 0, sizeof(reply));
	size_t reply_len = 24;

	if (!c->auth) {
		reply[9] = AEROSPIKE_SECURITY_NOT_ENABLED;
	}
	else if (login) {
		// Session token field: 16 bytes of 'T'. Session ttl field: 3600 seconds.
		reply[11] = 2;
		reply[24 + 3] = 17;
		reply[24 + 4] = 5;
		memset(reply + 24 + 5, 'T', 16);
		reply[45 + 3] = 5;
		reply[45 + 4] = 6;
		uint32_t ttl = htonl(3600);
		memcpy(reply + 45 + 5, &ttl, sizeof(ttl));
		reply_len = 54;
	}

	put_proto(reply, 2, reply_len - 8);
	return tnode_write(ssl, reply, reply_len);
}

// Minimal answer to any record request: success, no bins.
static bool
tnode_serve_msg(tnode_conn* c, SSL* ssl)
{
	uint8_t reply[8 + 22];
	memset(reply, 0, sizeof(reply));
	put_proto(reply, 3, 22);
	reply[8] = 22;

	uint64_t end = cf_getms() + c->reply_delay_ms;

	while (cf_getms() < end && !tnode_stopping(c->n)) {
		as_sleep(1);
	}
	return tnode_write(ssl, reply, sizeof(reply));
}

// Serve requests until the client or the node ends the connection. Returns after a misbehaving
// mode acted on a record request.
static void
tnode_serve(tnode_conn* c, SSL* ssl)
{
	tnode* n = c->n;
	uint8_t* body = malloc(TNODE_BODY_MAX);

	while (!tnode_stopping(n)) {
		uint8_t header[8];

		if (!tnode_read(n, ssl, header, sizeof(header)) || header[0] != 2) {
			break;
		}

		size_t len = 0;

		for (int i = 2; i < 8; i++) {
			len = (len << 8) | header[i];
		}

		if (len >= TNODE_BODY_MAX || !tnode_read(n, ssl, body, len)) {
			break;
		}
		body[len] = 0;

		bool ok = true;

		if (header[1] == 1) {
			ok = tnode_serve_info(c, ssl, (char*)body, len);
		}
		else if (header[1] == 2) {
			ok = tnode_serve_admin(c, ssl, body, len);
		}
		else if (header[1] == 3) {
			as_incr_uint32(&n->counters[TNODE_REQUESTS]);

			if (c->mode == TNODE_CLOSE_AFTER_REQ) {
				// Free without close_notify, then close: the client sees EOF.
				break;
			}

			if (c->mode == TNODE_RESET_AFTER_REQ) {
				struct linger lg = {1, 0};
				setsockopt(c->fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
				break;
			}

			if (c->mode == TNODE_SILENT_AFTER_REQ) {
				// Never answer. Read until the client gives up.
				continue;
			}
			ok = tnode_serve_msg(c, ssl);
		}
		else {
			break;
		}

		if (!ok) {
			break;
		}
	}
	free(body);
}

static void
tnode_conn_release(tnode_conn* c)
{
	tnode* n = c->n;
	pthread_mutex_lock(&n->lock);

	for (int i = 0; i < TNODE_MAX_CONNS; i++) {
		if (n->conns[i] == c->fd) {
			n->conns[i] = -1;
			break;
		}
	}
	pthread_mutex_unlock(&n->lock);
	close(c->fd);
	as_decr_uint32(&n->active);
	free(c);
}

static void*
tnode_conn_run(void* arg)
{
	tnode_conn* c = arg;
	tnode* n = c->n;

	struct timeval tv = {1, 0};
	setsockopt(c->fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
	setsockopt(c->fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

	SSL* ssl = SSL_new(n->ctx);
	SSL_set_fd(ssl, c->fd);
	SSL_set_ex_data(ssl, tnode_conn_index, c);

	if (c->version) {
		// Clear the maximum first, so the minimum never exceeds it.
		SSL_set_max_proto_version(ssl, 0);
		SSL_set_min_proto_version(ssl, c->version);
		SSL_set_max_proto_version(ssl, c->version);
	}

	if (c->mode == TNODE_REQUIRE_CERT) {
		SSL_set_verify(ssl, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
	}
	else {
		SSL_set_verify(ssl, SSL_VERIFY_PEER, NULL);
	}

	if (SSL_accept(ssl) != 1) {
		as_incr_uint32(&n->counters[TNODE_REJECTED]);
		ERR_clear_error();

		// The client may have a request in flight. Closing with unread data would reset the
		// connection and could discard the alert on the client: send FIN, then drain.
		shutdown(c->fd, SHUT_WR);
		struct timeval drain = {0, 100000};
		setsockopt(c->fd, SOL_SOCKET, SO_RCVTIMEO, &drain, sizeof(drain));
		uint64_t end = cf_getms() + 500;
		char buf[512];

		while (cf_getms() < end && recv(c->fd, buf, sizeof(buf), 0) > 0) {
		}
		SSL_free(ssl);
		tnode_conn_release(c);
		return NULL;
	}

	as_incr_uint32(&n->counters[TNODE_HANDSHAKES_OK]);

	if (c->mode == TNODE_APPDATA_AFTER_HS) {
		SSL_write(ssl, "x", 1);
	}
	else if (c->mode == TNODE_CLOSE_NOTIFY_AFTER_HS) {
		SSL_shutdown(ssl);
	}

	tnode_serve(c, ssl);

	// No close_notify for the misbehaving modes: SSL_free alone sends nothing.
	SSL_free(ssl);
	ERR_clear_error();
	tnode_conn_release(c);
	return NULL;
}

static void*
tnode_run(void* arg)
{
	tnode* n = arg;

	while (!tnode_stopping(n)) {
		struct pollfd pfd = {n->listen_fd, POLLIN, 0};

		if (poll(&pfd, 1, 20) <= 0 || !(pfd.revents & POLLIN)) {
			continue;
		}

		int fd = accept(n->listen_fd, NULL, NULL);

		if (fd < 0) {
			continue;
		}
		as_incr_uint32(&n->counters[TNODE_ACCEPTS]);

		tnode_conn* c = calloc(1, sizeof(tnode_conn));
		c->n = n;
		c->fd = fd;

		pthread_mutex_lock(&n->lock);
		c->mode = n->mode;
		c->verify_error = n->verify_error;
		c->auth = n->auth;
		c->reply_delay_ms = n->reply_delay_ms;
		c->version = n->version;

		int slot = -1;

		for (int i = 0; i < TNODE_MAX_CONNS; i++) {
			if (n->conns[i] < 0) {
				slot = i;
				n->conns[i] = fd;
				break;
			}
		}
		pthread_mutex_unlock(&n->lock);

		pthread_t thread;
		as_incr_uint32(&n->active);

		if (slot < 0 || pthread_create(&thread, NULL, tnode_conn_run, c) != 0) {
			if (slot >= 0) {
				pthread_mutex_lock(&n->lock);
				n->conns[slot] = -1;
				pthread_mutex_unlock(&n->lock);
			}
			as_decr_uint32(&n->active);
			close(fd);
			free(c);
			continue;
		}
		pthread_detach(thread);
	}
	return NULL;
}

//---------------------------------
// Functions
//---------------------------------

bool
tnode_start(tnode* n, uint32_t tickets, int max_version)
{
	memset(n, 0, sizeof(tnode));
	n->listen_fd = -1;
	n->started = true;
	n->mode = TNODE_ACCEPT;
	pthread_mutex_init(&n->lock, NULL);

	for (int i = 0; i < TNODE_MAX_CONNS; i++) {
		n->conns[i] = -1;
	}

	if (tnode_conn_index < 0) {
		tnode_conn_index = SSL_get_ex_new_index(0, NULL, NULL, NULL, NULL);
	}

	if (!tnode_certs(n)) {
		return false;
	}

	SSL_CTX_set_min_proto_version(n->ctx, max_version);
	SSL_CTX_set_max_proto_version(n->ctx, max_version);
	SSL_CTX_set_cert_verify_callback(n->ctx, tnode_verify, NULL);
	SSL_CTX_set_session_id_context(n->ctx, (const unsigned char*)"tnode", 5);
	SSL_CTX_set_session_cache_mode(n->ctx, SSL_SESS_CACHE_OFF);
#if OPENSSL_VERSION_NUMBER >= 0x10101000L && !defined(LIBRESSL_VERSION_NUMBER)
	SSL_CTX_set_num_tickets(n->ctx, tickets);
#else
	(void)tickets;
#endif

	n->listen_fd = socket(AF_INET, SOCK_STREAM, 0);

	if (n->listen_fd < 0) {
		return false;
	}

	int one = 1;
	setsockopt(n->listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

	struct sockaddr_in addr;
	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_addr.s_addr = inet_addr("127.0.0.1");
	socklen_t addr_len = sizeof(addr);

	if (bind(n->listen_fd, (struct sockaddr*)&addr, sizeof(addr)) != 0 ||
		listen(n->listen_fd, 64) != 0 ||
		getsockname(n->listen_fd, (struct sockaddr*)&addr, &addr_len) != 0) {
		return false;
	}

	n->port = ntohs(addr.sin_port);
	n->running = pthread_create(&n->thread, NULL, tnode_run, n) == 0;
	return n->running;
}

void
tnode_stop(tnode* n)
{
	if (!n->started) {
		return;
	}

	as_store_uint8(&n->stop, 1);

	if (n->running) {
		pthread_join(n->thread, NULL);
		n->running = false;
	}

	// Wake the connection threads and wait for them, so none uses the context freed below.
	pthread_mutex_lock(&n->lock);

	for (int i = 0; i < TNODE_MAX_CONNS; i++) {
		if (n->conns[i] >= 0) {
			shutdown(n->conns[i], SHUT_RDWR);
		}
	}
	pthread_mutex_unlock(&n->lock);

	uint64_t end = cf_getms() + 5000;

	while (as_load_uint32(&n->active) > 0 && cf_getms() < end) {
		as_sleep(5);
	}

	if (n->listen_fd >= 0) {
		close(n->listen_fd);
		n->listen_fd = -1;
	}

	if (n->ctx) {
		SSL_CTX_free(n->ctx);
		n->ctx = NULL;
	}
	tnode_cleanup_files(n);
	pthread_mutex_destroy(&n->lock);
	n->started = false;
}

void
tnode_set_mode(tnode* n, tnode_mode mode, int x509_error)
{
	pthread_mutex_lock(&n->lock);
	n->mode = mode;
	n->verify_error = x509_error;
	pthread_mutex_unlock(&n->lock);
}

void
tnode_set_version(tnode* n, int version)
{
	pthread_mutex_lock(&n->lock);
	n->version = version;
	pthread_mutex_unlock(&n->lock);
}

void
tnode_set_reply_delay(tnode* n, uint32_t ms)
{
	pthread_mutex_lock(&n->lock);
	n->reply_delay_ms = ms;
	pthread_mutex_unlock(&n->lock);
}

void
tnode_set_auth(tnode* n, bool auth)
{
	pthread_mutex_lock(&n->lock);
	n->auth = auth;
	pthread_mutex_unlock(&n->lock);
}

uint32_t
tnode_count(tnode* n, tnode_counter c)
{
	return as_load_uint32(&n->counters[c]);
}

void
tnode_get_logins(tnode* n, fake_logins* out)
{
	pthread_mutex_lock(&n->lock);
	*out = n->login_fields;
	pthread_mutex_unlock(&n->lock);
}

bool
tnode_wait(tnode* n, tnode_counter c, uint32_t target, uint32_t timeout_ms)
{
	uint64_t end = cf_getms() + timeout_ms;

	while (tnode_count(n, c) < target) {
		if (cf_getms() >= end) {
			return false;
		}
		as_sleep(5);
	}
	return true;
}

#endif // DISCOVERY_FAKE_SERVERS
