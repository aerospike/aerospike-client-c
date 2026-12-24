/*
 * Copyright 2008-2025 Aerospike, Inc.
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

#include <aerospike/as_address.h>
#include <aerospike/as_config.h>
#include <aerospike/as_status.h>
#include <aerospike/as_socket.h>
#include <openssl/ssl.h>

#ifdef __cplusplus
extern "C" {
#endif

void as_tls_check_init(void);

/**
 * @private
 * Set SIGPIPE to SIG_IGN process-wide when it still has the default handler. No-op on Windows.
 */
void as_tls_manage_sigpipe(void);

/**
 * @private
 * Return true when OpenSSL requires FIPS mode, even if no FIPS provider is loaded. In that case,
 * also log a warning once per process. For internal use only: AS_EXTERN lets the client's tests
 * call it from the Windows DLL.
 */
AS_EXTERN bool as_fips_mode(void);

void as_tls_cleanup(void);

AS_EXTERN void as_tls_thread_cleanup(void);

AS_EXTERN as_status as_tls_context_setup(as_config_tls* tlscfg, as_tls_context* ctx, as_error* err);

AS_EXTERN void as_tls_context_destroy(as_tls_context* ctx);

as_status as_tls_config_reload(as_config_tls* tlscfg, as_tls_context* ctx, as_error *err);

typedef enum as_tls_match_kind_e {
	AS_TLS_MATCH_NONE,
	AS_TLS_MATCH_STRICT,
	AS_TLS_MATCH_LEGACY
} as_tls_match_kind;

/**
 * @private
 * Strict certificate identity match without any fallback. IPv4/IPv6 literal identifiers match
 * only SAN iPAddress bytes. DNS identifiers match only SAN dNSName, ASCII case-insensitively,
 * and a sole left-most '*' label matches exactly one non-empty label. The identifier is never
 * resolved.
 */
AS_EXTERN bool as_tls_match_identity_strict(X509* cert, const char* identifier);

/**
 * @private
 * Match certificate identity. Falls back to the deprecated legacy name check when the strict match
 * fails and logs a deprecation warning once per identifier.
 */
AS_EXTERN as_tls_match_kind as_tls_match_identity(X509* cert, const char* identifier);

int as_tls_wrap(as_tls_context* ctx, as_socket* sock, const char* tls_name);

/**
 * @private
 * Return the TLS name of ssl when its handshake failed because the server certificate does not
 * match that name, otherwise NULL. Call before the socket is closed, which frees ssl.
 */
const char* as_tls_rejected_name(SSL* ssl);

void as_tls_set_name(as_socket* sock, const char* tls_name);

struct ssl_st;
void as_tls_set_context_name(struct ssl_st* ssl, as_tls_context* ctx, const char* tls_name);

int as_tls_connect_once(as_socket* sock);

int as_tls_connect(as_socket* sock, uint64_t deadline);

int as_tls_read_pending(as_socket* sock);

int as_tls_read_once(as_socket* sock, void* buf, size_t len);

int as_tls_read(
	as_socket* sock, void* buf, size_t len, uint32_t socket_timeout, uint64_t deadline,
	as_socket_context* ctx
	);

int as_tls_read_non_blocking(as_socket* sock, void* bufp, size_t len);

/**
 * @private
 * Return the TLS alert number (RFC 8446) when errcode, an OpenSSL error queue entry of a failed
 * SSL_read(), is an alert that a server sends when it rejects the client certificate, otherwise
 * zero. These are handshake_failure, bad_certificate, unsupported_certificate,
 * certificate_revoked, certificate_expired, certificate_unknown, unknown_ca, access_denied and
 * certificate_required. internal_error and every other alert are not included.
 */
AS_EXTERN uint8_t as_tls_rejection_alert(unsigned long errcode);

/**
 * @private
 * Return the name of a TLS alert returned by as_tls_rejection_alert().
 */
AS_EXTERN const char* as_tls_alert_name(uint8_t alert);

/**
 * @private
 * Return true if a pooled TLS socket is still usable: pending protocol records are processed and
 * no application data, alert, close_notify or error is waiting. Sets sock->tls_alert when the
 * server rejected the connection.
 */
AS_EXTERN bool as_tls_validate(as_socket* sock);

int as_tls_write_once(as_socket* sock, void* buf, size_t len);

int as_tls_write(as_socket* sock, void* buf, size_t len, uint32_t socket_timeout, uint64_t deadline);

#ifdef __cplusplus
} // end extern "C"
#endif
