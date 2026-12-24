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

// Loopback fake Aerospike node that speaks TLS (tnode). It can verify client certificates and
// reject them with a chosen alert after the client finished its handshake (TLS 1.3 behavior), send
// a chosen number of session tickets, and misbehave after a request. It answers just enough of the
// info, admin and record protocol for a client to connect and to run single-record commands.

#include "discovery_fake_node.h"

#ifdef DISCOVERY_FAKE_SERVERS

#include <openssl/ssl.h>

#define TNODE_MAX_CONNS 128

typedef enum {
	// Handshake ok whatever certificate the client sends, or none. Answer info, admin and record
	// requests.
	TNODE_ACCEPT,

	// Like TNODE_ACCEPT, but verify a client certificate against the trusted CA. A certificate of
	// another CA is rejected with unknown_ca.
	TNODE_VERIFY,

	// The certificate verify callback fails with the X509 error given to tnode_set_mode(), so the
	// server alerts after the client completed a TLS 1.3 handshake. The client must have a
	// certificate.
	TNODE_REJECT,

	// Require a client certificate. A client without one is rejected with certificate_required.
	TNODE_REQUIRE_CERT,

	// Read a record request, then close without close_notify (EOF, no alert).
	TNODE_CLOSE_AFTER_REQ,

	// Read a record request, then reset the connection (RST, no alert).
	TNODE_RESET_AFTER_REQ,

	// Read a record request and never answer it.
	TNODE_SILENT_AFTER_REQ,

	// Write one application data byte right after the handshake.
	TNODE_APPDATA_AFTER_HS,

	// Send close_notify right after the handshake.
	TNODE_CLOSE_NOTIFY_AFTER_HS
} tnode_mode;

typedef enum {
	// TCP connections accepted.
	TNODE_ACCEPTS,

	// Completed TLS handshakes.
	TNODE_HANDSHAKES_OK,

	// TLS handshakes that failed on the server, including a rejected client certificate.
	TNODE_REJECTED,

	// Record (proto type 3) requests read.
	TNODE_REQUESTS,

	// Info (proto type 1) requests read.
	TNODE_INFOS,

	TNODE_COUNTER_MAX
} tnode_counter;

typedef struct tnode_s tnode;

struct tnode_s {
	int listen_fd;
	uint16_t port;
	pthread_t thread;
	pthread_mutex_t lock;
	uint8_t stop;
	bool started;
	bool running;

	SSL_CTX* ctx;

	// Generated certificates: the trusted CA, a client certificate it issued, and a client
	// certificate of another CA.
	char dir[256];
	char ca_file[320];
	char client_cert[320];
	char client_key[320];
	char bad_cert[320];
	char bad_key[320];

	tnode_mode mode;
	int verify_error;
	bool auth;
	uint32_t reply_delay_ms;
	int version;
	uint32_t counters[TNODE_COUNTER_MAX];

	// Decoded admin LOGINs.
	fake_logins login_fields;

	// Connection fds still served, -1 for a free slot, and the number of serving threads.
	int conns[TNODE_MAX_CONNS];
	uint32_t active;
};

// Listen on 127.0.0.1 on an ephemeral port, TLS 1.3 only when max_version is TLS1_3_VERSION or
// TLS 1.2 only when it is TLS1_2_VERSION. tickets is the number of TLS 1.3 session tickets sent
// after each handshake.
bool
tnode_start(tnode* n, uint32_t tickets, int max_version);

// Does nothing for a node that is zeroed or already stopped.
void
tnode_stop(tnode* n);

// Applies to connections accepted from now on. x509_error is the X509_V_ERR_* the verify callback
// reports in TNODE_REJECT mode and selects the TLS alert the client sees.
void
tnode_set_mode(tnode* n, tnode_mode mode, int x509_error);

// Applies to connections accepted from now on: accept only this TLS version (TLS1_2_VERSION or
// TLS1_3_VERSION) instead of the one given to tnode_start(). Zero restores that one.
void
tnode_set_version(tnode* n, int version);

// Delay in milliseconds before a record request is answered.
void
tnode_set_reply_delay(tnode* n, uint32_t ms);

// Answer LOGIN with a session token and AUTHENTICATE with success. When false, answer both with
// SECURITY_NOT_ENABLED, which a client takes as successful.
void
tnode_set_auth(tnode* n, bool auth);

uint32_t
tnode_count(tnode* n, tnode_counter c);

// Copy the LOGINs n received.
void
tnode_get_logins(tnode* n, fake_logins* out);

// Wait until the counter reaches target. Returns false after timeout_ms.
bool
tnode_wait(tnode* n, tnode_counter c, uint32_t target, uint32_t timeout_ms);

#endif // DISCOVERY_FAKE_SERVERS
