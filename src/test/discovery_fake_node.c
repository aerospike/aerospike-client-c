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
#include "discovery_fake_node.h"

#ifdef DISCOVERY_FAKE_SERVERS

#include <aerospike/aerospike.h>
#include <aerospike/as_atomic.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_node.h>
#include <aerospike/as_sleep.h>
#include <citrusleaf/cf_b64.h>
#include <citrusleaf/cf_clock.h>

#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define FNODE_MAX_CLIENTS 32

extern aerospike* as;

//---------------------------------
// Static Functions
//---------------------------------

static bool
same_endpoint(const struct sockaddr_storage* a, const struct sockaddr_storage* b)
{
	if (a->ss_family != b->ss_family) {
		return false;
	}

	if (a->ss_family == AF_INET) {
		const struct sockaddr_in* x = (const struct sockaddr_in*)a;
		const struct sockaddr_in* y = (const struct sockaddr_in*)b;
		return x->sin_port == y->sin_port && x->sin_addr.s_addr == y->sin_addr.s_addr;
	}

	if (a->ss_family == AF_INET6) {
		const struct sockaddr_in6* x = (const struct sockaddr_in6*)a;
		const struct sockaddr_in6* y = (const struct sockaddr_in6*)b;
		return x->sin6_port == y->sin6_port &&
			memcmp(&x->sin6_addr, &y->sin6_addr, sizeof(x->sin6_addr)) == 0;
	}
	return false;
}

// Is fd connected to a node of the shared test client.
static bool
is_client_socket(int fd, as_nodes* nodes)
{
	if (!nodes) {
		return false;
	}

	struct sockaddr_storage peer;
	socklen_t len = sizeof(peer);

	if (getpeername(fd, (struct sockaddr*)&peer, &len) != 0) {
		return false;
	}

	for (uint32_t i = 0; i < nodes->size; i++) {
		if (same_endpoint(&as_node_get_address(nodes->array[i])->addr, &peer)) {
			return true;
		}
	}
	return false;
}

// Each admin field is a 4 byte big-endian size, which counts the id byte, then the id and value.
static void
fake_login_parse(const uint8_t* body, size_t len, fake_login* out)
{
	memset(out, 0, sizeof(fake_login));
	out->count = body[3];

	size_t pos = 16;
	uint8_t n = 0;

	while (pos + 5 <= len && n < FAKE_LOGIN_MAX_FIELDS) {
		uint32_t size = ((uint32_t)body[pos] << 24) | ((uint32_t)body[pos + 1] << 16) |
			((uint32_t)body[pos + 2] << 8) | body[pos + 3];

		if (size < 1 || size - 1 >= sizeof(out->values[0]) || pos + 4 + size > len) {
			return;
		}

		out->ids[n] = body[pos + 4];
		memcpy(out->values[n], body + pos + 5, size - 1);
		pos += 4 + size;
		n++;
	}
	out->valid = n == out->count && pos == len;
}

// One replica of all 4096 partitions of namespace test.
static void
fnode_replicas(char* out, size_t size)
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
fnode_reply(fnode* n, const char* name, char* body, char* out, size_t cap)
{
	size_t len = 0;
	char* save = NULL;
	char service[64];
	char peers_gen[16];
	char replicas[800];

	for (char* line = strtok_r(body, "\n", &save); line; line = strtok_r(NULL, "\n", &save)) {
		const char* value = "";

		if (strcmp(line, "node") == 0) {
			value = name;
		}
		else if (strcmp(line, "partition-generation") == 0) {
			value = "1";
		}
		else if (strcmp(line, "build") == 0) {
			value = "8.1.0.0";
		}
		else if (strcmp(line, "peers-generation") == 0) {
			snprintf(peers_gen, sizeof(peers_gen), "%u", n->peers_gen);
			value = peers_gen;
			n->tends++;
		}
		else if (strcmp(line, "peers-clear-std") == 0 || strcmp(line, "peers-clear-alt") == 0) {
			value = n->peers[0] ? n->peers : "1,3000,[]";
		}
		else if (strcmp(line, "service-clear-alt") == 0 && !n->empty_alt) {
			snprintf(service, sizeof(service), "%s:%u", n->host, n->port);
			value = service;
		}
		else if (strcmp(line, "service-clear-std") == 0) {
			value = n->service_std;
		}
		else if (strcmp(line, "replicas") == 0 && n->partitions) {
			fnode_replicas(replicas, sizeof(replicas));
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

// renamed is true when the connection answers the new name.
static bool
fnode_serve(fnode* n, int fd, bool renamed)
{
	uint8_t header[8];

	// Proto type 1 is info, 2 admin.
	if (recv(fd, header, sizeof(header), MSG_WAITALL) != (ssize_t)sizeof(header) ||
		header[0] != 2 || (header[1] != 1 && header[1] != 2)) {
		return false;
	}

	size_t len = 0;

	for (int i = 2; i < 8; i++) {
		len = (len << 8) | header[i];
	}

	char body[4096];

	if (len >= sizeof(body) || (len > 0 && recv(fd, body, len, MSG_WAITALL) != (ssize_t)len)) {
		return false;
	}
	body[len] = 0;

	if (header[1] == 2) {
		// The admin command is byte 2 of the 16 byte admin header.
		pthread_mutex_lock(&n->lock);
		bool tokens = n->tokens;
		uint8_t auth_result = n->auth_result;
		bool login = !tokens || (len >= 16 && body[2] == 20);

		if (login) {
			n->logins++;
		}
		else {
			n->auths++;
		}
		fake_logins_add(&n->login_fields, (const uint8_t*)body, len);
		pthread_mutex_unlock(&n->lock);

		// Answer with the 16 byte admin header, whose result code is byte 1.
		uint8_t admin[32];
		memset(admin, 0, sizeof(admin));
		admin[0] = 2;
		admin[1] = 2;
		admin[7] = 16;
		admin[9] = login ? AEROSPIKE_SECURITY_NOT_ENABLED : auth_result;

		if (tokens && login) {
			// One session token field of 3 bytes.
			admin[7] = 24;
			admin[9] = 0;
			admin[11] = 1;
			admin[27] = 4;
			admin[28] = 5;
			memset(admin + 29, 'T', 3);
		}

		size_t admin_len = (tokens && login) ? 32 : 24;
		return send(fd, admin, admin_len, MSG_NOSIGNAL) == (ssize_t)admin_len;
	}

	pthread_mutex_lock(&n->lock);
	bool first = !n->seen;
	n->seen = true;
	pthread_mutex_unlock(&n->lock);

	if (first && n->on_first) {
		n->on_first(n);
	}

	uint8_t reply[8192];
	pthread_mutex_lock(&n->lock);
	n->requests++;
	size_t reply_len = fnode_reply(n, renamed ? n->new_name : n->name, body, (char*)reply + 8,
		sizeof(reply) - 8);
	pthread_mutex_unlock(&n->lock);

	reply[0] = 2;
	reply[1] = 1;

	for (int i = 0; i < 6; i++) {
		reply[2 + i] = (uint8_t)(reply_len >> (8 * (5 - i)));
	}
	return send(fd, reply, reply_len + 8, MSG_NOSIGNAL) == (ssize_t)(reply_len + 8);
}

static void*
fnode_run(void* arg)
{
	fnode* n = arg;
	int clients[FNODE_MAX_CLIENTS];
	bool renamed[FNODE_MAX_CLIENTS];
	int n_clients = 0;

	while (!as_load_uint8(&n->stop)) {
		pthread_mutex_lock(&n->lock);
		bool rejecting = n->reject;
		bool silent = n->silent;
		bool mute = n->mute;
		pthread_mutex_unlock(&n->lock);

		// A rejecting node also drops established connections, including the tend connection.
		if (rejecting) {
			for (int i = 0; i < n_clients; i++) {
				close(clients[i]);
			}
			n_clients = 0;
		}

		struct pollfd pfds[FNODE_MAX_CLIENTS + 1];
		pfds[0].fd = silent ? -1 : n->listen_fd;
		pfds[0].events = POLLIN;
		pfds[0].revents = 0;

		for (int i = 0; i < n_clients; i++) {
			pfds[i + 1].fd = mute ? -1 : clients[i];
			pfds[i + 1].events = POLLIN;
			pfds[i + 1].revents = 0;
		}

		if (poll(pfds, (nfds_t)(n_clients + 1), 20) <= 0) {
			continue;
		}

		for (int i = n_clients - 1; i >= 0; i--) {
			if (pfds[i + 1].revents && !fnode_serve(n, clients[i], renamed[i])) {
				close(clients[i]);
				n_clients--;
				clients[i] = clients[n_clients];
				renamed[i] = renamed[n_clients];
			}
		}

		if ((pfds[0].revents & POLLIN) && n_clients < FNODE_MAX_CLIENTS) {
			int fd = accept(n->listen_fd, NULL, NULL);

			if (fd < 0) {
				continue;
			}

			pthread_mutex_lock(&n->lock);
			bool reject = n->reject;
			renamed[n_clients] = n->renamed || (n->rename_at && n->accepts >= n->rename_at);

			if (n->accepts++ == 0) {
				n->first_accept_us = cf_getus();
			}

			if (reject) {
				n->rejects++;
			}
			pthread_mutex_unlock(&n->lock);

			if (reject) {
				close(fd);
				continue;
			}

			struct timeval tv = {2, 0};
			setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
			clients[n_clients++] = fd;
		}
	}

	for (int i = 0; i < n_clients; i++) {
		close(clients[i]);
	}
	return NULL;
}

//---------------------------------
// Functions
//---------------------------------

void
fake_logins_add(fake_logins* logins, const uint8_t* body, size_t len)
{
	// LOGIN is admin command 20, byte 2 of the admin header.
	if (len < 16 || body[2] != 20) {
		return;
	}

	fake_login login;
	fake_login_parse(body, len, &login);

	if (logins->count++ == 0) {
		logins->first = login;
	}
	else if (memcmp(&login, &logins->first, sizeof(login)) != 0) {
		logins->diffs++;
	}
	logins->last = login;
}

void
fnode_init(fnode* n, const char* name)
{
	memset(n, 0, sizeof(fnode));
	n->listen_fd = -1;
	n->peers_gen = 1;
	pthread_mutex_init(&n->lock, NULL);
	n->started = true;
	snprintf(n->name, sizeof(n->name), "%s", name);
}

bool
fnode_listen(fnode* n, uint16_t port)
{
	return fnode_listen_on(n, "127.0.0.1", port);
}

bool
fnode_listen_on(fnode* n, const char* host, uint16_t port)
{
	snprintf(n->host, sizeof(n->host), "%s", host);
	n->listen_fd = socket(AF_INET, SOCK_STREAM, 0);

	if (n->listen_fd < 0) {
		return false;
	}

	int one = 1;
	setsockopt(n->listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

	struct sockaddr_in addr;
	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = htons(port);
	addr.sin_addr.s_addr = inet_addr(host);
	socklen_t addr_len = sizeof(addr);

	if (bind(n->listen_fd, (struct sockaddr*)&addr, sizeof(addr)) != 0 ||
		listen(n->listen_fd, 16) != 0 ||
		getsockname(n->listen_fd, (struct sockaddr*)&addr, &addr_len) != 0) {
		close(n->listen_fd);
		n->listen_fd = -1;
		return false;
	}

	n->port = ntohs(addr.sin_port);
	as_store_uint8(&n->stop, 0);
	n->running = pthread_create(&n->thread, NULL, fnode_run, n) == 0;
	return n->running;
}

bool
fnode_start(fnode* n, const char* name)
{
	fnode_init(n, name);
	return fnode_listen(n, 0);
}

void
fnode_halt(fnode* n)
{
	if (n->running) {
		as_store_uint8(&n->stop, 1);
		pthread_join(n->thread, NULL);
		n->running = false;
	}

	if (n->listen_fd >= 0) {
		close(n->listen_fd);
		n->listen_fd = -1;
	}

	for (int i = 0; i < n->n_fillers; i++) {
		close(n->fillers[i]);
	}
	n->n_fillers = 0;
	n->silent = false;
}

void
fnode_stop(fnode* n)
{
	if (!n->started) {
		return;
	}
	fnode_halt(n);
	pthread_mutex_destroy(&n->lock);
	n->started = false;
}

uint32_t
fnode_get(fnode* n, const uint32_t* field)
{
	pthread_mutex_lock(&n->lock);
	uint32_t value = *field;
	pthread_mutex_unlock(&n->lock);
	return value;
}

void
fnode_set_reject(fnode* n, bool reject)
{
	pthread_mutex_lock(&n->lock);
	n->reject = reject;
	pthread_mutex_unlock(&n->lock);
}

void
fnode_set_peers(fnode* n, const char* peers)
{
	pthread_mutex_lock(&n->lock);
	snprintf(n->peers, sizeof(n->peers), "%s", peers);
	pthread_mutex_unlock(&n->lock);
}

void
fnode_set_partitions(fnode* n, bool partitions)
{
	pthread_mutex_lock(&n->lock);
	n->partitions = partitions;
	pthread_mutex_unlock(&n->lock);
}

void
fnode_set_new_name(fnode* n, const char* name)
{
	pthread_mutex_lock(&n->lock);
	snprintf(n->new_name, sizeof(n->new_name), "%s", name);
	n->renamed = true;
	n->rename_at = 0;
	pthread_mutex_unlock(&n->lock);
}

void
fnode_set_name_after(fnode* n, uint32_t count, const char* name)
{
	pthread_mutex_lock(&n->lock);
	snprintf(n->new_name, sizeof(n->new_name), "%s", name);
	n->rename_at = n->accepts + count;
	n->renamed = false;
	pthread_mutex_unlock(&n->lock);
}

bool
fnode_set_silent(fnode* n, bool silent)
{
	pthread_mutex_lock(&n->lock);
	n->silent = silent;
	pthread_mutex_unlock(&n->lock);

	if (!silent) {
		for (int i = 0; i < n->n_fillers; i++) {
			close(n->fillers[i]);
		}
		n->n_fillers = 0;
		return listen(n->listen_fd, 16) == 0;
	}

	// Let the server thread finish a poll that still watches the listening socket.
	as_sleep(50);

	if (listen(n->listen_fd, 0) != 0) {
		return false;
	}

	struct sockaddr_in addr;
	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = htons(n->port);
	addr.sin_addr.s_addr = inet_addr(n->host);

	// Connect fillers until one hangs: the backlog is then full.
	while (n->n_fillers < FNODE_MAX_FILLERS) {
		int fd = socket(AF_INET, SOCK_STREAM, 0);

		if (fd < 0) {
			return false;
		}
		fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);

		if (connect(fd, (struct sockaddr*)&addr, sizeof(addr)) != 0 && errno != EINPROGRESS) {
			close(fd);
			return false;
		}

		struct pollfd pfd = {fd, POLLOUT, 0};

		if (poll(&pfd, 1, 200) == 0) {
			close(fd);
			return true;
		}

		int so_error = 0;
		socklen_t len = sizeof(so_error);

		if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_error, &len) != 0 || so_error != 0) {
			close(fd);
			return false;
		}
		n->fillers[n->n_fillers++] = fd;
	}
	return false;
}

void
fnode_set_mute(fnode* n, bool mute)
{
	pthread_mutex_lock(&n->lock);
	n->mute = mute;
	pthread_mutex_unlock(&n->lock);
}

void
fnode_set_tokens(fnode* n, bool tokens)
{
	pthread_mutex_lock(&n->lock);
	n->tokens = tokens;
	pthread_mutex_unlock(&n->lock);
}

void
fnode_set_auth_result(fnode* n, uint8_t result)
{
	pthread_mutex_lock(&n->lock);
	n->auth_result = result;
	pthread_mutex_unlock(&n->lock);
}

void
fnode_set_empty_alt(fnode* n, bool empty_alt)
{
	pthread_mutex_lock(&n->lock);
	n->empty_alt = empty_alt;
	pthread_mutex_unlock(&n->lock);
}

void
fnode_set_service_std(fnode* n, const char* service)
{
	pthread_mutex_lock(&n->lock);
	snprintf(n->service_std, sizeof(n->service_std), "%s", service);
	pthread_mutex_unlock(&n->lock);
}

void
fnode_bump_peers_generation(fnode* n)
{
	pthread_mutex_lock(&n->lock);
	n->peers_gen++;
	pthread_mutex_unlock(&n->lock);
}

uint64_t
fnode_first_accept_us(fnode* n)
{
	pthread_mutex_lock(&n->lock);
	uint64_t value = n->first_accept_us;
	pthread_mutex_unlock(&n->lock);
	return value;
}

void
fnode_get_logins(fnode* n, fake_logins* out)
{
	pthread_mutex_lock(&n->lock);
	*out = n->login_fields;
	pthread_mutex_unlock(&n->lock);
}

bool
fnode_wait(fnode* n, const uint32_t* field, uint32_t target, uint32_t timeout_ms)
{
	uint64_t end = cf_getms() + timeout_ms;

	while (fnode_get(n, field) < target) {
		if (cf_getms() >= end) {
			return false;
		}
		as_sleep(10);
	}
	return true;
}

const char*
fnode_addr(const fnode* n, char* buf, size_t size)
{
	snprintf(buf, size, "%s:%u", n->host, n->port);
	return buf;
}

bool
discovery_one_node_per_name(as_cluster* cluster, char* dup, size_t size)
{
	as_nodes* nodes = as_nodes_reserve(cluster);
	bool unique = true;

	for (uint32_t i = 0; i < nodes->size && unique; i++) {
		for (uint32_t j = i + 1; j < nodes->size; j++) {
			if (strcmp(nodes->array[i]->name, nodes->array[j]->name) == 0) {
				if (dup) {
					snprintf(dup, size, "%s", nodes->array[i]->name);
				}
				unique = false;
				break;
			}
		}
	}
	as_nodes_release(nodes);
	return unique;
}

int
discovery_fd_count(void)
{
#if defined(__linux__)
	DIR* dir = opendir("/proc/self/fd");
#else
	DIR* dir = opendir("/dev/fd");
#endif

	if (!dir) {
		return -1;
	}

	as_nodes* nodes = (as && as->cluster) ? as_nodes_reserve(as->cluster) : NULL;
	int count = 0;
	struct dirent* entry;

	while ((entry = readdir(dir)) != NULL) {
		if (entry->d_name[0] != '.' && !is_client_socket(atoi(entry->d_name), nodes)) {
			count++;
		}
	}

	if (nodes) {
		as_nodes_release(nodes);
	}
	closedir(dir);
	return count;
}

#endif // DISCOVERY_FAKE_SERVERS
