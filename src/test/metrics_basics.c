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

#include <aerospike/aerospike.h>
#include <aerospike/aerospike_batch.h>
#include <aerospike/aerospike_info.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/aerospike_query.h>
#include <aerospike/aerospike_scan.h>
#include <aerospike/as_atomic.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_command.h>
#include <aerospike/as_config.h>
#include <aerospike/as_config_file.h>
#include <aerospike/as_error.h>
#include <aerospike/as_event.h>
#include <aerospike/as_file.h>
#include <aerospike/as_info.h>
#include <aerospike/as_key.h>
#include <aerospike/as_latency.h>
#include <aerospike/as_log.h>
#include <aerospike/as_metrics.h>
#include <aerospike/as_metrics_internal.h>
#include <aerospike/as_metrics_writer.h>
#include <aerospike/as_monitor.h>
#include <aerospike/as_record.h>
#include <aerospike/as_sleep.h>
#include <aerospike/as_status.h>

#include <citrusleaf/alloc.h>

#include <stdio.h>
#include <string.h>

#if defined(_MSC_VER)
#include <windows.h>
#else
#include <dirent.h>
#include <unistd.h>
#endif

#if !defined(_MSC_VER)
#include "discovery_fake_node.h"
#endif
#include "test.h"

/******************************************************************************
 * GLOBAL VARS
 *****************************************************************************/

extern aerospike* as;
extern char g_host[];
extern int g_port;

/******************************************************************************
 * STATIC FUNCTIONS
 *****************************************************************************/

typedef struct metrics_test_exporter_s {
	as_metrics_exporter base;
	uint32_t calls;
	uint32_t enabled_calls;
	// Calls whose snapshot had nodes_departed entries, by export result.
	uint32_t departed_ok_calls;
	uint32_t departed_failed_calls;
	// uint8_t for as_load_uint8() and as_store_uint8(), which every platform has.
	uint8_t fail;
	// While hold is set, an export increments held and waits until hold is cleared.
	uint8_t hold;
	uint32_t held;
	bool last_operational;
	uint64_t last_mem;
	uint64_t last_write_latency;
} metrics_test_exporter;

static uint64_t metrics_write_latency_total(const as_metrics_snapshot* metrics_snapshot);

static as_status metrics_test_export(
	as_metrics_exporter* exporter, as_error* err, const as_metrics_snapshot* metrics_snapshot);

static uint32_t metrics_wait_for_calls(metrics_test_exporter* exporter, uint32_t calls);

typedef struct metrics_listener_counts_s {
	int enable;
	int disable;
	int snapshot;
	int node_close;
} metrics_listener_counts;

static void
metrics_disable(void)
{
	as_error err;
	aerospike_disable_metrics(as, &err);
}

static void
metrics_policy_init_without_default_file_exporter(as_metrics_policy* policy)
{
	as_metrics_policy_init(policy);
	// Empty report_dir installs no file exporter. The policy default is ".".
	policy->report_dir[0] = '\0';
}

static as_status
metrics_enable(const as_metrics_policy* policy, as_error* err)
{
	metrics_disable();
	as_error_reset(err);
	return aerospike_enable_metrics(as, err, policy);
}

static as_status
metrics_put(as_error* err, const char* key_name)
{
	as_key key;
	as_key_init_str(&key, "test", "metrics", key_name);

	as_record rec;
	as_record_init(&rec, 1);
	as_record_set_int64(&rec, "v", 1);

	as_status status = aerospike_key_put(as, err, NULL, &key, &rec);
	as_record_destroy(&rec);
	as_key_destroy(&key);
	return status;
}

static metrics_test_exporter*
metrics_exporter_new(bool fail)
{
	metrics_test_exporter* exporter = cf_calloc(1, sizeof(metrics_test_exporter));
	exporter->base.export_fn = metrics_test_export;
	exporter->fail = fail;
	return exporter;
}

static as_status
metrics_test_export(
	as_metrics_exporter* exporter, as_error* err, const as_metrics_snapshot* metrics_snapshot)
{
	metrics_test_exporter* self = (metrics_test_exporter*)exporter;

	if (as_load_uint8(&self->hold)) {
		as_incr_uint32(&self->held);

		for (int i = 0; i < 1000 && as_load_uint8(&self->hold); i++) {
			as_sleep(10);
		}
	}
	as_incr_uint32(&self->calls);

	if (metrics_snapshot && metrics_snapshot->metrics_enabled) {
		as_incr_uint32(&self->enabled_calls);
	}

	if (metrics_snapshot) {
		self->last_operational = metrics_snapshot->operational_metrics_enabled;
		self->last_mem = metrics_snapshot->mem;
		self->last_write_latency = metrics_write_latency_total(metrics_snapshot);
	}

	bool has_departed = metrics_snapshot && metrics_snapshot->nodes_departed_count > 0;

	if (as_load_uint8(&self->fail)) {
		if (has_departed) {
			as_incr_uint32(&self->departed_failed_calls);
		}
		return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "metrics test exporter failed");
	}

	if (has_departed) {
		as_incr_uint32(&self->departed_ok_calls);
	}
	return AEROSPIKE_OK;
}

static as_status
metrics_on_enable(as_error* err, void* udata)
{
	(void)err;
	((metrics_listener_counts*)udata)->enable++;
	return AEROSPIKE_OK;
}

static as_status
metrics_on_disable(as_error* err, struct as_cluster_s* cluster, void* udata)
{
	(void)err;
	(void)cluster;
	((metrics_listener_counts*)udata)->disable++;
	return AEROSPIKE_OK;
}

static as_status
metrics_on_snapshot(as_error* err, struct as_cluster_s* cluster, void* udata)
{
	(void)err;
	(void)cluster;
	((metrics_listener_counts*)udata)->snapshot++;
	return AEROSPIKE_OK;
}

static as_status
metrics_on_node_close(as_error* err, struct as_node_s* node, void* udata)
{
	(void)err;
	(void)node;
	((metrics_listener_counts*)udata)->node_close++;
	return AEROSPIKE_OK;
}

static bool
metrics_create_temp_dir_path(char* out_path, size_t out_path_size)
{
#if defined(_MSC_VER)
	char tmp[MAX_PATH];
	char file[MAX_PATH];

	if (GetTempPathA(MAX_PATH, tmp) == 0 || GetTempFileNameA(tmp, "asm", 0, file) == 0) {
		return false;
	}

	DeleteFileA(file);

	if (!CreateDirectoryA(file, NULL)) {
		return false;
	}

	snprintf(out_path, out_path_size, "%s", file);
	return true;
#else
	if (out_path_size < sizeof("/tmp/as-metrics-XXXXXX")) {
		return false;
	}

	snprintf(out_path, out_path_size, "/tmp/as-metrics-XXXXXX");
	return mkdtemp(out_path) != NULL;
#endif
}

static bool
metrics_is_log_filename(const char* filename)
{
	size_t n = strlen(filename);

	// metrics-YYYYMMDDHHMMSS.log, or metrics-YYYYMMDDHHMMSS-N.log when that name was taken.
	if (n < 26 || strncmp(filename, "metrics-", 8) != 0 || strcmp(filename + n - 4, ".log") != 0) {
		return false;
	}

	for (int i = 8; i < 22; i++) {
		if (filename[i] < '0' || filename[i] > '9') {
			return false;
		}
	}

	if (n == 26) {
		return true;
	}

	// A suffix is '-' and at least one digit.
	if (n < 28 || filename[22] != '-') {
		return false;
	}

	for (size_t i = 23; i < n - 4; i++) {
		if (filename[i] < '0' || filename[i] > '9') {
			return false;
		}
	}
	return true;
}

static int
metrics_count_logs(const char* dir)
{
	int count = 0;

#if defined(_MSC_VER)
	char pattern[MAX_PATH];
	WIN32_FIND_DATAA data;

	snprintf(pattern, sizeof(pattern), "%s\\metrics-*.log", dir);
	HANDLE handle = FindFirstFileA(pattern, &data);

	if (handle == INVALID_HANDLE_VALUE) {
		return 0;
	}

	do {
		if (metrics_is_log_filename(data.cFileName)) {
			count++;
		}
	} while (FindNextFileA(handle, &data));

	FindClose(handle);
#else
	DIR* directory = opendir(dir);

	if (!directory) {
		return -1;
	}

	struct dirent* entry;

	while ((entry = readdir(directory)) != NULL) {
		if (metrics_is_log_filename(entry->d_name)) {
			count++;
		}
	}
	closedir(directory);
#endif
	return count;
}

static bool
metrics_read_header(const char* dir, char* header, size_t header_size)
{
	header[0] = '\0';

#if defined(_MSC_VER)
	char pattern[MAX_PATH];
	WIN32_FIND_DATAA data;

	snprintf(pattern, sizeof(pattern), "%s\\metrics-*.log", dir);
	HANDLE handle = FindFirstFileA(pattern, &data);

	if (handle == INVALID_HANDLE_VALUE) {
		return false;
	}

	bool found = false;

	do {
		if (!metrics_is_log_filename(data.cFileName)) {
			continue;
		}

		char path[MAX_PATH];
		snprintf(path, sizeof(path), "%s\\%s", dir, data.cFileName);
		FILE* file = fopen(path, "r");

		if (file && fgets(header, (int)header_size, file)) {
			found = true;
		}

		if (file) {
			fclose(file);
		}
		break;
	} while (FindNextFileA(handle, &data));

	FindClose(handle);
	return found;
#else
	DIR* directory = opendir(dir);

	if (!directory) {
		return false;
	}

	bool found = false;
	struct dirent* entry;

	while ((entry = readdir(directory)) != NULL) {
		if (!metrics_is_log_filename(entry->d_name)) {
			continue;
		}

		char path[1024];
		snprintf(path, sizeof(path), "%s/%s", dir, entry->d_name);
		FILE* file = fopen(path, "r");

		if (file && fgets(header, (int)header_size, file)) {
			found = true;
		}

		if (file) {
			fclose(file);
		}
		break;
	}
	closedir(directory);
	return found;
#endif
}

static bool
metrics_read_cluster_line(const char* dir, char* line, size_t line_size)
{
	line[0] = '\0';

#if defined(_MSC_VER)
	char pattern[MAX_PATH];
	WIN32_FIND_DATAA data;

	snprintf(pattern, sizeof(pattern), "%s\\metrics-*.log", dir);
	HANDLE handle = FindFirstFileA(pattern, &data);

	if (handle == INVALID_HANDLE_VALUE) {
		return false;
	}

	bool found = false;

	do {
		if (!metrics_is_log_filename(data.cFileName)) {
			continue;
		}

		char path[MAX_PATH];
		snprintf(path, sizeof(path), "%s\\%s", dir, data.cFileName);
		FILE* file = fopen(path, "r");

		if (file) {
			while (fgets(line, (int)line_size, file)) {
				if (strstr(line, " cluster[") && !strstr(line, "header(")) {
					found = true;
					break;
				}
			}
			fclose(file);
		}
		break;
	} while (FindNextFileA(handle, &data));

	FindClose(handle);
	return found;
#else
	DIR* directory = opendir(dir);

	if (!directory) {
		return false;
	}

	bool found = false;
	struct dirent* entry;

	while ((entry = readdir(directory)) != NULL) {
		if (!metrics_is_log_filename(entry->d_name)) {
			continue;
		}

		char path[1024];
		snprintf(path, sizeof(path), "%s/%s", dir, entry->d_name);
		FILE* file = fopen(path, "r");

		if (file) {
			while (fgets(line, (int)line_size, file)) {
				if (strstr(line, " cluster[") && !strstr(line, "header(")) {
					found = true;
					break;
				}
			}
			fclose(file);
		}
		break;
	}
	closedir(directory);
	return found;
#endif
}

// Return true when any "<type>[" entry on the line has a nonzero bucket.
// Each namespace has its own entry, and the empty namespace used by info and
// admin commands can be written before the namespace under test.
static bool
metrics_file_line_has_latency(const char* line, const char* type)
{
	char token[16];
	snprintf(token, sizeof(token), "%s[", type);
	size_t token_len = strlen(token);
	const char* p = strstr(line, token);

	while (p) {
		p += token_len;

		for (; *p && *p != ']'; p++) {
			if (*p >= '1' && *p <= '9') {
				return true;
			}
		}
		p = strstr(p, token);
	}
	return false;
}

static bool
metrics_file_line_has_memory(const char* line)
{
	const char* cluster = strstr(line, " cluster[");

	if (!cluster) {
		return false;
	}

	const char* open = strchr(cluster, '[');

	if (!open) {
		return false;
	}

	// The next bracket is the label list. Cpu and memory follow it.
	open = strchr(open + 1, '[');

	if (!open) {
		return false;
	}

	int depth = 0;
	const char* p = open;

	for (; *p; p++) {
		if (*p == '[') {
			depth++;
		}
		else if (*p == ']') {
			depth--;

			if (depth == 0) {
				break;
			}
		}
	}

	if (*p != ']' || p[1] != ',') {
		return false;
	}

	p += 2;

	while (*p >= '0' && *p <= '9') {
		p++;
	}

	if (*p != ',') {
		return false;
	}

	p++;
	return *p >= '1' && *p <= '9';
}

static void
metrics_remove_dir(const char* dir)
{
#if defined(_MSC_VER)
	char pattern[MAX_PATH];
	WIN32_FIND_DATAA data;

	snprintf(pattern, sizeof(pattern), "%s\\*", dir);
	HANDLE handle = FindFirstFileA(pattern, &data);

	if (handle != INVALID_HANDLE_VALUE) {
		do {
			if (strcmp(data.cFileName, ".") == 0 || strcmp(data.cFileName, "..") == 0) {
				continue;
			}

			char path[MAX_PATH];
			snprintf(path, sizeof(path), "%s\\%s", dir, data.cFileName);
			DeleteFileA(path);
		} while (FindNextFileA(handle, &data));

		FindClose(handle);
	}
	RemoveDirectoryA(dir);
#else
	DIR* directory = opendir(dir);

	if (directory) {
		struct dirent* entry;

		while ((entry = readdir(directory)) != NULL) {
			if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
				continue;
			}

			char path[1024];
			snprintf(path, sizeof(path), "%s/%s", dir, entry->d_name);
			unlink(path);
		}
		closedir(directory);
	}
	rmdir(dir);
#endif
}

static bool
metrics_identity_ok(const as_metrics_snapshot* metrics_snapshot)
{
	if (!metrics_snapshot->cluster_name || !metrics_snapshot->client_type || !metrics_snapshot->client_version || !metrics_snapshot->app_id) {
		return false;
	}

	if (strcmp(metrics_snapshot->client_type, "c") != 0 || metrics_snapshot->client_version[0] == '\0' ||
			metrics_snapshot->app_id[0] == '\0') {
		return false;
	}

	// UTC timestamp is "YYYY-MM-DDTHH:MM:SSZ".
	if (strlen(metrics_snapshot->timestamp) != 20 || metrics_snapshot->timestamp[4] != '-' || metrics_snapshot->timestamp[7] != '-' ||
			metrics_snapshot->timestamp[10] != 'T' || metrics_snapshot->timestamp[13] != ':' || metrics_snapshot->timestamp[16] != ':' ||
			metrics_snapshot->timestamp[19] != 'Z') {
		return false;
	}

	// On-demand snapshots do not attach nodes removed since the last periodic export.
	return metrics_snapshot->nodes_departed_count == 0 && metrics_snapshot->nodes_departed == NULL;
}

// count matches the bucket totals, and the sum lies between count * min and
// count * max. Elapsed time truncates to the unit, so callers record in
// microseconds, where every RPC takes at least one unit and min is at least 1.
static bool
metrics_latency_summary_ok(const as_metrics_latency_snapshot* latency_snapshot)
{
	uint64_t total = 0;

	for (uint8_t k = 0; k < latency_snapshot->bucket_count; k++) {
		total += latency_snapshot->buckets[k];
	}

	if (total != latency_snapshot->count) {
		return false;
	}

	if (latency_snapshot->count == 0) {
		return latency_snapshot->sum == 0 && latency_snapshot->min == 0 && latency_snapshot->max == 0;
	}
	return latency_snapshot->min >= 1 && latency_snapshot->min <= latency_snapshot->max &&
		latency_snapshot->sum >= latency_snapshot->count * latency_snapshot->min &&
		latency_snapshot->sum <= latency_snapshot->count * latency_snapshot->max;
}

static const as_metrics_node_snapshot*
metrics_find_node(const as_metrics_snapshot* metrics_snapshot, const char* name)
{
	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		const as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		if (strcmp(node_snapshot->name, name) == 0) {
			return node_snapshot;
		}
	}
	return NULL;
}

static bool
metrics_nodes_ok(const as_metrics_snapshot* metrics_snapshot)
{
	if (metrics_snapshot->nodes_count == 0 || !metrics_snapshot->nodes) {
		return false;
	}

	bool has_sync_conn = false;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		if (!node_snapshot || !node_snapshot->name || node_snapshot->name[0] == '\0' || !node_snapshot->address || node_snapshot->address[0] == '\0' ||
				node_snapshot->port == 0) {
			return false;
		}

		if (node_snapshot->sync.opened > 0 || node_snapshot->sync.in_pool > 0 || node_snapshot->sync.in_use > 0) {
			has_sync_conn = true;
		}
	}
	return has_sync_conn;
}

static bool
metrics_validation_failures_zero(const as_metrics_snapshot* metrics_snapshot)
{
	return metrics_snapshot->validation_open_failures == 0 &&
		metrics_snapshot->validation_tls_handshake_failures == 0 &&
		metrics_snapshot->validation_auth_failures == 0;
}

static bool
metrics_conn_failures_zero(const as_metrics_snapshot* metrics_snapshot)
{
	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		if (node_snapshot->conn_open_failures != 0 || node_snapshot->conn_tls_handshake_failures != 0 ||
				node_snapshot->conn_auth_failures != 0) {
			return false;
		}
	}
	return true;
}

static bool
metrics_namespaces_empty(const as_metrics_snapshot* metrics_snapshot)
{
	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		if (metrics_snapshot->nodes[i]->namespace_count != 0) {
			return false;
		}
	}
	return true;
}

static uint64_t
metrics_command_latency_total(const as_metrics_snapshot* metrics_snapshot, as_latency_type latency_type)
{
	uint64_t total = 0;
	const as_metrics_latency_snapshot* latency_snapshot = &metrics_snapshot->command_latencies[latency_type];

	for (uint8_t k = 0; k < latency_snapshot->bucket_count; k++) {
		total += latency_snapshot->buckets[k];
	}
	return total;
}

static uint64_t
metrics_write_latency_total(const as_metrics_snapshot* metrics_snapshot)
{
	return metrics_command_latency_total(metrics_snapshot, AS_LATENCY_TYPE_WRITE);
}

static uint64_t
metrics_namespace_latency_total(const as_metrics_snapshot* metrics_snapshot, as_latency_type latency_type)
{
	uint64_t total = 0;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		for (uint32_t j = 0; j < node_snapshot->namespace_count; j++) {
			as_metrics_namespace_snapshot* namespace_snapshot = &node_snapshot->namespaces[j];

			if (!namespace_snapshot->name || strcmp(namespace_snapshot->name, "test") != 0) {
				continue;
			}

			as_metrics_latency_snapshot* latency_snapshot = &namespace_snapshot->latencies[latency_type];

			for (uint8_t k = 0; k < latency_snapshot->bucket_count; k++) {
				total += latency_snapshot->buckets[k];
			}
		}
	}
	return total;
}

static uint64_t
metrics_attempt_write_latency_total(const as_metrics_snapshot* metrics_snapshot)
{
	return metrics_namespace_latency_total(metrics_snapshot, AS_LATENCY_TYPE_WRITE);
}

static uint64_t
metrics_node_conn_latency_total(const as_metrics_snapshot* metrics_snapshot)
{
	uint64_t total = 0;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		as_metrics_latency_snapshot* latency_snapshot = &metrics_snapshot->nodes[i]->conn_latency;

		for (uint8_t k = 0; k < latency_snapshot->bucket_count; k++) {
			total += latency_snapshot->buckets[k];
		}
	}
	return total;
}

static bool
metrics_test_namespace_ok(const as_metrics_snapshot* metrics_snapshot, uint8_t bucket_count)
{
	bool found = false;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		for (uint32_t j = 0; j < node_snapshot->namespace_count; j++) {
			as_metrics_namespace_snapshot* namespace_snapshot = &node_snapshot->namespaces[j];

			if (!namespace_snapshot->name || strcmp(namespace_snapshot->name, "test") != 0) {
				continue;
			}

			found = true;
		}
	}

	if (!found) {
		return false;
	}

	const as_metrics_latency_snapshot* latency_snapshot =
		&metrics_snapshot->command_latencies[AS_LATENCY_TYPE_WRITE];

	if (latency_snapshot->type != AS_LATENCY_TYPE_WRITE || latency_snapshot->bucket_count != bucket_count ||
			!latency_snapshot->buckets) {
		return false;
	}
	return true;
}

// header(2) keeps camelCase names. syncConn/asyncConn are not arrays, and
// latency has no unit. Usage counters are not written. See as_metrics_file_exporter.
static bool
metrics_header_ok(const char* header, const char* latency_token)
{
	if (!strstr(header, " header(2) ")) {
		return false;
	}

	const char* required[] = {
		"clientType",
		"clientVersion",
		"appId",
		"invalidNodeCount",
		"commandCount,retryCount",
		"delayQueueTimeoutCount",
		"eventloop",
		"processSize",
		"queueSize",
		"syncConn",
		"inUse",
		"inPool",
		"keyBusy",
		"bytesIn",
		"bytesOut",
		latency_token,
		NULL
	};

	for (int i = 0; required[i]; i++) {
		if (!strstr(header, required[i])) {
			return false;
		}
	}

	const char* rejected[] = {
		"client_type",
		"key_busy",
		"bytes_in",
		"bytes_out",
		"eventLoop",
		"header(3)",
		"blockingCount",
		"syncConn[]",
		"asyncConn[]",
		"milliseconds",
		"microseconds",
		"feature.api",
		NULL
	};

	for (int i = 0; rejected[i]; i++) {
		if (strstr(header, rejected[i])) {
			return false;
		}
	}
	return true;
}

// Count the top-level fields of a cluster line. Nested lists such as label[],
// eventloop[], and node[] count as one field each, matching the header's
// cluster[...] list.
static uint32_t
metrics_cluster_field_count(const char* line)
{
	const char* cluster = strstr(line, " cluster[");

	if (!cluster) {
		return 0;
	}

	uint32_t count = 1;
	int depth = 0;

	for (const char* p = cluster + strlen(" cluster["); *p; p++) {
		if (*p == '[') {
			depth++;
		}
		else if (*p == ']') {
			if (depth == 0) {
				return count;
			}
			depth--;
		}
		else if (*p == ',' && depth == 0) {
			count++;
		}
	}
	return 0;
}

static bool
metrics_suite_cleanup(atf_suite* suite)
{
	(void)suite;
	metrics_disable();
	return true;
}

/******************************************************************************
 * TEST CASES
 *****************************************************************************/

TEST(metrics_policy_defaults, "metrics policy defaults turn operational on and leave usage off")
{
	as_metrics_policy policy;
	as_metrics_policy_init(&policy);

	assert_true(policy.operational_enabled);
	assert_false(policy.usage_enabled);

	// The dynamic configuration base policy leaves operational off.
	as_config config;
	as_config_init(&config);
	assert_false(config.policies.metrics.operational_enabled);
	as_config_destroy(&config);
	assert_int_eq(policy.sampler_range, 1);
	assert_int_eq(policy.sampler_threshold, 1);
	assert_false(policy.enable);

	as_error err;
	assert_int_eq(as_metrics_policy_set_sampler_probability(&err, &policy, 0.1), AEROSPIKE_OK);
	assert_int_eq(policy.sampler_range, 1000000);
	assert_int_eq(policy.sampler_threshold, 100000);

	assert_int_eq(as_metrics_policy_set_sampler_probability(&err, &policy, -0.1), AEROSPIKE_ERR_PARAM);
	assert_int_eq(policy.sampler_range, 1000000);
	assert_int_eq(policy.sampler_threshold, 100000);
	assert_int_eq(as_metrics_policy_set_sampler_probability(&err, &policy, 1.1), AEROSPIKE_ERR_PARAM);
	assert_int_eq(policy.sampler_range, 1000000);
	assert_int_eq(policy.sampler_threshold, 100000);
	volatile double zero = 0.0;
	assert_int_eq(as_metrics_policy_set_sampler_probability(&err, &policy, zero / zero), AEROSPIKE_ERR_PARAM);
	assert_int_eq(policy.sampler_range, 1000000);
	assert_int_eq(policy.sampler_threshold, 100000);
	assert_int_eq(policy.interval, 30);
	assert_string_eq(policy.export_interval, "");
	assert_int_eq(policy.latency_columns, 7);
	assert_int_eq(policy.latency_shift, 1);
	assert_int_eq(policy.latency_unit, AS_METRICS_LATENCY_MILLISECONDS);
	assert_string_eq(policy.report_dir, ".");
	assert_null(policy.labels);
	assert_null(policy.exporters);
	assert_null(policy.metrics_listeners.enable_listener);
	assert_null(policy.metrics_listeners.snapshot_listener);
	assert_null(policy.metrics_listeners.node_close_listener);
	assert_null(policy.metrics_listeners.disable_listener);

	as_metrics_policy_destroy(&policy);
}

TEST(metrics_export_interval, "export_interval is a duration and overrides the tend-count interval")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.interval = 99;
	strcpy(policy.export_interval, "1500ms");

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq((int64_t)as->cluster->metrics_interval, 1500);
	metrics_disable();

	strcpy(policy.export_interval, "2s");
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq((int64_t)as->cluster->metrics_interval, 2000);
	metrics_disable();

	strcpy(policy.export_interval, "30");
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq((int64_t)as->cluster->metrics_interval, 30000);
	metrics_disable();

	strcpy(policy.export_interval, "1m");
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq((int64_t)as->cluster->metrics_interval, 60000);
	metrics_disable();

	strcpy(policy.export_interval, "1h");
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq((int64_t)as->cluster->metrics_interval, 3600000);
	metrics_disable();

	policy.export_interval[0] = '\0';
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq((int64_t)as->cluster->metrics_interval, 99 * (int64_t)as->cluster->tend_interval);
	metrics_disable();

	strcpy(policy.export_interval, "30x");
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_ERR_PARAM);

	as_metrics_policy_destroy(&policy);
}

TEST(metrics_snapshot_without_cluster, "on-demand snapshot requires a connected cluster")
{
	as_config config;
	as_config_init(&config);

	aerospike client;
	aerospike_init(&client, &config);

	as_error err;
	as_metrics_snapshot* metrics_snapshot = NULL;
	as_status status = aerospike_get_metrics_snapshot(&client, &err, &metrics_snapshot);

	assert_int_eq(status, AEROSPIKE_ERR_CLIENT);
	assert_null(metrics_snapshot);

	aerospike_destroy(&client);
}

TEST(metrics_snapshot_before_enable, "on-demand snapshot works while periodic export is off")
{
	metrics_disable();

	as_error err;
	as_metrics_snapshot* metrics_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	assert_not_null(metrics_snapshot);

	assert_false(metrics_snapshot->metrics_enabled);
	assert_false(metrics_snapshot->operational_metrics_enabled);
	assert_false(metrics_snapshot->usage_metrics_enabled);
	assert_int_eq(metrics_snapshot->latency_columns, 0);
	assert_int_eq(metrics_snapshot->latency_shift, 0);
	assert_int_eq(metrics_snapshot->latency_unit, AS_METRICS_LATENCY_MILLISECONDS);
	assert_int_eq(metrics_snapshot->cpu, 0);
	assert_int_eq((int64_t)metrics_snapshot->mem, 0);
	assert_int_eq(metrics_snapshot->label_count, 0);
	assert_int_eq(metrics_snapshot->event_loop_count, as_event_loop_size);
	assert_true(metrics_identity_ok(metrics_snapshot));
	assert_true(metrics_nodes_ok(metrics_snapshot));
	assert_true(metrics_conn_failures_zero(metrics_snapshot));
	assert_true(metrics_validation_failures_zero(metrics_snapshot));
	assert_true(metrics_namespaces_empty(metrics_snapshot));

	if (as_event_loop_size > 0) {
		assert_not_null(metrics_snapshot->event_loops);
	}
	else {
		assert_null(metrics_snapshot->event_loops);
	}

	as_metrics_snapshot_destroy(metrics_snapshot);
}

TEST(metrics_enable_turns_operational_on, "aerospike_enable_metrics turns operational on by default for added exporters")
{
	metrics_test_exporter* exporter = metrics_exporter_new(false);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	as_metrics_policy_add_exporter(&policy, &exporter->base);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_metrics_snapshot* metrics_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	bool operational = metrics_snapshot->operational_metrics_enabled;
	bool usage = metrics_snapshot->usage_metrics_enabled;
	as_metrics_snapshot_destroy(metrics_snapshot);

	metrics_disable();
	as_metrics_policy_destroy(&policy);
	cf_free(exporter);

	assert_true(operational);
	assert_false(usage);
}

TEST(metrics_enable_operational_off, "operational_enabled false leaves operational and usage off")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = false;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_metrics_snapshot* before_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &before_snapshot), AEROSPIKE_OK);
	uint64_t command_count = before_snapshot->command_count;
	as_metrics_snapshot_destroy(before_snapshot);

	assert_int_eq(metrics_put(&err, "metrics-master-only"), AEROSPIKE_OK);

	as_metrics_snapshot* metrics_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	assert_true(metrics_snapshot->metrics_enabled);
	assert_false(metrics_snapshot->operational_metrics_enabled);
	assert_false(metrics_snapshot->usage_metrics_enabled);
	assert_int_eq(metrics_snapshot->latency_columns, 7);
	assert_int_eq(metrics_snapshot->latency_shift, 1);
	assert_int_eq(metrics_snapshot->latency_unit, AS_METRICS_LATENCY_MILLISECONDS);
	assert_int_eq(metrics_snapshot->cpu, 0);
	assert_int_eq((int64_t)metrics_snapshot->mem, 0);
	assert_true(metrics_namespaces_empty(metrics_snapshot));
	assert_true(metrics_conn_failures_zero(metrics_snapshot));
	assert_true(metrics_validation_failures_zero(metrics_snapshot));
	assert_true(metrics_nodes_ok(metrics_snapshot));
	as_metrics_snapshot_destroy(metrics_snapshot);

	metrics_disable();

	// Pull stays available after periodic export stops. Counters are not reset.
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	assert_false(metrics_snapshot->metrics_enabled);
	assert_false(metrics_snapshot->operational_metrics_enabled);
	assert_true(metrics_nodes_ok(metrics_snapshot));
	// command.count is operational and sampler-gated, so this put does not move it.
	assert_true(metrics_snapshot->command_count == command_count);
	as_metrics_snapshot_destroy(metrics_snapshot);

	as_metrics_policy_destroy(&policy);
}

TEST(metrics_operational_namespace_latency, "operational metrics copy namespace histograms and process memory")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-operational-1"), AEROSPIKE_OK);

	as_metrics_snapshot* first_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &first_snapshot), AEROSPIKE_OK);
	assert_true(first_snapshot->metrics_enabled);
	assert_true(first_snapshot->operational_metrics_enabled);
	assert_false(first_snapshot->usage_metrics_enabled);
	assert_true(first_snapshot->mem > 0);
	assert_true(metrics_test_namespace_ok(first_snapshot, 7));
	assert_true(metrics_conn_failures_zero(first_snapshot));
	assert_true(metrics_validation_failures_zero(first_snapshot));

	uint64_t before = metrics_write_latency_total(first_snapshot);
	uint64_t before_namespace = metrics_attempt_write_latency_total(first_snapshot);
	assert_true(before > 0);
	assert_true(before_namespace > 0);
	as_metrics_snapshot_destroy(first_snapshot);

	assert_int_eq(metrics_put(&err, "metrics-operational-2"), AEROSPIKE_OK);

	as_metrics_snapshot* second_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &second_snapshot), AEROSPIKE_OK);
	uint64_t after = metrics_write_latency_total(second_snapshot);
	uint64_t after_namespace = metrics_attempt_write_latency_total(second_snapshot);
	as_metrics_snapshot_destroy(second_snapshot);

	assert_true(after > before);
	assert_true(after_namespace > before_namespace);

	metrics_disable();
	as_metrics_policy_destroy(&policy);
}

TEST(metrics_latency_summary, "latency histograms carry sum, count, min, and max")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	// See metrics_latency_summary_ok().
	policy.latency_unit = AS_METRICS_LATENCY_MICROSECONDS;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-summary-1"), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-summary-2"), AEROSPIKE_OK);

	as_metrics_snapshot* metrics_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	metrics_disable();

	const as_metrics_latency_snapshot* command_write =
		&metrics_snapshot->command_latencies[AS_LATENCY_TYPE_WRITE];
	bool command_ok = metrics_latency_summary_ok(command_write) && command_write->count == 2;
	bool namespace_ok = true;
	uint64_t namespace_write_count = 0;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		const as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		for (uint32_t j = 0; j < node_snapshot->namespace_count; j++) {
			const as_metrics_namespace_snapshot* ns = &node_snapshot->namespaces[j];

			for (uint8_t k = 0; k < AS_LATENCY_TYPE_MAX; k++) {
				namespace_ok = namespace_ok && metrics_latency_summary_ok(&ns->latencies[k]);
			}
			namespace_write_count += ns->latencies[AS_LATENCY_TYPE_WRITE].count;
		}
	}
	as_metrics_snapshot_destroy(metrics_snapshot);
	as_metrics_policy_destroy(&policy);

	assert_true(command_ok);
	assert_true(namespace_ok);
	assert_int_eq(namespace_write_count, 2);
}

TEST(metrics_latency_truncates, "elapsed time truncates to the histogram unit")
{
	as_latency* latency = as_latency_create(7, 1, AS_METRICS_LATENCY_MILLISECONDS);

	// 0.5 ms records 0 ms in bucket 0, and 2.9 ms records 2 ms in bucket 1 (> 1 ms).
	as_latency_add(latency, 500000);
	as_latency_add(latency, 2900000);

	uint64_t sum = latency->sum;
	uint64_t bucket0 = as_latency_get_bucket(latency, 0);
	uint64_t bucket1 = as_latency_get_bucket(latency, 1);
	as_latency_release(latency);

	assert_int_eq(sum, 2);
	assert_int_eq(bucket0, 1);
	assert_int_eq(bucket1, 1);
}

TEST(metrics_latency_layout_rejected, "enable rejects a latency layout the histogram cannot hold")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);

	as_error err;
	policy.latency_columns = 0;
	as_status no_columns = metrics_enable(&policy, &err);

	policy.latency_columns = 7;
	policy.latency_shift = 0;
	as_status no_shift = metrics_enable(&policy, &err);

	// The last bucket limit would be 2^((10 - 2) * 8) = 2^64.
	policy.latency_columns = 10;
	policy.latency_shift = 8;
	as_status overflow = metrics_enable(&policy, &err);
	bool enabled = as->cluster->metrics_enabled;

	policy.latency_shift = 7;
	as_status widest = metrics_enable(&policy, &err);
	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(no_columns, AEROSPIKE_ERR_PARAM);
	assert_int_eq(no_shift, AEROSPIKE_ERR_PARAM);
	assert_int_eq(overflow, AEROSPIKE_ERR_PARAM);
	assert_false(enabled);
	assert_int_eq(widest, AEROSPIKE_OK);
}

// Bytes on the namespace-less entries, which info requests record into.
static uint64_t
metrics_info_bytes(const as_metrics_snapshot* metrics_snapshot)
{
	uint64_t total = 0;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		const as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		for (uint32_t j = 0; j < node_snapshot->namespace_count; j++) {
			const as_metrics_namespace_snapshot* ns = &node_snapshot->namespaces[j];

			if (ns->name && ns->name[0] == '\0') {
				total += ns->bytes_in + ns->bytes_out;
			}
		}
	}
	return total;
}

TEST(metrics_tend_adds_no_bytes, "tend info requests add no bytes, user info requests do")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_metrics_snapshot* before_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &before_snapshot), AEROSPIKE_OK);
	uint64_t before = metrics_info_bytes(before_snapshot);
	as_metrics_snapshot_destroy(before_snapshot);

	// Let several tends run.
	as_sleep(as->config.tender_interval * 3 + 100);

	as_metrics_snapshot* tend_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &tend_snapshot), AEROSPIKE_OK);
	uint64_t after_tend = metrics_info_bytes(tend_snapshot);
	as_metrics_snapshot_destroy(tend_snapshot);

	char* response = NULL;
	as_status status = aerospike_info_any(as, &err, NULL, "build", &response);
	free(response);

	as_metrics_snapshot* info_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &info_snapshot), AEROSPIKE_OK);
	uint64_t after_info = metrics_info_bytes(info_snapshot);
	as_metrics_snapshot_destroy(info_snapshot);
	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(after_tend, before);
	assert_true(after_info > after_tend);
}

// Bytes received on all of a node's namespaces.
static uint64_t
metrics_node_bytes_in(const as_metrics_node_snapshot* node_snapshot)
{
	uint64_t total = 0;

	for (uint32_t i = 0; i < node_snapshot->namespace_count; i++) {
		total += node_snapshot->namespaces[i].bytes_in;
	}
	return total;
}

// Command count and namespace bytes from an on-demand snapshot.
static bool
metrics_read_counts(uint64_t* command_count, uint64_t* bytes_in)
{
	as_error err;
	as_metrics_snapshot* metrics_snapshot = NULL;

	if (aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot) != AEROSPIKE_OK) {
		return false;
	}

	*command_count = metrics_snapshot->command_count;
	*bytes_in = 0;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		*bytes_in += metrics_node_bytes_in(metrics_snapshot->nodes[i]);
	}
	as_metrics_snapshot_destroy(metrics_snapshot);
	return true;
}

TEST(metrics_enable_restarts_counters, "counters restart on each enable but not on a policy change while on")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-restart-1"), AEROSPIKE_OK);

	// Enabling again while on is a policy change.
	as_status change_status = aerospike_enable_metrics(as, &err, &policy);
	uint64_t changed_commands = 0;
	uint64_t changed_bytes = 0;
	bool changed_read = metrics_read_counts(&changed_commands, &changed_bytes);

	metrics_disable();
	uint64_t disabled_commands = 0;
	uint64_t disabled_bytes = 0;
	bool disabled_read = metrics_read_counts(&disabled_commands, &disabled_bytes);

	as_status reenable_status = aerospike_enable_metrics(as, &err, &policy);
	uint64_t reenabled_commands = 0;
	uint64_t reenabled_bytes = 0;
	bool reenabled_read = metrics_read_counts(&reenabled_commands, &reenabled_bytes);
	metrics_disable();
	as_metrics_policy_destroy(&policy);

	// The policy change keeps the put's command and bytes.
	assert_int_eq(change_status, AEROSPIKE_OK);
	assert_true(changed_read);
	assert_true(changed_commands >= 1);
	assert_true(changed_bytes > 0);

	// Disable freezes them.
	assert_true(disabled_read);
	assert_int_eq(disabled_commands, changed_commands);
	assert_int_eq(disabled_bytes, changed_bytes);

	// Enabling again after disable restarts them.
	assert_int_eq(reenable_status, AEROSPIKE_OK);
	assert_true(reenabled_read);
	assert_int_eq(reenabled_commands, 0);
	assert_int_eq(reenabled_bytes, 0);
}

TEST(metrics_failed_seed_invalid_node, "a seed that fails to connect counts as an invalid node")
{
	as_config config;
	as_config_init(&config);
	// Nothing listens on port 1, so the connect is refused at once.
	as_config_add_host(&config, "127.0.0.1", 1);
	config.fail_if_not_connected = false;
	config.tender_interval = 250;
	// Windows times out a connect to a closed local port instead of refusing it.
	config.conn_timeout_ms = 100;

	aerospike* client = aerospike_new(&config);
	as_error err;
	as_status connect_status = aerospike_connect(client, &err);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	as_metrics_policy_destroy(&policy);

	// Enable restarts the count, so wait up to 10 seconds for tend to try the seed again.
	as_status snapshot_status = AEROSPIKE_OK;
	uint32_t invalid_node_count = 0;

	for (int i = 0; i < 100 && snapshot_status == AEROSPIKE_OK && invalid_node_count == 0; i++) {
		as_sleep(100);

		as_metrics_snapshot* metrics_snapshot = NULL;
		snapshot_status = aerospike_get_metrics_snapshot(client, &err, &metrics_snapshot);

		if (snapshot_status == AEROSPIKE_OK) {
			invalid_node_count = metrics_snapshot->invalid_node_count;
			as_metrics_snapshot_destroy(metrics_snapshot);
		}
	}
	aerospike_close(client, &err);
	aerospike_destroy(client);

	assert_int_eq(connect_status, AEROSPIKE_OK);
	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(snapshot_status, AEROSPIKE_OK);
	assert_true(invalid_node_count >= 1);
}

TEST(metrics_rejoin_leaves_nodes_departed, "a node that rejoins before export leaves nodes_departed and keeps its counters")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	// Counters restart on enable, so write enough keys to reach every node.
	for (int i = 0; i < 32; i++) {
		char key_name[32];
		snprintf(key_name, sizeof(key_name), "metrics-rejoin-%d", i);
		assert_int_eq(metrics_put(&err, key_name), AEROSPIKE_OK);
	}

	as_cluster* cluster = as->cluster;
	as_node* node = as_node_get_random(cluster);
	assert_not_null(node);

	// This simulates only the metrics side of a node leaving and rejoining, so
	// the node stays in cluster->nodes throughout.
	// A failed assert returns early, so the asserts run after the cleanup
	// below. Otherwise metrics_prior stays on a live node and skews later tests.
	pthread_mutex_lock(&cluster->metrics_lock);
	as_status close_status = as_metrics_runtime_node_close(&err, cluster, node);
	pthread_mutex_unlock(&cluster->metrics_lock);

	as_metrics_snapshot* departed_snapshot = NULL;
	as_status departed_status = aerospike_get_metrics_snapshot(as, &err, &departed_snapshot);
	uint32_t departed_count = 0;
	uint64_t departed_bytes = 0;

	if (departed_status == AEROSPIKE_OK) {
		departed_count = departed_snapshot->nodes_departed_count;

		if (departed_count == 1) {
			departed_bytes = metrics_node_bytes_in(departed_snapshot->nodes_departed[0]);
		}
		as_metrics_snapshot_destroy(departed_snapshot);
	}

	pthread_mutex_lock(&cluster->metrics_lock);
	as_metrics_departed_move_to_prior(cluster, node);
	uint64_t prior_bytes = 0;

	if (node->metrics_prior) {
		prior_bytes = metrics_node_bytes_in(node->metrics_prior);
	}
	pthread_mutex_unlock(&cluster->metrics_lock);

	as_metrics_snapshot* rejoin_snapshot = NULL;
	as_status rejoin_status = aerospike_get_metrics_snapshot(as, &err, &rejoin_snapshot);
	uint32_t rejoin_departed_count = 0;
	bool rejoined_found = false;

	if (rejoin_status == AEROSPIKE_OK) {
		rejoin_departed_count = rejoin_snapshot->nodes_departed_count;
		rejoined_found = metrics_find_node(rejoin_snapshot, node->name) != NULL;
		as_metrics_snapshot_destroy(rejoin_snapshot);
	}

	// The live node in this test never left, so drop the prior stint before
	// other tests read its counters.
	pthread_mutex_lock(&cluster->metrics_lock);
	as_metrics_node_snapshot_destroy(node->metrics_prior);
	node->metrics_prior = NULL;
	pthread_mutex_unlock(&cluster->metrics_lock);
	as_node_release(node);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(close_status, AEROSPIKE_OK);
	assert_int_eq(departed_status, AEROSPIKE_OK);
	assert_int_eq(departed_count, 1);
	assert_true(departed_bytes > 0);
	assert_int_eq(prior_bytes, departed_bytes);
	assert_int_eq(rejoin_status, AEROSPIKE_OK);
	assert_int_eq(rejoin_departed_count, 0);
	assert_true(rejoined_found);
}

TEST(metrics_rejoin_after_enable_drops_old_counts, "a node that departed before metrics were turned on again rejoins without its old counters")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	// Write enough keys to reach every node.
	for (int i = 0; i < 32; i++) {
		char key_name[32];
		snprintf(key_name, sizeof(key_name), "metrics-rejoin-%d", i);
		assert_int_eq(metrics_put(&err, key_name), AEROSPIKE_OK);
	}

	as_cluster* cluster = as->cluster;
	as_node* node = as_node_get_random(cluster);
	assert_not_null(node);

	// See metrics_rejoin_leaves_nodes_departed. The asserts run after the cleanup below.
	pthread_mutex_lock(&cluster->metrics_lock);
	as_status close_status = as_metrics_runtime_node_close(&err, cluster, node);
	pthread_mutex_unlock(&cluster->metrics_lock);

	// Turning metrics on again restarts the counters.
	as_status enable_status = metrics_enable(&policy, &err);

	pthread_mutex_lock(&cluster->metrics_lock);
	as_metrics_departed_move_to_prior(cluster, node);
	bool prior_kept = node->metrics_prior != NULL;
	as_metrics_node_snapshot_destroy(node->metrics_prior);
	node->metrics_prior = NULL;
	pthread_mutex_unlock(&cluster->metrics_lock);
	as_node_release(node);

	as_metrics_snapshot* metrics_snapshot = NULL;
	as_status snapshot_status = aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot);
	uint32_t departed_count = UINT32_MAX;

	if (snapshot_status == AEROSPIKE_OK) {
		departed_count = metrics_snapshot->nodes_departed_count;
		as_metrics_snapshot_destroy(metrics_snapshot);
	}

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(close_status, AEROSPIKE_OK);
	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_false(prior_kept);
	assert_int_eq(snapshot_status, AEROSPIKE_OK);
	assert_int_eq(departed_count, 0);
}

// Wait up to 5 seconds for counter to reach min.
static bool
metrics_wait_count(uint32_t* counter, uint32_t min)
{
	for (uint32_t i = 0; i < 500; i++) {
		if (as_load_uint32(counter) >= min) {
			return true;
		}
		as_sleep(10);
	}
	return false;
}

TEST(metrics_departed_per_exporter, "a failing exporter still gets a departed node once its export succeeds")
{
	metrics_test_exporter* failing = metrics_exporter_new(true);
	metrics_test_exporter* healthy = metrics_exporter_new(false);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	strcpy(policy.export_interval, "50ms");
	as_metrics_policy_add_exporter(&policy, &failing->base);
	as_metrics_policy_add_exporter(&policy, &healthy->base);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_cluster* cluster = as->cluster;
	as_node* node = as_node_get_random(cluster);
	assert_not_null(node);

	// This simulates only the metrics side of a node leaving. See
	// metrics_rejoin_leaves_nodes_departed.
	pthread_mutex_lock(&cluster->metrics_lock);
	as_status close_status = as_metrics_runtime_node_close(&err, cluster, node);
	pthread_mutex_unlock(&cluster->metrics_lock);
	as_node_release(node);

	// The healthy export drains only its own copy, so the failing exporter keeps
	// getting the departed node until one of its exports succeeds.
	bool failing_saw = metrics_wait_count(&failing->departed_failed_calls, 1);
	bool healthy_saw = metrics_wait_count(&healthy->departed_ok_calls, 1);
	as_store_uint8(&failing->fail, 0);
	bool failing_recovered = metrics_wait_count(&failing->departed_ok_calls, 1);

	// Disable joins the metrics thread, so these counts are stable.
	metrics_disable();
	uint32_t failing_ok = as_load_uint32(&failing->departed_ok_calls);
	uint32_t healthy_ok = as_load_uint32(&healthy->departed_ok_calls);
	as_metrics_policy_destroy(&policy);
	cf_free(failing);
	cf_free(healthy);

	assert_int_eq(close_status, AEROSPIKE_OK);
	assert_true(failing_saw);
	assert_true(healthy_saw);
	assert_true(failing_recovered);
	assert_int_eq(failing_ok, 1);
	assert_int_eq(healthy_ok, 1);
}

TEST(metrics_file_exporter_keeps_command_latency, "an added file exporter does not remove command latency from other exporters")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	strcpy(policy.export_interval, "50ms");
	policy.operational_enabled = true;

	as_metrics_policy file_policy;
	metrics_policy_init_without_default_file_exporter(&file_policy);
	as_metrics_policy_set_report_dir(&file_policy, dir);

	as_error err;
	as_metrics_exporter* file_exporter = NULL;
	assert_int_eq(as_metrics_file_exporter_create(&err, &file_policy, &file_exporter), AEROSPIKE_OK);
	as_metrics_policy_destroy(&file_policy);

	metrics_test_exporter* exporter = metrics_exporter_new(false);
	as_metrics_policy_add_exporter(&policy, file_exporter);
	as_metrics_policy_add_exporter(&policy, &exporter->base);

	as_status enable_status = metrics_enable(&policy, &err);
	as_status put_status = metrics_put(&err, "metrics-file-latency");

	// Wait for an export that includes the write.
	uint64_t write_latency = 0;

	for (int i = 0; i < 100 && write_latency == 0; i++) {
		as_sleep(50);
		write_latency = as_load_uint64(&exporter->last_write_latency);
	}
	metrics_disable();
	as_metrics_policy_destroy(&policy);
	as_metrics_file_exporter_destroy(file_exporter);
	cf_free(exporter);
	metrics_remove_dir(dir);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(put_status, AEROSPIKE_OK);
	assert_true(write_latency > 0);
}

TEST(metrics_export_outside_lock, "an exporter runs without the metrics lock and a node that departs meanwhile is exported next")
{
	metrics_test_exporter* exporter = metrics_exporter_new(false);
	exporter->hold = 1;

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	strcpy(policy.export_interval, "50ms");
	as_metrics_policy_add_exporter(&policy, &exporter->base);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_cluster* cluster = as->cluster;
	bool held = metrics_wait_count(&exporter->held, 1);

	// Tend takes this lock. It must be free while the exporter runs.
	int lock_rc = pthread_mutex_trylock(&cluster->metrics_lock);
	as_status close_status = AEROSPIKE_ERR_CLIENT;

	if (lock_rc == 0) {
		// A node departs after the held export's snapshot. See
		// metrics_departed_per_exporter.
		as_node* node = as_node_get_random(cluster);

		if (node) {
			close_status = as_metrics_runtime_node_close(&err, cluster, node);
			as_node_release(node);
		}
		pthread_mutex_unlock(&cluster->metrics_lock);
	}

	as_store_uint8(&exporter->hold, 0);
	bool departed_exported = metrics_wait_count(&exporter->departed_ok_calls, 1);

	metrics_disable();
	as_metrics_policy_destroy(&policy);
	cf_free(exporter);

	assert_true(held);
	assert_int_eq(lock_rc, 0);
	assert_int_eq(close_status, AEROSPIKE_OK);
	assert_true(departed_exported);
}

TEST(metrics_disable_skips_added_exporters, "disable does not call an added exporter and a pull keeps the final latencies")
{
	metrics_test_exporter* exporter = metrics_exporter_new(false);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	// Keep the interval thread from exporting before disable.
	policy.interval = 3600;
	as_metrics_policy_add_exporter(&policy, &exporter->base);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-disable-latency"), AEROSPIKE_OK);
	assert_int_eq(aerospike_disable_metrics(as, &err), AEROSPIKE_OK);

	uint32_t calls = as_load_uint32(&exporter->calls);

	// The final values are still available on demand after disable.
	as_metrics_snapshot* metrics_snapshot = NULL;
	as_status status = aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot);
	bool metrics_off = false;
	uint64_t write_latency = 0;

	if (status == AEROSPIKE_OK) {
		metrics_off = !metrics_snapshot->metrics_enabled;
		write_latency = metrics_write_latency_total(metrics_snapshot);
		as_metrics_snapshot_destroy(metrics_snapshot);
	}

	as_metrics_policy_destroy(&policy);
	cf_free(exporter);

	assert_int_eq(calls, 0);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(metrics_off);
	assert_true(write_latency > 0);
}

static void
metrics_async_get_listener(as_error* err, as_record* rec, void* udata, as_event_loop* event_loop)
{
	as_monitor_notify(udata);
}

// The main client owns its TLS strings and frees them on destroy, so the
// second client needs its own copies.
static void
metrics_copy_tls(as_config* config, const as_config_tls* src)
{
	config->tls.enable = src->enable;
	config->tls.crl_check = src->crl_check;
	config->tls.crl_check_all = src->crl_check_all;
	config->tls.log_session_info = src->log_session_info;
	config->tls.for_login_only = src->for_login_only;
	as_config_tls_set_cafile(config, src->cafile);
	as_config_tls_set_castring(config, src->castring);
	as_config_tls_set_capath(config, src->capath);
	as_config_tls_set_protocols(config, src->protocols);
	as_config_tls_set_cipher_suite(config, src->cipher_suite);
	as_config_tls_set_cert_blacklist(config, src->cert_blacklist);
	as_config_tls_set_keyfile(config, src->keyfile);
	as_config_tls_set_keyfile_pw(config, src->keyfile_pw);
	as_config_tls_set_keystring(config, src->keystring);
	as_config_tls_set_certfile(config, src->certfile);
	as_config_tls_set_certstring(config, src->certstring);
}

static void
metrics_set_connect_config(as_config* config)
{
	as_config_add_hosts(config, g_host, (uint16_t)g_port);
	as_config_set_user(config, as->config.user, as->config.password);
	config->use_services_alternate = as->config.use_services_alternate;
	config->auth_mode = as->config.auth_mode;
	metrics_copy_tls(config, &as->config.tls);
}

static aerospike*
metrics_connect_client(as_config* config)
{
	metrics_set_connect_config(config);

	aerospike* client = aerospike_new(config);
	as_error err;
	as_status status = aerospike_connect(client, &err);

	if (status != AEROSPIKE_OK) {
		aerospike_destroy(client);
		return NULL;
	}
	return client;
}

static bool
metrics_dynamic_enable_operational(const char* yaml_body, bool file_exporter, bool* operational)
{
	char dir[256];

	if (!metrics_create_temp_dir_path(dir, sizeof(dir))) {
		return false;
	}

	char path[512];
	snprintf(path, sizeof(path), "%s/aerospike-metrics.yml", dir);
	FILE* fp = fopen(path, "w");

	if (!fp) {
		metrics_remove_dir(dir);
		return false;
	}

	fputs(yaml_body, fp);
	fclose(fp);

	// Metrics that the file enables at connect write to dir, not the working directory.
	as_config config;
	as_config_init(&config);
	as_metrics_policy_set_report_dir(&config.policies.metrics, dir);
	as_config_provider_set_path(&config, path);
	aerospike* client = metrics_connect_client(&config);

	if (!client) {
		metrics_remove_dir(dir);
		return false;
	}

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	// Off, so a true result comes from dynamic configuration or the file exporter rule.
	policy.operational_enabled = false;
	policy.interval = 3600;

	if (file_exporter) {
		as_metrics_policy_set_report_dir(&policy, dir);
	}

	as_error err;
	as_status status = aerospike_enable_metrics(client, &err, &policy);
	as_metrics_snapshot* metrics_snapshot = NULL;

	if (status == AEROSPIKE_OK) {
		status = aerospike_get_metrics_snapshot(client, &err, &metrics_snapshot);
	}

	if (status == AEROSPIKE_OK) {
		*operational = metrics_snapshot->operational_metrics_enabled;
		as_metrics_snapshot_destroy(metrics_snapshot);
	}

	as_metrics_policy_destroy(&policy);
	aerospike_close(client, &err);
	aerospike_destroy(client);
	metrics_remove_dir(dir);
	return status == AEROSPIKE_OK;
}

TEST(metrics_departed_keeps_newest, "nodes_departed drops its oldest entry at the cap")
{
	as_config config;
	as_config_init(&config);
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	as_error err;
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	as_metrics_policy_destroy(&policy);

	as_cluster* cluster = client->cluster;
	as_node* node = as_node_get_random(cluster);

	// This simulates only the metrics side of nodes leaving. See
	// metrics_rejoin_leaves_nodes_departed. The failure count tells the entries apart.
	const uint32_t max_departed = 256;
	bool node_found = node != NULL;

	for (uint32_t i = 0; node_found && i <= max_departed; i++) {
		as_store_uint32(&node->conn_open_failures, i);
		pthread_mutex_lock(&cluster->metrics_lock);
		as_metrics_runtime_node_close(&err, cluster, node);
		pthread_mutex_unlock(&cluster->metrics_lock);
	}

	if (node_found) {
		as_node_release(node);
	}

	as_metrics_snapshot* metrics_snapshot = NULL;
	as_status snapshot_status = aerospike_get_metrics_snapshot(client, &err, &metrics_snapshot);
	uint32_t departed_count = 0;
	uint32_t oldest_open_failures = 0;
	uint32_t newest_open_failures = 0;
	bool possibly_truncated = false;

	if (snapshot_status == AEROSPIKE_OK) {
		departed_count = metrics_snapshot->nodes_departed_count;
		possibly_truncated = metrics_snapshot->nodes_departed_possibly_truncated;

		if (departed_count > 0) {
			oldest_open_failures = metrics_snapshot->nodes_departed[0]->conn_open_failures;
			newest_open_failures = metrics_snapshot->nodes_departed[departed_count - 1]->conn_open_failures;
		}
		as_metrics_snapshot_destroy(metrics_snapshot);
	}
	aerospike_close(client, &err);
	aerospike_destroy(client);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_true(node_found);
	assert_int_eq(snapshot_status, AEROSPIKE_OK);
	assert_int_eq(departed_count, max_departed);
	assert_true(possibly_truncated);
	assert_int_eq(oldest_open_failures, 1);
	assert_int_eq(newest_open_failures, max_departed);
}

TEST(metrics_departed_closes_pooled, "a departed node's final values count its pooled connections as closed")
{
	as_config config;
	as_config_init(&config);
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	as_error err;
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	as_metrics_policy_destroy(&policy);

	// Leave a connection in the pool of the node that holds the key.
	as_key key;
	as_key_init_str(&key, "test", "metrics", "metrics-departed-pooled");
	as_record* rec = NULL;
	aerospike_key_exists(client, &err, NULL, &key, &rec);
	as_record_destroy(rec);
	as_key_destroy(&key);

	as_cluster* cluster = client->cluster;
	as_nodes* nodes = as_nodes_reserve(cluster);
	uint32_t live_in_pool = 0;
	uint32_t live_closed = 0;

	// This simulates only the metrics side of a node leaving. See
	// metrics_rejoin_leaves_nodes_departed.
	for (uint32_t i = 0; i < nodes->size && live_in_pool == 0; i++) {
		as_node* node = nodes->array[i];
		as_metrics_node_snapshot* live_node = NULL;

		pthread_mutex_lock(&cluster->metrics_lock);
		as_metrics_node_snapshot_create(node, &live_node);
		live_in_pool = live_node->sync.in_pool;
		live_closed = live_node->sync.closed;

		if (live_in_pool > 0) {
			as_metrics_runtime_node_close(&err, cluster, node);
		}
		pthread_mutex_unlock(&cluster->metrics_lock);
		as_metrics_node_snapshot_destroy(live_node);
	}
	as_nodes_release(nodes);

	as_metrics_snapshot* metrics_snapshot = NULL;
	as_status snapshot_status = aerospike_get_metrics_snapshot(client, &err, &metrics_snapshot);
	uint32_t departed_count = 0;
	uint32_t departed_in_pool = UINT32_MAX;
	uint32_t departed_closed = 0;

	if (snapshot_status == AEROSPIKE_OK) {
		departed_count = metrics_snapshot->nodes_departed_count;

		if (departed_count > 0) {
			as_metrics_node_snapshot* departed_node = metrics_snapshot->nodes_departed[0];
			departed_in_pool = departed_node->sync.in_pool;
			departed_closed = departed_node->sync.closed;
		}
		as_metrics_snapshot_destroy(metrics_snapshot);
	}
	aerospike_close(client, &err);
	aerospike_destroy(client);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_true(live_in_pool > 0);
	assert_int_eq(snapshot_status, AEROSPIKE_OK);
	assert_int_eq(departed_count, 1);
	assert_int_eq(departed_in_pool, 0);
	assert_int_eq(departed_closed, live_closed + live_in_pool);
}

TEST(metrics_server_cluster_name, "the snapshot has the server's cluster-name when the config sets none")
{
	as_error err;
	char* response = NULL;
	assert_int_eq(aerospike_info_any(as, &err, NULL, "cluster-name", &response), AEROSPIKE_OK);

	char expected[128];
	const char* value = strchr(response, '\t');
	snprintf(expected, sizeof(expected), "%s", value ? value + 1 : "");
	expected[strcspn(expected, "\n")] = 0;
	cf_free(response);

	// The server returns "null" when it has no name.
	if (strcmp(expected, "null") == 0) {
		expected[0] = 0;
	}

	as_config config;
	as_config_init(&config);
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	char actual[128];
	actual[0] = 0;
	as_metrics_snapshot* metrics_snapshot = NULL;
	as_status status = aerospike_get_metrics_snapshot(client, &err, &metrics_snapshot);

	if (status == AEROSPIKE_OK) {
		snprintf(actual, sizeof(actual), "%s", metrics_snapshot->cluster_name);
		as_metrics_snapshot_destroy(metrics_snapshot);
	}
	aerospike_close(client, &err);
	aerospike_destroy(client);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_string_eq(actual, expected);
}

#if !defined(_MSC_VER)
// Connect a client through host to a fake node with the given cluster-name reply, and copy the name
// in its snapshot to name. The node advertises the address service unless it is NULL. Return the
// connect status.
static as_status
metrics_read_fake_cluster_name(
	const char* host, const char* service, const char* reply, char* name, size_t size
	)
{
	name[0] = 0;

	fnode node;

	if (!fnode_start(&node, "BB9D0000000000C2")) {
		fnode_stop(&node);
		return AEROSPIKE_ERR_CLIENT;
	}
	fnode_set_partitions(&node, true);
	fnode_set_cluster_name(&node, reply);

	if (service) {
		fnode_set_service_std(&node, service);
	}

	as_config config;
	as_config_init(&config);
	as_config_add_host(&config, host, node.port);

	aerospike* client = aerospike_new(&config);
	as_error err;
	as_status status = aerospike_connect(client, &err);

	if (status == AEROSPIKE_OK) {
		as_metrics_snapshot* metrics_snapshot = NULL;

		if (aerospike_get_metrics_snapshot(client, &err, &metrics_snapshot) == AEROSPIKE_OK) {
			snprintf(name, size, "%s", metrics_snapshot->cluster_name);
			as_metrics_snapshot_destroy(metrics_snapshot);
		}
		aerospike_close(client, &err);
	}
	aerospike_destroy(client);
	fnode_stop(&node);
	return status;
}
#endif

TEST(metrics_server_cluster_name_error, "an error reply to cluster-name does not keep a node out of the cluster")
{
#if !defined(_MSC_VER)
	char name[128];
	as_status status = metrics_read_fake_cluster_name("127.0.0.1", NULL, "fake-cluster", name,
		sizeof(name));
	assert_int_eq(status, AEROSPIKE_OK);
	assert_string_eq(name, "fake-cluster");

	status = metrics_read_fake_cluster_name("127.0.0.1", NULL, "ERROR:4:unrecognized command", name,
		sizeof(name));
	assert_int_eq(status, AEROSPIKE_OK);
	assert_string_eq(name, "");
#else
	info("Skip because the fake node does not run on Windows");
#endif
}

TEST(metrics_server_cluster_name_unreachable_service, "a node whose advertised address does not answer still joins and reports its cluster-name")
{
#if !defined(_MSC_VER)
	// See fnode_set_mute().
	fnode hung;
	bool started = fnode_start(&hung, "BB9D0000000000C3");
	fnode_set_mute(&hung, true);

	char service[64];
	snprintf(service, sizeof(service), "127.0.0.1:%u", hung.port);

	// The client does not try the advertised address of a loopback seed. An IPv4-mapped address is
	// not taken for loopback. See as_address_is_local().
	char name[128];
	as_status status = metrics_read_fake_cluster_name("::ffff:127.0.0.1", service, "fake-cluster",
		name, sizeof(name));
	uint32_t hung_accepts = fnode_get(&hung, &hung.accepts);
	fnode_stop(&hung);

	assert_true(started);
	assert_true(hung_accepts > 0);
	assert_int_eq(status, AEROSPIKE_OK);
	assert_string_eq(name, "fake-cluster");
#else
	info("Skip because the fake node does not run on Windows");
#endif
}

TEST(metrics_async_conn_latency, "an async connection open records connection latency")
{
	if (as_event_loop_size == 0) {
		info("Skip because no event loops are running");
		return;
	}

	// A new client has no async connections, so its first async command opens one.
	// Tend and info connections do not record connection latency, and this client
	// has no minimum connections, so only that open is recorded.
	as_config config;
	as_config_init(&config);
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	as_error err;
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);

	as_key key;
	as_key_init_str(&key, "test", "metrics", "metrics-async-conn");

	as_monitor monitor;
	as_monitor_init(&monitor);
	as_monitor_begin(&monitor);
	as_status get_status = aerospike_key_get_async(client, &err, NULL, &key,
		metrics_async_get_listener, &monitor, NULL, NULL);

	if (get_status == AEROSPIKE_OK) {
		as_monitor_wait(&monitor);
	}
	as_monitor_destroy(&monitor);

	as_metrics_snapshot* metrics_snapshot = NULL;
	as_status snapshot_status = aerospike_get_metrics_snapshot(client, &err, &metrics_snapshot);
	uint64_t node_conn = 0;

	if (snapshot_status == AEROSPIKE_OK) {
		node_conn = metrics_node_conn_latency_total(metrics_snapshot);
		as_metrics_snapshot_destroy(metrics_snapshot);
	}

	as_key_destroy(&key);
	aerospike_disable_metrics(client, &err);
	as_metrics_policy_destroy(&policy);
	aerospike_close(client, &err);
	aerospike_destroy(client);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(get_status, AEROSPIKE_OK);
	assert_int_eq(snapshot_status, AEROSPIKE_OK);
	assert_true(node_conn > 0);
}

TEST(metrics_latency_unit_microseconds, "latency_unit microseconds is stored on the snapshot")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	policy.latency_unit = AS_METRICS_LATENCY_MICROSECONDS;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-microseconds"), AEROSPIKE_OK);

	as_metrics_snapshot* metrics_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	assert_int_eq(metrics_snapshot->latency_unit, AS_METRICS_LATENCY_MICROSECONDS);
	assert_int_eq(metrics_snapshot->latency_columns, 7);
	assert_int_eq(metrics_snapshot->latency_shift, 1);
	assert_true(metrics_test_namespace_ok(metrics_snapshot, 7));
	uint64_t command_latency = metrics_write_latency_total(metrics_snapshot);
	uint64_t attempt_latency = metrics_attempt_write_latency_total(metrics_snapshot);
	as_metrics_snapshot_destroy(metrics_snapshot);

	assert_true(command_latency > 0);
	assert_true(attempt_latency > 0);

	metrics_disable();
	as_metrics_policy_destroy(&policy);
}

TEST(metrics_labels, "static labels are copied onto the snapshot")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	as_metrics_policy_add_label(&policy, "region", "us-west");

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_metrics_snapshot* metrics_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	assert_int_eq(metrics_snapshot->label_count, 1);
	assert_not_null(metrics_snapshot->labels);
	assert_string_eq(metrics_snapshot->labels[0].name, "region");
	assert_string_eq(metrics_snapshot->labels[0].value, "us-west");
	as_metrics_snapshot_destroy(metrics_snapshot);

	metrics_disable();
	as_metrics_policy_destroy(&policy);
}

TEST(metrics_labels_after_disable, "an on-demand snapshot after disable keeps the last enable's labels")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	as_metrics_policy_add_label(&policy, "region", "us-east");

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	metrics_disable();
	as_metrics_policy_destroy(&policy);

	as_metrics_snapshot* metrics_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	uint32_t label_count = metrics_snapshot->label_count;
	bool label_ok = label_count == 1 &&
		strcmp(metrics_snapshot->labels[0].name, "region") == 0 &&
		strcmp(metrics_snapshot->labels[0].value, "us-east") == 0;
	as_metrics_snapshot_destroy(metrics_snapshot);

	assert_int_eq(label_count, 1);
	assert_true(label_ok);
}

TEST(metrics_file_header, "report_dir installs a camelCase metrics log")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.interval = 3600;
	as_metrics_policy_set_report_dir(&policy, dir);

	as_error err;
	as_status status = metrics_enable(&policy, &err);
	int logs_before_export = metrics_count_logs(dir);

	metrics_disable();

	int logs = metrics_count_logs(dir);
	char header[2048];
	bool header_ok = metrics_read_header(dir, header, sizeof(header)) &&
		metrics_header_ok(header, "latency(7,1)");
	metrics_remove_dir(dir);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(logs_before_export, 0);
	assert_int_eq(logs, 1);
	assert_true(header_ok);
	as_metrics_policy_destroy(&policy);
}

TEST(metrics_file_opens_on_export, "re-enable opens a new log on the next export")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.interval = 3600;
	as_metrics_policy_set_report_dir(&policy, dir);

	as_error err;
	as_status status = metrics_enable(&policy, &err);
	int logs_after_enable = metrics_count_logs(dir);

	as_status disable_status = aerospike_disable_metrics(as, &err);
	int logs_after_disable = metrics_count_logs(dir);

	as_status reopen_status = metrics_enable(&policy, &err);
	int logs_after_reenable = metrics_count_logs(dir);

	// The second file usually opens in the same second as the first. It gets a
	// sequence suffix instead of replacing the first.
	as_status second_disable_status = aerospike_disable_metrics(as, &err);
	int logs_after_second_disable = metrics_count_logs(dir);
	metrics_remove_dir(dir);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(logs_after_enable, 0);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_int_eq(logs_after_disable, 1);
	assert_int_eq(reopen_status, AEROSPIKE_OK);
	assert_int_eq(logs_after_reenable, 1);
	assert_int_eq(second_disable_status, AEROSPIKE_OK);
	assert_int_eq(logs_after_second_disable, 2);
	as_metrics_policy_destroy(&policy);
}

// Warnings about the file latency unit seen by metrics_unit_log_capture().
static uint32_t metrics_unit_warnings;

static bool
metrics_unit_log_capture(as_log_level level, const char* func, const char* file, uint32_t line,
	const char* fmt, ...)
{
	(void)func;
	(void)file;
	(void)line;

	if (level == AS_LOG_LEVEL_WARN && strstr(fmt, "latency_unit is not milliseconds")) {
		as_incr_uint32(&metrics_unit_warnings);
	}
	return true;
}

// Enable with a file writer in this unit and return how many unit warnings it logged.
static uint32_t
metrics_unit_warnings_on_enable(const char* dir, as_metrics_latency_unit unit)
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.latency_unit = unit;
	policy.interval = 3600;
	as_metrics_policy_set_report_dir(&policy, dir);

	as_log_callback prev = g_as_log.callback;
	as_store_uint32(&metrics_unit_warnings, 0);
	as_log_set_callback(metrics_unit_log_capture);

	as_error err;
	as_status status = metrics_enable(&policy, &err);
	as_log_set_callback(prev);
	metrics_disable();
	as_metrics_policy_destroy(&policy);

	if (status != AEROSPIKE_OK) {
		return UINT32_MAX;
	}
	return as_load_uint32(&metrics_unit_warnings);
}

TEST(metrics_file_unit_warning, "enable warns when the file writer uses a latency unit other than milliseconds")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	uint32_t microseconds = metrics_unit_warnings_on_enable(dir, AS_METRICS_LATENCY_MICROSECONDS);
	uint32_t milliseconds = metrics_unit_warnings_on_enable(dir, AS_METRICS_LATENCY_MILLISECONDS);
	metrics_remove_dir(dir);

	assert_int_eq(microseconds, 1);
	assert_int_eq(milliseconds, 0);
}

TEST(metrics_file_header_microseconds, "file header stays latency(columns,shift) when latency_unit is microseconds")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.latency_unit = AS_METRICS_LATENCY_MICROSECONDS;
	as_metrics_policy_set_report_dir(&policy, dir);

	as_error err;
	as_status status = metrics_enable(&policy, &err);

	metrics_disable();

	char header[2048];
	bool header_ok = metrics_read_header(dir, header, sizeof(header)) &&
		metrics_header_ok(header, "latency(7,1)");
	metrics_remove_dir(dir);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(header_ok);
	as_metrics_policy_destroy(&policy);
}

TEST(metrics_file_turns_operational_on, "the file exporter turns operational metrics on even when the policy leaves them off")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	as_metrics_policy policy;
	as_metrics_policy_init(&policy);
	policy.operational_enabled = false;
	// Keep the interval thread from exporting before disable.
	policy.interval = 3600;
	as_metrics_policy_set_report_dir(&policy, dir);

	as_error err;
	as_status status = metrics_enable(&policy, &err);
	as_status put_status = AEROSPIKE_ERR_CLIENT;

	if (status == AEROSPIKE_OK) {
		put_status = metrics_put(&err, "metrics-file-operational-on");
	}

	as_metrics_snapshot* metrics_snapshot = NULL;
	bool operational = false;

	if (status == AEROSPIKE_OK && put_status == AEROSPIKE_OK &&
			aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot) == AEROSPIKE_OK) {
		operational = metrics_snapshot->operational_metrics_enabled;
	}
	as_metrics_snapshot_destroy(metrics_snapshot);

	as_status disable_status = aerospike_disable_metrics(as, &err);
	char line[65536];
	bool line_ok = metrics_read_cluster_line(dir, line, sizeof(line)) &&
		metrics_file_line_has_latency(line, "write") &&
		metrics_file_line_has_memory(line);
	metrics_remove_dir(dir);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(put_status, AEROSPIKE_OK);
	assert_true(operational);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_true(line_ok);
	as_metrics_policy_destroy(&policy);
}

TEST(metrics_file_writes_node_conn_latency, "the file writes node connection latency as the namespace conn entry")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	as_config config;
	as_config_init(&config);
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	as_metrics_policy policy;
	as_metrics_policy_init(&policy);
	// Keep the interval thread from exporting before disable.
	policy.interval = 3600;
	as_metrics_policy_set_report_dir(&policy, dir);

	as_error err;
	as_status status = aerospike_enable_metrics(client, &err, &policy);
	as_status put_status = AEROSPIKE_ERR_CLIENT;

	if (status == AEROSPIKE_OK) {
		as_key key;
		as_key_init_str(&key, "test", "metrics", "metrics-file-conn-latency");

		as_record rec;
		as_record_init(&rec, 1);
		as_record_set_int64(&rec, "v", 1);

		put_status = aerospike_key_put(client, &err, NULL, &key, &rec);
		as_record_destroy(&rec);
		as_key_destroy(&key);
	}

	as_status disable_status = aerospike_disable_metrics(client, &err);
	char line[65536];
	bool line_ok = metrics_read_cluster_line(dir, line, sizeof(line)) &&
		metrics_file_line_has_latency(line, "conn");
	metrics_remove_dir(dir);
	aerospike_close(client, &err);
	aerospike_destroy(client);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(put_status, AEROSPIKE_OK);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_true(line_ok);
	as_metrics_policy_destroy(&policy);
}

TEST(metrics_file_omits_usage_columns, "the header(2) file does not write usage counters when usage is on")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	as_metrics_policy policy;
	as_metrics_policy_init(&policy);
	policy.usage_enabled = true;
	policy.interval = 3600;
	as_metrics_policy_set_report_dir(&policy, dir);

	as_error err;
	as_status status = metrics_enable(&policy, &err);
	as_status put_status = AEROSPIKE_ERR_CLIENT;

	if (status == AEROSPIKE_OK) {
		put_status = metrics_put(&err, "metrics-file-usage-on");
	}

	as_status disable_status = aerospike_disable_metrics(as, &err);
	char header[2048];
	char line[65536];
	bool header_ok = metrics_read_header(dir, header, sizeof(header)) &&
		metrics_header_ok(header, "latency(7,1)");
	bool line_ok = metrics_read_cluster_line(dir, line, sizeof(line));
	metrics_remove_dir(dir);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(put_status, AEROSPIKE_OK);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_true(header_ok);
	assert_true(line_ok);
	// header(2) cluster[name,clientType,clientVersion,appId,label[],cpu,mem,
	// invalidNodeCount,commandCount,retryCount,delayQueueTimeoutCount,
	// eventloop[],node[]]. The usage counters would add three more.
	assert_int_eq(metrics_cluster_field_count(line), 13);
	as_metrics_policy_destroy(&policy);
}

TEST(metrics_empty_report_dir, "empty report_dir does not install the file exporter")
{
	char dir[256];
	char previous[1024];

	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));
#if defined(_MSC_VER)
	assert_true(GetCurrentDirectoryA(sizeof(previous), previous) > 0);
	assert_true(SetCurrentDirectoryA(dir));
#else
	assert_true(getcwd(previous, sizeof(previous)) != NULL);
	assert_int_eq(chdir(dir), 0);
#endif

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);

	as_error err;
	as_status status = metrics_enable(&policy, &err);
	int logs = metrics_count_logs(".");

	metrics_disable();
	as_metrics_policy_destroy(&policy);

#if defined(_MSC_VER)
	SetCurrentDirectoryA(previous);
#else
	assert_int_eq(chdir(previous), 0);
#endif
	metrics_remove_dir(dir);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(logs, 0);
}

TEST(metrics_exporter_beside_file, "an added exporter is called and an explicit report_dir also gets a log")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	metrics_test_exporter* exporter = metrics_exporter_new(false);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	as_metrics_policy_set_report_dir(&policy, dir);
	strcpy(policy.export_interval, "50ms");
	as_metrics_policy_add_exporter(&policy, &exporter->base);

	as_error err;
	as_status status = metrics_enable(&policy, &err);

	for (int i = 0; i < 200 && as_load_uint32(&exporter->calls) == 0; i++) {
		as_sleep(10);
	}

	metrics_disable();

	uint32_t calls = as_load_uint32(&exporter->calls);
	int logs = metrics_count_logs(dir);
	metrics_remove_dir(dir);
	as_metrics_policy_destroy(&policy);
	cf_free(exporter);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_true(calls >= 1);
	assert_int_eq(logs, 1);
}

// Enable and disable with one added exporter in an empty working directory, and return
// the number of logs there. -1 means a setup or enable failure. An added file exporter
// writes to the policy's report_dir.
static int
metrics_count_default_dir_logs(bool set_report_dir, bool file_exporter)
{
	char dir[256];
	char previous[1024];

	if (!metrics_create_temp_dir_path(dir, sizeof(dir))) {
		return -1;
	}

#if defined(_MSC_VER)
	bool moved = GetCurrentDirectoryA(sizeof(previous), previous) > 0 && SetCurrentDirectoryA(dir);
#else
	bool moved = getcwd(previous, sizeof(previous)) != NULL && chdir(dir) == 0;
#endif

	if (!moved) {
		metrics_remove_dir(dir);
		return -1;
	}

	as_metrics_policy policy;
	as_metrics_policy_init(&policy);
	strcpy(policy.export_interval, "50ms");

	if (set_report_dir) {
		as_metrics_policy_set_report_dir(&policy, ".");
	}

	as_error err;
	as_status status = AEROSPIKE_OK;
	metrics_test_exporter* exporter = metrics_exporter_new(false);
	as_metrics_exporter* added = &exporter->base;

	if (file_exporter) {
		status = as_metrics_file_exporter_create(&err, &policy, &added);
	}

	if (status == AEROSPIKE_OK) {
		as_metrics_policy_add_exporter(&policy, added);
		status = metrics_enable(&policy, &err);
		as_sleep(200);
		metrics_disable();

		if (file_exporter) {
			as_metrics_file_exporter_destroy(added);
		}
	}

	int logs = status == AEROSPIKE_OK ? metrics_count_logs(".") : -1;
	as_metrics_policy_destroy(&policy);
	cf_free(exporter);

#if defined(_MSC_VER)
	SetCurrentDirectoryA(previous);
#else
	if (chdir(previous) != 0) {
		logs = -1;
	}
#endif
	metrics_remove_dir(dir);
	return logs;
}

TEST(metrics_exporter_default_report_dir, "beside an added exporter, the default report_dir gets a log only when it was set")
{
	int unset_logs = metrics_count_default_dir_logs(false, false);
	int set_logs = metrics_count_default_dir_logs(true, false);

	assert_int_eq(unset_logs, 0);
	assert_int_eq(set_logs, 1);
}

TEST(metrics_added_file_exporter_single_log, "an added file exporter with the same report_dir writes the only log")
{
	int logs = metrics_count_default_dir_logs(true, true);

	assert_int_eq(logs, 1);
}

static void
metrics_policy_init_fast_export(as_metrics_policy* policy)
{
	metrics_policy_init_without_default_file_exporter(policy);
	strcpy(policy->export_interval, "50ms");
}

TEST(metrics_add_exporter_survives_disable, "a client-registered exporter stays registered across disable and re-enable")
{
	as_config config;
	as_config_init(&config);
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	metrics_test_exporter* exporter = metrics_exporter_new(false);
	as_error err;
	as_status add_status = aerospike_add_metrics_exporter(client, &err, &exporter->base);

	// The enabling policy has no exporters of its own.
	as_metrics_policy policy;
	metrics_policy_init_fast_export(&policy);

	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	uint32_t first_calls = metrics_wait_for_calls(exporter, 0);
	as_status disable_status = aerospike_disable_metrics(client, &err);
	uint32_t disabled_calls = as_load_uint32(&exporter->calls);

	as_sleep(200);
	uint32_t calls_while_off = as_load_uint32(&exporter->calls);

	as_status reenable_status = aerospike_enable_metrics(client, &err, &policy);
	uint32_t reenabled_calls = metrics_wait_for_calls(exporter, calls_while_off);

	aerospike_close(client, &err);
	aerospike_destroy(client);
	as_metrics_policy_destroy(&policy);
	cf_free(exporter);

	assert_int_eq(add_status, AEROSPIKE_OK);
	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_int_eq(reenable_status, AEROSPIKE_OK);
	assert_true(first_calls >= 1);
	assert_int_eq(calls_while_off, disabled_calls);
	assert_true(reenabled_calls > calls_while_off);
}

TEST(metrics_add_exporter_while_enabled, "an exporter registered while metrics are on is called without re-enabling")
{
	as_config config;
	as_config_init(&config);
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	as_metrics_policy policy;
	metrics_policy_init_fast_export(&policy);

	as_error err;
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	assert_int_eq(metrics_put(&err, "metrics-add-exporter-enabled"), AEROSPIKE_OK);

	metrics_test_exporter* exporter = metrics_exporter_new(false);
	as_status add_status = aerospike_add_metrics_exporter(client, &err, &exporter->base);
	uint32_t calls = metrics_wait_for_calls(exporter, 0);
	bool enabled = client->cluster->metrics_enabled;

	aerospike_close(client, &err);
	aerospike_destroy(client);
	as_metrics_policy_destroy(&policy);
	cf_free(exporter);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(add_status, AEROSPIKE_OK);
	assert_true(enabled);
	assert_true(calls >= 1);
}

TEST(metrics_add_exporter_joins_policy_exporters, "an exporter both registered and in the policy is called once per export")
{
	as_config config;
	as_config_init(&config);
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	metrics_test_exporter* both = metrics_exporter_new(false);
	metrics_test_exporter* policy_only = metrics_exporter_new(false);

	as_error err;
	as_status add_status = aerospike_add_metrics_exporter(client, &err, &both->base);

	as_metrics_policy policy;
	metrics_policy_init_fast_export(&policy);
	as_metrics_policy_add_exporter(&policy, &both->base);
	as_metrics_policy_add_exporter(&policy, &policy_only->base);

	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	metrics_wait_for_calls(policy_only, 2);
	as_status disable_status = aerospike_disable_metrics(client, &err);

	// Every export calls both exporters, and disable joins the metrics thread first.
	uint32_t both_calls = as_load_uint32(&both->calls);
	uint32_t policy_only_calls = as_load_uint32(&policy_only->calls);

	aerospike_close(client, &err);
	aerospike_destroy(client);
	as_metrics_policy_destroy(&policy);
	cf_free(both);
	cf_free(policy_only);

	assert_int_eq(add_status, AEROSPIKE_OK);
	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_true(policy_only_calls >= 3);
	assert_int_eq(both_calls, policy_only_calls);
}

TEST(metrics_add_exporter_rejects_invalid, "add_metrics_exporter rejects a missing exporter and a client that is not connected")
{
	as_error err;
	as_status null_status = aerospike_add_metrics_exporter(as, &err, NULL);

	as_metrics_exporter no_export_fn = { .export_fn = NULL };
	as_status no_fn_status = aerospike_add_metrics_exporter(as, &err, &no_export_fn);

	as_config config;
	as_config_init(&config);
	aerospike client;
	aerospike_init(&client, &config);

	metrics_test_exporter* exporter = metrics_exporter_new(false);
	as_status unconnected_status = aerospike_add_metrics_exporter(&client, &err, &exporter->base);
	aerospike_destroy(&client);
	cf_free(exporter);

	assert_int_eq(null_status, AEROSPIKE_ERR_PARAM);
	assert_int_eq(no_fn_status, AEROSPIKE_ERR_PARAM);
	assert_int_eq(unconnected_status, AEROSPIKE_ERR_CLIENT);
}

TEST(metrics_exporter_none_or_file_skips_added_exporters, "setting the metrics.exporter bitmap bit makes none and file ignore added exporters")
{
	// This does not read a dynamic configuration file. Each pass plants the
	// bitmap bit and the mode a parsed metrics.exporter key would leave behind,
	// then checks as_metrics_runtime_enable. The bit does not select a mode.
	// Policy init stores file by default, so the loop writes none and file itself. With
	// the bit set, the added exporter is ignored.
	const as_metrics_builtin_exporter modes[] = {
		AS_METRICS_BUILTIN_EXPORTER_NONE,
		AS_METRICS_BUILTIN_EXPORTER_FILE
	};

	for (uint32_t i = 0; i < 2; i++) {
		as_metrics_builtin_exporter mode = modes[i];
		bool file = mode == AS_METRICS_BUILTIN_EXPORTER_FILE;
		metrics_test_exporter* exporter = metrics_exporter_new(false);

		as_metrics_policy policy;
		metrics_policy_init_without_default_file_exporter(&policy);
		as_metrics_policy_add_exporter(&policy, &exporter->base);

		char dir[256];
		bool dir_ok = true;

		if (file) {
			dir_ok = metrics_create_temp_dir_path(dir, sizeof(dir));

			if (dir_ok) {
				as_metrics_policy_set_report_dir(&policy, dir);
			}
		}

		uint8_t bitmap[AS_CONFIG_BITMAP_SIZE];
		memset(bitmap, 0, sizeof(bitmap));
		as_field_set(bitmap, AS_METRICS_EXPORTER);

		// The suite shares one client. Restore before asserting so a failure
		// does not leave this mode in place for later tests.
		uint8_t* saved_bitmap = as->config_bitmap;
		as_metrics_builtin_exporter saved_exporter = as->config.policies.metrics.metrics_exporter;
		as->config_bitmap = bitmap;
		as->config.policies.metrics.metrics_exporter = mode;

		as_error err;
		as_status status = metrics_enable(&policy, &err);

		as_metrics_snapshot* metrics_snapshot = NULL;
		as_status snapshot_status = AEROSPIKE_OK;
		bool enabled = false;

		// none still collects. file writes one log. Neither calls the exporter.
		if (!file && status == AEROSPIKE_OK) {
			snapshot_status = aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot);

			if (snapshot_status == AEROSPIKE_OK) {
				enabled = metrics_snapshot->metrics_enabled;
				as_metrics_snapshot_destroy(metrics_snapshot);
			}
		}

		as_status disable_status = aerospike_disable_metrics(as, &err);
		uint32_t calls = as_load_uint32(&exporter->calls);
		int logs = file && dir_ok ? metrics_count_logs(dir) : -1;

		if (file && dir_ok) {
			metrics_remove_dir(dir);
		}

		as->config_bitmap = saved_bitmap;
		as->config.policies.metrics.metrics_exporter = saved_exporter;
		as_metrics_policy_destroy(&policy);
		cf_free(exporter);

		assert_int_eq(status, AEROSPIKE_OK);
		assert_int_eq(disable_status, AEROSPIKE_OK);
		assert_int_eq(calls, 0);

		if (file) {
			assert_true(dir_ok);
			assert_int_eq(logs, 1);
		}
		else {
			assert_int_eq(snapshot_status, AEROSPIKE_OK);
			assert_true(enabled);
		}
	}
}

TEST(metrics_exporter_isolation, "one exporter failure does not skip the others")
{
	metrics_test_exporter* failing = metrics_exporter_new(true);
	metrics_test_exporter* healthy = metrics_exporter_new(false);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	strcpy(policy.export_interval, "200ms");
	as_metrics_policy_add_exporter(&policy, &failing->base);
	as_metrics_policy_add_exporter(&policy, &healthy->base);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	// Disable right after the first periodic export, well before the 3 failures
	// that would suspend the failing exporter.
	for (int i = 0; i < 300 && as_load_uint32(&healthy->calls) == 0; i++) {
		as_sleep(10);
	}

	assert_int_eq(aerospike_disable_metrics(as, &err), AEROSPIKE_OK);

	// Disable joins the metrics thread, so these counts are stable. A failure is
	// isolated to that exporter, so both are called on every export.
	uint32_t failing_calls = as_load_uint32(&failing->calls);
	uint32_t healthy_calls = as_load_uint32(&healthy->calls);
	as_metrics_policy_destroy(&policy);
	cf_free(failing);
	cf_free(healthy);

	assert_true(healthy_calls >= 1);
	assert_int_eq(failing_calls, healthy_calls);
}

TEST(metrics_exporter_suspend, "a suspended exporter is retried on every 10th export")
{
	metrics_test_exporter* failing = metrics_exporter_new(true);
	metrics_test_exporter* healthy = metrics_exporter_new(false);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	strcpy(policy.export_interval, "50ms");
	as_metrics_policy_add_exporter(&policy, &failing->base);
	as_metrics_policy_add_exporter(&policy, &healthy->base);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	// About 30 exports at 50ms. Timing only changes how many there are.
	as_sleep(1500);
	metrics_disable();

	// Disable joins the metrics thread, so these counts are stable.
	uint32_t failing_calls = as_load_uint32(&failing->calls);
	uint32_t healthy_calls = as_load_uint32(&healthy->calls);
	as_metrics_policy_destroy(&policy);
	cf_free(failing);
	cf_free(healthy);

	// The healthy exporter is never suspended, so it is called on every periodic
	// export. Disable does not call it.
	uint32_t periodic_exports = healthy_calls;

	// Exports 1 to 3 fail and suspend the exporter. It is retried on exports
	// 13, 23, 33, and so on, and each failed retry keeps it suspended.
	uint32_t expected = periodic_exports;

	if (periodic_exports > 3) {
		expected = 3 + (periodic_exports - 3) / 10;
	}

	assert_true(periodic_exports >= 13);
	assert_int_eq(failing_calls, expected);
}

TEST(metrics_exporter_resumes, "a suspended exporter that succeeds is called on every export again")
{
	metrics_test_exporter* exporter = metrics_exporter_new(true);
	metrics_test_exporter* healthy = metrics_exporter_new(false);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	strcpy(policy.export_interval, "50ms");
	as_metrics_policy_add_exporter(&policy, &exporter->base);
	as_metrics_policy_add_exporter(&policy, &healthy->base);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	// Wait until 3 failures have suspended the exporter, then let it succeed.
	for (int i = 0; i < 100 && as_load_uint32(&healthy->calls) < 5; i++) {
		as_sleep(50);
	}

	uint32_t suspended_calls = as_load_uint32(&exporter->calls);
	as_store_uint8(&exporter->fail, 0);

	// The next retry is at most 10 exports later and succeeds.
	for (int i = 0; i < 100 && as_load_uint32(&exporter->calls) == suspended_calls; i++) {
		as_sleep(50);
	}

	uint32_t exporter_before = as_load_uint32(&exporter->calls);
	uint32_t healthy_before = as_load_uint32(&healthy->calls);

	// Wait for 10 exports instead of a fixed time. An export can take longer
	// than the interval, such as when operational metrics read the CPU with ps
	// on macOS.
	for (int i = 0; i < 200 && as_load_uint32(&healthy->calls) - healthy_before < 10; i++) {
		as_sleep(50);
	}

	uint32_t exporter_delta = as_load_uint32(&exporter->calls) - exporter_before;
	uint32_t healthy_delta = as_load_uint32(&healthy->calls) - healthy_before;

	metrics_disable();
	as_metrics_policy_destroy(&policy);
	cf_free(exporter);
	cf_free(healthy);

	assert_int_eq(suspended_calls, 3);
	assert_true(exporter_before > suspended_calls);
	assert_true(healthy_delta >= 10);

	// The two reads can fall on either side of one export, so allow 1.
	uint32_t gap = healthy_delta > exporter_delta ?
		healthy_delta - exporter_delta : exporter_delta - healthy_delta;
	assert_true(gap <= 1);
}

static uint32_t
metrics_conn_open_failures_total(const as_metrics_snapshot* metrics_snapshot)
{
	uint32_t total = 0;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		total += metrics_snapshot->nodes[i]->conn_open_failures;
	}
	return total;
}

TEST(metrics_disable_freezes_failure_counters, "connection failure counters stay frozen while metrics are disabled")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_cluster* cluster = as->cluster;
	as_nodes* nodes = as_nodes_reserve(cluster);
	assert_true(nodes->size > 0);
	as_node* node = nodes->array[0];

	as_node_add_conn_open_failure(node);
	as_cluster_add_validation_open_failure(cluster);

	as_metrics_snapshot* enabled_snapshot = NULL;
	as_status enabled_status = aerospike_get_metrics_snapshot(as, &err, &enabled_snapshot);
	uint32_t enabled_conn = 0;
	uint32_t enabled_validation = 0;

	if (enabled_status == AEROSPIKE_OK) {
		enabled_conn = metrics_conn_open_failures_total(enabled_snapshot);
		enabled_validation = enabled_snapshot->validation_open_failures;
		as_metrics_snapshot_destroy(enabled_snapshot);
	}

	metrics_disable();

	// Collection is off, so these must not count.
	as_node_add_conn_open_failure(node);
	as_cluster_add_validation_open_failure(cluster);

	as_metrics_snapshot* disabled_snapshot = NULL;
	as_status disabled_status = aerospike_get_metrics_snapshot(as, &err, &disabled_snapshot);
	uint32_t disabled_conn = 0;
	uint32_t disabled_validation = 0;

	if (disabled_status == AEROSPIKE_OK) {
		disabled_conn = metrics_conn_open_failures_total(disabled_snapshot);
		disabled_validation = disabled_snapshot->validation_open_failures;
		as_metrics_snapshot_destroy(disabled_snapshot);
	}

	// Undo the enabled increments so later tests that expect no failures pass.
	as_decr_uint32(&node->conn_open_failures);
	as_decr_uint32(&cluster->metrics_validation_open_failures);
	as_nodes_release(nodes);
	as_metrics_policy_destroy(&policy);

	assert_int_eq(enabled_status, AEROSPIKE_OK);
	assert_int_eq(disabled_status, AEROSPIKE_OK);
	assert_true(enabled_conn >= 1);
	assert_true(enabled_validation >= 1);
	assert_int_eq(disabled_conn, enabled_conn);
	assert_int_eq(disabled_validation, enabled_validation);
}

TEST(metrics_periodic_export_stops_on_disable, "disable stops the periodic export")
{
	metrics_test_exporter* exporter = metrics_exporter_new(false);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.interval = 1;
	as_metrics_policy_add_exporter(&policy, &exporter->base);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_sleep(3000);
	assert_true(as_load_uint32(&exporter->enabled_calls) >= 1);

	assert_int_eq(aerospike_disable_metrics(as, &err), AEROSPIKE_OK);

	// Disable joins the metrics thread. That disable makes no export of its own
	// is checked by metrics_disable_skips_added_exporters, which has no periodic
	// export to race with.
	uint32_t after_disable = as_load_uint32(&exporter->calls);

	as_sleep(1500);
	assert_int_eq(as_load_uint32(&exporter->calls), after_disable);

	as_metrics_policy_destroy(&policy);
	cf_free(exporter);
}

TEST(metrics_invalid_report_dir, "a bad report_dir does not open a log or fail enable")
{
	char parent[256];
	assert_true(metrics_create_temp_dir_path(parent, sizeof(parent)));

	char blocking_file[512];
	char dir[512];
#if defined(_MSC_VER)
	snprintf(blocking_file, sizeof(blocking_file), "%s\\not-a-directory", parent);
	snprintf(dir, sizeof(dir), "%s\\not-a-directory\\metrics", parent);
#else
	snprintf(blocking_file, sizeof(blocking_file), "%s/not-a-directory", parent);
	snprintf(dir, sizeof(dir), "%s/not-a-directory/metrics", parent);
#endif

	FILE* file = fopen(blocking_file, "w");
	assert_not_null(file);
	fclose(file);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.interval = 3600;
	as_metrics_policy_set_report_dir(&policy, dir);

	as_error err;
	as_status status = metrics_enable(&policy, &err);

	as_metrics_snapshot* metrics_snapshot = NULL;
	as_status snapshot_status = aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot);
	bool metrics_on = metrics_snapshot && metrics_snapshot->metrics_enabled;
	as_metrics_snapshot_destroy(metrics_snapshot);

	as_status disable_status = aerospike_disable_metrics(as, &err);
	as_metrics_snapshot* after = NULL;
	as_status after_status = aerospike_get_metrics_snapshot(as, &err, &after);
	bool metrics_off = after && !after->metrics_enabled;
	as_metrics_snapshot_destroy(after);
	int logs = metrics_count_logs(parent);
	metrics_remove_dir(parent);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(snapshot_status, AEROSPIKE_OK);
	assert_true(metrics_on);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_int_eq(after_status, AEROSPIKE_OK);
	assert_true(metrics_off);
	assert_int_eq(logs, 0);
	as_metrics_policy_destroy(&policy);
}

TEST(metrics_listeners_require_all_callbacks, "a partial metrics listener is rejected")
{
	metrics_listener_counts counts;
	memset(&counts, 0, sizeof(counts));

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.metrics_listeners.enable_listener = metrics_on_enable;
	policy.metrics_listeners.udata = &counts;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_ERR_PARAM);
	assert_int_eq(counts.enable, 0);

	as_metrics_policy_set_listeners(&policy, metrics_on_enable, metrics_on_disable,
		metrics_on_node_close, metrics_on_snapshot, NULL);
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_ERR_PARAM);

	as_metrics_snapshot* metrics_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	assert_false(metrics_snapshot->metrics_enabled);
	as_metrics_snapshot_destroy(metrics_snapshot);

	as_metrics_policy_destroy(&policy);
}

TEST(metrics_connect_enable_failure, "connect that fails to enable metrics leaves no cluster and can be retried")
{
	as_config config;
	as_config_init(&config);
	metrics_set_connect_config(&config);
	config.policies.metrics.enable = true;
	// Empty report_dir installs no file exporter.
	config.policies.metrics.report_dir[0] = '\0';
	// Metrics enable rejects the sampler after the cluster object is created.
	config.policies.metrics.sampler_range = 0;

	aerospike* client = aerospike_new(&config);
	as_error err;
	as_status status = aerospike_connect(client, &err);
	bool no_cluster = client->cluster == NULL;

	client->config.policies.metrics.sampler_range = 1;
	as_status retry_status = aerospike_connect(client, &err);
	bool metrics_enabled = client->cluster && client->cluster->metrics_enabled;

	if (retry_status == AEROSPIKE_OK) {
		aerospike_close(client, &err);
	}
	aerospike_destroy(client);

	assert_int_eq(status, AEROSPIKE_ERR_PARAM);
	assert_true(no_cluster);
	assert_int_eq(retry_status, AEROSPIKE_OK);
	assert_true(metrics_enabled);
}

TEST(metrics_deprecated_listeners, "deprecated listeners still run on enable and disable")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	metrics_listener_counts counts;
	memset(&counts, 0, sizeof(counts));

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	as_metrics_policy_set_report_dir(&policy, dir);
	as_metrics_policy_set_listeners(&policy, metrics_on_enable, metrics_on_disable,
		metrics_on_node_close, metrics_on_snapshot, &counts);

	as_error err;
	as_status status = metrics_enable(&policy, &err);
	int enable_calls = counts.enable;

	metrics_disable();

	int logs = metrics_count_logs(dir);
	int disable_calls = counts.disable;
	metrics_remove_dir(dir);
	as_metrics_policy_destroy(&policy);

	assert_int_eq(status, AEROSPIKE_OK);
	assert_int_eq(enable_calls, 1);
	assert_int_eq(disable_calls, 1);
	assert_int_eq(logs, 0);
}

TEST(metrics_listener_reads_attempt_latency, "deprecated listeners turn operational metrics on and see namespace latency")
{
	metrics_listener_counts counts;
	memset(&counts, 0, sizeof(counts));

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = false;
	policy.interval = 3600;
	as_metrics_policy_set_listeners(&policy, metrics_on_enable, metrics_on_disable,
		metrics_on_node_close, metrics_on_snapshot, &counts);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-listener-latency"), AEROSPIKE_OK);

	as_metrics_snapshot* metrics_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot), AEROSPIKE_OK);
	bool operational = metrics_snapshot->operational_metrics_enabled;
	uint64_t attempt_latency = metrics_attempt_write_latency_total(metrics_snapshot);
	as_metrics_snapshot_destroy(metrics_snapshot);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_true(operational);
	assert_true(attempt_latency > 0);
}

TEST(metrics_dynamic_legacy_enable_turns_operational_on, "legacy metrics.enable turns operational on for aerospike_enable_metrics")
{
	bool operational = false;
	assert_true(metrics_dynamic_enable_operational(
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enable: true\n",
		false, &operational));
	assert_true(operational);
}

TEST(metrics_dynamic_enabled_leaves_operational_off, "metrics.enabled alone leaves operational off and ignores the enable policy")
{
	bool operational = true;
	assert_true(metrics_dynamic_enable_operational(
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enabled: true\n",
		true, &operational));
	assert_false(operational);
}

TEST(metrics_dynamic_operational_key_overrides_legacy_enable, "extended.operational.enabled false overrides legacy metrics.enable")
{
	bool operational = true;
	assert_true(metrics_dynamic_enable_operational(
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enable: true\n"
		"    extended:\n"
		"      operational:\n"
		"        enabled: false\n",
		true, &operational));
	assert_false(operational);
}

TEST(metrics_usage_api_counters, "usage counters record blocking, deferred, and background API calls")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_metrics_snapshot* snap = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &snap), AEROSPIKE_OK);
	uint64_t blocking = snap->api_blocking;
	uint64_t deferred = snap->api_deferred;
	uint64_t background = snap->api_background;
	assert_false(snap->usage_metrics_enabled);
	as_metrics_snapshot_destroy(snap);

	assert_int_eq(metrics_put(&err, "metrics-usage-off"), AEROSPIKE_OK);

	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &snap), AEROSPIKE_OK);
	assert_true(snap->api_blocking == blocking);
	assert_true(snap->api_deferred == deferred);
	assert_true(snap->api_background == background);
	as_metrics_snapshot_destroy(snap);

	policy.usage_enabled = true;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-usage-on"), AEROSPIKE_OK);

	// Aggregation is rejected before an event loop is used. The call still counts.
	as_query query;
	as_query_init(&query, "test", "metrics");
	query.apply.function[0] = 'f';
	as_status async_status = aerospike_query_async(as, &err, NULL, &query, NULL, NULL, NULL);
	as_query_destroy(&query);
	assert_true(async_status != AEROSPIKE_OK);

	as_scan scan;
	as_scan_init(&scan, "test", "metrics");
	uint64_t scan_id = 0;
	as_status scan_status = aerospike_scan_background(as, &err, NULL, &scan, &scan_id);
	as_scan_destroy(&scan);

	// Without a UDF or operations this is a basic query with no partition ids.
	// Supported servers reject that. The call still counts as background.
	assert_true(scan_status != AEROSPIKE_OK);

	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &snap), AEROSPIKE_OK);
	assert_true(snap->usage_metrics_enabled);
	// put is blocking. query_async is deferred. scan_background is background.
	assert_true(snap->api_blocking == blocking + 1);
	assert_true(snap->api_deferred == deferred + 1);
	assert_true(snap->api_background == background + 1);
	as_metrics_snapshot_destroy(snap);

	metrics_disable();
	assert_int_eq(metrics_put(&err, "metrics-usage-disabled"), AEROSPIKE_OK);

	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &snap), AEROSPIKE_OK);
	assert_false(snap->usage_metrics_enabled);
	assert_true(snap->api_blocking == blocking + 1);
	assert_true(snap->api_deferred == deferred + 1);
	assert_true(snap->api_background == background + 1);
	as_metrics_snapshot_destroy(snap);

	as_metrics_policy_destroy(&policy);
}

TEST(metrics_command_count_is_cumulative, "command_count grows while operational metrics are on and stays after disable")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = false;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_metrics_snapshot* before_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &before_snapshot), AEROSPIKE_OK);
	uint64_t count = before_snapshot->command_count;
	as_metrics_snapshot_destroy(before_snapshot);

	assert_int_eq(metrics_put(&err, "metrics-command-count-off"), AEROSPIKE_OK);

	as_metrics_snapshot* idle_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &idle_snapshot), AEROSPIKE_OK);
	assert_true(idle_snapshot->command_count == count);
	as_metrics_snapshot_destroy(idle_snapshot);

	policy.operational_enabled = true;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-command-count"), AEROSPIKE_OK);

	as_metrics_snapshot* after_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &after_snapshot), AEROSPIKE_OK);
	assert_true(after_snapshot->command_count > count);
	uint64_t enabled_count = after_snapshot->command_count;
	as_metrics_snapshot_destroy(after_snapshot);

	metrics_disable();
	assert_int_eq(metrics_put(&err, "metrics-command-count-disabled"), AEROSPIKE_OK);

	as_metrics_snapshot* frozen_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &frozen_snapshot), AEROSPIKE_OK);
	assert_false(frozen_snapshot->metrics_enabled);
	assert_false(frozen_snapshot->operational_metrics_enabled);
	assert_true(frozen_snapshot->command_count == enabled_count);
	assert_true(metrics_write_latency_total(frozen_snapshot) > 0);
	as_metrics_snapshot_destroy(frozen_snapshot);

	as_metrics_policy_destroy(&policy);
}

TEST(metrics_operational_sampler_off, "threshold 0 records no command-path operational metrics")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	policy.sampler_threshold = 0;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_metrics_snapshot* before_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &before_snapshot), AEROSPIKE_OK);
	uint64_t count = before_snapshot->command_count;
	uint64_t retries = before_snapshot->retry_count;
	as_metrics_snapshot_destroy(before_snapshot);

	assert_int_eq(metrics_put(&err, "metrics-sampler-off"), AEROSPIKE_OK);

	as_metrics_snapshot* after_snapshot = NULL;
	assert_int_eq(aerospike_get_metrics_snapshot(as, &err, &after_snapshot), AEROSPIKE_OK);
	assert_true(after_snapshot->operational_metrics_enabled);
	assert_true(after_snapshot->command_count == count);
	assert_true(after_snapshot->retry_count == retries);
	as_metrics_snapshot_destroy(after_snapshot);

	metrics_disable();
	as_metrics_policy_destroy(&policy);
}

typedef struct metrics_command_counts_s {
	uint64_t commands;
	uint64_t batch_latency;
	uint64_t read_latency;
	uint64_t query_latency;
	// Namespace latency on the "test" namespace.
	uint64_t namespace_batch_latency;
	uint64_t namespace_query_latency;
} metrics_command_counts;

static bool
metrics_read_command_counts(metrics_command_counts* counts)
{
	as_error err;
	as_metrics_snapshot* metrics_snapshot = NULL;

	if (aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot) != AEROSPIKE_OK) {
		return false;
	}

	counts->commands = metrics_snapshot->command_count;
	counts->batch_latency = metrics_command_latency_total(metrics_snapshot, AS_LATENCY_TYPE_BATCH);
	counts->read_latency = metrics_command_latency_total(metrics_snapshot, AS_LATENCY_TYPE_READ);
	counts->query_latency = metrics_command_latency_total(metrics_snapshot, AS_LATENCY_TYPE_QUERY);
	counts->namespace_batch_latency = metrics_namespace_latency_total(metrics_snapshot,
		AS_LATENCY_TYPE_BATCH);
	counts->namespace_query_latency = metrics_namespace_latency_total(metrics_snapshot,
		AS_LATENCY_TYPE_QUERY);
	as_metrics_snapshot_destroy(metrics_snapshot);
	return true;
}

// A user call draws the sampler once. A sampled call records one cluster
// latency sample and its node commands record namespace latency. An unsampled
// call records neither.
static bool
metrics_query_sample_consistent(const metrics_command_counts* before, const metrics_command_counts* after)
{
	uint64_t commands = after->commands - before->commands;
	uint64_t cluster_latency = after->query_latency - before->query_latency;
	uint64_t namespace_latency = after->namespace_query_latency - before->namespace_query_latency;

	if (commands == 0) {
		return cluster_latency == 0 && namespace_latency == 0;
	}
	return commands == 1 && cluster_latency == 1 && namespace_latency >= 1;
}

static bool
metrics_scan_callback(const as_val* val, void* udata)
{
	return true;
}

static void
metrics_batch_reserve_read(as_batch_records* records, const char* key_name)
{
	as_batch_read_record* record = as_batch_read_reserve(records);
	as_key_init_str(&record->key, "test", "metrics", key_name);
	record->read_all_bins = true;
}

TEST(metrics_batch_single_key, "a single-key batch counts once as a batch and a later key get counts as a read")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-batch-single-key"), AEROSPIKE_OK);

	metrics_command_counts before;
	assert_true(metrics_read_command_counts(&before));

	// One key is sent as a key command. It reuses the batch sampler decision.
	as_batch_records records;
	as_batch_records_inita(&records, 1);
	metrics_batch_reserve_read(&records, "metrics-batch-single-key");
	as_status batch_status = aerospike_batch_read(as, &err, NULL, &records);
	as_batch_records_destroy(&records);
	assert_int_eq(batch_status, AEROSPIKE_OK);

	metrics_command_counts after_batch;
	assert_true(metrics_read_command_counts(&after_batch));
	assert_true(after_batch.commands == before.commands + 1);
	assert_true(after_batch.batch_latency == before.batch_latency + 1);
	assert_true(after_batch.read_latency == before.read_latency);

	as_key key;
	as_key_init_str(&key, "test", "metrics", "metrics-batch-single-key");
	as_record* rec = NULL;
	as_status get_status = aerospike_key_get(as, &err, NULL, &key, &rec);
	as_record_destroy(rec);
	as_key_destroy(&key);
	assert_int_eq(get_status, AEROSPIKE_OK);

	metrics_command_counts after_get;
	assert_true(metrics_read_command_counts(&after_get));
	assert_true(after_get.commands == after_batch.commands + 1);
	assert_true(after_get.batch_latency == after_batch.batch_latency);
	assert_true(after_get.read_latency == after_batch.read_latency + 1);

	metrics_disable();
	as_metrics_policy_destroy(&policy);
}

static void
metrics_async_batch_listener(as_error* err, as_batch_records* records, void* udata, as_event_loop* event_loop)
{
	as_batch_records_destroy(records);
	as_monitor_notify(udata);
}

TEST(metrics_async_batch_single_key, "an async single-key batch counts once as a batch and a later async key get counts as a read")
{
	if (as_event_loop_size == 0) {
		info("Skip because no event loops are running");
		return;
	}

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-async-batch-single-key"), AEROSPIKE_OK);

	metrics_command_counts before;
	assert_true(metrics_read_command_counts(&before));

	as_monitor monitor;
	as_monitor_init(&monitor);

	// The listener destroys records.
	as_batch_records* records = as_batch_records_create(1);
	metrics_batch_reserve_read(records, "metrics-async-batch-single-key");
	as_monitor_begin(&monitor);
	as_status batch_status = aerospike_batch_read_async(as, &err, NULL, records, metrics_async_batch_listener,
		&monitor, NULL);

	if (batch_status == AEROSPIKE_OK) {
		as_monitor_wait(&monitor);
	}

	metrics_command_counts after_batch;
	bool batch_counts_ok = metrics_read_command_counts(&after_batch);

	as_key key;
	as_key_init_str(&key, "test", "metrics", "metrics-async-batch-single-key");
	as_monitor_begin(&monitor);
	as_status get_status = aerospike_key_get_async(as, &err, NULL, &key, metrics_async_get_listener, &monitor,
		NULL, NULL);

	if (get_status == AEROSPIKE_OK) {
		as_monitor_wait(&monitor);
	}
	as_key_destroy(&key);
	as_monitor_destroy(&monitor);

	metrics_command_counts after_get;
	bool get_counts_ok = metrics_read_command_counts(&after_get);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(batch_status, AEROSPIKE_OK);
	assert_true(batch_counts_ok);
	assert_true(after_batch.commands == before.commands + 1);
	assert_true(after_batch.batch_latency == before.batch_latency + 1);
	assert_true(after_batch.read_latency == before.read_latency);

	assert_int_eq(get_status, AEROSPIKE_OK);
	assert_true(get_counts_ok);
	assert_true(after_get.commands == after_batch.commands + 1);
	assert_true(after_get.batch_latency == after_batch.batch_latency);
	assert_true(after_get.read_latency == after_batch.read_latency + 1);
}

#define METRICS_BATCH_KEYS 64

static void
metrics_batch_reserve_reads(as_batch_records* records)
{
	for (int64_t i = 0; i < METRICS_BATCH_KEYS; i++) {
		as_batch_read_record* record = as_batch_read_reserve(records);
		as_key_init_int64(&record->key, "test", "metrics", i);
		record->read_all_bins = true;
	}
}

TEST(metrics_batch_cluster_latency, "a batch records one cluster latency and namespace latency on its namespace")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	metrics_command_counts before;
	assert_true(metrics_read_command_counts(&before));

	// Each node gets a sub-batch of more than one key.
	as_batch_records records;
	as_batch_records_inita(&records, METRICS_BATCH_KEYS);
	metrics_batch_reserve_reads(&records);
	as_status batch_status = aerospike_batch_read(as, &err, NULL, &records);
	as_batch_records_destroy(&records);

	metrics_command_counts after;
	bool counts_ok = metrics_read_command_counts(&after);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(batch_status, AEROSPIKE_OK);
	assert_true(counts_ok);
	assert_true(after.commands == before.commands + 1);
	assert_true(after.batch_latency == before.batch_latency + 1);
	assert_true(after.namespace_batch_latency > before.namespace_batch_latency);
}

TEST(metrics_async_batch_cluster_latency, "an async batch records one cluster latency and namespace latency on its namespace")
{
	if (as_event_loop_size == 0) {
		info("Skip because no event loops are running");
		return;
	}

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	metrics_command_counts before;
	assert_true(metrics_read_command_counts(&before));

	as_monitor monitor;
	as_monitor_init(&monitor);

	// The listener destroys records.
	as_batch_records* records = as_batch_records_create(METRICS_BATCH_KEYS);
	metrics_batch_reserve_reads(records);
	as_monitor_begin(&monitor);
	as_status batch_status = aerospike_batch_read_async(as, &err, NULL, records, metrics_async_batch_listener,
		&monitor, NULL);

	if (batch_status == AEROSPIKE_OK) {
		as_monitor_wait(&monitor);
	}
	as_monitor_destroy(&monitor);

	metrics_command_counts after;
	bool counts_ok = metrics_read_command_counts(&after);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(batch_status, AEROSPIKE_OK);
	assert_true(counts_ok);
	assert_true(after.commands == before.commands + 1);
	assert_true(after.batch_latency == before.batch_latency + 1);
	assert_true(after.namespace_batch_latency > before.namespace_batch_latency);
}

TEST(metrics_batch_ns_bytes_prorate, "the prorated bytes of a mixed namespace batch add up to the total without overflow")
{
	// A 3 to 7 split of 1000 bytes.
	assert_true(as_batch_ns_bytes_prorate(1000, 3, 10) == 300);
	assert_true(as_batch_ns_bytes_prorate(1000, 10, 10) == 1000);

	// Three equal rows share 10 bytes as 3, 3, and 4.
	assert_true(as_batch_ns_bytes_prorate(10, 1, 3) == 3);
	assert_true(as_batch_ns_bytes_prorate(10, 2, 3) == 6);
	assert_true(as_batch_ns_bytes_prorate(10, 3, 3) == 10);

	// Compression makes the total smaller than the sum of the rows.
	assert_true(as_batch_ns_bytes_prorate(5, 100, 200) == 2);
	assert_true(as_batch_ns_bytes_prorate(5, 200, 200) == 5);

	// A total or a product beyond 32 bits does not overflow.
	assert_true(as_batch_ns_bytes_prorate(UINT64_C(1) << 40, UINT64_C(1) << 19, UINT64_C(1) << 20) ==
		UINT64_C(1) << 39);
	assert_true(as_batch_ns_bytes_prorate(UINT64_MAX, 1, 1) == UINT64_MAX);
	assert_true(as_batch_ns_bytes_prorate(0, 5, 10) == 0);
}

// Copy the name of a namespace other than "test" into name. Return false if the server has none.
static bool
metrics_other_namespace(char* name, size_t size)
{
	as_error err;
	char* response = NULL;

	if (aerospike_info_any(as, &err, NULL, "namespaces", &response) != AEROSPIKE_OK) {
		return false;
	}

	char* begin = NULL;
	bool found = false;

	if (as_info_parse_single_response(response, &begin) == AEROSPIKE_OK) {
		size_t test_len = strlen("test");

		// The names are separated by semicolons.
		for (const char* item = begin; *item; ) {
			size_t len = strcspn(item, ";\n");

			if (len > 0 && len < size && (len != test_len || strncmp(item, "test", len) != 0)) {
				memcpy(name, item, len);
				name[len] = '\0';
				found = true;
				break;
			}

			item += len;

			if (*item) {
				item++;
			}
		}
	}
	cf_free(response);
	return found;
}

static as_status
metrics_put_in_namespace(as_error* err, const char* ns, int64_t key_value)
{
	as_key key;
	as_key_init_int64(&key, ns, "metrics", key_value);

	as_record rec;
	as_record_init(&rec, 1);
	as_record_set_int64(&rec, "v", 1);

	as_status status = aerospike_key_put(as, err, NULL, &key, &rec);
	as_record_destroy(&rec);
	as_key_destroy(&key);
	return status;
}

#define METRICS_MIXED_KEYS 32

// Alternate keys of the "test" namespace and another namespace, so every node sub-batch
// has keys from both namespaces.
static void
metrics_batch_reserve_mixed_reads(as_batch_records* records, const char* other_ns)
{
	for (int64_t i = 0; i < METRICS_MIXED_KEYS; i++) {
		as_batch_read_record* record = as_batch_read_reserve(records);
		as_key_init_int64(&record->key, "test", "metrics", i);
		record->read_all_bins = true;

		record = as_batch_read_reserve(records);
		as_key_init_int64(&record->key, other_ns, "metrics", i);
		record->read_all_bins = true;
	}
}

static as_status
metrics_put_mixed(as_error* err, const char* other_ns)
{
	for (int64_t i = 0; i < METRICS_MIXED_KEYS; i++) {
		as_status status = metrics_put_in_namespace(err, "test", i);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		status = metrics_put_in_namespace(err, other_ns, i);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}
	return AEROSPIKE_OK;
}

typedef struct metrics_namespace_stats_s {
	uint64_t bytes_in;
	uint64_t bytes_out;
	uint64_t batch_latency_samples;
} metrics_namespace_stats;

typedef struct metrics_mixed_stats_s {
	metrics_namespace_stats test;
	metrics_namespace_stats other;
	uint32_t nodes_count;
} metrics_mixed_stats;

static void
metrics_add_namespace_stats(
	const as_metrics_snapshot* metrics_snapshot, const char* ns, metrics_namespace_stats* stats
	)
{
	stats->bytes_in = 0;
	stats->bytes_out = 0;
	stats->batch_latency_samples = 0;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		for (uint32_t j = 0; j < node_snapshot->namespace_count; j++) {
			as_metrics_namespace_snapshot* namespace_snapshot = &node_snapshot->namespaces[j];

			if (!namespace_snapshot->name || strcmp(namespace_snapshot->name, ns) != 0) {
				continue;
			}

			stats->bytes_in += namespace_snapshot->bytes_in;
			stats->bytes_out += namespace_snapshot->bytes_out;

			as_metrics_latency_snapshot* latency_snapshot =
				&namespace_snapshot->latencies[AS_LATENCY_TYPE_BATCH];

			for (uint8_t k = 0; k < latency_snapshot->bucket_count; k++) {
				stats->batch_latency_samples += latency_snapshot->buckets[k];
			}
		}
	}
}

static bool
metrics_read_mixed_stats(const char* other_ns, metrics_mixed_stats* stats)
{
	as_error err;
	as_metrics_snapshot* metrics_snapshot = NULL;

	if (aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot) != AEROSPIKE_OK) {
		return false;
	}

	metrics_add_namespace_stats(metrics_snapshot, "test", &stats->test);
	metrics_add_namespace_stats(metrics_snapshot, other_ns, &stats->other);
	stats->nodes_count = metrics_snapshot->nodes_count;
	as_metrics_snapshot_destroy(metrics_snapshot);
	return true;
}

// Each namespace of the batch gets request and response bytes and a batch latency sample. Before
// the split, a mixed namespace sub-batch recorded all of them under the empty namespace. That
// namespace is not checked, because user info requests also record bytes under it. With one
// node, every key is in one mixed sub-batch, which adds the same number of batch latency
// samples to both namespaces.
static bool
metrics_mixed_stats_split(const metrics_mixed_stats* before, const metrics_mixed_stats* after)
{
	uint64_t test_samples = after->test.batch_latency_samples - before->test.batch_latency_samples;
	uint64_t other_samples = after->other.batch_latency_samples - before->other.batch_latency_samples;

	if (after->test.bytes_out <= before->test.bytes_out ||
		after->test.bytes_in <= before->test.bytes_in ||
		after->other.bytes_out <= before->other.bytes_out ||
		after->other.bytes_in <= before->other.bytes_in ||
		test_samples == 0 || other_samples == 0) {
		return false;
	}

	if (after->nodes_count != 1) {
		return true;
	}
	return test_samples == other_samples;
}

TEST(metrics_batch_mixed_namespace_bytes, "a batch across two namespaces splits its bytes and adds a latency sample to each namespace")
{
	char other_ns[AS_NAMESPACE_MAX_SIZE];

	if (! metrics_other_namespace(other_ns, sizeof(other_ns))) {
		info("Skip because the server has only one namespace");
		return;
	}

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put_mixed(&err, other_ns), AEROSPIKE_OK);

	metrics_mixed_stats before;
	assert_true(metrics_read_mixed_stats(other_ns, &before));

	as_batch_records records;
	as_batch_records_inita(&records, METRICS_MIXED_KEYS * 2);
	metrics_batch_reserve_mixed_reads(&records, other_ns);
	as_status batch_status = aerospike_batch_read(as, &err, NULL, &records);
	as_batch_records_destroy(&records);

	metrics_mixed_stats after;
	bool stats_ok = metrics_read_mixed_stats(other_ns, &after);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(batch_status, AEROSPIKE_OK);
	assert_true(stats_ok);
	assert_true(metrics_mixed_stats_split(&before, &after));
}

TEST(metrics_async_batch_mixed_namespace_bytes, "an async batch across two namespaces splits its bytes and adds a latency sample to each namespace")
{
	if (as_event_loop_size == 0) {
		info("Skip because no event loops are running");
		return;
	}

	char other_ns[AS_NAMESPACE_MAX_SIZE];

	if (! metrics_other_namespace(other_ns, sizeof(other_ns))) {
		info("Skip because the server has only one namespace");
		return;
	}

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put_mixed(&err, other_ns), AEROSPIKE_OK);

	metrics_mixed_stats before;
	assert_true(metrics_read_mixed_stats(other_ns, &before));

	as_monitor monitor;
	as_monitor_init(&monitor);

	// The listener destroys records.
	as_batch_records* records = as_batch_records_create(METRICS_MIXED_KEYS * 2);
	metrics_batch_reserve_mixed_reads(records, other_ns);
	as_monitor_begin(&monitor);
	as_status batch_status = aerospike_batch_read_async(as, &err, NULL, records, metrics_async_batch_listener,
		&monitor, NULL);

	if (batch_status == AEROSPIKE_OK) {
		as_monitor_wait(&monitor);
	}
	as_monitor_destroy(&monitor);

	metrics_mixed_stats after;
	bool stats_ok = metrics_read_mixed_stats(other_ns, &after);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(batch_status, AEROSPIKE_OK);
	assert_true(stats_ok);
	assert_true(metrics_mixed_stats_split(&before, &after));
}

static bool
metrics_batch_exists_callback(const as_batch_result* results, uint32_t n, void* udata)
{
	return true;
}

// A key batch sizes and parses its rows separately from a record batch.
TEST(metrics_batch_keys_mixed_namespace_bytes, "a key batch across two namespaces splits its bytes and adds a latency sample to each namespace")
{
	char other_ns[AS_NAMESPACE_MAX_SIZE];

	if (! metrics_other_namespace(other_ns, sizeof(other_ns))) {
		info("Skip because the server has only one namespace");
		return;
	}

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put_mixed(&err, other_ns), AEROSPIKE_OK);

	metrics_mixed_stats before;
	assert_true(metrics_read_mixed_stats(other_ns, &before));

	as_batch batch;
	as_batch_inita(&batch, METRICS_MIXED_KEYS * 2);

	for (uint32_t i = 0; i < METRICS_MIXED_KEYS; i++) {
		as_key_init_int64(as_batch_keyat(&batch, i * 2), "test", "metrics", i);
		as_key_init_int64(as_batch_keyat(&batch, i * 2 + 1), other_ns, "metrics", i);
	}

	as_status batch_status = aerospike_batch_exists(as, &err, NULL, &batch, metrics_batch_exists_callback, NULL);
	as_batch_destroy(&batch);

	metrics_mixed_stats after;
	bool stats_ok = metrics_read_mixed_stats(other_ns, &after);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(batch_status, AEROSPIKE_OK);
	assert_true(stats_ok);
	assert_true(metrics_mixed_stats_split(&before, &after));
}

// Copy into entry the first namespace entry named ns, and return whether there is one.
static bool
metrics_find_namespace(
	const as_metrics_snapshot* metrics_snapshot, const char* ns, as_metrics_namespace_snapshot* entry
	)
{
	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		for (uint32_t j = 0; j < node_snapshot->namespace_count; j++) {
			as_metrics_namespace_snapshot* namespace_snapshot = &node_snapshot->namespaces[j];

			if (namespace_snapshot->name && strcmp(namespace_snapshot->name, ns) == 0) {
				*entry = *namespace_snapshot;
				return true;
			}
		}
	}
	return false;
}

// Whether the snapshot has an entry for ns that carries every latency type, with zeros where
// nothing was recorded.
static bool
metrics_namespace_complete(const char* ns)
{
	as_error err;
	as_metrics_snapshot* metrics_snapshot = NULL;

	if (aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot) != AEROSPIKE_OK) {
		return false;
	}

	as_metrics_namespace_snapshot entry;
	bool found = metrics_find_namespace(metrics_snapshot, ns, &entry);

	for (uint8_t i = 0; found && i < AS_LATENCY_TYPE_MAX; i++) {
		found = entry.latencies[i].bucket_count > 0 && entry.latencies[i].buckets != NULL;
	}
	as_metrics_snapshot_destroy(metrics_snapshot);
	return found;
}

static bool
metrics_namespace_listed(const char* ns, bool* listed)
{
	as_error err;
	as_metrics_snapshot* metrics_snapshot = NULL;

	if (aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot) != AEROSPIKE_OK) {
		return false;
	}

	as_metrics_namespace_snapshot entry;
	*listed = metrics_find_namespace(metrics_snapshot, ns, &entry);
	as_metrics_snapshot_destroy(metrics_snapshot);
	return true;
}

TEST(metrics_enable_clears_namespaces, "a namespace appears on its first recorded command and enable clears it")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	as_status put_status = metrics_put_in_namespace(&err, "test", 0);
	// A write records no read, batch or query sample, but the entry still carries them.
	bool complete = metrics_namespace_complete("test");
	metrics_disable();

	as_status enable_status = metrics_enable(&policy, &err);
	bool listed = true;
	bool read_ok = metrics_namespace_listed("test", &listed);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_int_eq(put_status, AEROSPIKE_OK);
	assert_true(complete);
	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_true(read_ok);
	assert_false(listed);
}

#define METRICS_SAMPLER_CALLS 8


typedef struct metrics_pool_refusal_s {
	aerospike* client;
	as_status get_status;
	bool get_done;
} metrics_pool_refusal;

// Read a record on the same client while the scan holds the node's only connection.
static bool
metrics_pool_refusal_callback(const as_val* val, void* udata)
{
	metrics_pool_refusal* refusal = udata;

	if (!val || refusal->get_done) {
		return true;
	}

	refusal->get_done = true;

	as_policy_read read_policy;
	as_policy_read_init(&read_policy);
	// Each retry finds the pool full again. The scan reads from the master, so stay on it.
	read_policy.base.max_retries = 3;
	read_policy.base.sleep_between_retries = 0;
	read_policy.replica = AS_POLICY_REPLICA_MASTER;

	as_record* scanned = as_record_fromval(val);
	as_error err;
	as_record* rec = NULL;
	refusal->get_status = aerospike_key_get(refusal->client, &err, &read_policy, &scanned->key, &rec);
	as_record_destroy(rec);
	return true;
}

// Failed attempts of namespace "test", errors and timeouts, summed over the nodes of client.
static bool
metrics_read_test_failures(aerospike* client, uint64_t* failures)
{
	as_error err;
	as_metrics_snapshot* metrics_snapshot = NULL;

	if (aerospike_get_metrics_snapshot(client, &err, &metrics_snapshot) != AEROSPIKE_OK) {
		return false;
	}

	*failures = 0;

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		for (uint32_t j = 0; j < node_snapshot->namespace_count; j++) {
			as_metrics_namespace_snapshot* namespace_snapshot = &node_snapshot->namespaces[j];

			if (namespace_snapshot->name && strcmp(namespace_snapshot->name, "test") == 0) {
				*failures += namespace_snapshot->errors + namespace_snapshot->client_timeouts +
					namespace_snapshot->server_timeouts;
			}
		}
	}
	as_metrics_snapshot_destroy(metrics_snapshot);
	return true;
}

TEST(metrics_pool_refusal_once, "a full connection pool counts one namespace error per call however often it refuses")
{
	as_error err;
	assert_int_eq(metrics_put(&err, "metrics-pool-refusal"), AEROSPIKE_OK);

	as_config config;
	as_config_init(&config);
	config.max_conns_per_node = 1;
	config.conn_pools_per_node = 1;
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	as_metrics_policy_destroy(&policy);

	uint64_t before = 0;
	bool before_snapshot_ok = metrics_read_test_failures(client, &before);

	as_policy_scan scan_policy;
	as_policy_scan_init(&scan_policy);
	scan_policy.max_records = 1;

	as_scan scan;
	as_scan_init(&scan, "test", "metrics");

	metrics_pool_refusal refusal = {
		.client = client,
		.get_status = AEROSPIKE_OK,
		.get_done = false
	};
	as_status scan_status = aerospike_scan_foreach(client, &err, &scan_policy, &scan,
		metrics_pool_refusal_callback, &refusal);
	as_scan_destroy(&scan);

	uint64_t after = 0;
	bool after_snapshot_ok = metrics_read_test_failures(client, &after);
	aerospike_close(client, &err);
	aerospike_destroy(client);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(scan_status, AEROSPIKE_OK);
	assert_true(refusal.get_done);
	assert_int_eq(refusal.get_status, AEROSPIKE_ERR_NO_MORE_CONNECTIONS);
	assert_true(before_snapshot_ok && after_snapshot_ok);
	assert_int_eq(after - before, 1);
}


typedef struct metrics_async_status_s {
	as_monitor* monitor;
	as_status status;
} metrics_async_status;

static void
metrics_async_status_listener(
	as_error* err, as_record* record, void* udata, as_event_loop* event_loop
	)
{
	metrics_async_status* result = udata;
	result->status = err ? err->code : AEROSPIKE_OK;
	as_monitor_notify(result->monitor);
}

TEST(metrics_async_pool_refusal_once, "an async call refused by a full connection pool counts one namespace error")
{
	if (as_event_loop_size == 0) {
		info("Skip because no event loops are running");
		return;
	}

	as_config config;
	as_config_init(&config);
	// No async connections, so every async attempt is refused.
	config.async_max_conns_per_node = 0;
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	as_error err;
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	as_metrics_policy_destroy(&policy);

	uint64_t before = 0;
	bool before_snapshot_ok = metrics_read_test_failures(client, &before);

	as_policy_read read_policy;
	as_policy_read_init(&read_policy);
	// Each retry is refused too, and the last refusal reaches the error listener.
	read_policy.base.max_retries = 2;
	read_policy.base.sleep_between_retries = 0;

	as_key key;
	as_key_init_str(&key, "test", "metrics", "metrics-pool-refusal");

	as_monitor monitor;
	as_monitor_init(&monitor);

	metrics_async_status result = {.monitor = &monitor, .status = AEROSPIKE_OK};
	as_monitor_begin(&monitor);
	as_status get_status = aerospike_key_get_async(client, &err, &read_policy, &key,
		metrics_async_status_listener, &result, NULL, NULL);

	if (get_status == AEROSPIKE_OK) {
		as_monitor_wait(&monitor);
	}
	as_monitor_destroy(&monitor);
	as_key_destroy(&key);

	uint64_t after = 0;
	bool after_snapshot_ok = metrics_read_test_failures(client, &after);
	aerospike_close(client, &err);
	aerospike_destroy(client);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(get_status, AEROSPIKE_OK);
	assert_int_eq(result.status, AEROSPIKE_ERR_NO_MORE_CONNECTIONS);
	assert_true(before_snapshot_ok && after_snapshot_ok);
	assert_int_eq(after - before, 1);
}

typedef struct metrics_unopened_result_s {
	as_status enable_status;
	as_status sync_status;
	as_status async_status;
	uint64_t attempt_failures;
	uint32_t sync_conn_failures;
	uint32_t async_conn_failures;
	bool snapshot_ok;
} metrics_unopened_result;

// Send new connections of the client's nodes to a loopback port. Tend keeps using the
// connections it has open.
static void
metrics_redirect_nodes(aerospike* client, uint16_t port)
{
	as_nodes* nodes = as_nodes_reserve(client->cluster);

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];

		for (uint32_t j = 0; j < node->address4_size; j++) {
			struct sockaddr_in* addr = (struct sockaddr_in*)&node->addresses[j].addr;
			addr->sin_addr.s_addr = cf_swap_to_be32(INADDR_LOOPBACK);
			addr->sin_port = cf_swap_to_be16(port);
		}

		for (uint32_t j = 0; j < node->address6_size; j++) {
			struct sockaddr_in6* addr =
				(struct sockaddr_in6*)&node->addresses[AS_ADDRESS4_MAX + j].addr;
			addr->sin6_addr = in6addr_loopback;
			addr->sin6_port = cf_swap_to_be16(port);
		}
	}
	as_nodes_release(nodes);
}

// Failed connection opens, summed over the nodes of client.
static uint32_t
metrics_read_conn_open_failures(aerospike* client)
{
	as_nodes* nodes = as_nodes_reserve(client->cluster);
	uint32_t total = 0;

	for (uint32_t i = 0; i < nodes->size; i++) {
		total += as_load_uint32(&nodes->array[i]->conn_open_failures);
	}
	as_nodes_release(nodes);
	return total;
}

// Make the circuit breaker of every node refuse commands.
static void
metrics_trip_circuit_breaker(aerospike* client)
{
	as_nodes* nodes = as_nodes_reserve(client->cluster);

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node* node = nodes->array[i];
		as_store_uint32(&node->error_rate, node->max_error_rate + 1);
	}
	as_nodes_release(nodes);
}

// Read a key, sync and then async, on a new client whose new connections go to port. If port is
// zero, the circuit breaker refuses the reads instead.
static bool
metrics_read_unopened(uint16_t port, uint32_t total_timeout, metrics_unopened_result* result)
{
	as_config config;
	as_config_init(&config);
	// Keep tend from resetting the circuit breaker during the test. A window longer than
	// max_error_rate is invalid. See as_config_massage_error_rate().
	config.max_error_rate = 1000;
	config.error_rate_window = 1000;
	aerospike* client = metrics_connect_client(&config);

	if (!client) {
		return false;
	}

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	as_error err;
	result->enable_status = aerospike_enable_metrics(client, &err, &policy);
	as_metrics_policy_destroy(&policy);

	if (port == 0) {
		metrics_trip_circuit_breaker(client);
	}
	else {
		metrics_redirect_nodes(client, port);
	}

	as_policy_read read_policy;
	as_policy_read_init(&read_policy);
	read_policy.base.total_timeout = total_timeout;
	read_policy.base.socket_timeout = 0;
	read_policy.base.max_retries = 0;

	as_key key;
	as_key_init_str(&key, "test", "metrics", "metrics-unopened");

	as_record* rec = NULL;
	result->sync_status = aerospike_key_get(client, &err, &read_policy, &key, &rec);
	as_record_destroy(rec);
	result->sync_conn_failures = metrics_read_conn_open_failures(client);

	metrics_async_status async_result = {.monitor = NULL, .status = AEROSPIKE_OK};

	if (as_event_loop_size > 0) {
		as_monitor monitor;
		as_monitor_init(&monitor);
		async_result.monitor = &monitor;
		as_monitor_begin(&monitor);
		as_status status = aerospike_key_get_async(client, &err, &read_policy, &key,
			metrics_async_status_listener, &async_result, NULL, NULL);

		if (status == AEROSPIKE_OK) {
			as_monitor_wait(&monitor);
		}
		as_monitor_destroy(&monitor);
	}
	as_key_destroy(&key);

	result->async_status = async_result.status;
	result->async_conn_failures = metrics_read_conn_open_failures(client) - result->sync_conn_failures;
	result->attempt_failures = 0;
	result->snapshot_ok = metrics_read_test_failures(client, &result->attempt_failures);
	aerospike_close(client, &err);
	aerospike_destroy(client);
	return true;
}

TEST(metrics_refused_connection_attempt, "a refused connection counts on the node and as one namespace error per attempt")
{
	// Nothing listens on port 1.
	metrics_unopened_result result;
	assert_true(metrics_read_unopened(1, 30000, &result));

	assert_int_eq(result.enable_status, AEROSPIKE_OK);
	assert_true(result.sync_status != AEROSPIKE_OK);
	assert_true(result.sync_conn_failures >= 1);
	assert_true(result.snapshot_ok);
	// One sync attempt and one async attempt.
	assert_int_eq(result.attempt_failures, as_event_loop_size > 0 ? 2 : 1);

	if (as_event_loop_size > 0) {
		assert_true(result.async_status != AEROSPIKE_OK);
		assert_true(result.async_conn_failures >= 1);
	}
}

TEST(metrics_connect_timeout_attempt, "a connection that times out while opening counts on the node and as one namespace timeout per attempt")
{
#if defined(__linux__)
	// See fnode_set_silent().
	fnode hung;
	bool started = fnode_start(&hung, "BB9D0000000000C1");
	bool silent = started && fnode_set_silent(&hung, true);
	metrics_unopened_result result;
	bool ran = silent && metrics_read_unopened(hung.port, 300, &result);
	fnode_stop(&hung);

	assert_true(silent);
	assert_true(ran);
	assert_int_eq(result.enable_status, AEROSPIKE_OK);
	assert_int_eq(result.sync_status, AEROSPIKE_ERR_TIMEOUT);
	assert_true(result.sync_conn_failures >= 1);
	assert_true(result.snapshot_ok);
	// One sync attempt and one async attempt.
	assert_int_eq(result.attempt_failures, as_event_loop_size > 0 ? 2 : 1);

	if (as_event_loop_size > 0) {
		assert_int_eq(result.async_status, AEROSPIKE_ERR_TIMEOUT);
		assert_true(result.async_conn_failures >= 1);
	}
#else
	info("Skip because only Linux drops connects to a full accept backlog");
#endif
}

TEST(metrics_circuit_breaker_attempt, "a command refused by the circuit breaker counts one namespace error per attempt")
{
	metrics_unopened_result result;
	assert_true(metrics_read_unopened(0, 30000, &result));

	assert_int_eq(result.enable_status, AEROSPIKE_OK);
	assert_int_eq(result.sync_status, AEROSPIKE_MAX_ERROR_RATE);
	assert_int_eq(result.sync_conn_failures, 0);
	assert_true(result.snapshot_ok);
	// One sync attempt and one async attempt.
	assert_int_eq(result.attempt_failures, as_event_loop_size > 0 ? 2 : 1);

	if (as_event_loop_size > 0) {
		assert_int_eq(result.async_status, AEROSPIKE_MAX_ERROR_RATE);
		assert_int_eq(result.async_conn_failures, 0);
	}
}

TEST(metrics_scan_query_sample_once, "scan and query node commands reuse the user-call sampler decision")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	// About half of the calls are sampled.
	policy.sampler_range = 2;
	policy.sampler_threshold = 1;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_policy_scan scan_policy;
	as_policy_scan_init(&scan_policy);
	scan_policy.max_records = 1;

	as_scan scan;
	as_scan_init(&scan, "test", "metrics");

	as_policy_query query_policy;
	as_policy_query_init(&query_policy);

	as_query query;
	as_query_init(&query, "test", "metrics");
	query.max_records = 1;

	bool consistent = true;

	for (uint32_t i = 0; i < METRICS_SAMPLER_CALLS; i++) {
		metrics_command_counts before;
		metrics_command_counts after;

		bool counts_ok = metrics_read_command_counts(&before);
		as_status status = aerospike_scan_foreach(as, &err, &scan_policy, &scan, metrics_scan_callback,
			NULL);
		counts_ok = counts_ok && metrics_read_command_counts(&after);
		consistent = consistent && counts_ok && status == AEROSPIKE_OK &&
			metrics_query_sample_consistent(&before, &after);

		counts_ok = metrics_read_command_counts(&before);
		status = aerospike_query_foreach(as, &err, &query_policy, &query, metrics_scan_callback, NULL);
		counts_ok = counts_ok && metrics_read_command_counts(&after);
		consistent = consistent && counts_ok && status == AEROSPIKE_OK &&
			metrics_query_sample_consistent(&before, &after);
	}

	as_query_destroy(&query);
	as_scan_destroy(&scan);
	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_true(consistent);
}

static bool
metrics_async_query_listener(as_error* err, as_record* record, void* udata, as_event_loop* event_loop)
{
	if (err || !record) {
		as_monitor_notify(udata);
	}
	return true;
}

TEST(metrics_async_scan_query_sample_once, "async scan and query node commands reuse the user-call sampler decision")
{
	if (as_event_loop_size == 0) {
		info("Skip because no event loops are running");
		return;
	}

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;
	// About half of the calls are sampled.
	policy.sampler_range = 2;
	policy.sampler_threshold = 1;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);

	as_policy_scan scan_policy;
	as_policy_scan_init(&scan_policy);
	scan_policy.max_records = 1;

	as_scan scan;
	as_scan_init(&scan, "test", "metrics");

	as_policy_query query_policy;
	as_policy_query_init(&query_policy);

	as_query query;
	as_query_init(&query, "test", "metrics");
	query.max_records = 1;

	as_monitor monitor;
	as_monitor_init(&monitor);

	bool consistent = true;

	for (uint32_t i = 0; i < METRICS_SAMPLER_CALLS; i++) {
		metrics_command_counts before;
		metrics_command_counts after;

		bool counts_ok = metrics_read_command_counts(&before);
		as_monitor_begin(&monitor);
		as_status status = aerospike_scan_async(as, &err, &scan_policy, &scan, NULL,
			metrics_async_query_listener, &monitor, NULL);

		if (status == AEROSPIKE_OK) {
			as_monitor_wait(&monitor);
		}
		counts_ok = counts_ok && metrics_read_command_counts(&after);
		consistent = consistent && counts_ok && status == AEROSPIKE_OK &&
			metrics_query_sample_consistent(&before, &after);

		counts_ok = metrics_read_command_counts(&before);
		as_monitor_begin(&monitor);
		status = aerospike_query_async(as, &err, &query_policy, &query, metrics_async_query_listener,
			&monitor, NULL);

		if (status == AEROSPIKE_OK) {
			as_monitor_wait(&monitor);
		}
		counts_ok = counts_ok && metrics_read_command_counts(&after);
		consistent = consistent && counts_ok && status == AEROSPIKE_OK &&
			metrics_query_sample_consistent(&before, &after);
	}

	as_monitor_destroy(&monitor);
	as_query_destroy(&query);
	as_scan_destroy(&scan);
	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_true(consistent);
}

TEST(metrics_attempt_failure_split, "each failed attempt increments one namespace snapshot counter")
{
	as_ns_metrics metrics;
	memset(&metrics, 0, sizeof(metrics));

	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_TIMEOUT, false);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_TIMEOUT, false);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_TIMEOUT, true);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_RECORD_BUSY, false);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_RECORD_TOO_BIG, false);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_DEVICE_OVERLOAD, false);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_RECORD_GENERATION, false);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_ASYNC_CONNECTION, false);
	// The caller passes a full pool once per command.
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_NO_MORE_CONNECTIONS, false);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_MAX_ERROR_RATE, false);

	// Not failures on the node.
	as_node_add_attempt_failure(&metrics, AEROSPIKE_OK, false);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_RECORD_NOT_FOUND, false);
	as_node_add_attempt_failure(&metrics, AEROSPIKE_ERR_INVALID_NODE, false);

	// An unsampled command has no metrics.
	as_node_add_attempt_failure(NULL, AEROSPIKE_ERR_TIMEOUT, false);

	assert_int_eq(metrics.client_timeout_count, 2);
	assert_int_eq(metrics.server_timeout_count, 1);
	assert_int_eq(metrics.snapshot_key_busy_count, 1);
	assert_int_eq(metrics.record_too_big_count, 1);
	assert_int_eq(metrics.device_overload_count, 1);
	assert_int_eq(metrics.snapshot_error_count, 4);

	// as_node_stats counters are recorded separately.
	assert_int_eq(metrics.error_count, 0);
	assert_int_eq(metrics.timeout_count, 0);
	assert_int_eq(metrics.key_busy_count, 0);
}

typedef struct metrics_namespace_totals_s {
	uint64_t errors;
	uint64_t bytes_in;
	uint64_t bytes_out;
} metrics_namespace_totals;

// Sums the "test" namespace counters over all nodes.
static bool
metrics_read_test_namespace_totals(metrics_namespace_totals* totals)
{
	memset(totals, 0, sizeof(*totals));

	as_error err;
	as_metrics_snapshot* metrics_snapshot = NULL;

	if (aerospike_get_metrics_snapshot(as, &err, &metrics_snapshot) != AEROSPIKE_OK) {
		return false;
	}

	for (uint32_t i = 0; i < metrics_snapshot->nodes_count; i++) {
		const as_metrics_node_snapshot* node_snapshot = metrics_snapshot->nodes[i];

		for (uint32_t j = 0; j < node_snapshot->namespace_count; j++) {
			const as_metrics_namespace_snapshot* ns = &node_snapshot->namespaces[j];

			if (strcmp(ns->name, "test") != 0) {
				continue;
			}
			totals->errors += ns->errors;
			totals->bytes_in += ns->bytes_in;
			totals->bytes_out += ns->bytes_out;
		}
	}
	as_metrics_snapshot_destroy(metrics_snapshot);
	return true;
}

// The record exists with a lower generation, so the server rejects this write.
static void
metrics_generation_mismatch_record(as_record* rec, as_policy_write* policy)
{
	as_record_init(rec, 1);
	as_record_set_int64(rec, "v", 2);
	rec->gen = 60000;

	as_policy_write_init(policy);
	policy->gen = AS_POLICY_GEN_EQ;
}

TEST(metrics_failed_attempt_adds_no_bytes, "a failed write adds one namespace error and no bytes")
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-failed-attempt"), AEROSPIKE_OK);

	metrics_namespace_totals before;
	bool before_ok = metrics_read_test_namespace_totals(&before);

	as_key key;
	as_key_init_str(&key, "test", "metrics", "metrics-failed-attempt");
	as_record rec;
	as_policy_write write_policy;
	metrics_generation_mismatch_record(&rec, &write_policy);
	as_status write_status = aerospike_key_put(as, &err, &write_policy, &key, &rec);
	as_record_destroy(&rec);
	as_key_destroy(&key);

	metrics_namespace_totals after_failure;
	bool after_failure_ok = metrics_read_test_namespace_totals(&after_failure);

	as_status put_status = metrics_put(&err, "metrics-failed-attempt");

	metrics_namespace_totals after_success;
	bool after_success_ok = metrics_read_test_namespace_totals(&after_success);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_true(before_ok);
	assert_int_eq(write_status, AEROSPIKE_ERR_RECORD_GENERATION);
	assert_true(after_failure_ok);
	assert_true(after_failure.errors == before.errors + 1);
	assert_true(after_failure.bytes_in == before.bytes_in);
	assert_true(after_failure.bytes_out == before.bytes_out);

	assert_int_eq(put_status, AEROSPIKE_OK);
	assert_true(after_success_ok);
	assert_true(after_success.errors == after_failure.errors);
	assert_true(after_success.bytes_in > after_failure.bytes_in);
	assert_true(after_success.bytes_out > after_failure.bytes_out);
}

typedef struct metrics_async_write_result_s {
	as_monitor monitor;
	as_status status;
} metrics_async_write_result;

static void
metrics_async_write_listener(as_error* err, void* udata, as_event_loop* event_loop)
{
	metrics_async_write_result* result = udata;

	if (err) {
		result->status = err->code;
	}
	else {
		result->status = AEROSPIKE_OK;
	}
	as_monitor_notify(&result->monitor);
}

TEST(metrics_async_failed_attempt_adds_no_bytes, "a failed async write adds one namespace error and no bytes")
{
	if (as_event_loop_size == 0) {
		info("Skip because no event loops are running");
		return;
	}

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.operational_enabled = true;

	as_error err;
	assert_int_eq(metrics_enable(&policy, &err), AEROSPIKE_OK);
	assert_int_eq(metrics_put(&err, "metrics-async-failed-attempt"), AEROSPIKE_OK);

	metrics_namespace_totals before;
	bool before_ok = metrics_read_test_namespace_totals(&before);

	metrics_async_write_result result;
	as_monitor_init(&result.monitor);
	result.status = AEROSPIKE_OK;

	as_key key;
	as_key_init_str(&key, "test", "metrics", "metrics-async-failed-attempt");
	as_record rec;
	as_policy_write write_policy;
	metrics_generation_mismatch_record(&rec, &write_policy);
	as_monitor_begin(&result.monitor);
	as_status write_status = aerospike_key_put_async(as, &err, &write_policy, &key, &rec,
		metrics_async_write_listener, &result, NULL, NULL);

	if (write_status == AEROSPIKE_OK) {
		as_monitor_wait(&result.monitor);
	}
	as_record_destroy(&rec);
	as_key_destroy(&key);
	as_monitor_destroy(&result.monitor);

	metrics_namespace_totals after_failure;
	bool after_failure_ok = metrics_read_test_namespace_totals(&after_failure);

	metrics_disable();
	as_metrics_policy_destroy(&policy);

	assert_true(before_ok);
	assert_int_eq(write_status, AEROSPIKE_OK);
	assert_int_eq(result.status, AEROSPIKE_ERR_RECORD_GENERATION);
	assert_true(after_failure_ok);
	assert_true(after_failure.errors == before.errors + 1);
	assert_true(after_failure.bytes_in == before.bytes_in);
	assert_true(after_failure.bytes_out == before.bytes_out);
}

static bool
metrics_read_dynamic_client_config_policy_ex(
	const char* yaml_body, as_metrics_policy* policy, bool app_report_dir_empty,
	const char* app_report_dir, as_metrics_builtin_exporter* exporter,
	bool set_app_operational, bool app_operational)
{
	char dir[512];

	if (!metrics_create_temp_dir_path(dir, sizeof(dir))) {
		return false;
	}

	char path[700];
	snprintf(path, sizeof(path), "%s/aerospike-metrics.yml", dir);

	FILE* fp = fopen(path, "w");

	if (!fp) {
		metrics_remove_dir(dir);
		return false;
	}

	fputs(yaml_body, fp);
	fclose(fp);

	as_config config;
	as_config_init(&config);

	if (app_report_dir_empty) {
		config.policies.metrics.report_dir[0] = '\0';
	}
	else if (app_report_dir) {
		as_strncpy(config.policies.metrics.report_dir, app_report_dir,
			sizeof(config.policies.metrics.report_dir));
	}

	if (set_app_operational) {
		config.policies.metrics.operational_enabled = app_operational;
	}

	as_config_provider_set_path(&config, path);

	aerospike client;
	aerospike_init(&client, &config);

	// Copy the policy by value. report_dir and export_interval are arrays in the
	// struct, so this does not leave policy pointing at client. Clear the
	// pointer fields before the client config is freed.
	*policy = client.config.policies.metrics;
	policy->labels = NULL;
	policy->exporters = NULL;
	*exporter = client.config.policies.metrics.metrics_exporter;

	// This client is never connected. With event loops running, aerospike_destroy()
	// does not free it. So, free these allocations directly.
	if (as_event_loop_size > 0 && !as_event_single_thread) {
		as_config_destroy(&client.config);
		cf_free(client.config_orig);
		cf_free(client.config_bitmap);
	}
	else {
		aerospike_destroy(&client);
	}
	metrics_remove_dir(dir);
	return true;
}

static bool
metrics_read_dynamic_client_config_policy(
	const char* yaml_body, as_metrics_policy* policy, bool app_report_dir_empty,
	const char* app_report_dir, as_metrics_builtin_exporter* exporter)
{
	return metrics_read_dynamic_client_config_policy_ex(
		yaml_body, policy, app_report_dir_empty, app_report_dir, exporter, false, false);
}

static bool
metrics_write_file(const char* path, const char* body)
{
#if defined(_MSC_VER)
	// as_file_has_changed() compares whole seconds on Windows, so tend misses a second
	// change within the same second.
	as_file_status status;

	if (as_file_get_status(path, &status)) {
		as_sleep(1100);
	}
#endif

	FILE* fp = fopen(path, "w");

	if (!fp) {
		return false;
	}
	fputs(body, fp);
	fclose(fp);
	return true;
}

// Wait up to 5 seconds for tend to apply a dynamic config change that sets this
// export interval.
static bool
metrics_wait_for_interval(aerospike* client, uint64_t interval_ms)
{
	for (int i = 0; i < 100; i++) {
		pthread_mutex_lock(&client->cluster->metrics_lock);
		uint64_t current = client->cluster->metrics_interval;
		pthread_mutex_unlock(&client->cluster->metrics_lock);

		if (current == interval_ms) {
			return true;
		}
		as_sleep(50);
	}
	return false;
}

// Wait up to 5 seconds for the exporter to be called more times than calls.
static uint32_t
metrics_wait_for_calls(metrics_test_exporter* exporter, uint32_t calls)
{
	uint32_t current = 0;

	for (int i = 0; i < 100; i++) {
		current = as_load_uint32(&exporter->calls);

		if (current > calls) {
			break;
		}
		as_sleep(50);
	}
	return current;
}

TEST(metrics_dynamic_restart_keeps_exporters, "a metrics section added later keeps the application's exporters and starts no file writer")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	char path[512];
	snprintf(path, sizeof(path), "%s/aerospike-metrics.yml", dir);
	assert_true(metrics_write_file(path,
		"version: 1.2.0\n"
		"dynamic: {}\n"));

	// The application directory would have received a metrics log before this change.
	as_config config;
	as_config_init(&config);
	as_metrics_policy_set_report_dir(&config.policies.metrics, dir);
	as_config_provider_set(&config, path, 250);
	config.tender_interval = 250;
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	metrics_test_exporter* exporter = metrics_exporter_new(false);
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	strcpy(policy.export_interval, "50ms");
	as_metrics_policy_add_exporter(&policy, &exporter->base);

	as_error err;
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	as_metrics_policy_destroy(&policy);
	uint32_t before_restart = metrics_wait_for_calls(exporter, 0);

	// Dynamic configuration now owns the enable state. Its export
	// interval restarts metrics.
	bool written = metrics_write_file(path,
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enabled: true\n"
		"    export_interval: 60ms\n");
	bool restarted = metrics_wait_for_interval(client, 60);
	uint32_t at_restart = as_load_uint32(&exporter->calls);
	uint32_t after_restart = metrics_wait_for_calls(exporter, at_restart);
	int logs = metrics_count_logs(dir);

	aerospike_close(client, &err);
	aerospike_destroy(client);
	cf_free(exporter);
	metrics_remove_dir(dir);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_true(before_restart > 0);
	assert_true(written);
	assert_true(restarted);
	assert_true(after_restart > at_restart);
	assert_int_eq(logs, 0);
}

// Client whose client config policy exports to exporter every 50ms. path is the dynamic
// configuration file, or NULL for none.
static aerospike*
metrics_connect_config_exporter(metrics_test_exporter* exporter, const char* path)
{
	as_config config;
	as_config_init(&config);
	as_metrics_policy* policy = &config.policies.metrics;
	policy->report_dir[0] = '\0';
	strcpy(policy->export_interval, "50ms");
	as_metrics_policy_add_exporter(policy, &exporter->base);

	if (path) {
		as_config_provider_set(&config, path, 250);
		config.tender_interval = 250;
	}
	return metrics_connect_client(&config);
}

// Enable with a policy that has exporter and its own latency_shift, then enable again
// without a policy.
static as_status
metrics_enable_policy_then_none(aerospike* client, metrics_test_exporter* exporter)
{
	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.latency_shift = 3;
	as_metrics_policy_add_exporter(&policy, &exporter->base);

	as_error err;
	as_status status = aerospike_enable_metrics(client, &err, &policy);
	as_metrics_policy_destroy(&policy);

	if (status != AEROSPIKE_OK) {
		return status;
	}
	return aerospike_enable_metrics(client, &err, NULL);
}

TEST(metrics_enable_without_policy_keeps_exporters, "enable without a policy keeps an earlier policy's exporters until disable")
{
	metrics_test_exporter* config_exporter = metrics_exporter_new(false);
	metrics_test_exporter* policy_exporter = metrics_exporter_new(false);
	aerospike* client = metrics_connect_config_exporter(config_exporter, NULL);
	assert_not_null(client);

	as_status enable_status = metrics_enable_policy_then_none(client, policy_exporter);
	uint32_t latency_shift = client->cluster->metrics_latency_shift;
	uint32_t policy_calls = metrics_wait_for_calls(policy_exporter, 0);
	uint32_t config_calls = metrics_wait_for_calls(config_exporter, 0);

	as_error err;
	as_status disable_status = aerospike_disable_metrics(client, &err);
	uint32_t policy_calls_disabled = as_load_uint32(&policy_exporter->calls);
	uint32_t config_calls_disabled = as_load_uint32(&config_exporter->calls);

	as_status reenable_status = aerospike_enable_metrics(client, &err, NULL);
	uint32_t config_calls_reenabled = metrics_wait_for_calls(config_exporter, config_calls_disabled + 1);
	uint32_t policy_calls_reenabled = as_load_uint32(&policy_exporter->calls);

	aerospike_close(client, &err);
	aerospike_destroy(client);
	cf_free(config_exporter);
	cf_free(policy_exporter);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_int_eq(reenable_status, AEROSPIKE_OK);
	// Settings come from the client config.
	assert_int_eq(latency_shift, 1);
	assert_true(policy_calls > 0);
	assert_true(config_calls > 0);
	assert_true(config_calls_reenabled > config_calls_disabled + 1);
	assert_int_eq(policy_calls_reenabled, policy_calls_disabled);
}

TEST(metrics_dynamic_restart_after_enable_without_policy, "a dynamic config restart keeps the exporters, not the settings, of a policy before enable without one")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	char path[512];
	snprintf(path, sizeof(path), "%s/aerospike-metrics.yml", dir);
	assert_true(metrics_write_file(path,
		"version: 1.2.0\n"
		"dynamic: {}\n"));

	metrics_test_exporter* config_exporter = metrics_exporter_new(false);
	metrics_test_exporter* policy_exporter = metrics_exporter_new(false);
	aerospike* client = metrics_connect_config_exporter(config_exporter, path);
	assert_not_null(client);

	as_status enable_status = metrics_enable_policy_then_none(client, policy_exporter);

	// A new export interval restarts metrics.
	bool written = metrics_write_file(path,
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enabled: true\n"
		"    export_interval: 60ms\n");
	bool restarted = metrics_wait_for_interval(client, 60);
	uint32_t latency_shift = client->cluster->metrics_latency_shift;
	uint32_t policy_calls_restarted = as_load_uint32(&policy_exporter->calls);
	uint32_t config_calls_restarted = as_load_uint32(&config_exporter->calls);
	uint32_t policy_calls = metrics_wait_for_calls(policy_exporter, policy_calls_restarted);
	uint32_t config_calls = metrics_wait_for_calls(config_exporter, config_calls_restarted);

	as_error err;
	aerospike_close(client, &err);
	aerospike_destroy(client);
	cf_free(config_exporter);
	cf_free(policy_exporter);
	metrics_remove_dir(dir);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_true(written);
	assert_true(restarted);
	assert_int_eq(latency_shift, 1);
	assert_true(policy_calls > policy_calls_restarted);
	assert_true(config_calls > config_calls_restarted);
}

TEST(metrics_add_exporter_dynamic_enable, "a client-registered exporter is called when dynamic config owns enable, across a restart")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	char path[512];
	snprintf(path, sizeof(path), "%s/aerospike-metrics.yml", dir);
	assert_true(metrics_write_file(path,
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enabled: true\n"
		"    export_interval: 50ms\n"));

	as_config config;
	as_config_init(&config);
	as_metrics_policy_set_report_dir(&config.policies.metrics, dir);
	as_config_provider_set(&config, path, 250);
	config.tender_interval = 250;
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	// The application never calls aerospike_enable_metrics().
	metrics_test_exporter* exporter = metrics_exporter_new(false);
	as_error err;
	as_status add_status = aerospike_add_metrics_exporter(client, &err, &exporter->base);
	uint32_t before_restart = metrics_wait_for_calls(exporter, 0);

	// A new export interval restarts metrics.
	bool written = metrics_write_file(path,
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enabled: true\n"
		"    export_interval: 60ms\n");
	bool restarted = metrics_wait_for_interval(client, 60);
	uint32_t at_restart = as_load_uint32(&exporter->calls);
	uint32_t after_restart = metrics_wait_for_calls(exporter, at_restart);

	aerospike_close(client, &err);
	aerospike_destroy(client);
	cf_free(exporter);
	metrics_remove_dir(dir);

	assert_int_eq(add_status, AEROSPIKE_OK);
	assert_true(before_restart > 0);
	assert_true(written);
	assert_true(restarted);
	assert_true(after_restart > at_restart);
}

// Write a dynamic config file and wait up to 5 seconds for tend to apply it. The
// tend_interval_ms key, which must differ on each call, marks the applied change.
static bool
metrics_apply_config(aerospike* client, const char* path, const char* metrics, uint32_t tend_ms)
{
	char body[512];
	snprintf(body, sizeof(body),
		"version: 1.2.0\ndynamic:\n  client:\n    tend_interval: %u\n%s", tend_ms, metrics);

	if (!metrics_write_file(path, body)) {
		return false;
	}

	for (int i = 0; i < 100; i++) {
		if (client->cluster->tend_interval == tend_ms) {
			// The metrics part of the change is applied after the tend interval.
			as_sleep(100);
			return true;
		}
		as_sleep(50);
	}
	return false;
}

static bool
metrics_is_enabled(aerospike* client)
{
	pthread_mutex_lock(&client->cluster->metrics_lock);
	bool enabled = client->cluster->metrics_enabled;
	pthread_mutex_unlock(&client->cluster->metrics_lock);
	return enabled;
}

TEST(metrics_dynamic_section_owns_enable, "enable and disable are ignored while dynamic config has a metrics section")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	char path[512];
	snprintf(path, sizeof(path), "%s/aerospike-metrics.yml", dir);
	assert_true(metrics_write_file(path,
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    export_interval: 1h\n"));

	// The section does not set enabled, so metrics are off even though the application asks for them.
	as_config config;
	as_config_init(&config);
	config.policies.metrics.enable = true;
	config.policies.metrics.report_dir[0] = '\0';
	as_config_provider_set(&config, path, 300);
	config.tender_interval = 250;
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);
	bool on_at_connect = metrics_is_enabled(client);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);
	policy.latency_columns = 5;

	as_error err;
	as_status no_key_status = aerospike_enable_metrics(client, &err, &policy);
	bool on_without_key = metrics_is_enabled(client);

	bool applied_true = metrics_apply_config(client, path, "  metrics:\n    enabled: true\n", 260);
	bool on_with_true = metrics_is_enabled(client);
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	uint32_t columns = client->cluster->metrics_latency_columns;
	as_status disable_status = aerospike_disable_metrics(client, &err);
	bool on_after_disable = metrics_is_enabled(client);

	bool applied_false = metrics_apply_config(client, path, "  metrics:\n    enabled: false\n", 270);
	as_status off_status = aerospike_enable_metrics(client, &err, &policy);
	bool on_with_false = metrics_is_enabled(client);

	as_metrics_policy_destroy(&policy);
	aerospike_close(client, &err);
	aerospike_destroy(client);
	metrics_remove_dir(dir);

	assert_false(on_at_connect);
	assert_int_eq(no_key_status, AEROSPIKE_OK);
	assert_false(on_without_key);
	assert_true(applied_true);
	assert_true(on_with_true);
	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_int_eq(columns, 7);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_true(on_after_disable);
	assert_true(applied_false);
	assert_int_eq(off_status, AEROSPIKE_OK);
	assert_false(on_with_false);
}

TEST(metrics_dynamic_no_section_keeps_metrics, "a dynamic config change without a metrics section does not affect metrics")
{
	char dir[256];
	assert_true(metrics_create_temp_dir_path(dir, sizeof(dir)));

	char path[512];
	snprintf(path, sizeof(path), "%s/aerospike-metrics.yml", dir);
	assert_true(metrics_write_file(path, "version: 1.2.0\ndynamic: {}\n"));

	as_config config;
	as_config_init(&config);
	as_config_provider_set(&config, path, 300);
	config.tender_interval = 250;
	aerospike* client = metrics_connect_client(&config);
	assert_not_null(client);

	as_metrics_policy policy;
	metrics_policy_init_without_default_file_exporter(&policy);

	as_error err;
	as_status enable_status = aerospike_enable_metrics(client, &err, &policy);
	bool applied = metrics_apply_config(client, path, "", 260);
	bool on_after_change = metrics_is_enabled(client);
	as_status disable_status = aerospike_disable_metrics(client, &err);
	bool on_after_disable = metrics_is_enabled(client);

	as_metrics_policy_destroy(&policy);
	aerospike_close(client, &err);
	aerospike_destroy(client);
	metrics_remove_dir(dir);

	assert_int_eq(enable_status, AEROSPIKE_OK);
	assert_true(applied);
	assert_true(on_after_change);
	assert_int_eq(disable_status, AEROSPIKE_OK);
	assert_false(on_after_disable);
}

TEST(metrics_dynamic_config_export, "dynamic config sets export interval, exporter, and report file")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.1.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    export_interval: 45s\n"
		"    exporter: none\n"
		"    report_dir: \"\"\n"
		"    report_size_limit: 2000000\n",
		&policy, false, NULL, &exporter));

	// The duration string is kept. Enable converts it to milliseconds.
	assert_string_eq(policy.export_interval, "45s");
	assert_int_eq(policy.interval, 30);
	assert_int_eq(exporter, AS_METRICS_BUILTIN_EXPORTER_NONE);
	assert_string_eq(policy.report_dir, "");
	assert_int_eq((int64_t)policy.report_size_limit, 2000000);
}

TEST(metrics_dynamic_config_keeps_export_interval, "dynamic config keeps the export_interval duration string")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.1.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    export_interval: 1500ms\n"
		"    exporter: file\n"
		"    report_dir: /tmp/metrics-export\n"
		"    report_size_limit: 1000000\n",
		&policy, false, NULL, &exporter));

	// Enable sleeps this duration directly. It is not rounded to a tend count.
	assert_string_eq(policy.export_interval, "1500ms");
	assert_int_eq(policy.interval, 30);
	assert_int_eq(exporter, AS_METRICS_BUILTIN_EXPORTER_FILE);
	assert_string_eq(policy.report_dir, "/tmp/metrics-export");
	assert_int_eq((int64_t)policy.report_size_limit, 1000000);
}

TEST(metrics_dynamic_config_rejects_unknown_exporter, "metrics.exporter accepts only file, none, and custom")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.1.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    export_interval: 45s\n"
		"    exporter: prometheus\n",
		&policy, false, NULL, &exporter));

	// A rejected file is restored, so the earlier export_interval does not apply.
	assert_int_eq(policy.interval, 30);
	assert_string_eq(policy.export_interval, "");
	assert_int_eq(exporter, AS_METRICS_BUILTIN_EXPORTER_FILE);
	assert_string_eq(policy.report_dir, ".");
	assert_int_eq((int64_t)policy.report_size_limit, 0);
}

TEST(metrics_dynamic_config_file_keeps_empty_report_dir, "metrics.exporter file installs no writer when the application report_dir is empty")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.1.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    exporter: file\n",
		&policy, true, NULL, &exporter));

	assert_int_eq(exporter, AS_METRICS_BUILTIN_EXPORTER_FILE);
	assert_string_eq(policy.report_dir, "");
}

TEST(metrics_dynamic_config_empty_report_dir_skips_file, "empty metrics.report_dir overrides the application directory")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.1.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    exporter: file\n"
		"    report_dir: \"\"\n",
		&policy, false, "/tmp/app-metrics", &exporter));

	// file with an explicit empty directory does not install the writer.
	assert_int_eq(exporter, AS_METRICS_BUILTIN_EXPORTER_FILE);
	assert_string_eq(policy.report_dir, "");
}

TEST(metrics_dynamic_config_empty_export_interval, "empty metrics.export_interval uses the application interval")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.1.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    export_interval: \"\"\n"
		"    exporter: none\n",
		&policy, false, NULL, &exporter));

	assert_string_eq(policy.export_interval, "");
	assert_int_eq(policy.interval, 30);
	assert_int_eq(exporter, AS_METRICS_BUILTIN_EXPORTER_NONE);
}

TEST(metrics_dynamic_config_enabled_and_operational, "metrics.enabled and extended.operational.enabled override the application policy")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enabled: true\n"
		"    extended:\n"
		"      operational:\n"
		"        enabled: true\n"
		"        latency_unit: microseconds\n"
		"        latency_columns: 5\n"
		"        latency_shift: 3\n",
		&policy, false, NULL, &exporter));

	assert_true(policy.enable);
	assert_true(policy.operational_enabled);
	assert_false(policy.usage_enabled);
	assert_int_eq(policy.latency_unit, AS_METRICS_LATENCY_MICROSECONDS);
	assert_int_eq(policy.latency_columns, 5);
	assert_int_eq(policy.latency_shift, 3);
	assert_int_eq(policy.sampler_range, 1);
	assert_int_eq(policy.sampler_threshold, 1);
}

TEST(metrics_dynamic_config_sampler, "operational sampler range and threshold override the application policy")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    extended:\n"
		"      operational:\n"
		"        sampler:\n"
		"          range: 10\n"
		"          threshold: 1\n",
		&policy, false, NULL, &exporter));

	assert_int_eq(policy.sampler_range, 10);
	assert_int_eq(policy.sampler_threshold, 1);

	// A rejected sampler is not applied. Defaults stay in place.
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    extended:\n"
		"      operational:\n"
		"        sampler:\n"
		"          range: 0\n"
		"          threshold: 1\n",
		&policy, false, NULL, &exporter));
	assert_int_eq(policy.sampler_range, 1);
	assert_int_eq(policy.sampler_threshold, 1);
}

TEST(metrics_dynamic_config_usage, "metrics.extended.usage.enabled overrides the application policy")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy(
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    extended:\n"
		"      usage:\n"
		"        enabled: true\n",
		&policy, false, NULL, &exporter));

	assert_false(policy.enable);
	assert_false(policy.operational_enabled);
	assert_true(policy.usage_enabled);
}

TEST(metrics_dynamic_config_legacy_enable, "metrics.enable turns operational on when that key is absent")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy_ex(
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enable: true\n",
		&policy, false, NULL, &exporter, true, false));

	assert_true(policy.enable);
	assert_true(policy.operational_enabled);
}

TEST(metrics_dynamic_config_enabled_leaves_operational, "metrics.enabled does not turn operational on")
{
	as_metrics_policy policy;
	as_metrics_builtin_exporter exporter;
	assert_true(metrics_read_dynamic_client_config_policy_ex(
		"version: 1.2.0\n"
		"dynamic:\n"
		"  metrics:\n"
		"    enabled: true\n",
		&policy, false, NULL, &exporter, true, false));

	assert_true(policy.enable);
	assert_false(policy.operational_enabled);
}

/******************************************************************************
 * TEST SUITE
 *****************************************************************************/

SUITE(metrics_basics, "metrics snapshot and exporter tests")
{
	// Metrics tests can't run if metrics is already enabled because those tests
	// enable and disable metrics frequently.
	if (as->cluster->metrics_enabled) {
		info("Skip metrics test because metrics has already been enabled (probably by dynamic config)\n");
		return;
	}

	suite_before(metrics_suite_cleanup);
	suite_after(metrics_suite_cleanup);

	suite_add(metrics_policy_defaults);
	suite_add(metrics_snapshot_without_cluster);
	suite_add(metrics_snapshot_before_enable);
	suite_add(metrics_export_interval);
	suite_add(metrics_enable_turns_operational_on);
	suite_add(metrics_enable_operational_off);
	suite_add(metrics_operational_namespace_latency);
	suite_add(metrics_latency_summary);
	suite_add(metrics_latency_truncates);
	suite_add(metrics_latency_layout_rejected);
	suite_add(metrics_tend_adds_no_bytes);
	suite_add(metrics_failed_seed_invalid_node);
	suite_add(metrics_enable_restarts_counters);
	suite_add(metrics_rejoin_leaves_nodes_departed);
	suite_add(metrics_rejoin_after_enable_drops_old_counts);
	suite_add(metrics_departed_per_exporter);
	suite_add(metrics_departed_keeps_newest);
	suite_add(metrics_departed_closes_pooled);
	suite_add(metrics_server_cluster_name);
	suite_add(metrics_server_cluster_name_error);
	suite_add(metrics_server_cluster_name_unreachable_service);
	suite_add(metrics_export_outside_lock);
	suite_add(metrics_file_exporter_keeps_command_latency);
	suite_add(metrics_disable_skips_added_exporters);
	suite_add(metrics_async_conn_latency);
	suite_add(metrics_latency_unit_microseconds);
	suite_add(metrics_labels);
	suite_add(metrics_labels_after_disable);
	suite_add(metrics_file_header);
	suite_add(metrics_file_opens_on_export);
	suite_add(metrics_file_header_microseconds);
	suite_add(metrics_file_unit_warning);
	suite_add(metrics_file_turns_operational_on);
	suite_add(metrics_file_writes_node_conn_latency);
	suite_add(metrics_file_omits_usage_columns);
	suite_add(metrics_empty_report_dir);
	suite_add(metrics_exporter_beside_file);
	suite_add(metrics_exporter_default_report_dir);
	suite_add(metrics_added_file_exporter_single_log);
	suite_add(metrics_add_exporter_survives_disable);
	suite_add(metrics_add_exporter_while_enabled);
	suite_add(metrics_add_exporter_joins_policy_exporters);
	suite_add(metrics_add_exporter_rejects_invalid);
	suite_add(metrics_exporter_none_or_file_skips_added_exporters);
	suite_add(metrics_exporter_isolation);
	suite_add(metrics_exporter_suspend);
	suite_add(metrics_exporter_resumes);
	suite_add(metrics_disable_freezes_failure_counters);
	suite_add(metrics_periodic_export_stops_on_disable);
	suite_add(metrics_invalid_report_dir);
	suite_add(metrics_listeners_require_all_callbacks);
	suite_add(metrics_connect_enable_failure);
	suite_add(metrics_deprecated_listeners);
	suite_add(metrics_listener_reads_attempt_latency);
	suite_add(metrics_dynamic_legacy_enable_turns_operational_on);
	suite_add(metrics_dynamic_enabled_leaves_operational_off);
	suite_add(metrics_dynamic_operational_key_overrides_legacy_enable);
	suite_add(metrics_usage_api_counters);
	suite_add(metrics_command_count_is_cumulative);
	suite_add(metrics_operational_sampler_off);
	suite_add(metrics_batch_single_key);
	suite_add(metrics_async_batch_single_key);
	suite_add(metrics_batch_cluster_latency);
	suite_add(metrics_async_batch_cluster_latency);
	suite_add(metrics_batch_ns_bytes_prorate);
	suite_add(metrics_batch_mixed_namespace_bytes);
	suite_add(metrics_async_batch_mixed_namespace_bytes);
	suite_add(metrics_batch_keys_mixed_namespace_bytes);
	suite_add(metrics_enable_clears_namespaces);
	suite_add(metrics_pool_refusal_once);
	suite_add(metrics_async_pool_refusal_once);
	suite_add(metrics_refused_connection_attempt);
	suite_add(metrics_connect_timeout_attempt);
	suite_add(metrics_circuit_breaker_attempt);
	suite_add(metrics_scan_query_sample_once);
	suite_add(metrics_async_scan_query_sample_once);
	suite_add(metrics_attempt_failure_split);
	suite_add(metrics_failed_attempt_adds_no_bytes);
	suite_add(metrics_async_failed_attempt_adds_no_bytes);
	suite_add(metrics_dynamic_config_export);
	suite_add(metrics_dynamic_config_keeps_export_interval);
	suite_add(metrics_dynamic_config_rejects_unknown_exporter);
	suite_add(metrics_dynamic_config_file_keeps_empty_report_dir);
	suite_add(metrics_dynamic_config_empty_report_dir_skips_file);
	suite_add(metrics_dynamic_config_empty_export_interval);
	suite_add(metrics_dynamic_config_enabled_and_operational);
	suite_add(metrics_dynamic_config_sampler);
	suite_add(metrics_dynamic_config_usage);
	suite_add(metrics_dynamic_restart_keeps_exporters);
	suite_add(metrics_enable_without_policy_keeps_exporters);
	suite_add(metrics_dynamic_restart_after_enable_without_policy);
	suite_add(metrics_add_exporter_dynamic_enable);
	suite_add(metrics_dynamic_section_owns_enable);
	suite_add(metrics_dynamic_no_section_keeps_metrics);
	suite_add(metrics_dynamic_config_legacy_enable);
	suite_add(metrics_dynamic_config_enabled_leaves_operational);
}
