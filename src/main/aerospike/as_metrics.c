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
#include <aerospike/as_metrics.h>
#include <aerospike/aerospike.h>
#include <aerospike/aerospike_stats.h>
#include <aerospike/as_address.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_config_file.h>
#include <aerospike/as_event.h>
#include <aerospike/as_log_macros.h>
#include <aerospike/as_metrics_internal.h>
#include <aerospike/as_metrics_writer.h>
#include <aerospike/as_node.h>
#include <aerospike/as_string_builder.h>
#include <aerospike/as_thread.h>
#include <aerospike/version.h>

#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_clock.h>

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <stdint.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#if defined(__linux__)
#include <sys/sysinfo.h>
#include <unistd.h>
#endif

#if defined(__APPLE__)
#include <mach/mach.h>
#include <unistd.h>
#endif

#if defined(_MSC_VER)
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <Psapi.h>
#endif

//---------------------------------
// Static Functions
//---------------------------------

// Is the dynamic configuration field set. as is NULL for a cluster without a client.
static bool
as_metrics_config_is_set(aerospike* as, uint32_t field)
{
	return as && as->config_bitmap && as_field_is_set(as->config_bitmap, field);
}

// Does the periodic export call added exporters. See as_metrics_policy.exporters.
static bool
as_metrics_calls_exporters(aerospike* as)
{
	return !as_metrics_config_is_set(as, AS_METRICS_EXPORTER) ||
		as->config.policies.metrics.metrics_exporter == AS_METRICS_BUILTIN_EXPORTER_CUSTOM;
}

// Does the periodic export use the built-in file writer. See as_metrics_policy.report_dir.
static bool
as_metrics_uses_file_writer(aerospike* as, const as_metrics_policy* policy)
{
	if (policy->report_dir[0] == '\0') {
		return false;
	}

	if (as_metrics_config_is_set(as, AS_METRICS_EXPORTER)) {
		return as->config.policies.metrics.metrics_exporter == AS_METRICS_BUILTIN_EXPORTER_FILE;
	}

	as_vector* registered = (as && as->cluster) ? as->cluster->metrics_exporters : NULL;

	if ((!policy->exporters || policy->exporters->size == 0) &&
		(!registered || registered->size == 0)) {
		return true;
	}

	// Beside added exporters, the default report_dir does not ask for a file.
	return as_metrics_config_is_set(as, AS_METRICS_REPORT_DIR) || policy->report_dir_set ||
		strcmp(policy->report_dir, AS_METRICS_REPORT_DIR_DEFAULT) != 0;
}

static bool
as_metrics_operational_resolve(aerospike* as, const as_metrics_policy* policy)
{
	uint8_t* bitmap = as->config_bitmap;

	// Dynamic configuration that sets the operational key or enables metrics
	// decides. Same mapping as as_cluster_update_metrics().
	if (bitmap) {
		if (as_field_is_set(bitmap, AS_METRICS_OPERATIONAL)) {
			return policy->operational_enabled;
		}

		if (as_field_is_set(bitmap, AS_METRICS_LEGACY_ENABLE)) {
			return true;
		}

		if (as_field_is_set(bitmap, AS_METRICS_ENABLE)) {
			return policy->operational_enabled;
		}
	}

	// The learn-metrics file and deprecated listeners read the operational
	// fields, so they keep operational metrics on.
	if (policy->metrics_listeners.enable_listener) {
		return true;
	}

	if (as_metrics_uses_file_writer(as, policy)) {
		return true;
	}
	return policy->operational_enabled;
}

static const as_metrics_policy*
as_metrics_policy_merge(aerospike* as, const as_metrics_policy* src, as_metrics_policy* mrg)
{
	if (!src) {
		as_config* config = aerospike_load_config(as);
		return &config->policies.metrics;
	}
	else if (as->config_bitmap) {
		uint8_t* bitmap = as->config_bitmap;
		as_config* config = aerospike_load_config(as);
		as_metrics_policy* cfg = &config->policies.metrics;

		mrg->labels = as_field_is_set(bitmap, AS_METRICS_LABELS)?
			cfg->labels : src->labels;
		mrg->latency_columns = as_field_is_set(bitmap, AS_METRICS_LATENCY_COLUMNS)?
			cfg->latency_columns : src->latency_columns;
		mrg->latency_shift = as_field_is_set(bitmap, AS_METRICS_LATENCY_SHIFT)?
			cfg->latency_shift : src->latency_shift;
		mrg->enable = as_field_is_set(bitmap, AS_METRICS_ENABLE)?
			cfg->enable : src->enable;

		mrg->metrics_listeners = src->metrics_listeners;
		mrg->exporters = src->exporters;
		as_strncpy(mrg->report_dir,
			as_field_is_set(bitmap, AS_METRICS_REPORT_DIR) ? cfg->report_dir : src->report_dir,
			sizeof(mrg->report_dir));
		mrg->report_dir_set = src->report_dir_set;
		mrg->report_size_limit = as_field_is_set(bitmap, AS_METRICS_REPORT_SIZE_LIMIT) ?
			cfg->report_size_limit : src->report_size_limit;
		mrg->interval = src->interval;
		as_strncpy(mrg->export_interval,
			as_field_is_set(bitmap, AS_METRICS_EXPORT_INTERVAL) ?
				cfg->export_interval : src->export_interval,
			sizeof(mrg->export_interval));

		mrg->latency_unit = as_field_is_set(bitmap, AS_METRICS_LATENCY_UNIT) ?
			cfg->latency_unit : src->latency_unit;
		mrg->operational_enabled = as_field_is_set(bitmap, AS_METRICS_OPERATIONAL) ?
			cfg->operational_enabled : src->operational_enabled;
		mrg->usage_enabled = as_field_is_set(bitmap, AS_METRICS_USAGE) ?
			cfg->usage_enabled : src->usage_enabled;
		mrg->sampler_range = as_field_is_set(bitmap, AS_METRICS_SAMPLER_RANGE) ?
			cfg->sampler_range : src->sampler_range;
		mrg->sampler_threshold = as_field_is_set(bitmap, AS_METRICS_SAMPLER_THRESHOLD) ?
			cfg->sampler_threshold : src->sampler_threshold;
		return mrg;
	}
	else {
		return src;
	}
}

// Keep a copy of the application's policy. See as_cluster.metrics_app_policy.
static void
as_metrics_app_policy_set(as_cluster* cluster, const as_metrics_policy* policy, bool exporters_only)
{
	as_metrics_app_policy_clear(cluster);

	as_metrics_policy* copy = cf_malloc(sizeof(as_metrics_policy));
	*copy = *policy;
	copy->labels = as_metrics_labels_copy(policy->labels);
	copy->exporters = NULL;

	if (policy->exporters && policy->exporters->size > 0) {
		copy->exporters = as_vector_create(sizeof(as_metrics_exporter*), policy->exporters->size);

		for (uint32_t i = 0; i < policy->exporters->size; i++) {
			as_metrics_exporter* exporter = as_vector_get_ptr(policy->exporters, i);
			as_vector_append(copy->exporters, &exporter);
		}
	}
	cluster->metrics_app_policy = copy;
	cluster->metrics_app_exporters_only = exporters_only;
}

// List the exporters in kept, then those in added that are not in kept. added can be NULL.
static as_vector*
as_metrics_exporters_join(as_vector* kept, as_vector* added)
{
	as_vector* joined = as_vector_create(sizeof(as_metrics_exporter*), kept->size + 1);

	for (uint32_t i = 0; i < kept->size; i++) {
		as_metrics_exporter* exporter = as_vector_get_ptr(kept, i);
		as_vector_append(joined, &exporter);
	}

	uint32_t added_size = added ? added->size : 0;

	for (uint32_t i = 0; i < added_size; i++) {
		as_metrics_exporter* exporter = as_vector_get_ptr(added, i);
		bool found = false;

		for (uint32_t j = 0; j < kept->size && !found; j++) {
			found = as_vector_get_ptr(kept, j) == exporter;
		}

		if (!found) {
			as_vector_append(joined, &exporter);
		}
	}
	return joined;
}

//---------------------------------
// Functions
//---------------------------------

void
as_metrics_app_policy_clear(as_cluster* cluster)
{
	as_metrics_policy* policy = cluster->metrics_app_policy;

	if (!policy) {
		return;
	}
	as_metrics_labels_destroy(policy->labels);

	if (policy->exporters) {
		as_vector_destroy(policy->exporters);
	}
	cf_free(policy);
	cluster->metrics_app_policy = NULL;
	cluster->metrics_app_exporters_only = false;
}

void
as_metrics_app_policy_merge(aerospike* as, as_metrics_policy* policy)
{
	const as_metrics_policy* app_policy = as->cluster->metrics_app_policy;

	if (!app_policy) {
		as_config* config = aerospike_load_config(as);
		*policy = config->policies.metrics;
		return;
	}

	// Same policy as aerospike_enable_metrics().
	as_metrics_policy merged;
	const as_metrics_policy* effective = &merged;

	if (as->cluster->metrics_app_exporters_only) {
		as_config* config = aerospike_load_config(as);
		merged = config->policies.metrics;
		merged.exporters = app_policy->exporters;
	}
	else {
		effective = as_metrics_policy_merge(as, app_policy, &merged);
	}
	*policy = *effective;
	policy->operational_enabled = as_metrics_operational_resolve(as, effective);
}

as_status
aerospike_enable_metrics(aerospike* as, as_error* err, const as_metrics_policy* policy)
{
	as_cluster* cluster = as->cluster;

	pthread_mutex_lock(&cluster->metrics_lock);

	if (as_metrics_config_is_set(as, AS_METRICS_SECTION)) {
		pthread_mutex_unlock(&cluster->metrics_lock);
		as_log_warn("aerospike_enable_metrics() is ignored because the dynamic configuration "
			"file has a metrics section");
		return as_error_reset(err);
	}

	const as_metrics_policy* app_policy = policy;
	as_metrics_policy merged;
	policy = as_metrics_policy_merge(as, policy, &merged);

	as_metrics_policy resolved = *policy;
	as_metrics_policy* prev_policy = cluster->metrics_app_policy;
	as_vector* joined = NULL;

	// Without a policy, keep the exporters of an earlier one. See as_metrics_policy.exporters.
	if (!app_policy && prev_policy && prev_policy->exporters) {
		joined = as_metrics_exporters_join(prev_policy->exporters, policy->exporters);
		resolved.exporters = joined;
	}
	resolved.operational_enabled = as_metrics_operational_resolve(as, &resolved);

	as_status status = as_cluster_enable_metrics(err, cluster, &resolved, true);

	if (status == AEROSPIKE_OK) {
		if (app_policy) {
			as_metrics_app_policy_set(cluster, app_policy, false);
		}
		else if (joined) {
			as_metrics_app_policy_set(cluster, &resolved, true);
		}
		else {
			// The settings of an earlier policy no longer apply.
			as_metrics_app_policy_clear(cluster);
		}
	}

	if (joined) {
		as_vector_destroy(joined);
	}
	pthread_mutex_unlock(&cluster->metrics_lock);
	return status;
}

as_status
aerospike_add_metrics_exporter(aerospike* as, as_error* err, as_metrics_exporter* exporter)
{
	as_error_reset(err);

	if (!exporter || !exporter->export_fn) {
		return as_error_set_message(err, AEROSPIKE_ERR_PARAM,
			"Metrics exporter and its export_fn must be set");
	}

	as_cluster* cluster = as->cluster;

	if (!cluster) {
		return as_error_set_message(err, AEROSPIKE_ERR_CLIENT,
			"Connect before adding a metrics exporter");
	}

	pthread_mutex_lock(&cluster->metrics_lock);

	if (!cluster->metrics_exporters) {
		cluster->metrics_exporters = as_vector_create(sizeof(as_metrics_exporter*), 2);
	}
	as_vector_append(cluster->metrics_exporters, &exporter);

	as_status status = AEROSPIKE_OK;

	// The metrics thread uses its exporter slots without metrics_lock, so restart it
	// with the same effective policy, as a dynamic configuration change does.
	if (cluster->metrics_enabled) {
		as_metrics_policy policy;
		as_metrics_app_policy_merge(as, &policy);
		status = as_cluster_enable_metrics(err, cluster, &policy, false);
	}

	// On error the exporter is not registered, so the application still owns it outright.
	if (status != AEROSPIKE_OK) {
		cluster->metrics_exporters->size--;
	}
	pthread_mutex_unlock(&cluster->metrics_lock);
	return status;
}

as_status
aerospike_disable_metrics(aerospike* as, as_error* err)
{
	as_cluster* cluster = as->cluster;

	pthread_mutex_lock(&cluster->metrics_lock);

	if (as_metrics_config_is_set(as, AS_METRICS_SECTION)) {
		pthread_mutex_unlock(&cluster->metrics_lock);
		as_log_warn("aerospike_disable_metrics() is ignored because the dynamic configuration "
			"file has a metrics section");
		return as_error_reset(err);
	}

	as_status status = as_cluster_disable_metrics(err, cluster, true);

	// The application may now destroy its exporters.
	as_metrics_app_policy_clear(cluster);
	pthread_mutex_unlock(&cluster->metrics_lock);
	return status;
}

as_status
as_metrics_policy_set_sampler_probability(as_error* err, as_metrics_policy* policy, double probability)
{
	// NaN fails both comparisons, so it is rejected with the out-of-range values.
	if (!(probability >= 0.0 && probability <= 1.0)) {
		return as_error_set_message(err, AEROSPIKE_ERR_PARAM,
			"Invalid metrics sampler probability: must be from 0 through 1");
	}

	as_error_reset(err);
	policy->sampler_range = 1000000;
	policy->sampler_threshold = (uint32_t)(probability * 1000000.0 + 0.5);
	return AEROSPIKE_OK;
}

void
as_metrics_policy_init(as_metrics_policy* policy)
{
	policy->labels = NULL;
	policy->report_size_limit = 0;
	as_strncpy(policy->report_dir, AS_METRICS_REPORT_DIR_DEFAULT, sizeof(policy->report_dir));
	policy->report_dir_set = false;
	policy->interval = 30;
	policy->export_interval[0] = '\0';
	policy->latency_columns = 7;
	policy->latency_shift = 1;
	policy->latency_unit = AS_METRICS_LATENCY_MILLISECONDS;
	policy->operational_enabled = true;
	policy->usage_enabled = false;
	policy->sampler_range = 1;
	policy->sampler_threshold = 1;
	policy->metrics_listeners.enable_listener = NULL;
	policy->metrics_listeners.snapshot_listener = NULL;
	policy->metrics_listeners.node_close_listener = NULL;
	policy->metrics_listeners.disable_listener = NULL;
	policy->metrics_listeners.udata = NULL;
	policy->enable = false;
	policy->metrics_exporter = AS_METRICS_BUILTIN_EXPORTER_FILE;
	policy->exporters = NULL;
}

void
as_metrics_policy_destroy(as_metrics_policy* policy)
{
	as_metrics_policy_destroy_labels(policy);

	if (policy->exporters) {
		// Exporter objects are owned by the application.
		as_vector_destroy(policy->exporters);
		policy->exporters = NULL;
	}
}

void
as_metrics_labels_destroy(as_vector* labels)
{
	if (labels) {
		for (uint32_t i = 0; i < labels->size; i++) {
			as_metrics_label* label = as_vector_get(labels, i);
			cf_free(label->name);
			cf_free(label->value);
		}
		as_vector_destroy(labels);
	}
}

void
as_metrics_policy_destroy_labels(as_metrics_policy* policy)
{
	as_metrics_labels_destroy(policy->labels);
	policy->labels = NULL;
}

void
as_metrics_policy_set_labels(as_metrics_policy* policy, as_vector* labels)
{
	as_vector* old = policy->labels;
	policy->labels = labels;
	as_metrics_labels_destroy(old);
}

as_vector*
as_metrics_labels_copy(as_vector* labels)
{
	as_vector* list = NULL;

	if (labels) {
		list = as_vector_create(sizeof(as_metrics_label), labels->size);

		for (uint32_t i = 0; i < labels->size; i++) {
			as_metrics_label* label = as_vector_get(labels, i);

			as_metrics_label tmp;
			tmp.name = cf_strdup(label->name);
			tmp.value = cf_strdup(label->value);

			as_vector_append(list, &tmp);
		}
	}
	return list;
}

bool
as_metrics_labels_equal(as_vector* labels1, as_vector* labels2)
{
	if (labels1 == NULL) {
		return labels2 == NULL;
	}
	else if (labels2 == NULL) {
		return false;
	}

	if (labels1->size != labels2->size) {
		return false;
	}

	for (uint32_t i = 0; i < labels1->size; i++) {
		as_metrics_label* label1 = as_vector_get(labels1, i);
		as_metrics_label* label2 = as_vector_get(labels2, i);

		if (strcmp(label1->name, label2->name) != 0) {
			return false;
		}

		if (strcmp(label1->value, label2->value) != 0) {
			return false;
		}
	}
	return true;
}

void
as_metrics_policy_copy_labels(as_metrics_policy* policy, as_vector* labels)
{
	as_vector* list = as_metrics_labels_copy(labels);
	as_metrics_policy_set_labels(policy, list);
}

void
as_metrics_policy_add_label(as_metrics_policy* policy, const char* name, const char* value)
{
	if (!policy->labels) {
		policy->labels = as_vector_create(sizeof(as_metrics_label), 8);
	}

	as_metrics_label label;
	label.name = cf_strdup(name);
	label.value = cf_strdup(value);

	as_vector_append(policy->labels, &label);
}

//---------------------------------
// Snapshot and export runtime
//---------------------------------

// A suspended exporter is retried on every AS_METRICS_EXPORTER_RETRY_INTERVAL
// export until one export succeeds. An export that takes longer than
// AS_METRICS_EXPORTER_TIMEOUT_MS counts as a failure, except for the built-in
// file exporter, which has no call timeout.
#define AS_METRICS_EXPORTER_MAX_FAILURES 3
#define AS_METRICS_EXPORTER_RETRY_INTERVAL 10
#define AS_METRICS_EXPORTER_TIMEOUT_MS 10000

extern char* aerospike_client_language;

typedef struct as_metrics_exporter_slot_s {
	as_metrics_exporter* exporter;
	// Sequence number of the last nodes_departed entry this exporter exported.
	// See as_cluster.metrics_departed_seq.
	uint64_t departed_seq;
	uint32_t consecutive_failures;
	// Periodic exports to skip before the next retry of a suspended exporter.
	uint32_t suspend_remaining;
	bool suspended;
	bool owned;
} as_metrics_exporter_slot;

// One entry in as_cluster.metrics_nodes_departed. Entries are in seq order.
typedef struct as_metrics_departed_s {
	as_metrics_node_snapshot* snap;
	uint64_t seq;
} as_metrics_departed;

#if defined(_MSC_VER)
struct as_metrics_cpu_state_s {
	FILETIME prev_process_times_kernel;
	FILETIME prev_system_times_kernel;
	FILETIME prev_process_times_user;
	FILETIME prev_system_times_user;
	HANDLE process;
	DWORD pid;
};
#endif

typedef struct as_metrics_runtime_s as_metrics_runtime;

struct as_metrics_runtime_s {
	as_cluster* cluster;
	as_vector* slots;
	as_vector* labels;
	as_metrics_cpu_state* cpu;
	pthread_t thread;
	pthread_mutex_t lock;
	pthread_cond_t cond;
	bool thread_running;
};

static as_status as_metrics_runtime_export(
	as_cluster* cluster, as_metrics_runtime* rt, bool final_client_owned_export, as_error* err
	);
static void as_metrics_runtime_free(as_metrics_runtime* rt);
static void as_metrics_snapshot_clone_nodes_departed(const as_cluster* cluster, as_metrics_snapshot* snap);
static void as_metrics_node_snapshot_merge(as_metrics_node_snapshot* snap, const as_metrics_node_snapshot* prev);

#if defined(__linux__)
static as_status
as_metrics_read_cpu_mem(as_error* err, as_metrics_cpu_state* state, uint32_t* cpu_usage, uint64_t* mem)
{
	(void)state;
	FILE* proc_stat = fopen("/proc/self/stat", "r");

	if (!proc_stat) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating memory and CPU usage");
	}

	uint64_t utime, stime;
	long long unsigned int starttime;
	int64_t rss;
	int matched = fscanf(proc_stat,
		"%*d %*s %*s %*d %*d %*d %*d %*d %*u %*u %*u %*u %*u %lu %lu %*d %*d %*d %*d %*d %*d %llu %*u %ld",
		&utime, &stime, &starttime, &rss);

	fclose(proc_stat);

	if (matched == 0) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating memory and CPU usage");
	}

	// rss is resident pages, not VmSize. cluster.memory.bytes is that RSS in bytes.
	long page_size = sysconf(_SC_PAGE_SIZE);

	if (rss < 0 || page_size <= 0) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating memory usage");
	}

	double mem_bytes = (double)rss * (double)page_size;
	float u_time_sec = utime / sysconf(_SC_CLK_TCK);
	float s_time_sec = stime / sysconf(_SC_CLK_TCK);
	float start_time_sec = starttime / sysconf(_SC_CLK_TCK);

	struct sysinfo info;

	if (sysinfo(&info) != 0) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating CPU usage");
	}

	double cpu_usage_d = (u_time_sec + s_time_sec) / (info.uptime - start_time_sec) * 100;
	cpu_usage_d = cpu_usage_d + 0.5 - (cpu_usage_d < 0);
	*cpu_usage = (uint32_t)cpu_usage_d;
	*mem = (uint64_t)mem_bytes;
	return AEROSPIKE_OK;
}
#elif defined(__APPLE__)
static double
as_metrics_process_mem_usage(void)
{
	struct task_basic_info t_info;
	mach_msg_type_number_t t_info_count = TASK_BASIC_INFO_COUNT;

	if (KERN_SUCCESS != task_info(mach_task_self(), TASK_BASIC_INFO, (task_info_t)&t_info, &t_info_count)) {
		return -1.0;
	}
	return t_info.resident_size;
}

static double
as_metrics_process_cpu_load(void)
{
	pid_t pid = getpid();
	as_string_builder sb;
	as_string_builder_inita(&sb, 128, false);
	as_string_builder_append(&sb, "ps -p ");
	as_string_builder_append_int(&sb, pid);
	as_string_builder_append(&sb, " -o %cpu");

	FILE* file = popen(sb.data, "r");

	if (!file) {
		return -1.0;
	}

	char cpu_holder[5];
	char cpu_percent[6];

	if (!fgets(cpu_holder, sizeof(cpu_holder), file)) {
		pclose(file);
		return 0.0;
	}

	if (!fgets(cpu_percent, sizeof(cpu_percent), file)) {
		pclose(file);
		return 0.0;
	}

	pclose(file);
	return atof(cpu_percent);
}

static as_status
as_metrics_read_cpu_mem(as_error* err, as_metrics_cpu_state* state, uint32_t* cpu_usage, uint64_t* mem)
{
	(void)state;
	double cpu_usage_d = as_metrics_process_cpu_load();
	double mem_d = as_metrics_process_mem_usage();

	if (cpu_usage_d < 0) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating CPU usage");
	}

	if (mem_d < 0) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating memory usage");
	}

	*cpu_usage = (uint32_t)(cpu_usage_d + 0.5);
	*mem = (uint64_t)(mem_d + 0.5);
	return AEROSPIKE_OK;
}
#elif defined(_MSC_VER)
static ULONGLONG
as_metrics_filetime_difference(FILETIME* prev_kernel, FILETIME* prev_user, FILETIME* cur_kernel, FILETIME* cur_user)
{
	LARGE_INTEGER prev_kernel_time;
	prev_kernel_time.LowPart = prev_kernel->dwLowDateTime;
	prev_kernel_time.HighPart = prev_kernel->dwHighDateTime;

	LARGE_INTEGER prev_user_time;
	prev_user_time.LowPart = prev_user->dwLowDateTime;
	prev_user_time.HighPart = prev_user->dwHighDateTime;

	LARGE_INTEGER cur_kernel_time;
	cur_kernel_time.LowPart = cur_kernel->dwLowDateTime;
	cur_kernel_time.HighPart = cur_kernel->dwHighDateTime;

	LARGE_INTEGER cur_user_time;
	cur_user_time.LowPart = cur_user->dwLowDateTime;
	cur_user_time.HighPart = cur_user->dwHighDateTime;

	return (cur_kernel_time.QuadPart - prev_kernel_time.QuadPart) +
		(cur_user_time.QuadPart - prev_user_time.QuadPart);
}

static as_status
as_metrics_read_cpu_mem(as_error* err, as_metrics_cpu_state* state, uint32_t* cpu_usage, uint64_t* mem)
{
	if (!state || !state->process) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating CPU usage");
	}

	FILETIME dummy;
	FILETIME process_times_kernel, process_times_user, system_times_kernel, system_times_user;

	if (GetProcessTimes(state->process, &dummy, &dummy, &process_times_kernel, &process_times_user) == 0) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating CPU usage");
	}

	if (GetSystemTimes(0, &system_times_kernel, &system_times_user) == 0) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating CPU usage");
	}

	ULONGLONG proc = as_metrics_filetime_difference(&state->prev_process_times_kernel, &state->prev_process_times_user,
		&process_times_kernel, &process_times_user);
	ULONGLONG system = as_metrics_filetime_difference(&state->prev_system_times_kernel, &state->prev_system_times_user,
		&system_times_kernel, &system_times_user);
	double usage = 0.0;

	if (system != 0) {
		usage = 100.0 * (proc / (double)system);
	}

	state->prev_process_times_kernel = process_times_kernel;
	state->prev_process_times_user = process_times_user;
	state->prev_system_times_kernel = system_times_kernel;
	state->prev_system_times_user = system_times_user;
	usage = usage + 0.5 - (usage < 0);
	*cpu_usage = (uint32_t)usage;

	PROCESS_MEMORY_COUNTERS mem_counter;
	GetProcessMemoryInfo(GetCurrentProcess(), &mem_counter, sizeof(mem_counter));
	*mem = (uint64_t)mem_counter.WorkingSetSize;
	return AEROSPIKE_OK;
}
#else
static as_status
as_metrics_read_cpu_mem(as_error* err, as_metrics_cpu_state* state, uint32_t* cpu_usage, uint64_t* mem)
{
	(void)state;
	(void)cpu_usage;
	(void)mem;
	return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Error calculating memory and CPU usage");
}
#endif

as_metrics_cpu_state*
as_metrics_cpu_state_create(void)
{
#if defined(_MSC_VER)
	as_metrics_cpu_state* state = cf_calloc(1, sizeof(as_metrics_cpu_state));
	state->pid = GetCurrentProcessId();
	state->process = OpenProcess(PROCESS_QUERY_INFORMATION, FALSE, state->pid);

	if (state->process != NULL) {
		FILETIME dummy;
		GetProcessTimes(state->process, &dummy, &dummy, &state->prev_process_times_kernel, &state->prev_process_times_user);
		GetSystemTimes(0, &state->prev_system_times_kernel, &state->prev_system_times_user);
	}
	return state;
#else
	// Linux and macOS read CPU and memory directly. They do not keep samples between snapshots.
	return NULL;
#endif
}

void
as_metrics_cpu_state_destroy(as_metrics_cpu_state* state)
{
	if (!state) {
		return;
	}
#if defined(_MSC_VER)
	if (state->process) {
		CloseHandle(state->process);
	}
#endif
	cf_free(state);
}

static char*
as_metrics_strdup_or_empty(const char* value)
{
	return cf_strdup(value ? value : "");
}

static void
as_metrics_conn_from_stats(as_metrics_conn_snapshot* dst, const as_conn_stats* src)
{
	dst->in_use = src->in_use;
	dst->in_pool = src->in_pool;
	dst->opened = src->opened;
	dst->closed = src->closed;
	dst->recovered = src->recovered;
	dst->aborted = src->aborted;
}

static struct tm*
as_metrics_localtime(const time_t* now, struct tm* out)
{
#if defined(_MSC_VER)
	return localtime_s(out, now) == 0 ? out : NULL;
#else
	return localtime_r(now, out);
#endif
}

// Write the UTC time. See as_metrics_snapshot.timestamp.
static void
as_metrics_timestamp_utc(char* str, size_t str_size)
{
	time_t now = time(NULL);
	struct tm utc;
#if defined(_MSC_VER)
	bool ok = gmtime_s(&utc, &now) == 0;
#else
	bool ok = gmtime_r(&now, &utc) != NULL;
#endif

	if (!ok) {
		snprintf(str, str_size, "0000-00-00T00:00:00Z");
		return;
	}
	strftime(str, str_size, "%Y-%m-%dT%H:%M:%SZ", &utc);
}

void
as_metrics_timestamp(char* str, size_t str_size)
{
	time_t now = time(NULL);
	struct tm storage;
	struct tm* local = as_metrics_localtime(&now, &storage);

	if (!local) {
		snprintf(str, str_size, "0000-00-00 00:00:00");
		return;
	}

	snprintf(str, str_size,
		"%4d-%02d-%02d %02d:%02d:%02d",
		1900 + local->tm_year, local->tm_mon + 1, local->tm_mday,
		local->tm_hour, local->tm_min, local->tm_sec);
}

static void
as_metrics_namespace_snapshot_free(as_metrics_namespace_snapshot* ns)
{
	cf_free(ns->name);

	for (uint8_t j = 0; j < AS_LATENCY_TYPE_MAX; j++) {
		cf_free(ns->latencies[j].buckets);
	}
}

void
as_metrics_node_snapshot_destroy(as_metrics_node_snapshot* snapshot)
{
	if (!snapshot) {
		return;
	}

	cf_free(snapshot->name);
	cf_free(snapshot->address);
	cf_free(snapshot->conn_latency.buckets);

	if (snapshot->namespaces) {
		for (uint32_t i = 0; i < snapshot->namespace_count; i++) {
			as_metrics_namespace_snapshot_free(&snapshot->namespaces[i]);
		}
		cf_free(snapshot->namespaces);
	}
	cf_free(snapshot);
}

static void
as_metrics_copy_latency(as_metrics_latency_snapshot* dst, as_latency* latency, uint8_t type)
{
	dst->type = type;

	if (!latency) {
		return;
	}

	latency = as_latency_reserve(latency);
	uint8_t size = latency->size;

	if (size > 0) {
		uint64_t* buckets = cf_malloc(sizeof(uint64_t) * size);

		for (uint8_t k = 0; k < size; k++) {
			buckets[k] = as_latency_get_bucket(latency, k);
		}
		dst->buckets = buckets;
		dst->bucket_count = size;
	}
	dst->sum = as_load_uint64(&latency->sum);
	dst->count = as_load_uint64(&latency->count);

	// A sample being recorded can bump count before it lowers min.
	uint64_t min = as_load_uint64(&latency->min);

	if (dst->count > 0 && min != UINT64_MAX) {
		dst->min = min;
		dst->max = as_load_uint64(&latency->max);
	}
	as_latency_release(latency);
}

// The node's cumulative sync and async connection counts.
static void
as_metrics_node_conn_stats(as_node* node, as_conn_stats* sync_stats, as_conn_stats* async_stats)
{
	as_conn_stats_init(sync_stats);
	as_conn_stats_init(async_stats);

	uint32_t max = node->cluster->conn_pools_per_node;

	for (uint32_t i = 0; i < max; i++) {
		as_conn_pool* pool = &node->sync_conn_pools[i];

		pthread_mutex_lock(&pool->lock);
		uint32_t in_pool = as_queue_size(&pool->queue);
		uint32_t total = pool->queue.total;
		pthread_mutex_unlock(&pool->lock);

		sync_stats->in_pool += in_pool;
		sync_stats->in_use += total - in_pool;
	}
	sync_stats->opened = as_node_get_sync_conns_opened(node);
	sync_stats->closed = as_node_get_sync_conns_closed(node);
	sync_stats->recovered = as_node_get_sync_conns_recovered(node);
	sync_stats->aborted = as_node_get_sync_conns_aborted(node);

	for (uint32_t i = 0; i < as_event_loop_size; i++) {
		as_conn_stats_sum(async_stats, &node->async_conn_pools[i]);
	}
}

static void
as_metrics_conn_counts_set(as_node_conn_counts* dst, const as_conn_stats* src)
{
	dst->opened = src->opened;
	dst->closed = src->closed;
	dst->recovered = src->recovered;
	dst->aborted = src->aborted;
}

// Counts since metrics were turned on. See as_node.metrics_sync_base.
static void
as_metrics_conn_since_enable(as_metrics_conn_snapshot* dst, const as_conn_stats* src,
	const as_node_conn_counts* base)
{
	as_metrics_conn_from_stats(dst, src);
	dst->opened -= base->opened;
	dst->closed -= base->closed;
	dst->recovered -= base->recovered;
	dst->aborted -= base->aborted;
}

// Restart a node's counters on the off-to-on edge. See as_metrics_counters_reset().
static void
as_metrics_node_counters_reset(as_node* node)
{
	as_conn_stats sync_stats;
	as_conn_stats async_stats;
	as_metrics_node_conn_stats(node, &sync_stats, &async_stats);
	as_metrics_conn_counts_set(&node->metrics_sync_base, &sync_stats);
	as_metrics_conn_counts_set(&node->metrics_async_base, &async_stats);

	as_store_uint32(&node->conn_open_failures, 0);
	as_store_uint32(&node->conn_tls_handshake_failures, 0);
	as_store_uint32(&node->conn_auth_failures, 0);

	// error_count, timeout_count and key_busy_count also feed legacy stats, so they stay.
	for (uint8_t i = 0; i < node->metrics_size; i++) {
		as_ns_metrics* metrics = node->metrics[i];
		as_store_uint64(&metrics->bytes_in, 0);
		as_store_uint64(&metrics->bytes_out, 0);
		as_store_uint64(&metrics->client_timeout_count, 0);
		as_store_uint64(&metrics->server_timeout_count, 0);
		as_store_uint64(&metrics->record_too_big_count, 0);
		as_store_uint64(&metrics->device_overload_count, 0);
		as_store_uint64(&metrics->snapshot_error_count, 0);
		as_store_uint64(&metrics->snapshot_key_busy_count, 0);
	}

	// Counters from before the node rejoined belong to the previous enable.
	as_metrics_node_snapshot_destroy(node->metrics_prior);
	node->metrics_prior = NULL;
}

void
as_metrics_counters_reset(as_cluster* cluster)
{
	cluster->metrics_command_count_base = as_load_uint64(&cluster->command_count);
	cluster->metrics_retry_count_base = as_load_uint64(&cluster->retry_count);
	cluster->metrics_delay_queue_timeout_base = as_load_uint64(&cluster->delay_queue_timeout_count);
	cluster->invalid_node_count = 0;
	cluster->metrics_departed_seq_base = cluster->metrics_departed_seq;
	as_store_uint64(&cluster->metrics_api_blocking, 0);
	as_store_uint64(&cluster->metrics_api_deferred, 0);
	as_store_uint64(&cluster->metrics_api_background, 0);
	as_store_uint32(&cluster->metrics_validation_open_failures, 0);
	as_store_uint32(&cluster->metrics_validation_tls_handshake_failures, 0);
	as_store_uint32(&cluster->metrics_validation_auth_failures, 0);

	as_nodes* nodes = as_nodes_reserve(cluster);

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_metrics_node_counters_reset(nodes->array[i]);
	}
	as_nodes_release(nodes);
}

// Whether a namespace recorded anything since metrics were turned on. The off-to-on edge
// zeroes every field below, so a namespace with nothing recorded is left out of the snapshot.
// See as_metrics_namespace_snapshot.
static bool
as_metrics_namespace_recorded(const as_metrics_namespace_snapshot* ns)
{
	if (ns->errors || ns->client_timeouts || ns->server_timeouts || ns->key_busy ||
		ns->record_too_big || ns->device_overload || ns->bytes_in || ns->bytes_out) {
		return true;
	}

	for (uint8_t j = 0; j < AS_LATENCY_TYPE_MAX; j++) {
		const as_metrics_latency_snapshot* latency = &ns->latencies[j];

		for (uint8_t k = 0; k < latency->bucket_count; k++) {
			if (latency->buckets[k] > 0) {
				return true;
			}
		}
	}
	return false;
}

void
as_metrics_node_snapshot_create(as_node* node, as_metrics_node_snapshot** snapshot)
{
	as_metrics_node_snapshot* snap = cf_calloc(1, sizeof(as_metrics_node_snapshot));
	snap->name = as_metrics_strdup_or_empty(node->name);

	as_address* address = as_node_get_address(node);
	struct sockaddr* addr = (struct sockaddr*)&address->addr;
	char address_name[AS_IP_ADDRESS_SIZE];
	as_address_short_name(addr, address_name, sizeof(address_name));
	snap->address = as_metrics_strdup_or_empty(address_name);
	snap->port = as_address_port(addr);

	as_conn_stats sync_stats;
	as_conn_stats async_stats;
	as_metrics_node_conn_stats(node, &sync_stats, &async_stats);
	as_metrics_conn_since_enable(&snap->sync, &sync_stats, &node->metrics_sync_base);
	as_metrics_conn_since_enable(&snap->async, &async_stats, &node->metrics_async_base);

	if (node->cluster->metrics_operational_enabled) {
		snap->conn_open_failures = as_load_uint32(&node->conn_open_failures);
		snap->conn_tls_handshake_failures = as_load_uint32(&node->conn_tls_handshake_failures);
		snap->conn_auth_failures = as_load_uint32(&node->conn_auth_failures);
		// See as_metrics_node_snapshot.conn_latency.
		as_metrics_copy_latency(&snap->conn_latency, node->conn_latency, AS_LATENCY_TYPE_CONN);
	}

	uint8_t ns_max = 0;

	// Disable leaves metrics_operational_enabled set so an on-demand snapshot
	// still shows the last namespace counters and latency buckets.
	// See as_metrics_namespace_snapshot.latencies.
	if (node->cluster->metrics_operational_enabled) {
		ns_max = node->metrics_size;
	}

	if (ns_max > 0) {
		snap->namespaces = cf_calloc(ns_max, sizeof(as_metrics_namespace_snapshot));
	}

	for (uint8_t i = 0; i < ns_max; i++) {
		as_ns_metrics* metrics = node->metrics[i];

		if (!metrics) {
			continue;
		}

		as_metrics_namespace_snapshot* ns = &snap->namespaces[snap->namespace_count];
		ns->name = as_metrics_strdup_or_empty(metrics->ns);
		ns->record_too_big = as_load_uint64(&metrics->record_too_big_count);
		ns->device_overload = as_load_uint64(&metrics->device_overload_count);
		ns->errors = as_load_uint64(&metrics->snapshot_error_count);
		ns->client_timeouts = as_load_uint64(&metrics->client_timeout_count);
		ns->server_timeouts = as_load_uint64(&metrics->server_timeout_count);
		ns->key_busy = as_load_uint64(&metrics->snapshot_key_busy_count);
		ns->bytes_in = as_node_get_bytes_in(metrics);
		ns->bytes_out = as_node_get_bytes_out(metrics);

		for (uint8_t j = 0; j < AS_LATENCY_TYPE_MAX; j++) {
			as_metrics_copy_latency(&ns->latencies[j], metrics->latency[j], j);
		}

		// The slot is reused by the next namespace.
		if (!as_metrics_namespace_recorded(ns)) {
			as_metrics_namespace_snapshot_free(ns);
			continue;
		}
		snap->namespace_count++;
	}

	if (node->metrics_prior) {
		as_metrics_node_snapshot_merge(snap, node->metrics_prior);
	}
	*snapshot = snap;
}

void
as_metrics_snapshot_destroy(as_metrics_snapshot* snapshot)
{
	if (!snapshot) {
		return;
	}

	cf_free(snapshot->cluster_name);
	cf_free(snapshot->client_type);
	cf_free(snapshot->client_version);
	cf_free(snapshot->app_id);

	if (snapshot->labels) {
		for (uint32_t i = 0; i < snapshot->label_count; i++) {
			cf_free(snapshot->labels[i].name);
			cf_free(snapshot->labels[i].value);
		}
		cf_free(snapshot->labels);
	}

	for (uint8_t i = 0; i < AS_LATENCY_TYPE_MAX; i++) {
		cf_free(snapshot->command_latencies[i].buckets);
	}

	cf_free(snapshot->event_loops);

	if (snapshot->nodes) {
		for (uint32_t i = 0; i < snapshot->nodes_count; i++) {
			as_metrics_node_snapshot_destroy(snapshot->nodes[i]);
		}
		cf_free(snapshot->nodes);
	}

	if (snapshot->nodes_departed) {
		for (uint32_t i = 0; i < snapshot->nodes_departed_count; i++) {
			as_metrics_node_snapshot_destroy(snapshot->nodes_departed[i]);
		}
		cf_free(snapshot->nodes_departed);
	}
	cf_free(snapshot);
}

as_status
as_metrics_snapshot_create(
	as_error* err, as_cluster* cluster, as_vector* labels, as_metrics_cpu_state* cpu,
	as_metrics_snapshot** snapshot
	)
{
	*snapshot = NULL;
	bool operational = as_cluster_operational_recording(cluster);
	uint32_t cpu_usage = 0;
	uint64_t mem = 0;

	if (operational) {
		as_status status = as_metrics_read_cpu_mem(err, cpu, &cpu_usage, &mem);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}

	as_metrics_snapshot* snap = cf_calloc(1, sizeof(as_metrics_snapshot));
	as_metrics_timestamp_utc(snap->timestamp, sizeof(snap->timestamp));
	snap->metrics_enabled = cluster->metrics_enabled;
	snap->operational_metrics_enabled = operational;
	snap->usage_metrics_enabled = cluster->metrics_enabled && cluster->metrics_usage_enabled;
	snap->cluster_name = as_metrics_strdup_or_empty(
		cluster->cluster_name ? cluster->cluster_name : cluster->server_cluster_name);
	snap->client_type = as_metrics_strdup_or_empty(aerospike_client_language);
	snap->client_version = as_metrics_strdup_or_empty(aerospike_client_version);
	snap->app_id = as_metrics_strdup_or_empty(cluster->app_id);
	snap->cpu = cpu_usage;
	snap->mem = mem;
	snap->invalid_node_count = cluster->invalid_node_count;

	// Disable leaves metrics_operational_enabled set, so an on-demand snapshot
	// after disable returns the frozen values. Same rule as the node connection
	// failure counters in as_metrics_node_snapshot_create().
	if (cluster->metrics_operational_enabled) {
		snap->validation_open_failures = as_load_uint32(&cluster->metrics_validation_open_failures);
		snap->validation_tls_handshake_failures =
			as_load_uint32(&cluster->metrics_validation_tls_handshake_failures);
		snap->validation_auth_failures = as_load_uint32(&cluster->metrics_validation_auth_failures);
	}
	snap->recover_queue_size = as_cluster_recover_queue_size(cluster);
	// Counts since metrics were turned on. See as_metrics_counters_reset().
	snap->delay_queue_timeout_count = as_cluster_get_delay_queue_timeout_count(cluster) -
		cluster->metrics_delay_queue_timeout_base;
	snap->command_count = as_cluster_get_command_count(cluster) -
		cluster->metrics_command_count_base;
	snap->retry_count = as_cluster_get_retry_count(cluster) - cluster->metrics_retry_count_base;
	snap->api_blocking = as_load_uint64(&cluster->metrics_api_blocking);
	snap->api_deferred = as_load_uint64(&cluster->metrics_api_deferred);
	snap->api_background = as_load_uint64(&cluster->metrics_api_background);
	snap->latency_unit = cluster->metrics_latency_unit;
	snap->latency_columns = cluster->metrics_latency_columns;
	snap->latency_shift = cluster->metrics_latency_shift;

	// Command latency spans retries, which can change nodes, so it is copied
	// once for the cluster. Every exporter shares this snapshot, so it is always
	// copied. The learn-metrics file writer does not print it.
	if (cluster->metrics_operational_enabled) {
		for (uint8_t i = 0; i < AS_LATENCY_TYPE_MAX; i++) {
			as_metrics_copy_latency(&snap->command_latencies[i], cluster->command_latency[i], i);
		}
	}

	if (labels && labels->size > 0) {
		snap->labels = cf_calloc(labels->size, sizeof(as_metrics_label));
		snap->label_count = labels->size;

		for (uint32_t i = 0; i < labels->size; i++) {
			as_metrics_label* label = as_vector_get(labels, i);
			snap->labels[i].name = as_metrics_strdup_or_empty(label->name);
			snap->labels[i].value = as_metrics_strdup_or_empty(label->value);
		}
	}

	if (as_event_loop_size > 0) {
		snap->event_loops = cf_calloc(as_event_loop_size, sizeof(as_metrics_event_loop_snapshot));
		snap->event_loop_count = as_event_loop_size;

		for (uint32_t i = 0; i < as_event_loop_size; i++) {
			as_event_loop* loop = &as_event_loops[i];
			snap->event_loops[i].process_size = as_event_loop_get_process_size(loop);
			snap->event_loops[i].queue_size = as_event_loop_get_queue_size(loop);
		}
	}

	as_nodes* nodes = as_nodes_reserve(cluster);
	snap->nodes_count = nodes->size;

	if (nodes->size > 0) {
		snap->nodes = cf_calloc(nodes->size, sizeof(as_metrics_node_snapshot*));
	}

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_metrics_node_snapshot* node_snap = NULL;
		as_metrics_node_snapshot_create(nodes->array[i], &node_snap);
		snap->nodes[i] = node_snap;
	}
	as_nodes_release(nodes);
	*snapshot = snap;
	return AEROSPIKE_OK;
}

as_status
aerospike_get_metrics_snapshot(aerospike* as, as_error* err, as_metrics_snapshot** snapshot)
{
	as_error_reset(err);

	if (!as || !as->cluster) {
		return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "Cluster not initialized");
	}

	as_cluster* cluster = as->cluster;
	pthread_mutex_lock(&cluster->metrics_lock);

	as_metrics_runtime* rt = cluster->metrics_runtime;
	as_vector* labels = NULL;
	as_metrics_cpu_state* cpu = NULL;

	if (rt) {
		labels = rt->labels;
		cpu = rt->cpu;
	}
	else if (cluster->metrics_labels_set) {
		labels = cluster->metrics_labels;
	}
	else {
		as_config* config = aerospike_load_config(as);
		labels = config->policies.metrics.labels;
	}

	as_status status = as_metrics_snapshot_create(err, cluster, labels, cpu, snapshot);

	if (status == AEROSPIKE_OK) {
		as_metrics_snapshot_clone_nodes_departed(cluster, *snapshot);
	}
	pthread_mutex_unlock(&cluster->metrics_lock);
	return status;
}

#define AS_METRICS_NODES_DEPARTED_MAX 256

// Returns a heap copy of src->buckets that the caller owns, or NULL when src
// has none.
static uint64_t*
as_metrics_clone_latency_buckets(const as_metrics_latency_snapshot* src)
{
	if (src->bucket_count == 0 || !src->buckets) {
		return NULL;
	}

	size_t size = sizeof(uint64_t) * src->bucket_count;
	uint64_t* buckets = cf_malloc(size);
	memcpy(buckets, src->buckets, size);
	return buckets;
}

// dst must be uninitialized. It receives its own copies of the name and buckets.
static void
as_metrics_copy_namespace_snapshot(
	as_metrics_namespace_snapshot* dst, const as_metrics_namespace_snapshot* src
	)
{
	*dst = *src;
	dst->name = as_metrics_strdup_or_empty(src->name);

	for (uint8_t j = 0; j < AS_LATENCY_TYPE_MAX; j++) {
		dst->latencies[j].buckets = as_metrics_clone_latency_buckets(&src->latencies[j]);
	}
}

static as_metrics_node_snapshot*
as_metrics_node_snapshot_clone(const as_metrics_node_snapshot* src)
{
	as_metrics_node_snapshot* dst = cf_malloc(sizeof(as_metrics_node_snapshot));

	memcpy(dst, src, sizeof(as_metrics_node_snapshot));
	dst->name = as_metrics_strdup_or_empty(src->name);
	dst->address = as_metrics_strdup_or_empty(src->address);
	dst->namespaces = NULL;
	dst->conn_latency.buckets = as_metrics_clone_latency_buckets(&src->conn_latency);

	if (src->namespace_count == 0 || !src->namespaces) {
		dst->namespace_count = 0;
		return dst;
	}

	dst->namespaces = cf_malloc(sizeof(as_metrics_namespace_snapshot) * src->namespace_count);

	for (uint32_t i = 0; i < src->namespace_count; i++) {
		as_metrics_copy_namespace_snapshot(&dst->namespaces[i], &src->namespaces[i]);
	}
	return dst;
}

static int
as_metrics_departed_find(as_vector* departed, const char* name)
{
	if (!departed || !name) {
		return -1;
	}

	for (uint32_t i = 0; i < departed->size; i++) {
		as_metrics_departed* entry = as_vector_get(departed, i);
		as_metrics_node_snapshot* snap = entry->snap;

		if (snap && snap->name && strcmp(snap->name, name) == 0) {
			return (int)i;
		}
	}
	return -1;
}

static void
as_metrics_departed_clear(as_cluster* cluster)
{
	as_vector* departed = cluster->metrics_nodes_departed;

	if (!departed) {
		return;
	}

	for (uint32_t i = 0; i < departed->size; i++) {
		as_metrics_departed* entry = as_vector_get(departed, i);

		as_metrics_node_snapshot_destroy(entry->snap);
	}
	as_vector_clear(departed);
}

static void
as_metrics_snapshot_clone_nodes_departed(const as_cluster* cluster, as_metrics_snapshot* snap)
{
	as_vector* departed = cluster->metrics_nodes_departed;

	if (!departed || departed->size == 0) {
		return;
	}

	uint32_t n = departed->size;
	snap->nodes_departed_possibly_truncated = n >= AS_METRICS_NODES_DEPARTED_MAX;
	snap->nodes_departed = cf_malloc(sizeof(as_metrics_node_snapshot*) * n);

	for (uint32_t i = 0; i < n; i++) {
		as_metrics_departed* entry = as_vector_get(departed, i);

		snap->nodes_departed[i] = as_metrics_node_snapshot_clone(entry->snap);
	}
	snap->nodes_departed_count = n;
}

// Buckets from a different histogram layout cannot be added, so the newer
// final keeps its own. Copies src buckets and sum when dst has no buckets.
static void
as_metrics_add_latency_buckets(
	as_metrics_latency_snapshot* dst, const as_metrics_latency_snapshot* src
	)
{
	if (!src->buckets) {
		return;
	}

	if (!dst->buckets) {
		dst->buckets = as_metrics_clone_latency_buckets(src);
		dst->bucket_count = src->bucket_count;
		dst->sum = src->sum;
		dst->count = src->count;
		dst->min = src->min;
		dst->max = src->max;
		return;
	}

	if (dst->bucket_count != src->bucket_count) {
		return;
	}

	for (uint8_t k = 0; k < dst->bucket_count; k++) {
		dst->buckets[k] += src->buckets[k];
	}

	if (src->count == 0) {
		return;
	}

	if (dst->count == 0 || src->min < dst->min) {
		dst->min = src->min;
	}

	if (src->max > dst->max) {
		dst->max = src->max;
	}
	dst->sum += src->sum;
	dst->count += src->count;
}

static void
as_metrics_add_conn_counts(as_metrics_conn_snapshot* dst, const as_metrics_conn_snapshot* src)
{
	// in_use and in_pool are gauges. The newer final keeps its own.
	dst->opened += src->opened;
	dst->closed += src->closed;
	dst->recovered += src->recovered;
	dst->aborted += src->aborted;
}

static void
as_metrics_add_namespace_counts(
	as_metrics_namespace_snapshot* dst, const as_metrics_namespace_snapshot* src
	)
{
	dst->errors += src->errors;
	dst->client_timeouts += src->client_timeouts;
	dst->server_timeouts += src->server_timeouts;
	dst->key_busy += src->key_busy;
	dst->record_too_big += src->record_too_big;
	dst->device_overload += src->device_overload;
	dst->bytes_in += src->bytes_in;
	dst->bytes_out += src->bytes_out;

	for (uint8_t j = 0; j < AS_LATENCY_TYPE_MAX; j++) {
		as_metrics_add_latency_buckets(&dst->latencies[j], &src->latencies[j]);
	}
}

static as_metrics_namespace_snapshot*
as_metrics_find_namespace_snapshot(as_metrics_node_snapshot* snap, const char* name)
{
	for (uint32_t i = 0; i < snap->namespace_count; i++) {
		as_metrics_namespace_snapshot* ns = &snap->namespaces[i];

		if (strcmp(ns->name, name) == 0) {
			return ns;
		}
	}
	return NULL;
}

// A rejoined node is a new as_node with counters at zero. Add its earlier
// stints, as_node.metrics_prior, so its counters continue across the rejoin.
// Identity and gauges come from snap.
static void
as_metrics_node_snapshot_merge(as_metrics_node_snapshot* snap, const as_metrics_node_snapshot* prev)
{
	as_metrics_add_conn_counts(&snap->sync, &prev->sync);
	as_metrics_add_conn_counts(&snap->async, &prev->async);
	snap->conn_open_failures += prev->conn_open_failures;
	snap->conn_tls_handshake_failures += prev->conn_tls_handshake_failures;
	snap->conn_auth_failures += prev->conn_auth_failures;
	as_metrics_add_latency_buckets(&snap->conn_latency, &prev->conn_latency);

	for (uint32_t i = 0; i < prev->namespace_count; i++) {
		const as_metrics_namespace_snapshot* src = &prev->namespaces[i];
		as_metrics_namespace_snapshot* dst = as_metrics_find_namespace_snapshot(snap, src->name);

		if (dst) {
			as_metrics_add_namespace_counts(dst, src);
			continue;
		}

		size_t size = sizeof(as_metrics_namespace_snapshot) * (snap->namespace_count + 1);
		snap->namespaces = cf_realloc(snap->namespaces, size);
		as_metrics_copy_namespace_snapshot(&snap->namespaces[snap->namespace_count], src);
		snap->namespace_count++;
	}
}

// Count the idle connections in a departed node's final snapshot as closed. The client closes them
// when it destroys the node, which is too late for the snapshot to include. This changes only the
// snapshot.
static void
as_metrics_conn_close_pooled(as_metrics_conn_snapshot* conn)
{
	conn->closed += conn->in_pool;
	conn->in_pool = 0;
}

// Caller holds cluster->metrics_lock.
static void
as_metrics_departed_add(as_cluster* cluster, as_node* node)
{
	as_metrics_node_snapshot* snap = NULL;
	as_metrics_node_snapshot_create(node, &snap);
	as_metrics_conn_close_pooled(&snap->sync);
	as_metrics_conn_close_pooled(&snap->async);

	if (!cluster->metrics_nodes_departed) {
		cluster->metrics_nodes_departed = as_vector_create(sizeof(as_metrics_departed), 4);
	}

	as_vector* departed = cluster->metrics_nodes_departed;

	if (departed->size >= AS_METRICS_NODES_DEPARTED_MAX) {
		as_metrics_departed* oldest = as_vector_get(departed, 0);

		as_log_warn(
			"Metrics nodes_departed is full (%u entries); dropping final metrics for departed node %s",
			AS_METRICS_NODES_DEPARTED_MAX, oldest->snap->name);
		as_metrics_node_snapshot_destroy(oldest->snap);
		as_vector_remove(departed, 0);
	}

	as_metrics_departed entry = {
		.snap = snap,
		.seq = ++cluster->metrics_departed_seq
	};
	as_vector_append(departed, &entry);
}

void
as_metrics_departed_move_to_prior(as_cluster* cluster, as_node* node)
{
	as_vector* departed = cluster->metrics_nodes_departed;
	int idx = as_metrics_departed_find(departed, node->name);

	if (idx < 0) {
		return;
	}

	as_metrics_departed* entry = as_vector_get(departed, (uint32_t)idx);

	// Counts from before metrics were last turned on do not carry over. The node is back,
	// so its entry is not exported as a final either.
	if (entry->seq <= cluster->metrics_departed_seq_base) {
		as_metrics_node_snapshot_destroy(entry->snap);
	}
	else {
		node->metrics_prior = entry->snap;
	}
	as_vector_remove(departed, (uint32_t)idx);
}

void
as_metrics_departed_destroy(as_cluster* cluster)
{
	if (!cluster || !cluster->metrics_nodes_departed) {
		return;
	}

	as_metrics_departed_clear(cluster);
	as_vector_destroy(cluster->metrics_nodes_departed);
	cluster->metrics_nodes_departed = NULL;
}

// Returns the seq of each as_cluster.metrics_nodes_departed entry, in order, or
// NULL when there are none. Caller holds cluster->metrics_lock and frees the array.
static uint64_t*
as_metrics_departed_seqs(const as_cluster* cluster)
{
	as_vector* departed = cluster->metrics_nodes_departed;

	if (!departed || departed->size == 0) {
		return NULL;
	}

	uint64_t* seqs = cf_malloc(sizeof(uint64_t) * departed->size);

	for (uint32_t i = 0; i < departed->size; i++) {
		as_metrics_departed* entry = as_vector_get(departed, i);
		seqs[i] = entry->seq;
	}
	return seqs;
}

// Point snap->nodes_departed at the entries after exported_seq. all holds the
// clones from as_metrics_snapshot_clone_nodes_departed() and seqs their seqs from
// as_metrics_departed_seqs(). subset has room for all_count entries.
static void
as_metrics_snapshot_set_departed(
	const uint64_t* seqs, uint64_t exported_seq, as_metrics_node_snapshot** all,
	uint32_t all_count, as_metrics_node_snapshot** subset, as_metrics_snapshot* snap
	)
{
	uint32_t n = 0;

	for (uint32_t i = 0; i < all_count; i++) {
		if (seqs[i] > exported_seq) {
			subset[n++] = all[i];
		}
	}

	snap->nodes_departed = NULL;

	if (n > 0) {
		snap->nodes_departed = subset;
	}
	snap->nodes_departed_count = n;
}

// Remove the departed entries that every exporter has exported. With no
// exporter, entries are kept. Entries are in seq order, so they are a prefix.
static void
as_metrics_departed_drain(as_cluster* cluster, as_metrics_runtime* rt)
{
	as_vector* departed = cluster->metrics_nodes_departed;

	if (!departed || rt->slots->size == 0) {
		return;
	}

	uint64_t min_seq = UINT64_MAX;

	for (uint32_t i = 0; i < rt->slots->size; i++) {
		as_metrics_exporter_slot* slot = as_vector_get(rt->slots, i);

		if (slot->departed_seq < min_seq) {
			min_seq = slot->departed_seq;
		}
	}

	while (departed->size > 0) {
		as_metrics_departed* entry = as_vector_get(departed, 0);

		if (entry->seq > min_seq) {
			break;
		}

		as_metrics_node_snapshot_destroy(entry->snap);
		as_vector_remove(departed, 0);
	}
}

// Calls each exporter with snap. Reads no cluster state, so a periodic export runs
// this without cluster->metrics_lock. See as_metrics_runtime_notify(). seqs and
// export_seq come from as_metrics_export_prepare().
static void
as_metrics_export_slots(
	as_vector* slots, as_metrics_snapshot* snap, const uint64_t* seqs, uint64_t export_seq,
	bool final_client_owned_export
	)
{
	// Each exporter gets the departed entries it has not exported, so an exporter
	// that fails or is suspended still gets a departed node's final sample later.
	as_metrics_node_snapshot** all = snap->nodes_departed;
	uint32_t all_count = snap->nodes_departed_count;
	as_metrics_node_snapshot** subset = NULL;

	if (all_count > 0) {
		subset = cf_malloc(sizeof(as_metrics_node_snapshot*) * all_count);
	}

	for (uint32_t i = 0; i < slots->size; i++) {
		as_metrics_exporter_slot* slot = as_vector_get(slots, i);

		// The final export on disable goes only to the client-owned file exporter,
		// even when it is suspended, so the log ends with a final cluster line.
		// Exporters the application added are not called once metrics are disabled.
		if (final_client_owned_export && !slot->owned) {
			continue;
		}

		if (!final_client_owned_export && slot->suspend_remaining > 0) {
			slot->suspend_remaining--;
			continue;
		}

		as_error err;
		as_error_reset(&err);
		as_status status = AEROSPIKE_ERR_CLIENT;

		as_metrics_snapshot_set_departed(seqs, slot->departed_seq, all, all_count, subset, snap);

		if (slot->exporter && slot->exporter->export_fn) {
			uint64_t begin = cf_getms();
			status = slot->exporter->export_fn(slot->exporter, &err, snap);
			uint64_t elapsed = cf_getms() - begin;

			if (status == AEROSPIKE_OK && !slot->owned && elapsed > AS_METRICS_EXPORTER_TIMEOUT_MS) {
				status = AEROSPIKE_ERR_TIMEOUT;
				as_error_update(&err, status, "Metrics export took %" PRIu64 " ms", elapsed);
			}
		}
		else {
			as_error_set_message(&err, AEROSPIKE_ERR_CLIENT, "Metrics exporter is missing an export function");
		}

		if (status != AEROSPIKE_OK) {
			as_log_warn("Metrics exporter error: %s %s", as_error_string(status), err.message);

			if (slot->suspended) {
				// A failed retry keeps the exporter suspended until the next retry.
				slot->suspend_remaining = AS_METRICS_EXPORTER_RETRY_INTERVAL - 1;
				continue;
			}

			slot->consecutive_failures++;

			if (slot->consecutive_failures >= AS_METRICS_EXPORTER_MAX_FAILURES) {
				slot->suspended = true;
				slot->suspend_remaining = AS_METRICS_EXPORTER_RETRY_INTERVAL - 1;
				slot->consecutive_failures = 0;
				as_log_warn("Metrics exporter suspended after %u consecutive failures. Retry every %u exports",
					AS_METRICS_EXPORTER_MAX_FAILURES, AS_METRICS_EXPORTER_RETRY_INTERVAL);
			}
		}
		else {
			if (slot->suspended) {
				as_log_info("Metrics exporter resumed");
			}
			slot->consecutive_failures = 0;
			slot->suspend_remaining = 0;
			slot->suspended = false;
			slot->departed_seq = export_seq;
		}
	}

	snap->nodes_departed = all;
	snap->nodes_departed_count = all_count;
	cf_free(subset);
}

static bool
as_metrics_runtime_has_owned_exporter(as_metrics_runtime* rt)
{
	if (!rt->slots) {
		return false;
	}

	for (uint32_t i = 0; i < rt->slots->size; i++) {
		as_metrics_exporter_slot* slot = as_vector_get(rt->slots, i);

		if (slot->owned) {
			return true;
		}
	}
	return false;
}

static bool
as_metrics_runtime_has_file_exporter(as_metrics_runtime* rt)
{
	if (!rt->slots) {
		return false;
	}

	for (uint32_t i = 0; i < rt->slots->size; i++) {
		as_metrics_exporter_slot* slot = as_vector_get(rt->slots, i);

		if (as_metrics_exporter_is_file(slot->exporter)) {
			return true;
		}
	}
	return false;
}

// Builds the snapshot every exporter gets. seqs receives the seq of each
// snap->nodes_departed entry and export_seq as_cluster.metrics_departed_seq, so
// the exporters need no cluster state. Caller holds cluster->metrics_lock.
static as_status
as_metrics_export_prepare(
	as_error* err, as_cluster* cluster, as_metrics_runtime* rt, as_metrics_snapshot** snap,
	uint64_t** seqs, uint64_t* export_seq
	)
{
	as_status status = as_metrics_snapshot_create(err, cluster, rt->labels, rt->cpu, snap);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	as_metrics_snapshot_clone_nodes_departed(cluster, *snap);
	*seqs = as_metrics_departed_seqs(cluster);
	*export_seq = cluster->metrics_departed_seq;
	return AEROSPIKE_OK;
}

// Removes the departed entries every exporter has exported and frees what
// as_metrics_export_prepare() returned. Caller holds cluster->metrics_lock.
static void
as_metrics_export_finish(
	as_cluster* cluster, as_metrics_runtime* rt, as_metrics_snapshot* snap, uint64_t* seqs
	)
{
	as_metrics_departed_drain(cluster, rt);
	as_metrics_snapshot_destroy(snap);
	cf_free(seqs);
}

// Exports one snapshot with cluster->metrics_lock held throughout.
static as_status
as_metrics_runtime_export(
	as_cluster* cluster, as_metrics_runtime* rt, bool final_client_owned_export, as_error* err
	)
{
	as_metrics_snapshot* snap = NULL;
	uint64_t* seqs = NULL;
	uint64_t export_seq = 0;
	as_status status = as_metrics_export_prepare(err, cluster, rt, &snap, &seqs, &export_seq);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	as_metrics_export_slots(rt->slots, snap, seqs, export_seq, final_client_owned_export);
	as_metrics_export_finish(cluster, rt, snap, seqs);
	return AEROSPIKE_OK;
}

static void
as_metrics_runtime_notify(as_cluster* cluster)
{
	pthread_mutex_lock(&cluster->metrics_lock);

	as_metrics_runtime* rt = cluster->metrics_runtime;

	// Disable clears thread_running before it joins this thread. Skip that interval
	// so the final export is the one written while metrics are still enabled.
	if (!cluster->metrics_enabled || !rt || !rt->thread_running) {
		pthread_mutex_unlock(&cluster->metrics_lock);
		return;
	}

	as_error err;

	if (rt->slots->size > 0) {
		as_metrics_snapshot* snap = NULL;
		uint64_t* seqs = NULL;
		uint64_t export_seq = 0;
		as_status status = as_metrics_export_prepare(&err, cluster, rt, &snap, &seqs, &export_seq);

		if (status == AEROSPIKE_OK) {
			// Tend takes metrics_lock, so the exporters run without it and a slow
			// exporter cannot stall tend. Only this thread uses rt->slots while it
			// runs, and disable joins this thread before it frees rt.
			pthread_mutex_unlock(&cluster->metrics_lock);
			as_metrics_export_slots(rt->slots, snap, seqs, export_seq, false);
			pthread_mutex_lock(&cluster->metrics_lock);
			as_metrics_export_finish(cluster, rt, snap, seqs);
		}
		else {
			as_log_warn("Metrics error: %s %s", as_error_string(status), err.message);
		}
	}

	if (cluster->metrics_listeners.snapshot_listener) {
		as_error_reset(&err);
		as_status status = cluster->metrics_listeners.snapshot_listener(
			&err, cluster, cluster->metrics_listeners.udata);

		if (status != AEROSPIKE_OK) {
			as_log_warn("Metrics error: %s %s", as_error_string(status), err.message);
		}
	}
	pthread_mutex_unlock(&cluster->metrics_lock);
}

static void*
as_metrics_thread(void* udata)
{
	as_metrics_runtime* rt = udata;
	as_cluster* cluster = rt->cluster;
	as_thread_set_name("metrics");

	pthread_mutex_lock(&rt->lock);

	while (rt->thread_running) {
		uint64_t interval_ms = cluster->metrics_interval;

		if (interval_ms == 0) {
			interval_ms = 30000;
		}

		if (interval_ms > INT_MAX) {
			interval_ms = INT_MAX;
		}

		struct timespec delta;
		struct timespec abstime;
		cf_clock_set_timespec_ms((int)interval_ms, &delta);
		cf_clock_current_add(&delta, &abstime);

		int rc = pthread_cond_timedwait(&rt->cond, &rt->lock, &abstime);

		if (!rt->thread_running) {
			break;
		}

		if (rc == ETIMEDOUT) {
			pthread_mutex_unlock(&rt->lock);
			as_metrics_runtime_notify(cluster);
			pthread_mutex_lock(&rt->lock);
		}
	}

	pthread_mutex_unlock(&rt->lock);
	return NULL;
}

static void
as_metrics_runtime_free(as_metrics_runtime* rt)
{
	if (!rt) {
		return;
	}

	if (rt->slots) {
		for (uint32_t i = 0; i < rt->slots->size; i++) {
			as_metrics_exporter_slot* slot = as_vector_get(rt->slots, i);

			if (slot->owned && slot->exporter) {
				as_metrics_file_exporter_destroy(slot->exporter);
			}
		}
		as_vector_destroy(rt->slots);
	}

	as_metrics_labels_destroy(rt->labels);
	as_metrics_cpu_state_destroy(rt->cpu);
	pthread_cond_destroy(&rt->cond);
	pthread_mutex_destroy(&rt->lock);
	cf_free(rt);
}

// Append an application exporter slot for each exporter in exporters, a vector of
// as_metrics_exporter*, that rt does not already call.
static void
as_metrics_runtime_add_slots(as_metrics_runtime* rt, as_vector* exporters)
{
	if (!exporters) {
		return;
	}

	for (uint32_t i = 0; i < exporters->size; i++) {
		as_metrics_exporter* exporter = as_vector_get_ptr(exporters, i);
		bool found = false;

		for (uint32_t j = 0; j < rt->slots->size; j++) {
			as_metrics_exporter_slot* slot = as_vector_get(rt->slots, j);

			if (slot->exporter == exporter) {
				found = true;
				break;
			}
		}

		if (found) {
			continue;
		}

		as_metrics_exporter_slot slot;
		memset(&slot, 0, sizeof(slot));
		slot.exporter = exporter;
		slot.owned = false;
		as_vector_append(rt->slots, &slot);
	}
}

static bool
as_metrics_listeners_defined(const as_metrics_listeners* listeners)
{
	return listeners->enable_listener && listeners->snapshot_listener &&
		listeners->node_close_listener && listeners->disable_listener && listeners->udata;
}

static void
as_metrics_add_api(as_cluster* cluster, uint64_t* counter)
{
	if (cluster->metrics_enabled && cluster->metrics_usage_enabled) {
		as_incr_uint64(counter);
	}
}

void
as_metrics_add_api_blocking(aerospike* as)
{
	as_cluster* cluster = as ? as->cluster : NULL;

	if (cluster) {
		as_metrics_add_api(cluster, &cluster->metrics_api_blocking);
	}
}

void
as_metrics_add_api_deferred(aerospike* as)
{
	as_cluster* cluster = as ? as->cluster : NULL;

	if (cluster) {
		as_metrics_add_api(cluster, &cluster->metrics_api_deferred);
	}
}

void
as_metrics_add_api_background(aerospike* as)
{
	as_cluster* cluster = as ? as->cluster : NULL;

	if (cluster) {
		as_metrics_add_api(cluster, &cluster->metrics_api_background);
	}
}

bool
as_metrics_export_interval_to_ms(const char* interval, uint64_t* ms)
{
	if (!interval || interval[0] == '\0') {
		*ms = 0;
		return true;
	}

	errno = 0;
	char* end = NULL;
	unsigned long long magnitude = strtoull(interval, &end, 10);

	if (end == interval || errno != 0) {
		return false;
	}

	uint64_t scale;

	if (*end == '\0' || strcmp(end, "s") == 0) {
		scale = 1000;
	}
	else if (strcmp(end, "ms") == 0) {
		scale = 1;
	}
	else if (strcmp(end, "m") == 0) {
		scale = 60000;
	}
	else if (strcmp(end, "h") == 0) {
		scale = 3600000;
	}
	else {
		return false;
	}

	if (magnitude == 0 || magnitude > UINT64_MAX / scale) {
		return false;
	}

	*ms = magnitude * scale;
	return true;
}

// Bucket limits are 1, then powers of 2 up to 2^((latency_columns - 2) * latency_shift),
// which must fit in uint64_t, so the exponent is at most 63. See
// as_metrics_policy.latency_columns.
static bool
as_metrics_latency_layout_valid(const as_metrics_policy* policy)
{
	uint32_t columns = policy->latency_columns;
	uint32_t shift = policy->latency_shift;

	if (columns == 0 || shift == 0 || shift > 63) {
		return false;
	}
	return columns <= 2 + 63 / shift;
}

as_status
as_metrics_runtime_enable(
	as_error* err, as_cluster* cluster, const as_metrics_policy* policy,
	bool final_client_owned_export
	)
{
	bool custom_listener = policy->metrics_listeners.enable_listener != NULL;

	if (custom_listener && !as_metrics_listeners_defined(&policy->metrics_listeners)) {
		return as_error_set_message(err, AEROSPIKE_ERR_PARAM, "All metrics listeners and udata must be defined");
	}

	uint64_t interval_ms = 0;

	if (!as_metrics_export_interval_to_ms(policy->export_interval, &interval_ms)) {
		return as_error_set_message(err, AEROSPIKE_ERR_PARAM, "Invalid metrics export_interval");
	}

	if (policy->sampler_range < 1 || policy->sampler_threshold > policy->sampler_range) {
		return as_error_set_message(err, AEROSPIKE_ERR_PARAM,
			"Invalid metrics sampler: range must be >= 1 and threshold must be <= range");
	}

	if (!as_metrics_latency_layout_valid(policy)) {
		return as_error_set_message(err, AEROSPIKE_ERR_PARAM,
			"Invalid metrics latency layout: latency_shift must be 1 to 63, and latency_columns "
			"1 to 2 + 63 / latency_shift");
	}

	uint32_t tend_ms = cluster->tend_interval;

	// An empty export_interval leaves interval_ms at 0. Fall back to the
	// deprecated policy->interval, which counts tend intervals.
	if (interval_ms == 0) {
		if (policy->interval == 0 || tend_ms == 0) {
			interval_ms = 30000;
		}
		else {
			interval_ms = (uint64_t)policy->interval * tend_ms;
		}
	}

	// Counters restart on the off-to-on edge only. See as_metrics_counters_reset().
	bool turning_on = !cluster->metrics_enabled;

	if (cluster->metrics_enabled || cluster->metrics_runtime) {
		as_status status = as_metrics_runtime_disable(err, cluster, final_client_owned_export);

		if (status != AEROSPIKE_OK) {
			as_log_warn("Metrics disable error: %s %s", as_error_string(status), err->message);
			as_error_reset(err);
		}
	}

	cluster->metrics_interval = interval_ms;
	cluster->metrics_latency_columns = policy->latency_columns;
	cluster->metrics_latency_shift = policy->latency_shift;
	cluster->metrics_latency_unit = policy->latency_unit;
	cluster->metrics_operational_enabled = policy->operational_enabled;
	cluster->metrics_usage_enabled = policy->usage_enabled;
	as_store_uint32(&cluster->metrics_sampler_range, policy->sampler_range);
	as_store_uint32(&cluster->metrics_sampler_threshold, policy->sampler_threshold);
	cluster->metrics_listeners = policy->metrics_listeners;

	as_metrics_runtime* rt = cf_calloc(1, sizeof(as_metrics_runtime));
	rt->cluster = cluster;
	rt->slots = as_vector_create(sizeof(as_metrics_exporter_slot), 2);
	rt->labels = as_metrics_labels_copy(policy->labels);
	rt->cpu = as_metrics_cpu_state_create();
	pthread_mutex_init(&rt->lock, NULL);
	pthread_cond_init(&rt->cond, NULL);

	if (as_metrics_calls_exporters(cluster->as)) {
		as_metrics_runtime_add_slots(rt, policy->exporters);
		as_metrics_runtime_add_slots(rt, cluster->metrics_exporters);
	}

	// An added file exporter already writes the log, usually to this report_dir.
	if (as_metrics_uses_file_writer(cluster->as, policy) && !custom_listener &&
		!as_metrics_runtime_has_file_exporter(rt)) {
		as_metrics_exporter* file_exporter = NULL;
		as_status status = as_metrics_file_exporter_create(err, policy, &file_exporter);

		if (status != AEROSPIKE_OK) {
			as_metrics_runtime_free(rt);
			return status;
		}

		as_metrics_exporter_slot slot;
		memset(&slot, 0, sizeof(slot));
		slot.exporter = file_exporter;
		slot.owned = true;
		as_vector_append(rt->slots, &slot);
	}

	cluster->metrics_runtime = rt;

	as_nodes* nodes = as_nodes_reserve(cluster);

	for (uint32_t i = 0; i < nodes->size; i++) {
		as_node_enable_metrics(nodes->array[i], policy);
	}
	as_nodes_release(nodes);

	if (turning_on) {
		as_metrics_counters_reset(cluster);
	}
	as_cluster_enable_command_latency(cluster, policy);

	if (custom_listener) {
		as_status status = cluster->metrics_listeners.enable_listener(err, cluster->metrics_listeners.udata);

		if (status != AEROSPIKE_OK) {
			as_cluster_disable_command_latency(cluster);
			as_metrics_runtime_free(rt);
			cluster->metrics_runtime = NULL;
			memset(&cluster->metrics_listeners, 0, sizeof(cluster->metrics_listeners));
			return status;
		}
	}

	cluster->metrics_file_writer = as_metrics_runtime_has_file_exporter(rt) ||
		cluster->metrics_listeners.snapshot_listener == as_metrics_writer_snapshot;
	cluster->metrics_enabled = true;

	// The header(2) file has no latency unit, so shippers read its buckets as milliseconds.
	if (cluster->metrics_file_writer && policy->latency_unit != AS_METRICS_LATENCY_MILLISECONDS) {
		as_log_warn("Metrics latency_unit is not milliseconds. The metrics log file does not "
			"record the unit, so readers that expect milliseconds misread its latency buckets");
	}

	if (rt->slots->size > 0 || cluster->metrics_listeners.snapshot_listener) {
		pthread_mutex_lock(&rt->lock);

		if (pthread_create(&rt->thread, NULL, as_metrics_thread, rt) != 0) {
			pthread_mutex_unlock(&rt->lock);
			cluster->metrics_enabled = false;
			cluster->metrics_file_writer = false;
			as_cluster_disable_command_latency(cluster);
			as_status status = as_error_update(err, AEROSPIKE_ERR_CLIENT,
				"Failed to create metrics thread: %s", strerror(errno));

			if (cluster->metrics_listeners.disable_listener) {
				as_error listener_err;
				cluster->metrics_listeners.disable_listener(
					&listener_err, cluster, cluster->metrics_listeners.udata);
			}
			as_metrics_runtime_free(rt);
			cluster->metrics_runtime = NULL;
			memset(&cluster->metrics_listeners, 0, sizeof(cluster->metrics_listeners));
			return status;
		}

		// Hold the lock until the flag is set so the new thread cannot observe it false and exit.
		rt->thread_running = true;
		pthread_mutex_unlock(&rt->lock);
	}

	return AEROSPIKE_OK;
}

as_status
as_metrics_runtime_disable(
	as_error* err, as_cluster* cluster, bool final_client_owned_export
	)
{
	as_metrics_runtime* rt = cluster->metrics_runtime;
	bool was_enabled = cluster->metrics_enabled;

	if (rt && rt->thread_running) {
		pthread_mutex_lock(&rt->lock);
		rt->thread_running = false;
		pthread_cond_signal(&rt->cond);
		pthread_mutex_unlock(&rt->lock);

		pthread_mutex_unlock(&cluster->metrics_lock);
		pthread_join(rt->thread, NULL);
		pthread_mutex_lock(&cluster->metrics_lock);
	}

	as_error_reset(err);
	as_status status = AEROSPIKE_OK;
	as_error export_err;
	as_error_reset(&export_err);

	// Only the client-owned file exporter gets a final export. See
	// as_metrics_export_slots().
	if (final_client_owned_export && rt && as_metrics_runtime_has_owned_exporter(rt)) {
		status = as_metrics_runtime_export(cluster, rt, true, &export_err);
	}

	if (was_enabled && cluster->metrics_listeners.disable_listener) {
		as_error listener_err;
		as_error_reset(&listener_err);
		as_status listener_status = cluster->metrics_listeners.disable_listener(
			&listener_err, cluster, cluster->metrics_listeners.udata);

		if (status == AEROSPIKE_OK) {
			status = listener_status;
			export_err = listener_err;
		}
	}

	if (status != AEROSPIKE_OK) {
		*err = export_err;
	}

	cluster->metrics_enabled = false;
	cluster->metrics_file_writer = false;

	if (rt) {
		// Keep the labels for on-demand snapshots. See aerospike_get_metrics_snapshot().
		as_metrics_labels_destroy(cluster->metrics_labels);
		cluster->metrics_labels = rt->labels;
		cluster->metrics_labels_set = true;
		rt->labels = NULL;

		as_metrics_runtime_free(rt);
		cluster->metrics_runtime = NULL;
	}
	memset(&cluster->metrics_listeners, 0, sizeof(cluster->metrics_listeners));
	return status;
}

as_status
as_metrics_runtime_node_close(as_error* err, as_cluster* cluster, as_node* node)
{
	as_metrics_departed_add(cluster, node);

	if (cluster->metrics_listeners.node_close_listener) {
		return cluster->metrics_listeners.node_close_listener(
			err, node, cluster->metrics_listeners.udata);
	}
	return AEROSPIKE_OK;
}
