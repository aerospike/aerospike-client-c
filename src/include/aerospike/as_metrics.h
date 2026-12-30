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
#include <aerospike/as_latency.h>
#include <aerospike/as_vector.h>

#ifdef __cplusplus
extern "C" {
#endif

//---------------------------------
// Types
//---------------------------------

struct as_node_s;
struct as_cluster_s;
struct aerospike_s;

/**
 * @deprecated
 * Callbacks for the four-callback metrics listener. Prefer as_metrics_exporter.
 * The listener remains until a future major release.
 */
typedef as_status(*as_metrics_enable_listener)(as_error* err, void* udata);

/**
 * @deprecated
 * See as_metrics_enable_listener.
 */
typedef as_status(*as_metrics_snapshot_listener)(as_error* err, struct as_cluster_s* cluster, void* udata);

/**
 * @deprecated
 * See as_metrics_enable_listener.
 */
typedef as_status(*as_metrics_node_close_listener)(as_error* err, struct as_node_s* node, void* udata);

/**
 * @deprecated
 * See as_metrics_enable_listener.
 */
typedef as_status(*as_metrics_disable_listener)(as_error* err, struct as_cluster_s* cluster, void* udata);

/**
 * @deprecated
 * Metrics listener callbacks. Prefer registering an as_metrics_exporter.
 * Retained until a future major release. Exporters do not receive these callbacks.
 */
typedef struct as_metrics_listeners_s {
	/**
	 * Periodic extended metrics has been enabled for the given cluster.
	 */
	as_metrics_enable_listener enable_listener;

	/**
	 * A metrics snapshot has been requested for the given cluster.
	 */
	as_metrics_snapshot_listener snapshot_listener;

	/**
	 * A node is being dropped from the cluster.
	 */
	as_metrics_node_close_listener node_close_listener;

	/**
	 * Periodic extended metrics has been disabled for the given cluster.
	 */
	as_metrics_disable_listener disable_listener;

	/**
	 * User defined data.
	 */
	void* udata;
} as_metrics_listeners;

/**
 * Metrics label that is applied when exporting metrics.
 */
typedef struct {
	char* name;
	char* value;
} as_metrics_label;

struct as_metrics_exporter_s;

/**
 * Connection counts copied into a metrics snapshot.
 * `recovered` and `aborted` are legacy extensions of this client.
 */
typedef struct as_metrics_conn_snapshot_s {
	uint32_t in_use;
	uint32_t in_pool;
	uint32_t opened;
	uint32_t closed;
	uint32_t recovered;
	uint32_t aborted;
} as_metrics_conn_snapshot;

/**
 * One latency histogram copied into a metrics snapshot.
 * Bucket totals are cumulative since metrics were enabled.
 */
typedef struct as_metrics_latency_snapshot_s {
	/**
	 * AS_LATENCY_TYPE_* value.
	 */
	uint8_t type;

	uint8_t bucket_count;

	/**
	 * Heap copy of bucket totals. Owned by the snapshot.
	 */
	uint64_t* buckets;

	/**
	 * Sum of all recorded samples, in the histogram unit. See
	 * as_metrics_snapshot.latency_unit.
	 */
	uint64_t sum;

	/**
	 * Number of recorded samples. Equal to the sum of the bucket totals.
	 */
	uint64_t count;

	/**
	 * Smallest recorded sample, in the histogram unit. Zero when count is zero.
	 */
	uint64_t min;

	/**
	 * Largest recorded sample, in the histogram unit. Zero when count is zero.
	 */
	uint64_t max;
} as_metrics_latency_snapshot;

/**
 * Per-namespace counters and histograms copied into a metrics snapshot.
 * Present only when operational metrics are enabled, and only for a namespace
 * that recorded a sample, bytes or a failed attempt on the node since metrics
 * were turned on. Fields with nothing recorded are zero.
 * Each failed attempt of a sampled command increments one of errors,
 * client_timeouts, server_timeouts, key_busy, record_too_big, or
 * device_overload, including an attempt that a later retry recovers. These are
 * not `as_node_stats.error_count`, `timeout_count`, or `key_busy_count`, which
 * count failed attempts of every command without the split. See as_node_stats.
 */
typedef struct as_metrics_namespace_snapshot_s {
	/**
	 * Namespace name. Same string as `as_ns_metrics.ns`.
	 */
	char* name;

	/**
	 * Command errors for this namespace since metrics were turned on.
	 * Counted on each failed attempt of a sampled command. A node connection pool
	 * that refuses a command at its connection limit counts once per command,
	 * however many times it refuses it. A connection opened for a command that is
	 * refused or fails TLS or auth counts here and in
	 * as_metrics_node_snapshot.conn_open_failures. A command refused because the
	 * node reached as_config.max_error_rate counts here too.
	 * Remainder after the split counters below. Timeouts, key busy, record too big,
	 * and device overload are not included.
	 * Not `as_ns_metrics.error_count`. See as_node_stats.error_count.
	 */
	uint64_t errors;

	/**
	 * Client timeouts (connect, socket, or total) since metrics were turned on.
	 * Counted on each client timeout attempt of a sampled command. A connect
	 * timeout also counts in as_metrics_node_snapshot.conn_open_failures.
	 * Not included in errors or server_timeouts.
	 */
	uint64_t client_timeouts;

	/**
	 * Server timeouts since metrics were turned on.
	 * Counted on each server timeout attempt of a sampled command.
	 * Not included in errors or client_timeouts.
	 */
	uint64_t server_timeouts;

	/**
	 * Key busy errors for this namespace since metrics were turned on.
	 * Counted on each key busy attempt of a sampled command.
	 * Not included in errors.
	 * Not `as_ns_metrics.key_busy_count`. See as_node_stats.key_busy_count.
	 */
	uint64_t key_busy;

	/**
	 * Record too big errors since metrics were turned on.
	 * Counted on each record too big attempt of a sampled command.
	 * Not included in errors.
	 */
	uint64_t record_too_big;

	/**
	 * Device overload errors since metrics were turned on.
	 * Counted on each device overload attempt of a sampled command.
	 * Not included in errors.
	 */
	uint64_t device_overload;

	/**
	 * Bytes received from the server for this namespace by sampled commands.
	 * Added only when the RPC or batch sub-batch succeeds. A failed attempt adds
	 * no bytes. A query or scan adds its bytes once when that node RPC completes.
	 * A batch sub-batch with keys from several namespaces splits all of its bytes,
	 * including headers that belong to no key, between them in proportion to the
	 * bytes of their rows, so the namespaces add up to the bytes sent and received.
	 * A sub-batch response with no rows adds its bytes to the empty namespace.
	 * Same counter as `as_ns_metrics.bytes_in`.
	 */
	uint64_t bytes_in;

	/**
	 * Bytes sent to the server for this namespace by sampled commands.
	 * Same rules as bytes_in. Same counter as `as_ns_metrics.bytes_out`.
	 */
	uint64_t bytes_out;

	/**
	 * Namespace latency histograms, one entry per `AS_LATENCY_TYPE_*`.
	 * Read, write, batch, and query buckets record one sample per successful
	 * RPC, only when operational metrics are on and the command was sampled.
	 * The sample starts at the first attempt on the node that succeeded, so it
	 * includes retries on that node. A retry on another node starts a new sample.
	 * A batch sub-batch with keys from several namespaces records one sample,
	 * with the same duration, in each of them.
	 * latencies[AS_LATENCY_TYPE_CONN] is deprecated and not recorded.
	 * See AS_LATENCY_TYPE_CONN. Connection-open latency is per node in
	 * as_metrics_node_snapshot.conn_latency.
	 * Same rules as as_ns_metrics.latency.
	 * v3 command latency is `as_metrics_snapshot.command_latencies`.
	 */
	as_metrics_latency_snapshot latencies[AS_LATENCY_TYPE_MAX];
} as_metrics_namespace_snapshot;

/**
 * Per-node metrics copied into a metrics snapshot.
 * Sync and async pools are both reported. This client keeps separate async pools.
 *
 * `as_node_stats` fields land here as follows:
 *   node           -> name, address, port
 *   sync           -> sync
 *   async          -> async
 *   error_count, timeout_count, and key_busy_count are not copied here.
 *   Those as_node_stats totals count failed attempts of every command.
 *   namespaces[] has the sampled per-attempt split. See as_metrics_namespace_snapshot.
 *   See as_node_stats.
 * `as_node_stats.pipeline` has no snapshot field.
 */
typedef struct as_metrics_node_snapshot_s {
	/**
	 * Node name. Replaces the live `as_node*` in `as_node_stats.node`.
	 */
	char* name;

	/**
	 * Short node address. Replaces the live `as_node*` in `as_node_stats.node`.
	 */
	char* address;

	/**
	 * Node service port. Replaces the live `as_node*` in `as_node_stats.node`.
	 */
	uint16_t port;

	/**
	 * Synchronous connection pool. Same series as `as_node_stats.sync`
	 * and `as_conn_stats`: `in_use`, `in_pool`, `opened`, `closed`,
	 * `recovered`, and `aborted`.
	 */
	as_metrics_conn_snapshot sync;

	/**
	 * Asynchronous connection pool. Same series as `as_node_stats.async`.
	 * Legacy extension. This client keeps async pools separate from sync.
	 */
	as_metrics_conn_snapshot async;

	/**
	 * Failed attempts to open a connection, including timeouts and TLS and auth
	 * failures. Cumulative and not sampler-gated.
	 * Zero unless operational metrics are enabled.
	 */
	uint32_t conn_open_failures;

	/**
	 * Failed TLS handshakes. Also included in conn_open_failures.
	 * Cumulative and not sampler-gated.
	 * Zero unless operational metrics are enabled.
	 */
	uint32_t conn_tls_handshake_failures;

	/**
	 * Failed authentications. Also included in conn_open_failures.
	 * Cumulative and not sampler-gated.
	 * Zero unless operational metrics are enabled.
	 */
	uint32_t conn_auth_failures;

	/**
	 * Per-namespace counters and latency histograms.
	 * Empty unless operational metrics are enabled.
	 * See `as_metrics_namespace_snapshot`.
	 */
	as_metrics_namespace_snapshot* namespaces;

	/**
	 * Number of `namespaces` entries.
	 */
	uint32_t namespace_count;

	/**
	 * Successful connection-open latency for this node.
	 * Recorded when operational metrics are enabled. Not sampler-gated.
	 * The type is AS_LATENCY_TYPE_CONN. See as_node.conn_latency.
	 * The learn-metrics file writes this series as the conn entry of each
	 * namespace on the node. See as_metrics_file_exporter.
	 */
	as_metrics_latency_snapshot conn_latency;
} as_metrics_node_snapshot;

/**
 * Event-loop gauges. Legacy extension. Empty when async event loops are not in use.
 */
typedef struct as_metrics_event_loop_snapshot_s {
	int process_size;
	uint32_t queue_size;
} as_metrics_event_loop_snapshot;

/**
 * Point-in-time metrics snapshot passed to each exporter.
 * Valid only for the duration of the export call. Copy fields that must be retained.
 * Counters and histogram buckets are cumulative since metrics were last turned on: each
 * off-to-on edge restarts them from zero. A policy change while metrics are on, an
 * export, and an on-demand read do not. Gauges, such as connections in use, queue
 * sizes, CPU and memory, are read when the snapshot is created, so they show the value
 * at that moment rather than a total.
 *
 * Enabling metrics does not turn on usage metrics. Set `as_metrics_policy.usage_enabled`
 * for that block. See `as_metrics_policy.operational_enabled` for when operational
 * metrics are on.
 * The metrics file header uses camelCase field names. See as_metrics_file_exporter
 * for the fields that the file does not write.
 *
 * `as_cluster_stats` fields land here as follows:
 *   recover_queue_size -> recover_queue_size
 *   retry_count        -> retry_count
 *   nodes              -> nodes
 *   nodes_size         -> nodes_count
 *   event_loops        -> event_loops
 *   event_loops_size   -> event_loop_count
 * `as_cluster_stats.thread_pool_queued_tasks` has no snapshot field.
 * On each node, `as_node_stats.sync` and `async` are `nodes[i].sync` and
 * `nodes[i].async`. `as_node_stats.pipeline` has no snapshot field.
 * `as_node_stats.error_count`, `timeout_count`, and `key_busy_count` are not
 * these namespace snapshot counters. The node stats count failed attempts of
 * every command, without the sampler or the split. See as_node_stats.
 */
typedef struct as_metrics_snapshot_s {
	/**
	 * UTC timestamp in ISO-8601 format, "YYYY-MM-DDTHH:MM:SSZ". The learn-metrics
	 * log keeps local time.
	 */
	char timestamp[128];

	/**
	 * True when periodic metrics were enabled while this snapshot was built.
	 */
	bool metrics_enabled;

	/**
	 * True when latency, namespace error and byte counters, CPU, and memory
	 * in this snapshot were collected.
	 */
	bool operational_metrics_enabled;

	/**
	 * True when feature.api usage counters in this snapshot were collected.
	 * The learn-metrics file does not write them. See as_metrics_file_exporter.
	 * OpenTelemetry names for those
	 * fields are aerospike_client_feature_api_blocking,
	 * aerospike_client_feature_api_deferred, and
	 * aerospike_client_feature_api_background. Emit those instruments only
	 * while this is true.
	 */
	bool usage_metrics_enabled;

	/**
	 * Cluster name. as_config.cluster_name when set, otherwise the server's
	 * cluster-name. Empty string when neither is known. With as_config.use_shm, a
	 * process learns the server's name only when it validates a node while tending
	 * the cluster. Other processes copy nodes from shared memory, which does not
	 * hold the name. Set as_config.cluster_name to report it from every process.
	 */
	char* cluster_name;

	/**
	 * Client language name, such as "c" or "python".
	 */
	char* client_type;

	/**
	 * Client version string.
	 */
	char* client_version;

	/**
	 * Application identifier. as_config.app_id when set, otherwise the
	 * authenticated user name, otherwise "not-set".
	 */
	char* app_id;

	/**
	 * Static name/value labels from the metrics policy.
	 */
	as_metrics_label* labels;

	/**
	 * Number of `labels` entries.
	 */
	uint32_t label_count;

	/**
	 * Sync sockets currently in timeout recovery.
	 * Same counter as `as_cluster_stats.recover_queue_size`.
	 */
	uint32_t recover_queue_size;

	/**
	 * Seed and peer validation failures, one per failed attempt. A host that keeps
	 * failing adds one each tend. Counts since metrics were turned on.
	 */
	uint32_t invalid_node_count;

	/**
	 * Pre-node connect failures, including TLS and auth. Cumulative.
	 * Zero unless operational metrics are enabled.
	 */
	uint32_t validation_open_failures;

	/**
	 * Pre-node TLS handshake failures. Also included in validation_open_failures.
	 * Cumulative. Zero unless operational metrics are enabled.
	 */
	uint32_t validation_tls_handshake_failures;

	/**
	 * Pre-node authentication failures. Also included in validation_open_failures.
	 * Cumulative. Zero unless operational metrics are enabled.
	 */
	uint32_t validation_auth_failures;

	/**
	 * Commands that timed out in the delay queue.
	 */
	uint64_t delay_queue_timeout_count;

	/**
	 * User calls chosen by the operational sampler. Increments only while
	 * operational metrics are enabled.
	 */
	uint64_t command_count;

	/**
	 * Retries of sampled commands. There can be multiple retries for one command.
	 * Increments only while operational metrics are enabled. Counts from the same
	 * counter as `as_cluster_stats.retry_count`, which does not restart.
	 */
	uint64_t retry_count;

	/**
	 * feature.api.blocking. Public synchronous API calls. Cumulative.
	 * Increments only while metrics and usage are enabled.
	 */
	uint64_t api_blocking;

	/**
	 * feature.api.deferred. Public asynchronous API calls. Cumulative.
	 * Increments only while metrics and usage are enabled.
	 */
	uint64_t api_deferred;

	/**
	 * feature.api.background. Public scan and query background API calls.
	 * Cumulative. Increments only while metrics and usage are enabled.
	 */
	uint64_t api_background;

	/**
	 * Process CPU percent, written to the learn-metrics log.
	 * Zero unless operational metrics are enabled.
	 */
	uint32_t cpu;

	/**
	 * Process resident set size in bytes, written to the learn-metrics log.
	 * This is the memory the process is using. Stored as uint64_t because this
	 * client is 64-bit only and RSS can exceed 4 GB.
	 * Zero unless operational metrics are enabled.
	 */
	uint64_t mem;

	/**
	 * Async event-loop gauges. Same series as `as_cluster_stats.event_loops`:
	 * `process_size` and `queue_size` from `as_event_loop_stats`.
	 * Empty when async event loops are not in use.
	 */
	as_metrics_event_loop_snapshot* event_loops;

	/**
	 * Number of `event_loops` entries.
	 * Same value as `as_cluster_stats.event_loops_size`.
	 */
	uint32_t event_loop_count;

	/**
	 * Nodes still in the cluster. Same membership as `as_cluster_stats.nodes`.
	 * Each entry is an `as_metrics_node_snapshot` built from selected
	 * `as_node_stats` fields. See that struct for which fields are included.
	 */
	as_metrics_node_snapshot** nodes;

	/**
	 * Number of `nodes` entries.
	 * Same value as `as_cluster_stats.nodes_size`.
	 */
	uint32_t nodes_count;

	/**
	 * Final samples for nodes that left, one entry per node name. Each exporter
	 * receives an entry until one of its exports succeeds, so an exporter that
	 * fails or is suspended still gets the final sample later. An entry is
	 * removed after every exporter has exported it. On-demand snapshots include
	 * every entry that is kept and do not remove any. Entries are kept when no
	 * exporter is installed.
	 * A node that rejoins before that export leaves this list. Its live entry in
	 * `nodes` continues the counters and histogram buckets from before it left.
	 */
	as_metrics_node_snapshot** nodes_departed;

	/**
	 * Number of `nodes_departed` entries.
	 */
	uint32_t nodes_departed_count;

	/**
	 * True when `nodes_departed` has reached its cap of 256 entries. The list
	 * keeps the most recent departures, so earlier ones may be missing.
	 */
	bool nodes_departed_possibly_truncated;

	/**
	 * Bucket unit for the latency histograms in this snapshot.
	 */
	as_metrics_latency_unit latency_unit;

	/**
	 * Number of elapsed time range buckets in each latency histogram.
	 */
	uint8_t latency_columns;

	/**
	 * Power of 2 multiple between latency histogram buckets, starting at bucket 3.
	 */
	uint8_t latency_shift;

	/**
	 * v3 command latency, one entry per `AS_LATENCY_TYPE_*`.
	 * One sample per successful sampled user call for total elapsed time
	 * including retries. A batch, scan, or query records one sample that covers
	 * all of its nodes. A failed call records no sample. A retry can move the
	 * command to another node, so this series is cluster-wide. Recorded while
	 * operational metrics are enabled.
	 * An on-demand snapshot after disable still returns the last values.
	 * The learn-metrics file does not write this series.
	 */
	as_metrics_latency_snapshot command_latencies[AS_LATENCY_TYPE_MAX];
} as_metrics_snapshot;

/**
 * Export one snapshot. The snapshot is valid only for this call.
 * Periodic exports run on the metrics thread without the client's metrics lock,
 * so a slow export does not delay cluster tend.
 * Return AEROSPIKE_OK on success. The client isolates a failure to this exporter.
 * A returned error, or a call that takes longer than 10 seconds, is a failed
 * export. The client does not interrupt a slow call. After 3 consecutive failed
 * exports, the exporter is suspended and retried on every 10th export until one
 * export succeeds.
 */
typedef as_status (*as_metrics_export_fn)(
	struct as_metrics_exporter_s* exporter, as_error* err, const as_metrics_snapshot* snapshot);

/**
 * Exporter base. Embed this as the first field of a concrete exporter so the
 * pointer can be cast to as_metrics_exporter*. The exporter owns its init and cleanup.
 * The application destroys exporters it registers. The client does not.
 */
typedef struct as_metrics_exporter_s {
	as_metrics_export_fn export_fn;
} as_metrics_exporter;

/**
 * @private
 * Windows CPU sampling state. Opaque outside the metrics implementation.
 */
typedef struct as_metrics_cpu_state_s as_metrics_cpu_state;

/**
 * Client periodic metrics configuration.
 */
typedef struct as_metrics_policy_s {
	/**
	 * @deprecated
	 * Four-callback listener. Prefer exporters. When listeners are set, a non-empty
	 * report_dir does not also install the file exporter (existing listener behavior).
	 * Retained until a future major release.
	 */
	as_metrics_listeners metrics_listeners;

	/**
	 * List of name/value labels that is applied when exporting metrics.
	 * Do not set directly. Use multiple as_metrics_add_label() calls to add labels.
	 *
	 * Default: NULL
	 */
	as_vector* labels;

	/**
	 * Directory path for the built-in learn-metrics file exporter.
	 *
	 * Dynamic configuration keys metrics.exporter and metrics.report_dir override
	 * this policy field. The file exporter is not installed when deprecated
	 * listeners are set. Otherwise:
	 * - metrics.report_dir set: replaces report_dir. An empty value installs no
	 *   file exporter.
	 * - metrics.exporter file with no metrics.report_dir: installs the file
	 *   exporter when report_dir is not empty.
	 * - metrics.exporter none or custom: does not install the file exporter.
	 * - metrics.enabled set, with neither metrics.report_dir nor metrics.exporter file:
	 *   dynamic configuration owns the metrics state, so report_dir is empty and no file
	 *   exporter is installed. A policy passed to aerospike_enable_metrics() before
	 *   dynamic configuration had a metrics section keeps its report_dir.
	 * - No metrics.exporter key: installs the file exporter when report_dir is not
	 *   empty. When exporters were added, they are called too, and the default
	 *   report_dir installs no file exporter unless it was set with
	 *   as_metrics_policy_set_report_dir() or metrics.report_dir. An added file
	 *   exporter replaces the installed one.
	 *
	 * Collection can still run with no exporter.
	 * See as_metrics_file_exporter_create().
	 *
	 * Default: . (current directory)
	 */
	char report_dir[256];

	/**
	 * Metrics file size soft limit in bytes for listeners that write logs.
	 *
	 * When report_size_limit is reached or exceeded, the current metrics file is closed and a new
	 * metrics file is created with a new timestamp. If report_size_limit is zero, the metrics file
	 * size is unbounded and the file will only be closed when aerospike_disable_metrics() or
	 * aerospike_close() is called.
	 *
	 * Default: 0
	 */
	uint64_t report_size_limit;

	/**
	 * @deprecated
	 * How often the metrics thread exports, measured in cluster tend intervals.
	 * The thread sleeps interval * as_config.tender_interval milliseconds.
	 * Prefer export_interval. Used only when export_interval is empty.
	 *
	 * Default: 30
	 */
	uint32_t interval;

	/**
	 * How often the metrics thread exports, as a magnitude and unit in one string.
	 * Examples: "30s", "1500ms", "30m", "1h". A bare number is seconds.
	 * The metrics thread sleeps that duration. It does not run on the tend thread.
	 *
	 * An empty string uses the deprecated interval field. When set, this overrides
	 * interval. Dynamic configuration metrics.export_interval is copied here,
	 * including an empty string.
	 *
	 * Default: ""
	 */
	char export_interval[32];

	/**
	 * Number of elapsed time range buckets in latency histograms. Must be at least 1
	 * and at most 2 + 63 / latency_shift, rounded down, so the last bucket limit fits
	 * in 64 bits. For example, latency_shift 1 allows 65 columns and latency_shift 3
	 * allows 23. Otherwise enable fails with AEROSPIKE_ERR_PARAM.
	 *
	 * Default: 7
	 */
	uint8_t latency_columns;

	/**
	 * Power of 2 multiple between each range bucket in latency histograms starting at column 3. The bucket units
	 * are in milliseconds. The first 2 buckets are "<=1ms" and ">1ms". Examples:
	 * 
	 * @code
	 * // latencyColumns=7 latencyShift=1
	 * <=1ms >1ms >2ms >4ms >8ms >16ms >32ms
	 *
	 * // latencyColumns=5 latencyShift=3
	 * <=1ms >1ms >8ms >64ms >512ms
	 * @endcode
	 *
	 * Must be 1 to 63. See latency_columns.
	 *
	 * Default: 1
	 */
	uint8_t latency_shift;

	/**
	 * Bucket unit for latency histograms. Elapsed time truncates to this unit, so a
	 * sample shorter than one unit records 0 in the first bucket.
	 *
	 * The learn-metrics log file writes its buckets in this unit, but its header(2) has no
	 * unit field, and existing readers assume milliseconds. Enable logs a warning when a
	 * file writer is installed with another unit.
	 *
	 * Default: AS_METRICS_LATENCY_MILLISECONDS
	 */
	as_metrics_latency_unit latency_unit;

	/**
	 * Record command-path operational metrics (latency, namespace errors and bytes,
	 * cpu, memory) on the metrics snapshot. When false, commands are not timed.
	 * Tier 0 pool gauges are collected whenever metrics are enabled.
	 *
	 * Dynamic configuration extended.operational.enabled always overrides this
	 * flag. Otherwise:
	 * - The legacy metrics.enable key turns it on.
	 * - metrics.enabled leaves this flag as set.
	 * - When dynamic configuration has no metrics section, aerospike_enable_metrics()
	 *   turns it on if the built-in learn-metrics file exporter or deprecated
	 *   listeners are used, and otherwise leaves it as set.
	 *
	 * Default: true, so aerospike_enable_metrics() turns on metrics and
	 * operational metrics, and applications that already call it keep their
	 * latency and namespace metrics. This intentionally differs from dynamic
	 * configuration, where extended.operational.enabled defaults to false and
	 * metrics.enabled alone does not turn operational metrics on.
	 * `as_config.policies.metrics` uses the dynamic configuration default. Set
	 * extended.operational.enabled in the dynamic configuration file to make
	 * both agree.
	 */
	bool operational_enabled;

	/**
	 * Record client-wide feature usage counters. Off until explicitly enabled.
	 * When true, public API calls increment feature.api.blocking, deferred,
	 * and background. Other feature.* names are not recorded.
	 *
	 * Default: false
	 */
	bool usage_enabled;

	/**
	 * Operational command-path sampler modulus. A command is recorded when
	 * operational metrics are enabled, threshold > 0, and (draw % range) < threshold.
	 * Must be >= 1.
	 *
	 * Default: 1
	 */
	uint32_t sampler_range;

	/**
	 * Operational command-path sampler threshold, from 0 through sampler_range.
	 * 0 records nothing. range 1 and threshold 1 record every command.
	 * range 10 and threshold 1 record about 10 percent.
	 *
	 * Default: 1
	 */
	uint32_t sampler_threshold;

	/**
	 * @private
	 * Should metrics be started at connect. A dynamic configuration file with a metrics
	 * section replaces this value. See aerospike_enable_metrics().
	 * For internal use only.
	 */
	bool enable;

	/**
	 * @private
	 * Dynamic configuration metrics.exporter. Application code does not set this.
	 * It is used only when the dynamic configuration bitmap marks that key as set.
	 */
	uint8_t metrics_exporter;

	/**
	 * @private
	 * Was report_dir set with as_metrics_policy_set_report_dir(). It tells a default
	 * report_dir from the same path set by the application. See report_dir.
	 */
	bool report_dir_set;

	/**
	 * Exporters appended with as_metrics_policy_add_exporter(). The application
	 * owns these exporters. aerospike_enable_metrics() keeps them registered until
	 * aerospike_disable_metrics() or aerospike_close(), so a dynamic configuration
	 * restart keeps calling them. Destroy them only after that. Enabling again without
	 * a policy also keeps them. Enabling again with another policy replaces them. When
	 * dynamic configuration has a metrics section, aerospike_disable_metrics() is
	 * ignored, so destroy them only after aerospike_close().
	 *
	 * They join the exporters registered with aerospike_add_metrics_exporter(), and
	 * are called when dynamic configuration metrics.exporter is custom, and when
	 * that key is not set. file uses the built-in writer instead. none does not
	 * call them. See report_dir for when the built-in writer runs beside them.
	 *
	 * Default: NULL
	 */
	as_vector* exporters;
} as_metrics_policy;

//---------------------------------
// Functions
//---------------------------------

/**
 * Set the operational sampler to approximately probability.
 * range becomes 1000000 and threshold becomes round(probability * 1000000).
 * probability must be from 0 through 1. An invalid value, including NaN,
 * returns AEROSPIKE_ERR_PARAM and leaves the policy unchanged.
 */
AS_EXTERN as_status
as_metrics_policy_set_sampler_probability(as_error* err, as_metrics_policy* policy, double probability);

/**
 * Initalize metrics policy.
 */
AS_EXTERN void
as_metrics_policy_init(as_metrics_policy* policy);

/**
 * Destroy metrics policy.
 */
AS_EXTERN void
as_metrics_policy_destroy(as_metrics_policy* policy);

/**
 * Destroy metrics policy labels.
 */
AS_EXTERN void
as_metrics_policy_destroy_labels(as_metrics_policy* policy);

/**
 * Add label that will be applied when exporting metrics.
 *
 * @code
 * as_metrics_policy mp;
 * as_metrics_policy_init(&mp);
 * as_metrics_policy_add_label(&mp, "region", "us-west");
 * as_metrics_policy_add_label(&mp, "zone", "usw1-az3");
 * @endcode
 */
AS_EXTERN void
as_metrics_policy_add_label(as_metrics_policy* policy, const char* name, const char* value);

/**
 * Copy all metrics labels. Previous labels will be destroyed.
 */
AS_EXTERN void
as_metrics_policy_copy_labels(as_metrics_policy* policy, as_vector* labels);

/**
 * Set all metrics labels. Previous labels will be destroyed.
 */
AS_EXTERN void
as_metrics_policy_set_labels(as_metrics_policy* policy, as_vector* labels);

/**
 * Transfer ownership of heap allocated app_id to metrics.
 * app_id must be heap allocated.  For internal use only.
 */
AS_EXTERN void
as_metrics_policy_assign_app_id(as_metrics_policy* policy, char* app_id);

/**
 * Set output directory path for metrics files.
 */
static inline void
as_metrics_policy_set_report_dir(as_metrics_policy* policy, const char* report_dir)
{
	as_strncpy(policy->report_dir, report_dir, sizeof(policy->report_dir));
	policy->report_dir_set = true;
}

/**
 * Append an exporter. The application owns `exporter` and destroys it after
 * metrics are disabled. The snapshot passed to export_fn is valid only for that call.
 * The exporter is called only by the periodic export. Disabling metrics stops
 * those calls and does not call the exporter again.
 */
static inline void
as_metrics_policy_add_exporter(as_metrics_policy* policy, as_metrics_exporter* exporter)
{
	if (!policy->exporters) {
		policy->exporters = as_vector_create(sizeof(as_metrics_exporter*), 2);
	}

	as_vector_append(policy->exporters, &exporter);
}

/**
 * @deprecated
 * Set the four-callback metrics listener. Prefer as_metrics_policy_add_exporter().
 * Retained until a future major release.
 */
static inline void
as_metrics_policy_set_listeners(
	as_metrics_policy* policy, as_metrics_enable_listener enable,
	as_metrics_disable_listener disable, as_metrics_node_close_listener node_close,
	as_metrics_snapshot_listener snapshot, void* udata
	)
{
	policy->metrics_listeners.enable_listener = enable;
	policy->metrics_listeners.disable_listener = disable;
	policy->metrics_listeners.node_close_listener = node_close;
	policy->metrics_listeners.snapshot_listener = snapshot;
	policy->metrics_listeners.udata = udata;
}

AS_EXTERN as_vector*
as_metrics_labels_copy(as_vector* labels);

AS_EXTERN bool
as_metrics_labels_equal(as_vector* labels1, as_vector* labels2);

AS_EXTERN void
as_metrics_labels_destroy(as_vector* labels);

/**
 * @private
 * Create Windows CPU sampling state. Returns NULL on other platforms, which
 * read CPU and memory without keeping samples between snapshots.
 */
AS_EXTERN as_metrics_cpu_state*
as_metrics_cpu_state_create(void);

/**
 * @private
 * Destroy CPU sampling state.
 */
AS_EXTERN void
as_metrics_cpu_state_destroy(as_metrics_cpu_state* state);

/**
 * @private
 * Copy current cluster metrics into a snapshot. Does not include nodes_departed;
 * the caller attaches those. `labels` may be NULL. `cpu` may be NULL except on
 * Windows, where it holds the previous sample. CPU, memory, and namespace
 * histograms are copied only when operational metrics are enabled.
 */
AS_EXTERN as_status
as_metrics_snapshot_create(
	as_error* err, struct as_cluster_s* cluster, as_vector* labels, as_metrics_cpu_state* cpu,
	as_metrics_snapshot** snapshot
	);

/**
 * @private
 * Release a snapshot and every heap field it owns, including nodes_departed.
 */
AS_EXTERN void
as_metrics_snapshot_destroy(as_metrics_snapshot* snapshot);

/**
 * @private
 * Copy one node's metrics. Used for the cluster snapshot, nodes_departed, and
 * the learn-metrics file writer's deprecated node-close listener.
 * Namespace counters and latency buckets are copied only when operational metrics
 * are enabled. See as_metrics_namespace_snapshot.latencies.
 * conn_latency is copied when operational metrics are enabled.
 * See as_metrics_node_snapshot.conn_latency.
 */
AS_EXTERN void
as_metrics_node_snapshot_create(struct as_node_s* node, as_metrics_node_snapshot** snapshot);

/**
 * @private
 * Write the local time as "YYYY-MM-DD HH:MM:SS". On failure, writes "0000-00-00 00:00:00".
 */
AS_EXTERN void
as_metrics_timestamp(char* str, size_t str_size);

/**
 * @private
 * Release a node snapshot.
 */
AS_EXTERN void
as_metrics_node_snapshot_destroy(as_metrics_node_snapshot* snapshot);

/**
 * @private
 * Restart every counter a snapshot reports from zero. Called when metrics turn on, not
 * when a policy change restarts metrics that are already on. Counters that legacy stats
 * also read keep counting, and snapshots subtract their value from this call. Departed
 * nodes not yet exported keep their samples.
 * Called with cluster->metrics_lock held, before recording starts.
 */
void
as_metrics_counters_reset(struct as_cluster_s* cluster);

/**
 * @private
 * Install exporters, keep deprecated listeners, and start the metrics thread.
 * Running metrics are disabled first. See as_metrics_runtime_disable() for
 * final_client_owned_export.
 * Called with cluster->metrics_lock held.
 */
AS_EXTERN as_status
as_metrics_runtime_enable(
	as_error* err, struct as_cluster_s* cluster, const as_metrics_policy* policy,
	bool final_client_owned_export
	);

/**
 * @private
 * Stop the metrics thread and release the exporters. When final_client_owned_export is
 * true, first write a final snapshot to the client-owned file exporter. Exporters the
 * application added are not called. A dynamic configuration change passes false, because it is
 * applied on the tend thread, where no export may run.
 * Called with cluster->metrics_lock held. May drop and reacquire that lock to join the thread.
 */
AS_EXTERN as_status
as_metrics_runtime_disable(
	as_error* err, struct as_cluster_s* cluster, bool final_client_owned_export
	);

/**
 * @private
 * Fill policy with what a dynamic configuration change enables: the application policy
 * kept by aerospike_enable_metrics() merged with the configuration, so its exporters,
 * listeners and labels stay registered, or the configuration policy when there is none.
 * The labels, exporters and listeners still belong to the source policy.
 * Reads the configuration bitmap, so call it after the new bitmap is installed.
 * Called with cluster->metrics_lock held.
 */
void
as_metrics_app_policy_merge(struct aerospike_s* as, as_metrics_policy* policy);

/**
 * @private
 * Release the application policy kept by aerospike_enable_metrics(). See
 * as_cluster.metrics_app_policy.
 */
void
as_metrics_app_policy_clear(struct as_cluster_s* cluster);

/**
 * @private
 * Record a departing node for the next snapshot and invoke the deprecated node-close listener.
 * Called with cluster->metrics_lock held.
 */
AS_EXTERN as_status
as_metrics_runtime_node_close(as_error* err, struct as_cluster_s* cluster, struct as_node_s* node);

/**
 * @private
 * Release departed-node samples. Called from cluster destroy after metrics disable.
 */
void
as_metrics_departed_destroy(struct as_cluster_s* cluster);

/**
 * @private
 * Move a rejoined node's nodes_departed entry to as_node.metrics_prior. An entry from
 * before metrics were last turned on is freed instead. Does nothing if the node has no
 * entry.
 * Caller holds as_cluster.metrics_lock.
 */
AS_EXTERN void
as_metrics_departed_move_to_prior(struct as_cluster_s* cluster, struct as_node_s* node);

/**
 * Enable periodic metrics collection and the export timer.
 * Operational metrics are on with the learn-metrics file exporter or deprecated
 * listeners, and otherwise follow the policy. See as_metrics_policy.operational_enabled.
 * Usage metrics stay off unless the policy enables them.
 * A NULL policy uses the client config's metrics policy. See as_metrics_policy.exporters
 * for the exporters it keeps from an earlier call.
 *
 * A dynamic configuration file with a metrics section owns the metrics enable state, and
 * metrics.enabled defaults to false there. While such a file is in use, this function
 * and aerospike_disable_metrics() log a warning, change nothing and return AEROSPIKE_OK.
 * The policy is not used either, so register exporters with
 * aerospike_add_metrics_exporter(). Other metrics keys that the section leaves out keep
 * the application's values, except report_dir. See as_metrics_policy.report_dir. A file
 * without a metrics section does not affect metrics.
 */
AS_EXTERN as_status
aerospike_enable_metrics(struct aerospike_s* as, as_error* err, const as_metrics_policy* policy);

/**
 * On-demand metrics snapshot. Independent of the export timer and available when
 * periodic export is off. Gauges are current; counters stay at their last values.
 * nodes_departed is included and is not cleared by this call.
 * The caller frees the snapshot with as_metrics_snapshot_destroy().
 */
AS_EXTERN as_status
aerospike_get_metrics_snapshot(struct aerospike_s* as, as_error* err, as_metrics_snapshot** snapshot);

/**
 * Disable extended periodic cluster and node latency metrics.
 * Stops collection and periodic export. Exporters added with
 * as_metrics_policy_add_exporter() or aerospike_add_metrics_exporter() are not called
 * again until metrics are enabled again. The file exporter that enable installed from
 * report_dir writes a final cluster line and closes its file. Ignored when dynamic
 * configuration has a metrics section. See aerospike_enable_metrics().
 */
AS_EXTERN as_status
aerospike_disable_metrics(struct aerospike_s* as, as_error* err);

/**
 * Register an exporter on the client, independent of enable. A registered exporter
 * stays registered across aerospike_enable_metrics(), aerospike_disable_metrics() and
 * dynamic configuration changes until aerospike_close(), so it is the way to register
 * exporters when dynamic configuration owns the metrics enable state.
 *
 * Registered exporters are called after the exporters of the enabling policy, in
 * registration order, whenever those would be called. See as_metrics_policy.exporters.
 * An exporter in both lists is called once. When metrics are enabled, the metrics
 * thread restarts to include the new exporter, without a final export and without
 * restarting the counters.
 *
 * The application owns `exporter` and destroys it only after aerospike_close().
 * Call after aerospike_connect(). On error the exporter is not registered. If the
 * restart failed, metrics are off, as after a failed aerospike_enable_metrics().
 */
AS_EXTERN as_status
aerospike_add_metrics_exporter(struct aerospike_s* as, as_error* err, as_metrics_exporter* exporter);

#ifdef __cplusplus
} // end extern "C"
#endif
