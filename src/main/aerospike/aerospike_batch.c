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
#include <aerospike/aerospike_key.h>
#include <aerospike/as_async.h>
#include <aerospike/as_command.h>
#include <aerospike/as_config_file.h>
#include <aerospike/as_error.h>
#include <aerospike/as_exp.h>
#include <aerospike/as_key.h>
#include <aerospike/as_list.h>
#include <aerospike/as_log_macros.h>
#include <aerospike/as_metrics_internal.h>
#include <aerospike/as_msgpack.h>
#include <aerospike/as_operations.h>
#include <aerospike/as_policy.h>
#include <aerospike/as_record.h>
#include <aerospike/as_socket.h>
#include <aerospike/as_status.h>
#include <aerospike/as_thread_pool.h>
#include <aerospike/as_txn.h>
#include <aerospike/as_txn_monitor.h>
#include <aerospike/as_val.h>
#include <citrusleaf/cf_clock.h>
#include <citrusleaf/cf_digest.h>

//---------------------------------
// Constants
//---------------------------------

#define BATCH_MSG_READ 0x0
#define BATCH_MSG_REPEAT 0x1
#define BATCH_MSG_INFO 0x2
#define BATCH_MSG_GEN 0x4
#define BATCH_MSG_TTL 0x8
#define BATCH_MSG_INFO4 0x10

#define BATCH_TYPE_RECORDS 0
#define BATCH_TYPE_KEYS 1

#define AS_BATCH_MAX_STACK_ITEMS 5000

//---------------------------------
// Imports
//---------------------------------

extern bool as_op_is_write[];

//---------------------------------
// Declarations
//---------------------------------

// Sync and async key helpers skip feature.api so this batch is not counted again
// per key. See aerospike_key_get_internal().
as_status
aerospike_key_get_internal(
	aerospike* as, as_error* err, const as_policy_read* policy, const as_key* key, as_record** rec,
	const bool* batch_sampled
	);

as_status
aerospike_key_get_async_internal(
	aerospike* as, as_error* err, const as_policy_read* policy, const as_key* key,
	as_async_record_listener listener, void* udata, as_event_loop* event_loop,
	as_pipe_listener pipe_listener, const bool* batch_sampled
	);

as_status
aerospike_key_select_bins_internal(
	aerospike* as, as_error* err, const as_policy_read* policy, const as_key* key,
	const char* bins[], uint32_t n_bins, as_record** rec, const bool* batch_sampled
	);

as_status
aerospike_key_select_bins_async_internal(
	aerospike* as, as_error* err, const as_policy_read* policy, const as_key* key, const char* bins[],
	uint32_t n_bins, as_async_record_listener listener, void* udata, as_event_loop* event_loop,
	as_pipe_listener pipe_listener, const bool* batch_sampled
	);

as_status
aerospike_key_exists_internal(
	aerospike* as, as_error* err, const as_policy_read* policy, const as_key* key, as_record** rec,
	const bool* batch_sampled
	);

as_status
aerospike_key_exists_async_internal(
	aerospike* as, as_error* err, const as_policy_read* policy, const as_key* key,
	as_async_record_listener listener, void* udata, as_event_loop* event_loop,
	as_pipe_listener pipe_listener, const bool* batch_sampled
	);

as_status
aerospike_key_operate_internal(
	aerospike* as, as_error* err, const as_policy_operate* policy, const as_key* key,
	const as_operations* ops, as_record** rec, const bool* batch_sampled
	);

as_status
aerospike_key_operate_async_internal(
	aerospike* as, as_error* err, const as_policy_operate* policy, const as_key* key, const as_operations* ops,
	as_async_record_listener listener, void* udata, as_event_loop* event_loop, as_pipe_listener pipe_listener,
	const bool* batch_sampled
	);

as_status
aerospike_key_apply_internal(
	aerospike* as, as_error* err, const as_policy_apply* policy, const as_key* key,
	const char* module, const char* function, as_list* arglist, as_val** result,
	const bool* batch_sampled
	);

as_status
aerospike_key_apply_async_internal(
	aerospike* as, as_error* err, const as_policy_apply* policy, const as_key* key,
	const char* module, const char* function, as_list* arglist,
	as_async_value_listener listener, void* udata, as_event_loop* event_loop,
	as_pipe_listener pipe_listener, const bool* batch_sampled
	);

as_status
aerospike_key_remove_internal(
	aerospike* as, as_error* err, const as_policy_remove* policy, const as_key* key,
	const bool* batch_sampled
	);

as_status
aerospike_key_remove_async_internal(
	aerospike* as, as_error* err, const as_policy_remove* policy, const as_key* key,
	as_async_write_listener listener, void* udata, as_event_loop* event_loop,
	as_pipe_listener pipe_listener, const bool* batch_sampled
	);

//---------------------------------
// Types
//---------------------------------

// Request and response bytes of the rows that name one namespace. See as_batch_ns_bytes_create().
typedef struct {
	const char* ns;
	uint64_t out;
	uint64_t in;
} as_batch_ns_bytes;

typedef struct {
	size_t size;
	as_policies* defs;
	uint8_t* config_bitmap;
	as_exp* filter_exp;
	as_queue* buffers;
	as_txn* txn;
	uint64_t* versions;
	// Not owned. Receives the request bytes of each row. NULL when the command's namespace
	// metrics are not split by namespace. See as_batch_ns_bytes_create().
	as_vector* row_bytes_by_ns;
	uint32_t versions_capacity;
	uint16_t field_count_header;
	uint8_t read_attr; // old batch only
	// This field is only valid for txn attributes that are fixed for all keys.
	uint8_t txn_attr;
	bool batch_any;
} as_batch_builder;

typedef struct {
	as_exp* filter_exp;
	int ttl;
	uint16_t gen;
	uint8_t read_attr;
	uint8_t write_attr;
	uint8_t info_attr;
	uint8_t info4_attr;
	bool has_write;
	bool send_key;
} as_batch_attr;

typedef struct {
	as_policy_replica replica;
	as_policy_replica replica_sc;
	uint8_t replica_index;
	uint8_t replica_index_sc;
} as_batch_replica;

typedef struct as_batch_node_s {
	as_node* node;
	as_vector offsets;
} as_batch_node;

typedef struct as_batch_task_s {
	as_node* node;
	as_vector offsets;
	aerospike* as;
	const as_policy_batch* policy;
	as_txn* txn;
	uint64_t* versions;
	as_error* err;
	uint32_t* error_mutex;
	bool* error_row;
	cf_queue* complete_q;
	uint32_t n_keys;
	as_policy_replica replica;
	as_policy_replica replica_sc;
	uint8_t replica_index;
	uint8_t replica_index_sc;
	uint8_t type;
	uint8_t txn_attr;
	bool has_write;
	// Sampler decision for this user batch. Node commands, later sub-batches,
	// and single-key fallbacks reuse it. See as_command_execute_key().
	bool metrics_sampled;
	// Not owned. Set only while the node command runs. Request and response bytes of each
	// row by namespace. See as_batch_ns_bytes_create().
	as_vector* row_bytes_by_ns;
} as_batch_task;

typedef struct as_batch_task_records_s {
	as_batch_task base;
	as_policies* defs;
	as_vector* records;
} as_batch_task_records;

typedef struct as_batch_task_keys_s {
	as_batch_task base;
	const char* ns;
	as_key* keys;
	const as_batch* batch;
	as_batch_result* results;
	as_batch_listener listener;
	void* udata;
	as_batch_base_record* rec;
	as_batch_attr* attr;
} as_batch_task_keys;

typedef struct as_batch_complete_task_s {
	as_node* node;
	as_status result;
} as_batch_complete_task;

typedef struct {
	as_event_executor executor;
	as_cluster* cluster;
	as_batch_records* records;
	as_txn* txn;
	uint64_t* versions;
	as_async_batch_listener listener;
	as_policy_replica replica;
	as_policy_replica replica_sc;
	as_policy_read_mode_sc read_mode_sc;
	uint8_t txn_attr;
	bool has_write;
	bool error_row;
} as_async_batch_executor;

typedef struct as_async_batch_command {
	as_event_command command;
	// Owned. Request and response bytes of each row by namespace, or NULL.
	// See as_batch_ns_bytes_create().
	as_vector* row_bytes_by_ns;
	uint8_t space[];
} as_async_batch_command;

typedef struct {
	as_node* node;
	as_vector offsets;
	// Owned until the retry command takes it. See as_batch_ns_bytes_create().
	as_vector* row_bytes_by_ns;
	uint32_t size;
	bool can_repeat;
} as_batch_retry_node;

typedef struct {
	uint8_t* begin;
	uint8_t* copy;
	uint32_t size;
} as_batch_retry_offset;

typedef struct {
	aerospike* as;
	as_batch_records* records;
	as_async_batch_listener listener;
	void* udata;
	as_txn* txn;
	uint64_t* versions;
	as_policy_batch policy;
} as_batch_txn;

//---------------------------------
// Static Variables
//---------------------------------

static const char cluster_empty_error[] = "Batch command failed because cluster is empty.";

//---------------------------------
// Static Functions
//---------------------------------

static inline void
destroy_versions(uint64_t* versions)
{
	if (versions) {
		cf_free(versions);
	}
}

// Return the request and response bytes of each row by namespace, or NULL when they are not
// needed. A node command whose keys are in one namespace (ns is set) records its bytes
// under that namespace. A sampled node command whose keys are in more than one namespace
// (ns is NULL) splits its bytes between those namespaces in proportion to the bytes of their
// rows, and adds its latency sample to each of them. See as_batch_ns_bytes_record() and
// as_batch_ns_bytes_add_latency().
static inline as_vector*
as_batch_ns_bytes_create(bool sampled, const char* ns)
{
	if (! sampled || ns) {
		return NULL;
	}
	return as_vector_create(sizeof(as_batch_ns_bytes), 4);
}

static inline void
as_batch_ns_bytes_destroy(as_vector* row_bytes_by_ns)
{
	if (row_bytes_by_ns) {
		as_vector_destroy(row_bytes_by_ns);
	}
}

static void
as_batch_ns_bytes_add(as_vector* row_bytes_by_ns, const char* ns, uint64_t out, uint64_t in)
{
	if (! row_bytes_by_ns) {
		return;
	}

	for (uint32_t i = 0; i < row_bytes_by_ns->size; i++) {
		as_batch_ns_bytes* entry = as_vector_get(row_bytes_by_ns, i);

		if (strcmp(entry->ns, ns) == 0) {
			entry->out += out;
			entry->in += in;
			return;
		}
	}

	as_batch_ns_bytes entry = {.ns = ns, .out = out, .in = in};
	as_vector_append(row_bytes_by_ns, &entry);
}

// Forget the response bytes of row_bytes_by_ns. A retry of the node command reads its response
// again.
static void
as_batch_ns_bytes_clear_in(as_vector* row_bytes_by_ns)
{
	for (uint32_t i = 0; i < row_bytes_by_ns->size; i++) {
		as_batch_ns_bytes* entry = as_vector_get(row_bytes_by_ns, i);
		entry->in = 0;
	}
}

// Return actual_bytes * row_bytes_through / row_bytes_total, rounded down, without overflow.
// row_bytes_total must not be zero and row_bytes_through must not exceed it. Row bytes of one
// command are far below 4 GB, so (actual_bytes % row_bytes_total) * row_bytes_through fits. See
// as_batch_ns_bytes_record() for what it is used for.
uint64_t
as_batch_ns_bytes_prorate(
	uint64_t actual_bytes, uint64_t row_bytes_through, uint64_t row_bytes_total
	)
{
	return (actual_bytes / row_bytes_total) * row_bytes_through +
		((actual_bytes % row_bytes_total) * row_bytes_through) / row_bytes_total;
}

// Add the request and response bytes of one attempt of a node command to the namespaces of its
// rows. Only the whole command has an exact number of bytes. The rows have none of their own,
// because compression covers the whole message and the framing bytes belong to no row. Each
// namespace therefore gets the actual bytes in proportion to the bytes of its rows, so the
// namespaces add up to the actual total, as a command of one namespace does. A namespace records
// as_batch_ns_bytes_prorate() through its own rows minus what the earlier namespaces recorded, so
// rounding never loses or adds a byte.
// Bytes with no row, such as a response that has only its last message, go to metrics, which are
// the metrics of the command's own namespace. The response bytes of row_bytes_by_ns are
// consumed. See as_batch_ns_bytes_clear_in().
static void
as_batch_ns_bytes_record(
	as_cluster* cluster, as_node* node, as_ns_metrics* metrics, as_vector* row_bytes_by_ns,
	uint64_t bytes_out, uint64_t bytes_in
	)
{
	uint64_t sum_out = 0;
	uint64_t sum_in = 0;

	for (uint32_t i = 0; i < row_bytes_by_ns->size; i++) {
		as_batch_ns_bytes* entry = as_vector_get(row_bytes_by_ns, i);
		sum_out += entry->out;
		sum_in += entry->in;
	}

	if (sum_out == 0) {
		as_node_add_bytes_out(metrics, bytes_out);
	}

	if (sum_in == 0) {
		as_node_add_bytes_in(metrics, bytes_in);
	}

	uint64_t cumulative_out = 0;
	uint64_t cumulative_in = 0;
	uint64_t recorded_out = 0;
	uint64_t recorded_in = 0;

	for (uint32_t i = 0; i < row_bytes_by_ns->size; i++) {
		as_batch_ns_bytes* entry = as_vector_get(row_bytes_by_ns, i);
		// Must use global namespace due to reference equality logic in as_node_find_namespace().
		const char* ns = as_partition_tables_get_ns(cluster, entry->ns);
		as_ns_metrics* ns_metrics = as_node_prepare_metrics(node, ns);

		cumulative_out += entry->out;
		cumulative_in += entry->in;

		if (sum_out > 0) {
			uint64_t recorded = as_batch_ns_bytes_prorate(bytes_out, cumulative_out, sum_out);
			as_node_add_bytes_out(ns_metrics, recorded - recorded_out);
			recorded_out = recorded;
		}

		if (sum_in > 0) {
			uint64_t recorded = as_batch_ns_bytes_prorate(bytes_in, cumulative_in, sum_in);
			as_node_add_bytes_in(ns_metrics, recorded - recorded_in);
			recorded_in = recorded;
		}
	}
	as_batch_ns_bytes_clear_in(row_bytes_by_ns);
}

// Add one latency sample, with the same duration, to each namespace of a node command's rows.
static void
as_batch_ns_bytes_add_latency(
	as_cluster* cluster, as_node* node, as_vector* row_bytes_by_ns, as_latency_type latency_type,
	uint64_t elapsed_nanos
	)
{
	for (uint32_t i = 0; i < row_bytes_by_ns->size; i++) {
		as_batch_ns_bytes* entry = as_vector_get(row_bytes_by_ns, i);
		// Must use global namespace due to reference equality logic in as_node_find_namespace().
		const char* ns = as_partition_tables_get_ns(cluster, entry->ns);
		as_ns_metrics* ns_metrics = as_node_prepare_metrics(node, ns);
		as_node_add_rpc_latency(ns_metrics, latency_type, elapsed_nanos);
	}
}

static inline void
as_batch_message_free(char** message)
{
	if (*message) {
		cf_free(*message);
		*message = NULL;
	}
}

// The default message names result_code. When a record's error is parsed from a batch
// response, err->code is still AEROSPIKE_OK, so callers pass the record's own result.
static as_status
as_batch_message_copy(as_error* err, as_node* node, as_status result_code, char** trg)
{
	as_batch_message_free(trg);

	const char* src = err->message;
	as_error default_err;

	if (src[0] == '\0') {
		as_error_init(&default_err);
		default_err.code = result_code;
		as_error_default_message(&default_err, node);
		src = default_err.message;
	}

	size_t len = strlen(src);
	char* message = cf_malloc(len + 1);

	if (! message) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Failed to allocate batch error detail message");
	}

	memcpy(message, src, len);
	message[len] = '\0';
	*trg = message;
	return AEROSPIKE_OK;
}

static inline as_status
as_batch_result_set_error_detail(
	as_error* err, as_node* node, as_status result_code, as_batch_result* result
	)
{
	result->subcode = err->subcode;
	return as_batch_message_copy(err, node, result_code, &result->message);
}

static inline as_status
as_batch_record_set_error_detail(
	as_error* err, as_node* node, as_status result_code, as_batch_base_record* rec
	)
{
	rec->subcode = err->subcode;
	return as_batch_message_copy(err, node, result_code, &rec->message);
}

static as_status
as_batch_keys_prepare_txn(as_txn* txn, const as_batch* batch, as_error* err, uint64_t** versions_pp)
{
	as_status status = as_txn_verify_command(txn, err);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	uint32_t n_keys = batch->keys.size;
	uint64_t* versions = cf_malloc(sizeof(uint64_t) * n_keys);

	for (uint32_t i = 0; i < n_keys; i++) {
		as_key* key = &batch->keys.entries[i];
		status = as_txn_set_ns(txn, key->ns, err);

		if (status != AEROSPIKE_OK) {
			destroy_versions(versions);
			return status;
		}

		status = as_key_set_digest(err, key);

		if (status != AEROSPIKE_OK) {
			destroy_versions(versions);
			return status;
		}

		versions[i] = as_txn_get_read_version(txn, key->digest.value);
	}
	*versions_pp = versions;
	return AEROSPIKE_OK;
}

static as_status
as_batch_records_prepare_txn(
	as_txn* txn, as_batch_records* records, as_error* err, uint64_t** versions_pp
	)
{
	as_status status = as_txn_verify_command(txn, err);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	as_vector* list = &records->list;
	uint32_t n_keys = records->list.size;
	uint64_t* versions = cf_malloc(sizeof(uint64_t) * n_keys);

	for (uint32_t i = 0; i < n_keys; i++) {
		as_batch_base_record* rec = as_vector_get(list, i);
		status = as_txn_set_ns(txn, rec->key.ns, err);

		if (status != AEROSPIKE_OK) {
			destroy_versions(versions);
			return status;
		}

		status = as_key_set_digest(err, &rec->key);

		if (status != AEROSPIKE_OK) {
			destroy_versions(versions);
			return status;
		}

		versions[i] = as_txn_get_read_version(txn, rec->key.digest.value);
	}
	*versions_pp = versions;
	return AEROSPIKE_OK;
}

static inline as_status
as_batch_parse_record(uint8_t** pp, as_error* err, as_msg* msg, as_record* rec, bool deserialize)
{
	as_record_init(rec, msg->n_ops);
	rec->gen = msg->generation;
	rec->ttl = cf_server_void_time_to_ttl(msg->record_ttl);

	as_status status = as_command_parse_bins(pp, err, rec, msg->n_ops, deserialize);

	if (status != AEROSPIKE_OK) {
		as_record_destroy(rec);
		return status;
	}
	return AEROSPIKE_OK;
}

static void
as_batch_complete_async(as_event_executor* executor)
{
	if (executor->notify) {
		as_async_batch_executor* e = (as_async_batch_executor*)executor;

		destroy_versions(e->versions);

		// A batch with per-key errors still completed.
		if (! executor->err) {
			as_cluster_add_call_latency(e->cluster, AS_LATENCY_TYPE_BATCH, executor->metrics_call_begin);
		}

		if (e->error_row && ! executor->err) {
			as_error err;
			as_error_set_message(&err, AEROSPIKE_BATCH_FAILED, "One or more batch sub-commands failed");
			e->listener(&err, e->records, executor->udata, executor->event_loop);
		}
		else {
			e->listener(executor->err, e->records, executor->udata, executor->event_loop);
		}
	}
}

static inline bool
as_batch_in_doubt(const as_key* key, as_txn* txn, bool has_write, uint32_t sent)
{
	if (has_write && sent > 1) {
		if (txn) {
			as_txn_on_write_in_doubt(txn, key->digest.value, key->set);
		}
		return true;
	}
	return false;
}

static as_status
as_batch_result_parse_udf_error(
	as_error* err, as_node* node, as_msg* msg, as_batch_result* result, uint8_t** pp
	)
{
	// Pointer pp does not advance in as_command_parse_udf_failure().
	// Pointer pp will advance in as_batch_parse_record().
	as_command_parse_udf_failure(*pp, err, node, msg, msg->result_code);
	as_status status = as_batch_result_set_error_detail(err, node, msg->result_code, result);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	// For backwards compatibility, populate record that contains the
	// "FAILURE" bin that contains an error message.
	return as_batch_parse_record(pp, err, msg, &result->record, true);
}

static as_status
as_batch_record_parse_udf_error(
	as_error* err, as_node* node, as_msg* msg, as_batch_base_record* rec, uint8_t** pp
	)
{
	// Pointer pp does not advance in as_command_parse_udf_failure().
	// Pointer pp will advance in as_batch_parse_record().
	as_command_parse_udf_failure(*pp, err, node, msg, msg->result_code);
	as_status status = as_batch_record_set_error_detail(err, node, msg->result_code, rec);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	// For backwards compatibility, populate record that contains the
	// "FAILURE" bin that contains an error message.
	return as_batch_parse_record(pp, err, msg, &rec->record, true);
}

static bool
as_batch_async_parse_records(as_event_command* cmd)
{
	as_error err;
	uint8_t* p = cmd->buf + cmd->pos;
	uint8_t* end = cmd->buf + cmd->len;
	as_async_batch_executor* executor = cmd->udata;  // udata is overloaded to contain executor.
	as_vector* records = &executor->records->list;

	while (p < end) {
		as_error_init(&err);

		uint8_t* row_begin = p;
		as_msg* msg = (as_msg*)p;
		as_msg_swap_header_from_be(msg);
		p += sizeof(as_msg);
		
		if (msg->info3 & AS_MSG_INFO3_LAST) {
			if (msg->result_code != AEROSPIKE_OK) {
				as_command_parse_error(&err, cmd->node, msg, p);
				as_event_response_error(cmd, &err);
				return true;
			}
			as_event_batch_complete(cmd);
			return true;
		}
		
		uint32_t offset = msg->transaction_ttl; // overloaded to contain batch index
		
		if (offset >= records->size) {
			as_error_update(&err, AEROSPIKE_ERR_CLIENT, "Batch index %u >= batch size: %u",
							offset, records->size);
			as_event_response_error(cmd, &err);
			return true;
		}
		
		as_batch_base_record* rec = as_vector_get(records, offset);

		as_status status = as_command_parse_fields(&p, &err, cmd->node, msg, cmd->txn, &rec->key, rec->has_write);

		if (status != AEROSPIKE_OK) {
			as_event_response_error(cmd, &err);
			return true;
		}

		rec->result = msg->result_code;

		switch(rec->result) {
			case AEROSPIKE_OK:
				status = as_batch_parse_record(&p, &err, msg, &rec->record,
					cmd->flags & AS_ASYNC_FLAGS_DESERIALIZE);

				if (status != AEROSPIKE_OK) {
					as_event_response_error(cmd, &err);
					return true;
				}
				break;

			case AEROSPIKE_ERR_UDF:
				rec->in_doubt = as_batch_in_doubt(&rec->key, cmd->txn, rec->has_write, cmd->command_sent_counter);
				executor->error_row = true;

				status = as_batch_record_parse_udf_error(&err, cmd->node, msg, rec, &p);

				if (status != AEROSPIKE_OK) {
					as_event_response_error(cmd, &err);
					return true;
				}
				break;

			case AEROSPIKE_ERR_RECORD_NOT_FOUND:
				// Do not set error message for not found because it's so common.
				break;

			case AEROSPIKE_FILTERED_OUT:
				// Do not set error row boolean for backwards compatibility.
				// However, the error message needs to include the expression trace.
				status = as_batch_record_set_error_detail(&err, cmd->node, msg->result_code, rec);

				if (status != AEROSPIKE_OK) {
					as_event_response_error(cmd, &err);
					return true;
				}
				break;

			default:
				rec->in_doubt = as_batch_in_doubt(&rec->key, cmd->txn, rec->has_write, cmd->command_sent_counter);
				executor->error_row = true;

				status = as_batch_record_set_error_detail(&err, cmd->node, msg->result_code, rec);

				if (status != AEROSPIKE_OK) {
					as_event_response_error(cmd, &err);
					return true;
				}
				break;
		}
		as_async_batch_command* bc = (as_async_batch_command*)cmd;
		as_batch_ns_bytes_add(bc->row_bytes_by_ns, rec->key.ns, 0, (uint64_t)(p - row_begin));
	}
	return false;
}

static as_status
as_batch_parse_records(as_error* err, as_command* cmd, as_node* node, uint8_t* buf, size_t size)
{
	as_batch_task* task = cmd->udata;
	as_txn* txn = cmd->policy->txn;
	bool deserialize = task->policy->deserialize;

	uint8_t* p = buf;
	uint8_t* end = buf + size;

	while (p < end) {
		as_error_init(err);

		uint8_t* row_begin = p;
		as_msg* msg = (as_msg*)p;
		as_msg_swap_header_from_be(msg);
		p += sizeof(as_msg);
		
		if (msg->info3 & AS_MSG_INFO3_LAST) {
			if (msg->result_code != AEROSPIKE_OK) {
				return as_command_parse_error(err, node, msg, p);
			}
			return AEROSPIKE_NO_MORE_RECORDS;
		}

		uint32_t offset = msg->transaction_ttl;  // overloaded to contain batch index

		if (offset >= task->n_keys) {
			return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Batch index %u >= batch size: %u",
								   offset, task->n_keys);
		}

		switch (task->type)
		{
			case BATCH_TYPE_RECORDS: {
				as_batch_task_records* btr = (as_batch_task_records*)task;
				as_batch_base_record* rec = as_vector_get(btr->records, offset);

				as_status status = as_command_parse_fields(&p, err, node, msg, txn, &rec->key, rec->has_write);

				if (status != AEROSPIKE_OK) {
					return status;
				}

				rec->result = msg->result_code;

				switch(rec->result) {
					case AEROSPIKE_OK:
						status = as_batch_parse_record(&p, err, msg, &rec->record, deserialize);

						if (status != AEROSPIKE_OK) {
							return status;
						}
						break;

					case AEROSPIKE_ERR_UDF:
						rec->in_doubt = as_batch_in_doubt(&rec->key, txn, rec->has_write, cmd->sent);
						*task->error_row = true;

						status = as_batch_record_parse_udf_error(err, node, msg, rec, &p);

						if (status != AEROSPIKE_OK) {
							return status;
						}
						break;

					case AEROSPIKE_ERR_RECORD_NOT_FOUND:
						// Do not set error message for not found because it's so common.
						break;

					case AEROSPIKE_FILTERED_OUT:
						// Do not set error row boolean for backwards compatibility.
						// However, the error message needs to include the expression trace.
						status = as_batch_record_set_error_detail(err, node, msg->result_code, rec);

						if (status != AEROSPIKE_OK) {
							return status;
						}
						break;

					default:
						rec->in_doubt = as_batch_in_doubt(&rec->key, txn, rec->has_write, cmd->sent);
						*task->error_row = true;

						status = as_batch_record_set_error_detail(err, node, msg->result_code, rec);

						if (status != AEROSPIKE_OK) {
							return status;
						}
						break;
				}
				as_batch_ns_bytes_add(task->row_bytes_by_ns, rec->key.ns, 0, (uint64_t)(p - row_begin));
				break;
			}

			case BATCH_TYPE_KEYS: {
				as_batch_task_keys* btk = (as_batch_task_keys*)task;
				as_batch_result* res = &btk->results[offset];

				as_status status = as_command_parse_fields(&p, err, node, msg, txn, res->key, btk->base.has_write);

				if (status != AEROSPIKE_OK) {
					return status;
				}

				res->result = msg->result_code;

				switch(res->result) {
					case AEROSPIKE_OK:
						status = as_batch_parse_record(&p, err, msg, &res->record, deserialize);

						if (status != AEROSPIKE_OK) {
							return status;
						}
						break;

					case AEROSPIKE_ERR_UDF:
						res->in_doubt = as_batch_in_doubt(res->key, txn, task->has_write, cmd->sent);
						*task->error_row = true;
						status = as_batch_result_parse_udf_error(err, node, msg, res, &p);

						if (status != AEROSPIKE_OK) {
							return status;
						}
						break;

					case AEROSPIKE_ERR_RECORD_NOT_FOUND:
						// Do not set error message for not found because it's so common.
						break;

					case AEROSPIKE_FILTERED_OUT:
						// Do not set error row boolean for backwards compatibility.
						// However, the error message needs to include the expression trace.
						status = as_batch_result_set_error_detail(err, node, msg->result_code, res);

						if (status != AEROSPIKE_OK) {
							return status;
						}
						break;

					default:
						res->in_doubt = as_batch_in_doubt(res->key, txn, task->has_write, cmd->sent);
						*task->error_row = true;

						status = as_batch_result_set_error_detail(err, node, msg->result_code, res);

						if (status != AEROSPIKE_OK) {
							return status;
						}
						break;
				}
				as_batch_ns_bytes_add(task->row_bytes_by_ns, res->key->ns, 0, (uint64_t)(p - row_begin));
				break;
			}
		}
	}
	return AEROSPIKE_OK;
}

// Add the bytes of one attempt of a sync node command to the namespaces of its rows.
// Return false when the bytes belong to the command's own namespace metrics.
// See as_batch_ns_bytes_create().
bool
as_batch_add_ns_bytes(as_command* cmd, as_node* node, as_ns_metrics* metrics, uint64_t bytes_in)
{
	as_batch_task* task = cmd->udata;

	if (! task->row_bytes_by_ns) {
		return false;
	}

	as_batch_ns_bytes_record(cmd->cluster, node, metrics, task->row_bytes_by_ns, cmd->buf_size, bytes_in);
	return true;
}

// Latency version of as_batch_add_ns_bytes().
bool
as_batch_add_ns_latency(as_command* cmd, as_node* node, uint64_t elapsed_nanos)
{
	as_batch_task* task = cmd->udata;

	if (! task->row_bytes_by_ns) {
		return false;
	}

	as_batch_ns_bytes_add_latency(cmd->cluster, node, task->row_bytes_by_ns, cmd->latency_type,
		elapsed_nanos);
	return true;
}

// Forget the response rows of the previous attempt of a sync node command. Only a successful
// attempt is recorded by as_batch_add_ns_bytes().
void
as_batch_ns_bytes_begin_attempt(as_command* cmd)
{
	as_batch_task* task = cmd->udata;

	if (task->row_bytes_by_ns) {
		as_batch_ns_bytes_clear_in(task->row_bytes_by_ns);
	}
}

// Async version of as_batch_add_ns_bytes().
bool
as_batch_async_add_ns_bytes(as_event_command* cmd)
{
	as_async_batch_command* bc = (as_async_batch_command*)cmd;

	if (! bc->row_bytes_by_ns) {
		return false;
	}

	as_batch_ns_bytes_record(cmd->cluster, cmd->node, cmd->metrics, bc->row_bytes_by_ns, cmd->bytes_out,
		cmd->bytes_in);
	return true;
}

// Async version of as_batch_add_ns_latency().
bool
as_batch_async_add_ns_latency(as_event_command* cmd, uint64_t elapsed_nanos)
{
	as_async_batch_command* bc = (as_async_batch_command*)cmd;

	if (! bc->row_bytes_by_ns) {
		return false;
	}

	as_batch_ns_bytes_add_latency(cmd->cluster, cmd->node, bc->row_bytes_by_ns, cmd->latency_type,
		elapsed_nanos);
	return true;
}

// Forget the response rows of the previous attempt of an async node command. An attempt that
// timed out was not recorded by as_batch_async_add_ns_bytes().
void
as_batch_async_ns_bytes_begin_attempt(as_event_command* cmd)
{
	if (cmd->type != AS_ASYNC_TYPE_BATCH) {
		return;
	}

	as_async_batch_command* bc = (as_async_batch_command*)cmd;

	if (bc->row_bytes_by_ns) {
		as_batch_ns_bytes_clear_in(bc->row_bytes_by_ns);
	}
}

void
as_batch_async_ns_bytes_destroy(as_event_command* cmd)
{
	if (cmd->type != AS_ASYNC_TYPE_BATCH) {
		return;
	}

	as_async_batch_command* bc = (as_async_batch_command*)cmd;
	as_batch_ns_bytes_destroy(bc->row_bytes_by_ns);
}

static inline uint8_t
as_batch_get_flags(const as_policy_batch* policy) {
	uint8_t flags = 0x8;

	if (policy->allow_inline) {
		flags |= 0x1;
	}

	if (policy->allow_inline_ssd) {
		flags |= 0x2;
	}

	if (policy->respond_all_keys) {
		flags |= 0x4;
	}
	return flags;
}

static as_status
as_batch_estimate_ops(
	const as_operations* ops, as_error* err, as_queue* buffers, size_t* sp, bool allow_write
	)
{
	size_t size = 0;
	uint32_t n_operations = ops->binops.size;

	if (n_operations == 0) {
		return as_error_set_message(err, AEROSPIKE_ERR_PARAM, "No operations defined");
	}

	for (uint32_t i = 0; i < n_operations; i++) {
		as_binop* op = &ops->binops.entries[i];

		if (as_op_is_write[op->op]) {
			if (! allow_write) {
				return as_error_set_message(err, AEROSPIKE_ERR_PARAM,
											"Write operations not allowed in batch read");
			}
			size += 6; // Extra write specific fields.
		}

		as_status status = as_command_bin_size(&op->bin, buffers, &size, err);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}
	*sp = size;
	return AEROSPIKE_OK;
}

static inline uint8_t*
as_batch_write_fields(
	uint8_t* p, as_key* key, uint16_t n_fields, uint16_t n_ops
	)
{
	n_fields += 2;
	*(uint16_t*)p = cf_swap_to_be16(n_fields);
	p += sizeof(uint16_t);
	*(uint16_t*)p = cf_swap_to_be16(n_ops);
	p += sizeof(uint16_t);
	p = as_command_write_field_string(p, AS_FIELD_NAMESPACE, key->ns);
	p = as_command_write_field_string(p, AS_FIELD_SETNAME, key->set);
	return p;
}

static inline uint8_t*
as_batch_write_ops(uint8_t* p, const as_operations* ops, as_queue* buffers)
{
	uint32_t n_operations = ops->binops.size;

	for (uint32_t i = 0; i < n_operations; i++) {
		as_binop* op = &ops->binops.entries[i];
		p = as_command_write_bin(p, op->op, &op->bin, buffers);
	}
	return p;
}

static size_t
as_batch_trailer_write(uint8_t* cmd, uint8_t* p, uint8_t* batch_field)
{
	// Write batch field size.
	size_t size = p - batch_field - 4;
	*(uint32_t*)batch_field = cf_swap_to_be32((uint32_t)size);
	return as_command_write_end(cmd, p);
}

//-----------------------------
// Old Batch Protocol Functions
//-----------------------------

static as_status
as_batch_read_record_size_old(
	as_key* key, as_batch_read_record* rec, as_batch_builder* bb, as_error* err
	)
{
	bb->size += 6; // repeat(1) + info1(1) + n_fields(2) + n_ops(2) = 6
	bb->size += as_command_string_field_size(key->ns);
	bb->size += as_command_string_field_size(key->set);

	if (rec->n_bin_names) {
		for (uint32_t i = 0; i < rec->n_bin_names; i++) {
			bb->size += as_command_string_operation_size(rec->bin_names[i]);
		}
	}
	else if (rec->ops) {
		size_t s = 0;
		as_status status = as_batch_estimate_ops(rec->ops, err, bb->buffers, &s, false);

		if (status != AEROSPIKE_OK) {
			return status;
		}
		bb->size += s;
	}
	return AEROSPIKE_OK;
}

static as_status
as_batch_records_size_old(
	as_vector* records, as_vector* offsets, as_batch_builder* bb, as_error* err
	)
{
	as_batch_read_record* prev = 0;
	uint32_t n_offsets = offsets->size;

	for (uint32_t i = 0; i < n_offsets; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(offsets, i);
		as_batch_read_record* rec = as_vector_get(records, offset);
		
		if (rec->type != AS_BATCH_READ) {
			return as_error_set_message(err, AEROSPIKE_ERR_PARAM,
										"Batch write operations not supported on older servers");
		}

		size_t row_begin = bb->size;
		bb->size += AS_DIGEST_VALUE_SIZE + sizeof(uint32_t);

		if (prev && strcmp(prev->key.ns, rec->key.ns) == 0 &&
			strcmp(prev->key.set, rec->key.set) == 0 &&
			prev->bin_names == rec->bin_names && prev->read_all_bins == rec->read_all_bins &&
			prev->ops == rec->ops) {
			// Can set repeat flag to save space.
			bb->size++;
		}
		else {
			// Size full message.
			as_status status = as_batch_read_record_size_old(&rec->key, rec, bb, err);

			if (status != AEROSPIKE_OK) {
				return status;
			}
			prev = rec;
		}
		as_batch_ns_bytes_add(bb->row_bytes_by_ns, rec->key.ns, bb->size - row_begin, 0);
	}
	return AEROSPIKE_OK;
}

static as_status
as_batch_keys_size_old(
	as_key* keys, as_vector* offsets, as_batch_read_record* rec, as_batch_builder* bb, as_error* err
	)
{
	as_key* prev = 0;
	uint32_t n_offsets = offsets->size;

	for (uint32_t i = 0; i < n_offsets; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(offsets, i);
		as_key* key = &keys[offset];

		size_t row_begin = bb->size;
		bb->size += AS_DIGEST_VALUE_SIZE + sizeof(uint32_t);

		if (prev && strcmp(prev->ns, key->ns) == 0 && strcmp(prev->set, key->set) == 0) {
			// Can set repeat flag to save space.
			bb->size++;
		}
		else {
			// Size full message.
			as_status status = as_batch_read_record_size_old(key, rec, bb, err);

			if (status != AEROSPIKE_OK) {
				return status;
			}
			prev = key;
		}
		as_batch_ns_bytes_add(bb->row_bytes_by_ns, key->ns, bb->size - row_begin, 0);
	}
	return AEROSPIKE_OK;
}

static uint8_t*
as_batch_header_write_old(
	uint8_t* p, const as_policy_batch* policy, uint32_t n_offsets, as_batch_builder* bb
	)
{
	bb->read_attr = AS_MSG_INFO1_READ;

	if (policy->read_mode_ap == AS_POLICY_READ_MODE_AP_ALL) {
		bb->read_attr |= AS_MSG_INFO1_READ_MODE_AP_ALL;
	}

	p = as_command_write_header_read(p, &policy->base, policy->read_mode_ap,
		policy->read_mode_sc, policy->read_touch_ttl_percent, policy->base.total_timeout,
		bb->field_count_header, 0, bb->read_attr | AS_MSG_INFO1_BATCH_INDEX, 0, 0);

	if (bb->filter_exp) {
		p = as_exp_write(bb->filter_exp, p);
	}
	return p;
}

static size_t
as_batch_records_write_old(
	const as_policy_batch* policy, as_vector* records, as_vector* offsets, as_batch_builder* bb,
	uint8_t* cmd
	)
{
	uint32_t n_offsets = offsets->size;
	uint8_t* p = as_batch_header_write_old(cmd, policy, n_offsets, bb);

	uint8_t* batch_field = p;
	p = as_command_write_field_header(p, AS_FIELD_BATCH_INDEX, 0);
	*(uint32_t*)p = cf_swap_to_be32(n_offsets);
	p += sizeof(uint32_t);
	*p++ = policy->allow_inline? 1 : 0;

	as_batch_read_record* prev = 0;

	for (uint32_t i = 0; i < n_offsets; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(offsets, i);
		*(uint32_t*)p = cf_swap_to_be32(offset);
		p += sizeof(uint32_t);
		
		as_batch_read_record* rec = as_vector_get(records, offset);
		memcpy(p, rec->key.digest.value, AS_DIGEST_VALUE_SIZE);
		p += AS_DIGEST_VALUE_SIZE;
		
		if (prev && strcmp(prev->key.ns, rec->key.ns) == 0 &&
			strcmp(prev->key.set, rec->key.set) == 0 &&
			prev->bin_names == rec->bin_names && prev->read_all_bins == rec->read_all_bins &&
			prev->ops == rec->ops) {
			// Can set repeat flag to save space.
			*p++ = BATCH_MSG_REPEAT;
		}
		else {
			// Write full message.
			*p++ = BATCH_MSG_READ;
			
			if (rec->bin_names) {
				*p++ = bb->read_attr;
				p = as_batch_write_fields(p, &rec->key, 0, (uint16_t)rec->n_bin_names);

				for (uint32_t i = 0; i < rec->n_bin_names; i++) {
					p = as_command_write_bin_name(p, rec->bin_names[i]);
				}
			}
			else if (rec->ops) {
				*p++ = bb->read_attr;
				p = as_batch_write_fields(p, &rec->key, 0, rec->ops->binops.size);
				p = as_batch_write_ops(p, rec->ops, bb->buffers);
			}
			else {
				*p++ = (bb->read_attr | (rec->read_all_bins? AS_MSG_INFO1_GET_ALL :
														 AS_MSG_INFO1_GET_NOBINDATA));

				p = as_batch_write_fields(p, &rec->key, 0, 0);
			}
			prev = rec;
		}
	}
	return as_batch_trailer_write(cmd, p, batch_field);
}

static size_t
as_batch_keys_write_old(
	const as_policy_batch* policy, as_key* keys, as_vector* offsets, as_batch_read_record* rec,
	as_batch_attr* attr, as_batch_builder* bb, uint8_t* cmd
	)
{
	uint32_t n_offsets = offsets->size;
	uint8_t* p = as_batch_header_write_old(cmd, policy, n_offsets, bb);

	uint8_t* batch_field = p;
	p = as_command_write_field_header(p, AS_FIELD_BATCH_INDEX, 0);
	*(uint32_t*)p = cf_swap_to_be32(n_offsets);
	p += sizeof(uint32_t);
	*p++ = policy->allow_inline? 1 : 0;

	as_key* prev = 0;

	for (uint32_t i = 0; i < n_offsets; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(offsets, i);
		*(uint32_t*)p = cf_swap_to_be32(offset);
		p += sizeof(uint32_t);

		as_key* key = &keys[offset];
		memcpy(p, key->digest.value, AS_DIGEST_VALUE_SIZE);
		p += AS_DIGEST_VALUE_SIZE;

		if (prev && strcmp(prev->ns, key->ns) == 0 && strcmp(prev->set, key->set) == 0) {
			// Can set repeat flag to save space.
			*p++ = BATCH_MSG_REPEAT;
		}
		else {
			// Write full message.
			*p++ = BATCH_MSG_READ;
			
			if (rec->bin_names) {
				*p++ = bb->read_attr;
				p = as_batch_write_fields(p, key, 0, (uint16_t)rec->n_bin_names);

				for (uint32_t i = 0; i < rec->n_bin_names; i++) {
					p = as_command_write_bin_name(p, rec->bin_names[i]);
				}
			}
			else if (rec->ops) {
				*p++ = bb->read_attr;
				p = as_batch_write_fields(p, key, 0, rec->ops->binops.size);
				p = as_batch_write_ops(p, rec->ops, bb->buffers);
			}
			else {
				*p++ = (bb->read_attr | attr->read_attr);
				p = as_batch_write_fields(p, key, 0, 0);
			}
			prev = key;
		}
	}
	return as_batch_trailer_write(cmd, p, batch_field);
}

//-----------------------------
// New Batch Protocol Functions
//-----------------------------

static uint8_t*
as_batch_header_write_new(
	uint8_t* p, const as_policy_batch* policy, uint32_t n_offsets, as_batch_builder* bb
	)
{
	uint8_t read_attr = AS_MSG_INFO1_BATCH_INDEX;

	if (policy->base.compress) {
		read_attr |= AS_MSG_INFO1_COMPRESS_RESPONSE;
	}

	p += 8;
	*p++ = 22;
	*p++ = read_attr;
	*p++ = 0;
	*p++ = 0;
	*p++ = as_command_info4_error_detail(policy->base.error_detail_verbosity);
	memset(p, 0, 9);
	p += 9;
	*(uint32_t*)p = cf_swap_to_be32(policy->base.total_timeout);
	p += sizeof(uint32_t);
	*(uint16_t*)p = cf_swap_to_be16(bb->field_count_header);
	p += sizeof(uint16_t);
	*(uint16_t*)p = 0;
	p += sizeof(uint16_t);

	if (bb->filter_exp) {
		p = as_exp_write(bb->filter_exp, p);
	}
	return p;
}

static inline bool
as_batch_equals_read(as_batch_read_record* prev, as_batch_read_record* rec)
{
	return prev->bin_names == rec->bin_names && prev->ops == rec->ops &&
		   prev->policy == rec->policy && prev->read_all_bins == rec->read_all_bins;
}

static inline bool
as_batch_equals_write(as_batch_builder* bb, as_batch_write_record* prev, as_batch_write_record* rec)
{
	if (!(prev->ops == rec->ops && prev->policy == rec->policy)) {
		return false;
	}
	return true;
}

static inline bool
as_batch_equals_apply(as_batch_builder* bb, as_batch_apply_record* prev, as_batch_apply_record* rec)
{
	if (!(prev->function == rec->function && prev->arglist == rec->arglist &&
		  prev->module == rec->module && prev->policy == rec->policy)) {
		return false;
	}
	return true;
}

static inline bool
as_batch_equals_remove(as_batch_builder* bb, as_batch_remove_record* prev, as_batch_remove_record* rec)
{
	if (!(prev->policy == rec->policy)) {
		return false;
	}
	return true;
}

static bool
as_batch_equals_records(
	as_batch_builder* bb, as_batch_base_record* prev, as_batch_base_record* rec, uint64_t ver,
	uint64_t ver_prev
	)
{
	if (! (prev && prev->type == rec->type && strcmp(prev->key.ns, rec->key.ns) == 0 &&
		strcmp(prev->key.set, rec->key.set) == 0 && ver == ver_prev)) {
		return false;
	}

	switch (rec->type) {
	case AS_BATCH_READ:
		return as_batch_equals_read((as_batch_read_record*)prev, (as_batch_read_record*)rec);

	case AS_BATCH_WRITE:
		return as_batch_equals_write(bb, (as_batch_write_record*)prev, (as_batch_write_record*)rec);

	case AS_BATCH_APPLY:
		return as_batch_equals_apply(bb, (as_batch_apply_record*)prev, (as_batch_apply_record*)rec);

	case AS_BATCH_REMOVE:
		return as_batch_equals_remove(bb, (as_batch_remove_record*)prev, (as_batch_remove_record*)rec);

	case AS_BATCH_TXN_VERIFY:
	case AS_BATCH_TXN_ROLL:
		return true;

	default:
		return false;
	}
}

static inline bool
as_batch_equals_keys(
	as_batch_attr* attr, as_key* prev, as_key* key, uint64_t ver,uint64_t ver_prev
	)
{
	return !attr->send_key && prev && strcmp(prev->ns, key->ns) == 0 &&
		strcmp(prev->set, key->set) == 0 && ver == ver_prev;
}

static inline void
as_batch_txn_size(uint64_t ver, as_batch_builder* bb, bool has_write)
{
	if (bb->txn) {
		bb->size += 8 + AS_FIELD_HEADER_SIZE;

		if (ver) {
			bb->size += 7 + AS_FIELD_HEADER_SIZE;
		}

		if (has_write && bb->txn->deadline != 0) {
			bb->size += 4 + AS_FIELD_HEADER_SIZE;
		}
	}
}

static as_status
as_batch_read_record_size(as_batch_read_record* rec, as_batch_builder* bb, as_error* err)
{
	// Always account for the info4 byte even though it is often zero. This can make the
	// command capacity slightly larger than the serialized command size.
	bb->size += 5; // read ttl(4) + info4(1)

	if (rec->bin_names) {
		for (uint32_t j = 0; j < rec->n_bin_names; j++) {
			bb->size += as_command_string_operation_size(rec->bin_names[j]);
		}
	}
	else if (rec->ops) {
		size_t s = 0;
		as_status status = as_batch_estimate_ops(rec->ops, err, bb->buffers, &s, false);

		if (status != AEROSPIKE_OK) {
			return status;
		}
		bb->size += s;
	}
	return AEROSPIKE_OK;
}

static as_status
as_batch_write_record_size(as_batch_write_record* rec, as_batch_builder* bb, as_error* err)
{
	// Always account for the info4 byte even though it's rarely used. This will likely result
	// in the command capacity being slightly larger than the actual command size.
	bb->size += 7; // gen(2) + ttl(4) + info4(1)

	bool has_write = false;

	as_operations* ops = rec->ops;
	uint32_t n_operations = ops->binops.size;

	for (uint32_t i = 0; i < n_operations; i++) {
		as_binop* op = &ops->binops.entries[i];

		if (as_op_is_write[op->op]) {
			has_write = true;
		}

		as_status status = as_command_bin_size(&op->bin, bb->buffers, &bb->size, err);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}

	if (! has_write) {
		return as_error_set_message(err, AEROSPIKE_ERR_PARAM,
									"Batch write operations do not contain a write");
	}
	return AEROSPIKE_OK;
}

static void
as_batch_apply_record_size(as_batch_apply_record* rec, as_batch_builder* bb)
{
	// Always account for the info4 byte even though it's rarely used. This will likely result
	// in the command capacity being slightly larger than the actual command size.
	bb->size += 7; // gen(2) + ttl(4) + info4(1)
	bb->size += as_command_string_field_size(rec->module);
	bb->size += as_command_string_field_size(rec->function);

	as_buffer buffer;
	as_serializer ser;
	as_msgpack_init(&ser);
	as_serializer_serialize(&ser, (as_val*)rec->arglist, &buffer);
	as_serializer_destroy(&ser);
	as_queue_push(bb->buffers, &buffer);
	bb->size += as_command_field_size(buffer.size);
}

static inline void
as_batch_remove_record_size(as_batch_builder* bb)
{
	// Always account for the info4 byte even though it is often zero. This can make the
	// command capacity slightly larger than the serialized command size.
	bb->size += 7; // gen(2) + ttl(4) + info4(1)
}

static inline void
as_batch_txn_verify_size(uint64_t ver, as_batch_builder* bb)
{
	bb->size += 1; // info4(1)

	if (ver != 0) {
		bb->size += 7 + AS_FIELD_HEADER_SIZE;
	}
}

static inline void
as_batch_txn_roll_size(as_batch_builder* bb)
{
	bb->size += 1; // info4(1)
}

static void
as_batch_size_fields(as_key* key, as_exp* filter_exp, as_policy_key key_policy, as_batch_builder* bb)
{
	if (filter_exp) {
		bb->size += filter_exp->packed_sz + AS_FIELD_HEADER_SIZE;
	}
	
	if (key_policy == AS_POLICY_KEY_SEND ) {
		bb->size += as_command_user_key_size(key);
	}
}

static inline as_policy_key
as_batch_resolve_send_key_write(as_batch_builder* bb, as_batch_write_record* rec)
{
	// Resolve from cluster send_key default or record specific send_key policy.
	// Dynamic config settings have aleady been merged into cluster defaults.
	if (bb->defs->batch_write.key == AS_POLICY_KEY_SEND ||
	   (rec->policy && rec->policy->key == AS_POLICY_KEY_SEND)) {
		return AS_POLICY_KEY_SEND;
	}
	return AS_POLICY_KEY_DIGEST;
}

static inline as_policy_key
as_batch_resolve_send_key_apply(as_batch_builder* bb, as_batch_apply_record* rec)
{
	if (bb->defs->batch_apply.key == AS_POLICY_KEY_SEND ||
	   (rec->policy && rec->policy->key == AS_POLICY_KEY_SEND)) {
		return AS_POLICY_KEY_SEND;
	}
	return AS_POLICY_KEY_DIGEST;
}

static inline as_policy_key
as_batch_resolve_send_key_remove(as_batch_builder* bb, as_batch_remove_record* rec)
{
	if (bb->defs->batch_remove.key == AS_POLICY_KEY_SEND ||
	   (rec->policy && rec->policy->key == AS_POLICY_KEY_SEND)) {
		return AS_POLICY_KEY_SEND;
	}
	return AS_POLICY_KEY_DIGEST;
}

static as_policy_key
as_batch_resolve_send_key(as_batch_builder* bb, as_batch_base_record* rec)
{
	switch (rec->type) {
	default:
	case AS_BATCH_READ:
	case AS_BATCH_TXN_VERIFY:
	case AS_BATCH_TXN_ROLL:
		return AS_POLICY_KEY_DIGEST;

	case AS_BATCH_WRITE:
		return as_batch_resolve_send_key_write(bb, (as_batch_write_record*)rec);

	case AS_BATCH_APPLY:
		return as_batch_resolve_send_key_apply(bb, (as_batch_apply_record*)rec);

	case AS_BATCH_REMOVE:
		return as_batch_resolve_send_key_remove(bb, (as_batch_remove_record*)rec);
	}
}

static as_status
as_batch_records_size_new(
	as_vector* records, as_vector* offsets, as_batch_builder* bb, as_error* err
	)
{
	as_batch_base_record* prev = NULL;
	uint64_t ver_prev = 0;
	as_status status;
	uint32_t n_offsets = offsets->size;

	for (uint32_t i = 0; i < n_offsets; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(offsets, i);
		as_batch_base_record* rec = as_vector_get(records, offset);
		uint64_t ver = bb->versions ? bb->versions[offset] : 0;
		as_policy_key send_key = as_batch_resolve_send_key(bb, rec);

		size_t row_begin = bb->size;
		bb->size += AS_DIGEST_VALUE_SIZE + sizeof(uint32_t);

		if (!send_key && as_batch_equals_records(bb, prev, rec, ver, ver_prev)) {
			// Can set repeat flag to save space.
			bb->size++;
		}
		else {
			// Size full message.
			as_key* key = &rec->key;
			
			bb->size += 8; // repeat(1) + info(3) + n_fields(2) + n_ops(2)
			bb->size += as_command_string_field_size(key->ns);
			bb->size += as_command_string_field_size(key->set);
			as_batch_txn_size(ver, bb, rec->has_write);

			switch (rec->type) {
				case AS_BATCH_READ: {
					as_batch_read_record* br = (as_batch_read_record*)rec;
					
					if (br->policy) {
						as_batch_size_fields(key, br->policy->filter_exp, AS_POLICY_KEY_DIGEST, bb);
					}
					status = as_batch_read_record_size(br, bb, err);
					break;
				}
			
				case AS_BATCH_WRITE: {
					as_batch_write_record* bw = (as_batch_write_record*)rec;
					as_exp* filter_exp = (bw->policy) ? bw->policy->filter_exp : bb->defs->batch_write.filter_exp;

					as_batch_size_fields(key, filter_exp, send_key, bb);
					status = as_batch_write_record_size(bw, bb, err);
					break;
				}

				case AS_BATCH_APPLY: {
					as_batch_apply_record* ba = (as_batch_apply_record*)rec;
					as_exp* filter_exp = (ba->policy) ? ba->policy->filter_exp : bb->defs->batch_apply.filter_exp;

					as_batch_size_fields(key, filter_exp, send_key, bb);
					as_batch_apply_record_size(ba, bb);
					status = AEROSPIKE_OK;
					break;
				}
			
				case AS_BATCH_REMOVE: {
					as_batch_remove_record* brm = (as_batch_remove_record*)rec;
					as_exp* filter_exp = (brm->policy) ? brm->policy->filter_exp : bb->defs->batch_remove.filter_exp;

					as_batch_size_fields(key, filter_exp, send_key, bb);
					as_batch_remove_record_size(bb);
					status = AEROSPIKE_OK;
					break;
				}
			
				case AS_BATCH_TXN_VERIFY: {
					as_batch_txn_verify_size(ver, bb);
					status = AEROSPIKE_OK;
					break;
				}

				case AS_BATCH_TXN_ROLL: {
					as_batch_txn_roll_size(bb);
					status = AEROSPIKE_OK;
					break;
				}

				default: {
					status = as_error_update(err, AEROSPIKE_ERR_PARAM, "Invalid batch rec type: %u", rec->type);
					break;
				}
			}
			
			if (status != AEROSPIKE_OK) {
				return status;
			}
			prev = rec;
			ver_prev = ver;
		}
		as_batch_ns_bytes_add(bb->row_bytes_by_ns, rec->key.ns, bb->size - row_begin, 0);
	}
	return AEROSPIKE_OK;
}

static void
as_batch_init_size(as_batch_builder* bb)
{
	bb->size = AS_HEADER_SIZE + AS_FIELD_HEADER_SIZE + sizeof(uint32_t) + 1;

	if (bb->filter_exp) {
		bb->size += AS_FIELD_HEADER_SIZE + bb->filter_exp->packed_sz;
		bb->field_count_header = 2;
	}
	else {
		bb->field_count_header = 1;
	}
}

static as_status
as_batch_records_size(
	as_vector* records, as_vector* offsets, as_batch_builder* bb, as_error* err
	)
{
	as_batch_init_size(bb);

	if (bb->batch_any) {
		return as_batch_records_size_new(records, offsets, bb, err);
	}
	else {
		return as_batch_records_size_old(records, offsets, bb, err);
	}
}

static void
as_batch_attr_read_header(as_batch_attr* attr, const as_policy_batch* p)
{
	attr->filter_exp = NULL;
	attr->read_attr = AS_MSG_INFO1_READ;

	if (p->read_mode_ap == AS_POLICY_READ_MODE_AP_ALL) {
		attr->read_attr |= AS_MSG_INFO1_READ_MODE_AP_ALL;
	}

	attr->write_attr = 0;

	switch (p->read_mode_sc) {
	default:
	case AS_POLICY_READ_MODE_SC_SESSION:
		attr->info_attr = 0;
		break;
	case AS_POLICY_READ_MODE_SC_LINEARIZE:
		attr->info_attr = AS_MSG_INFO3_SC_READ_TYPE;
		break;
	case AS_POLICY_READ_MODE_SC_ALLOW_REPLICA:
		attr->info_attr = AS_MSG_INFO3_SC_READ_RELAX;
		break;
	case AS_POLICY_READ_MODE_SC_ALLOW_UNAVAILABLE:
		attr->info_attr = AS_MSG_INFO3_SC_READ_TYPE | AS_MSG_INFO3_SC_READ_RELAX;
		break;
	}
	attr->info4_attr = as_command_info4_error_detail(p->base.error_detail_verbosity);
	attr->ttl = p->read_touch_ttl_percent;
	attr->gen = 0;
	attr->has_write = false;
	attr->send_key = false;
}

static void
as_batch_attr_read_row(
	as_batch_attr* attr, const as_policy_batch_read* p, uint8_t error_detail_verbosity
	)
{
	attr->filter_exp = p->filter_exp;
	attr->read_attr = AS_MSG_INFO1_READ;

	if (p->read_mode_ap == AS_POLICY_READ_MODE_AP_ALL) {
		attr->read_attr |= AS_MSG_INFO1_READ_MODE_AP_ALL;
	}

	attr->write_attr = 0;

	switch (p->read_mode_sc) {
	default:
	case AS_POLICY_READ_MODE_SC_SESSION:
		attr->info_attr = 0;
		break;
	case AS_POLICY_READ_MODE_SC_LINEARIZE:
		attr->info_attr = AS_MSG_INFO3_SC_READ_TYPE;
		break;
	case AS_POLICY_READ_MODE_SC_ALLOW_REPLICA:
		attr->info_attr = AS_MSG_INFO3_SC_READ_RELAX;
		break;
	case AS_POLICY_READ_MODE_SC_ALLOW_UNAVAILABLE:
		attr->info_attr = AS_MSG_INFO3_SC_READ_TYPE | AS_MSG_INFO3_SC_READ_RELAX;
		break;
	}
	attr->info4_attr = as_command_info4_error_detail(error_detail_verbosity);
	attr->ttl = p->read_touch_ttl_percent;
	attr->gen = 0;
	attr->has_write = false;
	attr->send_key = false;
}

static void
as_batch_attr_read_adjust_ops(as_batch_attr* attr, as_operations* ops)
{
	for (uint16_t i = 0; i < ops->binops.size; i++) {
		as_binop* op = &ops->binops.entries[i];

		if (op->op == AS_OPERATOR_READ && op->bin.name[0] == 0) {
			attr->read_attr |= AS_MSG_INFO1_GET_ALL;
			return;
		}
	}
}

static inline void
as_batch_attr_read_adjust(as_batch_attr* attr, bool read_all_bins)
{
	if (read_all_bins) {
		attr->read_attr |= AS_MSG_INFO1_GET_ALL;
	}
	else {
		attr->read_attr |= AS_MSG_INFO1_GET_NOBINDATA;
	}
}

static void
as_batch_attr_write(
	as_batch_attr* attr, as_operations* ops, const as_policy_batch_write* p,
	uint8_t error_detail_verbosity, as_policy_key policy_key, bool durable_delete
)
{
	attr->filter_exp = p->filter_exp;
	attr->read_attr = 0;
	attr->write_attr = AS_MSG_INFO2_WRITE | AS_MSG_INFO2_RESPOND_ALL_OPS;

	for (uint16_t i = 0; i < ops->binops.size; i++) {
		as_binop* op = &ops->binops.entries[i];

		if (! as_op_is_write[op->op]) {
			attr->read_attr |= AS_MSG_INFO1_READ;
		}

		if (op->op == AS_OPERATOR_READ && op->bin.name[0] == 0) {
			attr->read_attr |= AS_MSG_INFO1_GET_ALL;
			// When GET_ALL is specified, RESPOND_ALL_OPS must be disabled.
			attr->write_attr &= ~AS_MSG_INFO2_RESPOND_ALL_OPS;
		}
	}

	attr->info_attr = 0;
	attr->ttl = (ops->ttl == AS_RECORD_CLIENT_DEFAULT_TTL && p)? p->ttl : ops->ttl;
	attr->gen = 0;
	attr->has_write = true;
	attr->send_key = (policy_key == AS_POLICY_KEY_SEND);

	switch (p->gen) {
	default:
	case AS_POLICY_GEN_IGNORE:
		break;
	case AS_POLICY_GEN_EQ:
		attr->gen = ops->gen;
		attr->write_attr |= AS_MSG_INFO2_GENERATION;
		break;
	case AS_POLICY_GEN_GT:
		attr->gen = ops->gen;
		attr->write_attr |= AS_MSG_INFO2_GENERATION_GT;
		break;
	}

	switch (p->exists) {
	case AS_POLICY_EXISTS_IGNORE:
		break;
	case AS_POLICY_EXISTS_UPDATE:
		attr->info_attr |= AS_MSG_INFO3_UPDATE_ONLY;
		break;
	case AS_POLICY_EXISTS_CREATE_OR_REPLACE:
		attr->info_attr |= AS_MSG_INFO3_CREATE_OR_REPLACE;
		break;
	case AS_POLICY_EXISTS_REPLACE:
		attr->info_attr |= AS_MSG_INFO3_REPLACE_ONLY;
		break;
	case AS_POLICY_EXISTS_CREATE:
		attr->write_attr |= AS_MSG_INFO2_CREATE_ONLY;
		break;
	}

	if (durable_delete) {
		attr->write_attr |= AS_MSG_INFO2_DURABLE_DELETE;
	}

	if (p->commit_level == AS_POLICY_COMMIT_LEVEL_MASTER) {
		attr->info_attr |= AS_MSG_INFO3_COMMIT_MASTER;
	}

	attr->info4_attr = as_command_info4_error_detail(error_detail_verbosity);

	if (p->on_locking_only) {
		attr->info4_attr |= AS_MSG_INFO4_TXN_ON_LOCKING_ONLY;
	}
}

static void
as_batch_attr_apply(
	as_batch_attr* attr, const as_policy_batch_apply* p, uint8_t error_detail_verbosity,
	as_policy_key policy_key, bool durable_delete
	)
{
	attr->filter_exp = p->filter_exp;
	attr->read_attr = 0;
	attr->write_attr = AS_MSG_INFO2_WRITE;
	attr->info_attr = 0;
	attr->ttl = p->ttl;
	attr->gen = 0;
	attr->has_write = true;
	attr->send_key = (policy_key == AS_POLICY_KEY_SEND);

	if (durable_delete) {
		attr->write_attr |= AS_MSG_INFO2_DURABLE_DELETE;
	}

	if (p->commit_level == AS_POLICY_COMMIT_LEVEL_MASTER) {
		attr->info_attr |= AS_MSG_INFO3_COMMIT_MASTER;
	}

	attr->info4_attr = as_command_info4_error_detail(error_detail_verbosity);

	if (p->on_locking_only) {
		attr->info4_attr |= AS_MSG_INFO4_TXN_ON_LOCKING_ONLY;
	}
}

static void
as_batch_attr_remove(
	as_batch_attr* attr, const as_policy_batch_remove* p, uint8_t error_detail_verbosity,
	as_policy_key policy_key, bool durable_delete
	)
{
	attr->filter_exp = p->filter_exp;
	attr->read_attr = 0;
	attr->write_attr = AS_MSG_INFO2_WRITE | AS_MSG_INFO2_RESPOND_ALL_OPS | AS_MSG_INFO2_DELETE;
	attr->info_attr = 0;
	attr->ttl = 0;
	attr->gen = 0;
	attr->has_write = true;
	attr->send_key = (policy_key == AS_POLICY_KEY_SEND);

	switch (p->gen) {
	default:
	case AS_POLICY_GEN_IGNORE:
		break;
	case AS_POLICY_GEN_EQ:
		attr->gen = p->generation;
		attr->write_attr |= AS_MSG_INFO2_GENERATION;
		break;
	case AS_POLICY_GEN_GT:
		attr->gen = p->generation;
		attr->write_attr |= AS_MSG_INFO2_GENERATION_GT;
		break;
	}

	if (durable_delete) {
		attr->write_attr |= AS_MSG_INFO2_DURABLE_DELETE;
	}

	if (p->commit_level == AS_POLICY_COMMIT_LEVEL_MASTER) {
		attr->info_attr |= AS_MSG_INFO3_COMMIT_MASTER;
	}

	attr->info4_attr = as_command_info4_error_detail(error_detail_verbosity);
}

static uint8_t*
as_batch_write_fields_all(
	uint8_t* p, as_key* key, as_txn* txn, uint64_t ver, as_batch_attr* attr, as_exp* filter,
	uint16_t n_fields, uint16_t n_ops
	)
{
	if (txn) {
		n_fields++;

		if (ver) {
			n_fields++;
		}

		if (attr->has_write && txn->deadline != 0) {
			n_fields++;
		}
	}

	if (filter) {
		n_fields++;
	}

	if (attr->send_key) {
		n_fields++;
	}

	p = as_batch_write_fields(p, key, n_fields, n_ops);

	if (txn) {
		p = as_command_write_field_uint64_le(p, AS_FIELD_TXN_ID, txn->id);

		if (ver) {
			p = as_command_write_field_version(p, ver);
		}

		if (attr->has_write && txn->deadline != 0) {
			p = as_command_write_field_uint32_le(p, AS_FIELD_TXN_DEADLINE, txn->deadline);
		}
	}

	if (filter) {
		p = as_exp_write(filter, p);
	}

	if (attr->send_key) {
		p = as_command_write_user_key(p, key);
	}
	return p;
}

static uint8_t*
as_batch_write_read(
	uint8_t* p, as_key* key, as_txn* txn, uint64_t ver, as_batch_attr* attr, as_exp* filter,
	uint16_t n_ops
	)
{
	if (attr->info4_attr) {
		*p++ = (BATCH_MSG_INFO | BATCH_MSG_TTL | BATCH_MSG_INFO4);
		*p++ = attr->read_attr;
		*p++ = attr->write_attr;
		*p++ = attr->info_attr;
		*p++ = attr->info4_attr;
	}
	else {
		*p++ = (BATCH_MSG_INFO | BATCH_MSG_TTL);
		*p++ = attr->read_attr;
		*p++ = attr->write_attr;
		*p++ = attr->info_attr;
	}
	*(uint32_t*)p = cf_swap_to_be32(attr->ttl);
	p += sizeof(uint32_t);
	p = as_batch_write_fields_all(p, key, txn, ver, attr, filter, 0, n_ops);
	return p;
}

static uint8_t*
as_batch_write_write(
	uint8_t* p, as_key* key, as_txn* txn, uint64_t ver, as_batch_attr* attr, as_exp* filter,
	uint16_t n_fields, uint16_t n_ops
	)
{
	if (attr->info4_attr) {
		*p++ = (BATCH_MSG_INFO | BATCH_MSG_GEN | BATCH_MSG_TTL | BATCH_MSG_INFO4);
		*p++ = attr->read_attr;
		*p++ = attr->write_attr;
		*p++ = attr->info_attr;
		*p++ = attr->info4_attr;
	}
	else {
		*p++ = (BATCH_MSG_INFO | BATCH_MSG_GEN | BATCH_MSG_TTL);
		*p++ = attr->read_attr;
		*p++ = attr->write_attr;
		*p++ = attr->info_attr;
	}
	*(uint16_t*)p = cf_swap_to_be16(attr->gen);
	p += sizeof(uint16_t);
	*(uint32_t*)p = cf_swap_to_be32(attr->ttl);
	p += sizeof(uint32_t);
	p = as_batch_write_fields_all(p, key, txn, ver, attr, filter, n_fields, n_ops);
	return p;
}

static uint8_t*
as_batch_write_txn_verify(uint8_t* p, as_key* key, uint64_t ver, uint8_t error_detail_verbosity)
{
	*p++ = (BATCH_MSG_INFO | BATCH_MSG_INFO4);
	*p++ = (AS_MSG_INFO1_READ | AS_MSG_INFO1_GET_NOBINDATA);
	*p++ = 0;
	*p++ = AS_MSG_INFO3_SC_READ_TYPE;
	*p++ = AS_MSG_INFO4_TXN_VERIFY_READ | as_command_info4_error_detail(error_detail_verbosity);

	if (ver) {
		p = as_batch_write_fields(p, key, 1, 0);
		p = as_command_write_field_version(p, ver);
	}
	else {
		p = as_batch_write_fields(p, key, 0, 0);
	}
	return p;
}

static uint8_t*
as_batch_write_txn_roll(
	uint8_t* p, as_key* key, as_txn* txn, uint64_t ver, uint8_t txn_attr, uint8_t error_detail_verbosity
	)
{
	*p++ = (BATCH_MSG_INFO | BATCH_MSG_INFO4);
	*p++ = 0;
	*p++ = (AS_MSG_INFO2_WRITE | AS_MSG_INFO2_DURABLE_DELETE);
	*p++ = 0;
	*p++ = txn_attr | as_command_info4_error_detail(error_detail_verbosity);

	uint16_t n_fields = 0;

	if (txn) {
		n_fields++;

		if (ver) {
			n_fields++;
		}

		if (txn->deadline) {
			n_fields++;
		}
	}

	p = as_batch_write_fields(p, key, n_fields, 0);

	if (txn) {
		p = as_command_write_field_uint64_le(p, AS_FIELD_TXN_ID, txn->id);

		if (ver) {
			p = as_command_write_field_version(p, ver);
		}

		if (txn->deadline) {
			p = as_command_write_field_uint32_le(p, AS_FIELD_TXN_DEADLINE, txn->deadline);
		}
	}
	return p;
}

static uint8_t*
as_batch_write_bin_names(
	uint8_t* p, as_key* key, as_txn* txn, uint64_t ver, as_batch_attr* attr, as_exp* filter,
	const char** bins, uint16_t n_bins
	)
{
	p = as_batch_write_read(p, key, txn, ver, attr, filter, n_bins);

	for (uint32_t j = 0; j < n_bins; j++) {
		p = as_command_write_bin_name(p, bins[j]);
	}
	return p;
}

static uint8_t*
as_batch_write_operations(
	uint8_t* p, as_key* key, as_txn* txn, uint64_t ver, as_batch_attr* attr, as_exp* filter, const as_operations* ops,
	as_queue* buffers
	)
{
	uint16_t n_ops = (uint16_t)ops->binops.size;

	if (attr->has_write) {
		p = as_batch_write_write(p, key, txn, ver, attr, filter, 0, n_ops);
	}
	else {
		p = as_batch_write_read(p, key, txn, ver, attr, filter, n_ops);
	}
	p = as_batch_write_ops(p, ops, buffers);
	return p;
}

static uint8_t*
as_batch_write_udf(
	uint8_t* p, as_key* key, as_txn* txn, uint64_t ver, as_batch_apply_record* rec, as_batch_attr* attr, as_exp* filter,
	as_queue* buffers
	)
{
	p = as_batch_write_write(p, key, txn, ver, attr, filter, 3, 0);
	p = as_command_write_field_string(p, AS_FIELD_UDF_PACKAGE_NAME, rec->module);
	p = as_command_write_field_string(p, AS_FIELD_UDF_FUNCTION, rec->function);

	as_buffer buffer;
	as_queue_pop(buffers, &buffer);
	p = as_command_write_field_buffer(p, AS_FIELD_UDF_ARGLIST, &buffer);
	as_buffer_destroy(&buffer);
	return p;
}

static size_t
as_batch_records_write_new(
	const as_policy_batch* policy, as_vector* records, as_vector* offsets, as_batch_builder* bb,
	uint8_t* cmd
	)
{
	uint32_t n_offsets = offsets->size;
	uint8_t* p = as_batch_header_write_new(cmd, policy, n_offsets, bb);

	uint8_t* batch_field = p;
	p = as_command_write_field_header(p, AS_FIELD_BATCH_INDEX, 0);
	*(uint32_t*)p = cf_swap_to_be32(n_offsets);
	p += sizeof(uint32_t);
	*p++ = as_batch_get_flags(policy);

	as_txn* txn = bb->txn;
	as_batch_base_record* prev = NULL;
	uint64_t ver_prev = 0;
	as_batch_attr attr;

	for (uint32_t i = 0; i < n_offsets; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(offsets, i);
		*(uint32_t*)p = cf_swap_to_be32(offset);
		p += sizeof(uint32_t);
		
		as_batch_base_record* rec = as_vector_get(records, offset);
		uint64_t ver = bb->versions ? bb->versions[offset] : 0;

		memcpy(p, rec->key.digest.value, AS_DIGEST_VALUE_SIZE);
		p += AS_DIGEST_VALUE_SIZE;
		
		as_policy_key send_key = as_batch_resolve_send_key(bb, rec);

		if (!send_key && as_batch_equals_records(bb, prev, rec, ver, ver_prev)) {
			// Can set repeat flag to save space.
			*p++ = BATCH_MSG_REPEAT;
		}
		else {
			// Write full message.
			switch (rec->type) {
				case AS_BATCH_READ: {
					as_batch_read_record* br = (as_batch_read_record*)rec;

					if (br->policy) {
						as_batch_attr_read_row(&attr, br->policy, policy->base.error_detail_verbosity);
					}
					else {
						as_batch_attr_read_header(&attr, policy);
					}

					if (br->bin_names) {
						p = as_batch_write_bin_names(p, &br->key, txn, ver, &attr, attr.filter_exp,
							(const char**)br->bin_names, br->n_bin_names);
					}
					else if (br->ops) {
						as_batch_attr_read_adjust_ops(&attr, br->ops);
						p = as_batch_write_operations(p, &br->key, txn, ver, &attr, attr.filter_exp, br->ops,
							bb->buffers);
					}
					else {
						as_batch_attr_read_adjust(&attr, br->read_all_bins);
						p = as_batch_write_read(p, &br->key, txn, ver, &attr, attr.filter_exp, 0);
					}
					break;
				}

				case AS_BATCH_WRITE: {
					as_batch_write_record* bw = (as_batch_write_record*)rec;
					const as_policy_batch_write* pbw;
					bool durable_delete;

					if (bw->policy) {
						pbw = bw->policy;

						if (bb->config_bitmap) {
							durable_delete = as_field_is_set(bb->config_bitmap, AS_BATCH_WRITE_DURABLE_DELETE)?
								bb->defs->batch_write.durable_delete : pbw->durable_delete;
						}
						else {
							durable_delete = pbw->durable_delete;
						}
					}
					else {
						pbw = &bb->defs->batch_write;
						durable_delete = pbw->durable_delete;
					}

					as_batch_attr_write(&attr, bw->ops, pbw, policy->base.error_detail_verbosity, send_key,
						durable_delete);
					p = as_batch_write_operations(p, &bw->key, txn, ver, &attr, attr.filter_exp, bw->ops,
						bb->buffers);
					break;
				}

				case AS_BATCH_APPLY: {
					as_batch_apply_record* ba = (as_batch_apply_record*)rec;
					const as_policy_batch_apply* pba;
					bool durable_delete;

					if (ba->policy) {
						pba = ba->policy;

						if (bb->config_bitmap) {
							durable_delete = as_field_is_set(bb->config_bitmap, AS_BATCH_UDF_DURABLE_DELETE)?
								bb->defs->batch_apply.durable_delete : pba->durable_delete;
						}
						else {
							durable_delete = pba->durable_delete;
						}
					}
					else {
						pba = &bb->defs->batch_apply;
						durable_delete = pba->durable_delete;
					}

					as_batch_attr_apply(&attr, pba, policy->base.error_detail_verbosity, send_key,
						durable_delete);
					p = as_batch_write_udf(p, &ba->key, txn, ver, ba, &attr, attr.filter_exp, bb->buffers);
					break;
				}

				case AS_BATCH_REMOVE: {
					as_batch_remove_record* brm = (as_batch_remove_record*)rec;
					const as_policy_batch_remove* pbr;
					bool durable_delete;

					if (brm->policy) {
						pbr = brm->policy;

						if (bb->config_bitmap) {
							durable_delete = as_field_is_set(bb->config_bitmap, AS_BATCH_DELETE_DURABLE_DELETE)?
								bb->defs->batch_remove.durable_delete : pbr->durable_delete;
						}
						else {
							durable_delete = pbr->durable_delete;
						}
					}
					else {
						pbr = &bb->defs->batch_remove;
						durable_delete = pbr->durable_delete;
					}

					as_batch_attr_remove(&attr, pbr, policy->base.error_detail_verbosity, send_key,
						durable_delete);
					p = as_batch_write_write(p, &brm->key, txn, ver, &attr, attr.filter_exp, 0, 0);
					break;
				}

				case AS_BATCH_TXN_VERIFY: {
					p = as_batch_write_txn_verify(p, &rec->key, ver, policy->base.error_detail_verbosity);
					break;
				}

				case AS_BATCH_TXN_ROLL: {
					p = as_batch_write_txn_roll(p, &rec->key, txn, ver, bb->txn_attr,
						policy->base.error_detail_verbosity);
					break;
				}
			}
			prev = rec;
			ver_prev = ver;
		}
	}
	return as_batch_trailer_write(cmd, p, batch_field);
}

static inline size_t
as_batch_records_write(
	const as_policy_batch* policy, as_vector* records, as_vector* offsets, as_batch_builder* bb,
	uint8_t* cmd
	)
{
	if (bb->batch_any) {
		return as_batch_records_write_new(policy, records, offsets, bb, cmd);
	}
	else {
		return as_batch_records_write_old(policy, records, offsets, bb, cmd);
	}
}

static void
as_batch_replica_init(
	as_cluster* cluster, as_batch_replica* rep, const as_policy_batch* policy, bool has_write
	)
{
	if (has_write) {
		rep->replica = as_command_write_replica(policy->replica);
		rep->replica_sc = rep->replica;
		rep->replica_index = as_replica_index_init_write(cluster, rep->replica);
		rep->replica_index_sc = rep->replica_index;
		return;
	}

	rep->replica = policy->replica;
	rep->replica_index = as_replica_index_init_read(cluster, rep->replica);

	switch (policy->read_mode_sc) {
		case AS_POLICY_READ_MODE_SC_SESSION:
			rep->replica_sc = AS_POLICY_REPLICA_MASTER;
			rep->replica_index_sc = 0;
			break;

		case AS_POLICY_READ_MODE_SC_LINEARIZE:
			if  (rep->replica == AS_POLICY_REPLICA_PREFER_RACK) {
				rep->replica_sc = AS_POLICY_REPLICA_SEQUENCE;
				rep->replica_index_sc = 0;
			}
			else {
				rep->replica_sc = rep->replica;
				rep->replica_index_sc = rep->replica_index;
			}
			break;

		default:
			rep->replica_sc = rep->replica;
			rep->replica_index_sc = rep->replica_index;
			break;
	}
}

static as_status
as_batch_get_node(
	as_cluster* cluster, const as_key* key, const as_batch_replica* rep, bool has_write,
	as_node* prev_node, as_node** node_pp
	)
{
	as_error err;
	as_partition_info pi;
	as_status status = as_partition_info_init(&pi, cluster, &err, key);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	as_policy_replica replica;
	uint8_t replica_index;

	if (has_write || !pi.sc_mode) {
		replica = rep->replica;
		replica_index = rep->replica_index;
	}
	else {
		replica = rep->replica_sc;
		replica_index = rep->replica_index_sc;
	}

	as_node* node = as_partition_get_node(cluster, pi.ns, pi.partition, prev_node, replica,
		pi.replica_size, &replica_index);

	if (! node) {
		*node_pp = NULL;
		return AEROSPIKE_ERR_INVALID_NODE;
	}

	*node_pp = node;
	return AEROSPIKE_OK;
}

static inline const char*
as_batch_key_ns(as_vector* records, as_key* keys, uint32_t offset)
{
	if (keys) {
		return keys[offset].ns;
	}

	as_batch_base_record* rec = as_vector_get(records, offset);
	return rec->key.ns;
}

// Namespace of the keys in one node sub-batch, used for its namespace metrics.
// A sub-batch with keys from more than one namespace records its errors and timeouts under the
// empty namespace, splits its bytes between the namespaces of its keys, and adds its latency
// sample to each of them. See as_batch_ns_bytes_create(). A split retry keeps the namespace of the sub-batch it came from.
// See as_node_prepare_metrics().
static const char*
as_batch_offsets_ns(as_cluster* cluster, as_vector* offsets, as_vector* records, as_key* keys)
{
	const char* ns = NULL;

	for (uint32_t i = 0; i < offsets->size; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(offsets, i);
		const char* key_ns = as_batch_key_ns(records, keys, offset);

		if (! ns) {
			ns = key_ns;
		}
		else if (strcmp(ns, key_ns) != 0) {
			return NULL;
		}
	}

	if (! ns) {
		return NULL;
	}

	// Must use global namespace due to reference equality logic in as_node_find_namespace().
	return as_partition_tables_get_ns(cluster, ns);
}

static const char*
as_batch_task_ns(as_batch_task* task)
{
	as_cluster* cluster = task->as->cluster;

	if (task->type == BATCH_TYPE_RECORDS) {
		as_batch_task_records* btr = (as_batch_task_records*)task;
		return as_batch_offsets_ns(cluster, &task->offsets, btr->records, NULL);
	}

	as_batch_task_keys* btk = (as_batch_task_keys*)task;
	return as_batch_offsets_ns(cluster, &task->offsets, NULL, btk->keys);
}

// Namespace of the node command's metrics. See as_batch_offsets_ns().
static inline const char*
as_batch_command_ns(as_batch_task* task, const as_command* parent)
{
	if (parent) {
		// Split retry mode. Keep the namespace of the sub-batch this one came from.
		return parent->ns;
	}
	return as_batch_task_ns(task);
}

static inline void
as_batch_command_init(
	as_command* cmd, as_batch_task* task, const as_policy_batch* policy, uint8_t* buf, size_t size,
	const char* ns, const as_command* parent
	)
{
	cmd->cluster = task->as->cluster;
	cmd->policy = &policy->base;
	cmd->node = task->node;
	cmd->key = NULL;       // Not referenced when node set.
	cmd->partition = NULL; // Not referenced when node set.
	cmd->parse_results_fn = as_batch_parse_records;
	cmd->udata = task;
	cmd->buf = buf;
	cmd->buf_size = size;
	cmd->partition_id = 0; // Not referenced when node set.
	cmd->replica = task->replica;
	cmd->latency_type = AS_LATENCY_TYPE_BATCH;

	// Note: Do not set flags to AS_COMMAND_FLAGS_LINEARIZE because AP and SC replicas
	// are tracked separately for batch (cmd->master and cmd->master_sc).
	// SC master/replica switch is done in as_batch_retry().
	cmd->flags = AS_COMMAND_FLAGS_BATCH;

	if (! task->has_write) {
		cmd->flags |= AS_COMMAND_FLAGS_READ;
	}

	cmd->ns = ns;

	if (! parent) {
		// Normal batch.
		cmd->replica_index = task->replica_index;
		cmd->replica_index_sc = task->replica_index_sc;
		as_command_start_timer(cmd);
	}
	else {
		// Split retry mode.  Do not reset timer.
		cmd->replica_index = parent->replica_index;
		cmd->replica_index_sc = parent->replica_index_sc;
		cmd->iteration = parent->iteration;
		cmd->socket_timeout = parent->socket_timeout;
		cmd->total_timeout = parent->total_timeout;
		cmd->max_retries = parent->max_retries;
		cmd->deadline_ms = parent->deadline_ms;
		cmd->sent = parent->sent;
	}
}

static inline void
as_batch_builder_set_node(as_batch_builder* bb, as_node* node)
{
	bb->batch_any = (node->features & AS_FEATURES_BATCH_ANY);
}

static inline void
as_batch_builder_destroy(as_batch_builder* bb)
{
	as_buffers_destroy(bb->buffers);
}

static void
as_batch_set_doubt_records(as_batch_task_records* btr, as_error* err)
{
	if (!err->in_doubt) {
		return;
	}

	as_txn* txn = btr->base.txn;
	uint32_t offsets_size = btr->base.offsets.size;

	for (uint32_t i = 0; i < offsets_size; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(&btr->base.offsets, i);
		as_batch_base_record* rec = as_vector_get(btr->records, offset);

		if (rec->result == AEROSPIKE_NO_RESPONSE && rec->has_write && err->in_doubt) {
			rec->in_doubt = true;

			if (txn) {
				as_txn_on_write_in_doubt(txn, rec->key.digest.value, rec->key.set);
			}
		}
	}
}

static void
as_batch_set_doubt_keys(as_batch_task_keys* btk, as_error* err)
{
	if (!err->in_doubt) {
		return;
	}

	as_txn* txn = btk->base.txn;
	uint32_t offsets_size = btk->base.offsets.size;

	for (uint32_t i = 0; i < offsets_size; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(&btk->base.offsets, i);
		as_batch_result* res = &btk->results[offset];

		if (res->result == AEROSPIKE_NO_RESPONSE) {
			res->in_doubt = true;

			if (txn) {
				as_txn_on_write_in_doubt(txn, res->key->digest.value, res->key->set);
			}
		}
	}
}

static as_status
as_batch_execute_records(as_batch_task_records* btr, as_error* err, as_command* parent)
{
	as_batch_task* task = &btr->base;
	const as_policy_batch* policy = task->policy;

	as_queue buffers;
	as_queue_inita(&buffers, sizeof(as_buffer), 8);

	const char* ns = as_batch_command_ns(task, parent);
	as_vector* row_bytes_by_ns = as_batch_ns_bytes_create(task->metrics_sampled, ns);

	as_batch_builder bb = {
		.defs = btr->defs,
		.config_bitmap = btr->base.as->config_bitmap,
		.filter_exp = policy->base.filter_exp,
		.buffers = &buffers,
		.txn = btr->base.txn,
		.versions = btr->base.versions,
		.row_bytes_by_ns = row_bytes_by_ns,
		.txn_attr = btr->base.txn_attr
	};

	as_batch_builder_set_node(&bb, task->node);

	as_status status = as_batch_records_size(btr->records, &task->offsets, &bb, err);

	if (status != AEROSPIKE_OK) {
		as_batch_builder_destroy(&bb);
		as_batch_ns_bytes_destroy(row_bytes_by_ns);
		return status;
	}

	// Write command
	size_t capacity = bb.size;
	uint8_t* buf = as_command_buffer_init(capacity);
	size_t size = as_batch_records_write(policy, btr->records, &task->offsets, &bb, buf);

	if (size > capacity) {
		as_log_warn("Batch command buffer size %zu exceeded capacity %zu", size, capacity);
	}
	as_batch_builder_destroy(&bb);

	if (policy->base.compress && size > AS_COMPRESS_THRESHOLD) {
		// Compress command.
		size_t comp_capacity = as_command_compress_max_size(size);
		size_t comp_size = comp_capacity;
		uint8_t* comp_buf = as_command_buffer_init(comp_capacity);
		status = as_command_compress(err, buf, size, comp_buf, &comp_size);
		as_command_buffer_free(buf, capacity);

		if (status != AEROSPIKE_OK) {
			as_command_buffer_free(comp_buf, comp_capacity);
			as_batch_ns_bytes_destroy(row_bytes_by_ns);
			return status;
		}
		capacity = comp_capacity;
		buf = comp_buf;
		size = comp_size;
	}

	as_command cmd;
	as_batch_command_init(&cmd, task, policy, buf, size, ns, parent);

	task->row_bytes_by_ns = row_bytes_by_ns;
	status = as_command_execute_sample(&cmd, err, true, task->metrics_sampled);
	task->row_bytes_by_ns = NULL;
	as_batch_ns_bytes_destroy(row_bytes_by_ns);

	// Set in_doubt for keys associated this batch command when
	// the command was not retried and split. If a split retry occurred,
	// those new subcommands have already set in_doubt on the affected
	// subset of keys.
	if (status != AEROSPIKE_OK && !(cmd.flags & AS_COMMAND_FLAGS_SPLIT_RETRY)) {
		as_batch_set_doubt_records(btr, err);
	}

	as_command_buffer_free(buf, capacity);
	return status;
}

static as_status
as_batch_keys_size_new(
	as_key* keys, as_vector* offsets, as_batch_base_record* rec, as_batch_attr* attr,
	as_batch_builder* bb, as_error* err
	)
{
	as_status status;
	as_key* prev = 0;
	uint64_t ver_prev = 0;
	uint32_t n_offsets = offsets->size;

	for (uint32_t i = 0; i < n_offsets; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(offsets, i);
		as_key* key = &keys[offset];
		uint64_t ver = bb->versions? bb->versions[i] : 0;

		size_t row_begin = bb->size;
		bb->size += AS_DIGEST_VALUE_SIZE + sizeof(uint32_t);

		if (as_batch_equals_keys(attr, prev, key, ver, ver_prev)) {
			// Can set repeat flag to save space.
			bb->size++;
		}
		else {
			// Size full message.
			bb->size += 8; // repeat(1) + info(3) + n_fields(2) + n_ops(2)
			bb->size += as_command_string_field_size(key->ns);
			bb->size += as_command_string_field_size(key->set);
			as_batch_txn_size(ver, bb, attr->has_write);

			if (attr->filter_exp) {
				bb->size += attr->filter_exp->packed_sz + AS_FIELD_HEADER_SIZE;
			}

			if (attr->send_key) {
				bb->size += as_command_user_key_size(key);
			}
			
			switch (rec->type) {
				case AS_BATCH_READ:
					status = as_batch_read_record_size((as_batch_read_record*)rec, bb, err);
					break;
						
				case AS_BATCH_WRITE:
					status = as_batch_write_record_size((as_batch_write_record*)rec, bb, err);
					break;

				case AS_BATCH_APPLY:
					as_batch_apply_record_size((as_batch_apply_record*)rec, bb);
					status = AEROSPIKE_OK;
					break;

				case AS_BATCH_REMOVE:
					as_batch_remove_record_size(bb);
					status = AEROSPIKE_OK;
					break;

				default:
					status = as_error_update(err, AEROSPIKE_ERR_PARAM, "Invalid batch rec type: %u", rec->type);
					break;
			}

			if (status != AEROSPIKE_OK) {
				return status;
			}

			prev = key;
			ver_prev = ver;
		}
		as_batch_ns_bytes_add(bb->row_bytes_by_ns, key->ns, bb->size - row_begin, 0);
	}
	return AEROSPIKE_OK;
}

static as_status
as_batch_keys_size(
	as_key* keys, as_vector* offsets, as_batch_base_record* rec, as_batch_attr* attr,
	as_batch_builder* bb, as_error* err
	)
{
	as_batch_init_size(bb);

	if (bb->batch_any) {
		return as_batch_keys_size_new(keys, offsets, rec, attr, bb, err);
	}
	else {
		if (rec->type != AS_BATCH_READ) {
			return as_error_set_message(err, AEROSPIKE_ERR_PARAM,
										"Batch write operations not supported on older servers");
		}
		return as_batch_keys_size_old(keys, offsets, (as_batch_read_record*)rec, bb, err);
	}
}

static size_t
as_batch_keys_write_new(
	const as_policy_batch* policy, as_key* keys, as_vector* offsets, as_batch_base_record* rec,
	as_batch_attr* attr, as_batch_builder* bb, uint8_t* cmd
	)
{
	uint32_t n_offsets = offsets->size;
	uint8_t* p = as_batch_header_write_new(cmd, policy, n_offsets, bb);

	uint8_t* batch_field = p;
	p = as_command_write_field_header(p, AS_FIELD_BATCH_INDEX, 0);
	*(uint32_t*)p = cf_swap_to_be32(n_offsets);
	p += sizeof(uint32_t);
	*p++ = as_batch_get_flags(policy);

	as_txn* txn = bb->txn;
	as_key* prev = 0;
	uint64_t ver_prev = 0;

	for (uint32_t i = 0; i < n_offsets; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(offsets, i);
		*(uint32_t*)p = cf_swap_to_be32(offset);
		p += sizeof(uint32_t);

		as_key* key = &keys[offset];
		uint64_t ver = bb->versions? bb->versions[i] : 0;

		memcpy(p, key->digest.value, AS_DIGEST_VALUE_SIZE);
		p += AS_DIGEST_VALUE_SIZE;

		if (as_batch_equals_keys(attr, prev, key, ver, ver_prev)) {
			// Can set repeat flag to save space.
			*p++ = BATCH_MSG_REPEAT;
		}
		else {
			// Write full message.
			switch (rec->type) {
				case AS_BATCH_READ: {
					as_batch_read_record* br = (as_batch_read_record*)rec;

					if (br->bin_names) {
						p = as_batch_write_bin_names(p, key, txn, ver, attr, NULL,
							(const char**)br->bin_names, br->n_bin_names);
					}
					else if (br->ops) {
						p = as_batch_write_operations(p, key, txn, ver, attr, NULL, br->ops,
							bb->buffers);
					}
					else {
						p = as_batch_write_read(p, key, txn, ver, attr, NULL, 0);
					}
					break;
				}

				case AS_BATCH_WRITE: {
					as_batch_write_record* bw = (as_batch_write_record*)rec;
					p = as_batch_write_operations(p, key, txn, ver, attr, NULL, bw->ops, bb->buffers);
					break;
				}

				case AS_BATCH_APPLY: {
					as_batch_apply_record* ba = (as_batch_apply_record*)rec;
					p = as_batch_write_udf(p, key, txn, ver, ba, attr, NULL, bb->buffers);
					break;
				}

				case AS_BATCH_REMOVE: {
					p = as_batch_write_write(p, key, txn, ver, attr, NULL, 0, 0);
					break;
				}
			}
			prev = key;
			ver_prev = ver;
		}
	}
	return as_batch_trailer_write(cmd, p, batch_field);
}

static inline size_t
as_batch_keys_write(
	const as_policy_batch* policy, as_key* keys, as_vector* offsets, as_batch_base_record* rec,
	as_batch_attr* attr, as_batch_builder* bb, uint8_t* cmd
	)
{
	if (bb->batch_any) {
		return as_batch_keys_write_new(policy, keys, offsets, rec, attr, bb, cmd);
	}
	else {
		return as_batch_keys_write_old(policy, keys, offsets, (as_batch_read_record*)rec, attr, bb,
			cmd);
	}
}

static as_status
as_batch_execute_keys(as_batch_task_keys* btk, as_error* err, as_command* parent)
{
	as_config* config = aerospike_load_config(btk->base.as);
	as_batch_task* task = &btk->base;
	const as_policy_batch* policy = task->policy;

	as_queue buffers;
	as_queue_inita(&buffers, sizeof(as_buffer), 8);

	const char* ns = as_batch_command_ns(task, parent);
	as_vector* row_bytes_by_ns = as_batch_ns_bytes_create(task->metrics_sampled, ns);

	as_batch_builder bb = {
		.defs = &config->policies,
		.config_bitmap = btk->base.as->config_bitmap,
		.filter_exp = btk->attr->filter_exp ? btk->attr->filter_exp : policy->base.filter_exp,
		.buffers = &buffers,
		.txn = btk->base.txn,
		.versions = btk->base.versions,
		.row_bytes_by_ns = row_bytes_by_ns,
		.txn_attr = btk->base.txn_attr,
	};

	as_batch_builder_set_node(&bb, task->node);

	as_status status = as_batch_keys_size(btk->keys, &task->offsets, btk->rec, btk->attr, &bb, err);

	if (status != AEROSPIKE_OK) {
		as_batch_builder_destroy(&bb);
		as_batch_ns_bytes_destroy(row_bytes_by_ns);
		return status;
	}

	size_t capacity = bb.size;
	uint8_t* buf = as_command_buffer_init(capacity);
	size_t size = as_batch_keys_write(policy, btk->keys, &task->offsets, btk->rec, btk->attr, &bb,
		buf);

	if (size > capacity) {
		as_log_warn("Batch command buffer size %zu exceeded capacity %zu", size, capacity);
	}

	as_batch_builder_destroy(&bb);

	if (policy->base.compress && size > AS_COMPRESS_THRESHOLD) {
		// Compress command.
		size_t comp_capacity = as_command_compress_max_size(size);
		size_t comp_size = comp_capacity;
		uint8_t* comp_buf = as_command_buffer_init(comp_capacity);
		status = as_command_compress(err, buf, size, comp_buf, &comp_size);
		as_command_buffer_free(buf, capacity);

		if (status != AEROSPIKE_OK) {
			as_command_buffer_free(comp_buf, comp_capacity);
			as_batch_ns_bytes_destroy(row_bytes_by_ns);
			return status;
		}
		capacity = comp_capacity;
		buf = comp_buf;
		size = comp_size;
	}

	as_command cmd;
	as_batch_command_init(&cmd, task, policy, buf, size, ns, parent);

	task->row_bytes_by_ns = row_bytes_by_ns;
	status = as_command_execute_sample(&cmd, err, true, task->metrics_sampled);
	task->row_bytes_by_ns = NULL;
	as_batch_ns_bytes_destroy(row_bytes_by_ns);

	// Set in_doubt for keys associated this batch command when
	// the command was not retried and split. If a split retry occurred,
	// those new subcommands have already set in_doubt on the affected
	// subset of keys.
	if (btk->listener && status != AEROSPIKE_OK && !(cmd.flags & AS_COMMAND_FLAGS_SPLIT_RETRY)
		&& btk->rec->has_write) {
		as_batch_set_doubt_keys(btk, err);
	}

	as_command_buffer_free(buf, capacity);
	return status;
}

//---------------------------------
// Single Record Policy Functions
//---------------------------------

static const as_policy_batch_write*
as_policy_batch_write_get(aerospike* as)
{
	as_config* config = aerospike_load_config(as);
	return &config->policies.batch_write;
}

static const as_policy_batch_apply*
as_policy_batch_apply_get(aerospike* as)
{
	as_config* config = aerospike_load_config(as);
	return &config->policies.batch_apply;
}

static const as_policy_batch_remove*
as_policy_batch_remove_get(aerospike* as)
{
	as_config* config = aerospike_load_config(as);
	return &config->policies.batch_remove;
}

static void
as_read_policy_copy(
	as_policy_read* trg, const as_policy_batch* pb, const as_policy_batch_read* pbr
	)
{
	trg->base = pb->base;
	trg->key = AS_POLICY_KEY_DEFAULT;
	trg->replica = pb->replica;
	trg->deserialize = pb->deserialize;
	trg->async_heap_rec = true; // Ignored in sync commands.

	if (pbr) {
		if (pbr->filter_exp) {
			trg->base.filter_exp = pbr->filter_exp;
		}

		trg->read_mode_ap = pbr->read_mode_ap;
		trg->read_mode_sc = pbr->read_mode_sc;
		trg->read_touch_ttl_percent = pbr->read_touch_ttl_percent;
	}
	else {
		trg->read_mode_ap = pb->read_mode_ap;
		trg->read_mode_sc = pb->read_mode_sc;
		trg->read_touch_ttl_percent = pb->read_touch_ttl_percent;
	}
}

static void
as_operate_policy_copy_read(
	as_policy_operate* trg, const as_policy_batch* pb, const as_policy_batch_read* pbr
	)
{
	trg->base = pb->base;
	trg->key = AS_POLICY_KEY_DEFAULT;
	trg->replica = pb->replica;
	trg->commit_level = AS_POLICY_COMMIT_LEVEL_DEFAULT;
	trg->gen = AS_POLICY_GEN_DEFAULT;
	trg->exists = AS_POLICY_EXISTS_DEFAULT;
	trg->ttl = 0;
	trg->deserialize = pb->deserialize;
	trg->durable_delete = false;
	trg->on_locking_only = false;
	trg->async_heap_rec = true;   // Ignored in sync commands.
	trg->respond_all_ops = false; // Not relevant for reads, since all reads return a result.

	if (pbr) {
		if (pbr->filter_exp) {
			trg->base.filter_exp = pbr->filter_exp;
		}

		trg->read_mode_ap = pbr->read_mode_ap;
		trg->read_mode_sc = pbr->read_mode_sc;
		trg->read_touch_ttl_percent = pbr->read_touch_ttl_percent;
	}
	else {
		trg->read_mode_ap = pb->read_mode_ap;
		trg->read_mode_sc = pb->read_mode_sc;
		trg->read_touch_ttl_percent = pb->read_touch_ttl_percent;
	}
}

static void
as_operate_policy_copy_write(
	aerospike* as, const as_policy_batch* pb, as_batch_write_record* bw, as_policy_operate* trg
	)
{
	const as_policy_batch_write* def = as_policy_batch_write_get(as);
	const as_policy_batch_write* src = bw->policy ? bw->policy : def;

	trg->base = pb->base;

	if (src->filter_exp) {
		trg->base.filter_exp = src->filter_exp;
	}

	trg->key = as_policy_key_resolve(def->key, src->key);
	trg->replica = pb->replica;
	trg->read_mode_ap = pb->read_mode_ap;
	trg->read_mode_sc = pb->read_mode_sc;
	trg->commit_level = src->commit_level;
	trg->gen = src->gen;
	trg->exists = src->exists;
	trg->ttl = src->ttl;
	trg->read_touch_ttl_percent = pb->read_touch_ttl_percent;
	trg->deserialize = pb->deserialize;
	trg->durable_delete = src->durable_delete;
	trg->on_locking_only = src->on_locking_only;
	trg->async_heap_rec = true; // Ignored in sync commands.
	trg->respond_all_ops = true;
}

static void
as_apply_policy_copy(
	aerospike* as, const as_policy_batch* pb, as_batch_apply_record* ba, as_policy_apply* trg
	)
{
 	const as_policy_batch_apply* def = as_policy_batch_apply_get(as);
	const as_policy_batch_apply* src = ba->policy ? ba->policy : def;

	trg->base = pb->base;

	if (src->filter_exp) {
		trg->base.filter_exp = src->filter_exp;
	}

	trg->key = as_policy_key_resolve(def->key, src->key);
	trg->replica = pb->replica;
	trg->commit_level = src->commit_level;
	trg->ttl = src->ttl;
	trg->durable_delete = src->durable_delete;
	trg->on_locking_only = src->on_locking_only;
}

static void
as_remove_policy_copy(
	aerospike* as, const as_policy_batch* pb, as_batch_remove_record* br, as_policy_remove* trg
	)
{
	const as_policy_batch_remove* def = as_policy_batch_remove_get(as);
	const as_policy_batch_remove* src = br->policy ? br->policy : def;

	trg->base = pb->base;

	if (src->filter_exp) {
		trg->base.filter_exp = src->filter_exp;
	}

	trg->key = as_policy_key_resolve(def->key, src->key);
	trg->replica = pb->replica;
	trg->commit_level = src->commit_level;
	trg->gen = src->gen;
	trg->generation = src->generation;
	trg->durable_delete = src->durable_delete;
}

//---------------------------------
// Sync Single Record
//---------------------------------

as_status
as_txn_verify_single(
	aerospike* as, as_error* err, const as_policy_txn_verify* policy, const as_key* key, uint64_t ver,
	const bool* batch_sampled
	);

as_status
as_txn_roll_single(
	aerospike* as, as_error* err, as_txn* txn, const as_policy_txn_roll* policy, const as_key* key,
	uint64_t ver, uint8_t roll_attr, const bool* batch_sampled
	);

static void
as_record_reset(as_record* record, uint32_t capacity)
{
	record->bins.capacity = capacity;
	record->bins.size = 0;
	record->bins.entries = cf_malloc(sizeof(as_bin) * capacity);
	record->bins._free = true;
}

static as_status
as_single_execute(
	as_batch_task* task, as_error* err, as_key* key, as_batch_base_record* bb, as_record* record,
	uint32_t offset
	)
{
	aerospike* as = task->as;
	const as_policy_batch* pb = task->policy;
	// The key command reuses the user-batch decision. See as_command_execute_key().
	const bool* batch_sampled = &task->metrics_sampled;

	switch (bb->type) {
		case AS_BATCH_READ: {
			as_batch_read_record* br = (as_batch_read_record*)bb;
			as_status status;

			if (br->n_bin_names > 0) {
				as_policy_read pr;
				as_read_policy_copy(&pr, pb, br->policy);
				status = aerospike_key_select_bins_internal(as, err, &pr, key, (const char**)br->bin_names, br->n_bin_names, &record,
					batch_sampled);
			}
			else if (br->ops) {
				as_policy_operate po;
				as_operate_policy_copy_read(&po, pb, br->policy);
				status = aerospike_key_operate_internal(as, err, &po, key, br->ops, &record, batch_sampled);
			}
			else {
				as_policy_read pr;
				as_read_policy_copy(&pr, pb, br->policy);

				if (br->read_all_bins) {
					status = aerospike_key_get_internal(as, err, &pr, key, &record, batch_sampled);
				}
				else {
					status = aerospike_key_exists_internal(as, err, &pr, key, &record, batch_sampled);
				}
			}
			return status;
		}

		case AS_BATCH_WRITE: {
			as_batch_write_record* bw = (as_batch_write_record*)bb;

			as_policy_operate po;
			as_operate_policy_copy_write(as, pb, bw, &po);

			return aerospike_key_operate_internal(as, err, &po, key, bw->ops, &record, batch_sampled);
		}

		case AS_BATCH_APPLY: {
			as_batch_apply_record* ba = (as_batch_apply_record*)bb;

			as_policy_apply pa;
			as_apply_policy_copy(as, pb, ba, &pa);

			as_val* val = NULL;
			as_status status = aerospike_key_apply_internal(as, err, &pa, key, ba->module, ba->function, ba->arglist, &val,
				batch_sampled);

			if (status == AEROSPIKE_OK) {
				// Create SUCCESS bin from val.
				as_record_reset(record, 1);
				as_record_set(record, "SUCCESS", (as_bin_value*)val);
			}
			else if (status == AEROSPIKE_ERR_UDF) {
				// Create FAILURE bin from error message.
				as_record_reset(record, 1);
				as_string* s = as_string_new_strdup(err->message);
				as_record_set(record, "FAILURE", (as_bin_value*)s);
			}
			return status;
		}

		case AS_BATCH_REMOVE: {
			as_batch_remove_record* br = (as_batch_remove_record*)bb;

			as_policy_remove pr;
			as_remove_policy_copy(as, pb, br, &pr);

			return aerospike_key_remove_internal(as, err, &pr, key, batch_sampled);
		}

		case AS_BATCH_TXN_VERIFY: {
			return as_txn_verify_single(as, err, pb, key, task->versions[offset], batch_sampled);
		}

		case AS_BATCH_TXN_ROLL: {
			return as_txn_roll_single(as, err, task->txn, pb, key, task->versions[offset], task->txn_attr,
				batch_sampled);
		}

		default:
			return as_error_update(err, AEROSPIKE_ERR_PARAM, "Invalid batch rec type: %u", bb->type);
	}
}

static as_status
as_single_execute_record(as_batch_task_records* btr, as_error* err)
{
	uint32_t offset = *(uint32_t*)as_vector_get(&btr->base.offsets, 0);
	as_batch_base_record* rec = as_vector_get(btr->records, offset);

	as_status status = as_single_execute(&btr->base, err, &rec->key, rec, &rec->record, offset);

	switch(status) {
		case AEROSPIKE_OK:
			rec->result = AEROSPIKE_OK;
			break;

		case AEROSPIKE_ERR_RECORD_NOT_FOUND:
			// Do not set error message for not found because it's so common.
			rec->result = status;
			status = AEROSPIKE_OK;
			break;

		case AEROSPIKE_FILTERED_OUT: {
			// Do not set error row boolean for backwards compatibility.
			// However, the error message needs to include the expression trace.
			as_status detail_status = as_batch_record_set_error_detail(err, btr->base.node, status, rec);

			if (detail_status != AEROSPIKE_OK) {
				return detail_status;
			}
			rec->result = status;
			status = AEROSPIKE_OK;
			break;
		}

		default: {
			rec->in_doubt = err->in_doubt;
			*btr->base.error_row = true;

			as_status detail_status = as_batch_record_set_error_detail(err, btr->base.node, status, rec);

			if (detail_status != AEROSPIKE_OK) {
				return detail_status;
			}

			// Only server generated errors should change key specific result.
			// This is done to be consistent with batch results when batch node
			// command contains multiple keys.
			if (status > AEROSPIKE_OK && status != AEROSPIKE_ERR_TIMEOUT) {
				rec->result = status;
				status = AEROSPIKE_OK;
			}
			break;
		}
	}
	return status;
}

static as_status
as_single_execute_key(as_batch_task_keys* btk, as_error* err)
{
	uint32_t offset = *(uint32_t*)as_vector_get(&btk->base.offsets, 0);
	as_batch_result* res = &btk->results[offset];

	as_status status = as_single_execute(&btk->base, err, &btk->keys[offset], btk->rec, &res->record, 0);

	switch(status) {
		case AEROSPIKE_OK:
			res->result = AEROSPIKE_OK;
			break;

		case AEROSPIKE_ERR_RECORD_NOT_FOUND:
			// Do not set error message for not found because it's so common.
			res->result = status;
			status = AEROSPIKE_OK;
			break;

		case AEROSPIKE_FILTERED_OUT: {
			// Do not set error row boolean for backwards compatibility.
			// However, the error message needs to include the expression trace.
			as_status detail_status = as_batch_result_set_error_detail(err, btk->base.node, status, res);

			if (detail_status != AEROSPIKE_OK) {
				return detail_status;
			}
			res->result = status;
			status = AEROSPIKE_OK;
			break;
		}

		default: {
			res->in_doubt = err->in_doubt;
			*btk->base.error_row = true;

			as_status detail_status = as_batch_result_set_error_detail(err, btk->base.node, status, res);

			if (detail_status != AEROSPIKE_OK) {
				return detail_status;
			}

			// Only server generated errors should change key specific result.
			// This is done to be consistent with batch results when batch node
			// command contains multiple keys.
			if (status > AEROSPIKE_OK && status != AEROSPIKE_ERR_TIMEOUT) {
				res->result = status;
				status = AEROSPIKE_OK;
			}
			break;
		}
	}
	return status;
}

//---------------------------------
// Async Single Record
//---------------------------------

typedef struct {
	as_async_batch_executor* executor;
	as_batch_base_record* rec;
} as_single_data;

as_status
as_txn_verify_single_async(
	aerospike* as, as_error* err, const as_policy_txn_verify* policy, const as_key* key, uint64_t ver,
	as_async_record_listener listener, void* udata, as_event_loop* event_loop, const bool* batch_sampled
	);

as_status
as_txn_roll_single_async(
	aerospike* as, as_error* err, as_txn* txn, const as_policy_txn_roll* policy, const as_key* key,
	uint64_t ver, uint8_t roll_attr, as_async_write_listener listener, void* udata,
	as_event_loop* event_loop, const bool* batch_sampled
	);

static inline void
as_single_executor_complete(as_single_data* data)
{
	as_event_executor_complete((as_event_executor*)data->executor);
	cf_free(data);
}

static inline void
as_single_executor_error(as_error* err, as_single_data* data)
{
	as_event_executor_error((as_event_executor*)data->executor, err, 1);
	cf_free(data);
}

static void
as_single_handle_error(as_batch_base_record* rec, as_single_data* data, as_error* err)
{
	switch(err->code) {
		case AEROSPIKE_ERR_UDF: {
			rec->in_doubt = err->in_doubt;
			data->executor->error_row = true;

			as_record_reset(&rec->record, 1);
			as_string* s = as_string_new_strdup(err->message);
			as_record_set(&rec->record, "FAILURE", (as_bin_value*)s);

			// It's okay to pass in NULL for node because single record responses already
			// set the default error message and the node is only used for the default
			// error message.
			as_status detail_status = as_batch_record_set_error_detail(err, NULL, err->code, rec);

			if (detail_status != AEROSPIKE_OK) {
				as_single_executor_error(err, data);
				return;
			}
			rec->result = err->code;
			as_single_executor_complete(data);
			break;
		}

		case AEROSPIKE_ERR_RECORD_NOT_FOUND:
			// Do not set error message for not found because it's so common.
			rec->result = err->code;
			as_single_executor_complete(data);
			break;

		case AEROSPIKE_FILTERED_OUT: {
			// Do not set error row boolean for backwards compatibility.
			// However, the error message needs to include the expression trace.
			as_status detail_status = as_batch_record_set_error_detail(err, NULL, err->code, rec);

			if (detail_status != AEROSPIKE_OK) {
				as_single_executor_error(err, data);
				return;
			}
			rec->result = err->code;
			as_single_executor_complete(data);
			break;
		}

		default: {
			rec->in_doubt = err->in_doubt;
			data->executor->error_row = true;

			// It's okay to pass in NULL for node because single record responses already
			// set the default error message and the node is only used for the default
			// error message.
			as_status detail_status = as_batch_record_set_error_detail(err, NULL, err->code, rec);

			if (detail_status != AEROSPIKE_OK) {
				as_single_executor_error(err, data);
				return;
			}

			// Only server generated errors should change key specific result.
			// This is done to be consistent with batch results when batch node
			// command contains multiple keys.
			if (err->code > AEROSPIKE_OK && err->code != AEROSPIKE_ERR_TIMEOUT) {
				rec->result = err->code;
				as_single_executor_complete(data);
			}
			else {
				as_single_executor_error(err, data);
			}
			break;
		}
	}
}

static void
as_single_write_listener(as_error* err, void* udata, as_event_loop* event_loop)
{
	as_single_data* data = udata;
	as_batch_base_record* rec = data->rec;

	if (! err) {
		rec->result = AEROSPIKE_OK;
		as_single_executor_complete(data);
	}
	else {
		as_single_handle_error(rec, data, err);
	}
}

static void
as_single_record_listener(as_error* err, as_record* record, void* udata, as_event_loop* event_loop)
{
	as_single_data* data = udata;
	as_batch_base_record* rec = data->rec;

	if (! err) {
		// Transfer source record to batch record.
		// The async_heap_rec policy must be set to true for this to work.
		rec->result = AEROSPIKE_OK;
		rec->record.gen = record->gen;
		rec->record.ttl = record->ttl;
		rec->record.bins = record->bins;

		// Empty bins in source record before destroying.
		memset(&record->bins, 0, sizeof(as_bins));
		as_record_destroy(record);
		as_single_executor_complete(data);
	}
	else {
		as_single_handle_error(rec, data, err);
	}
}

static void
as_single_value_listener(as_error* err, as_val* val, void* udata, as_event_loop* event_loop)
{
	as_single_data* data = udata;
	as_batch_base_record* rec = data->rec;

	if (! err) {
		as_val_reserve(val);
		rec->result = AEROSPIKE_OK;
		as_record_reset(&rec->record, 1);
		as_record_set(&rec->record, "SUCCESS", (as_bin_value*)val);
		as_single_executor_complete(data);
	}
	else {
		as_single_handle_error(rec, data, err);
	}
}

static void
as_txn_verify_listener(as_error* err, as_record* record, void* udata, as_event_loop* event_loop)
{
	as_single_data* data = udata;
	as_batch_base_record* rec = data->rec;

	if (! err) {
		rec->result = AEROSPIKE_OK;
		as_single_executor_complete(data);
		return;
	}

	switch(err->code) {
		case AEROSPIKE_ERR_RECORD_NOT_FOUND:
			// Do not set error message for not found because it's so common.
			rec->result = err->code;
			break;

		case AEROSPIKE_FILTERED_OUT: {
			// Do not set error row boolean for backwards compatibility.
			// However, the error message needs to include the expression trace.
			as_status detail_status = as_batch_record_set_error_detail(err, NULL, err->code, rec);

			if (detail_status != AEROSPIKE_OK) {
				as_single_executor_error(err, data);
				return;
			}
			rec->result = err->code;
			break;
		}

		default: {
			rec->in_doubt = err->in_doubt;
			data->executor->error_row = true;

			// It's okay to pass in NULL for node because single record responses already
			// set the default error message and the node is only used for the default
			// error message.
			as_status detail_status = as_batch_record_set_error_detail(err, NULL, err->code, rec);

			if (detail_status != AEROSPIKE_OK) {
				as_single_executor_error(err, data);
				return;
			}
			rec->result = err->code;
			break;
		}
	}
	as_single_executor_complete(data);
}

static void
as_txn_roll_listener(as_error* err, void* udata, as_event_loop* event_loop)
{
	// The verify listener uses the same code as the roll listener.
	return as_txn_verify_listener(err, NULL, udata, event_loop);
}

static void
as_single_execute_record_async(
	aerospike* as, as_error* err, as_async_batch_executor* executor, const as_policy_batch* pb,
	as_vector* records, as_batch_node* batch_node
	)
{
	// Release batch node because each single command assigns and reserves a new node.
	// Performance might be improved if there were single command functions that accepted
	// a pre-assigned node, but that would be a massive undertaking.
	as_node_release(batch_node->node);
	batch_node->node = NULL;

	uint32_t offset = *(uint32_t*)as_vector_get(&batch_node->offsets, 0);
	as_batch_base_record* rec = as_vector_get(records, offset);

	as_event_executor* exec = &executor->executor;

	as_single_data* data = cf_malloc(sizeof(as_single_data));
	data->executor = executor;
	data->rec = rec;

	// The key command reuses the user-batch decision. See as_command_execute_key().
	const bool* batch_sampled = &exec->metrics_sample_decision;
	as_status status;

	switch (rec->type) {
		case AS_BATCH_READ: {
			as_batch_read_record* br = (as_batch_read_record*)rec;

			if (br->n_bin_names > 0) {
				as_policy_read pr;
				as_read_policy_copy(&pr, pb, br->policy);
				status = aerospike_key_select_bins_async_internal(as, err, &pr, &rec->key, (const char**)br->bin_names,
					br->n_bin_names, as_single_record_listener, data, exec->event_loop, NULL, batch_sampled);
			}
			else if (br->ops) {
				as_policy_operate po;
				as_operate_policy_copy_read(&po, pb, br->policy);
				status = aerospike_key_operate_async_internal(as, err, &po, &rec->key, br->ops, as_single_record_listener,
					data, exec->event_loop, NULL, batch_sampled);
			}
			else {
				as_policy_read pr;
				as_read_policy_copy(&pr, pb, br->policy);

				if (br->read_all_bins) {
					status = aerospike_key_get_async_internal(as, err, &pr, &rec->key, as_single_record_listener, data,
						exec->event_loop, NULL, batch_sampled);
				}
				else {
					status = aerospike_key_exists_async_internal(as, err, &pr, &rec->key, as_single_record_listener, data,
						exec->event_loop, NULL, batch_sampled);
				}
			}
			break;
		}

		case AS_BATCH_WRITE: {
			as_batch_write_record* bw = (as_batch_write_record*)rec;

			as_policy_operate po;
			as_operate_policy_copy_write(as, pb, bw, &po);

			status = aerospike_key_operate_async_internal(as, err, &po, &rec->key, bw->ops, as_single_record_listener,
				data, exec->event_loop, NULL, batch_sampled);
			break;
		}

		case AS_BATCH_APPLY: {
			as_batch_apply_record* ba = (as_batch_apply_record*)rec;

			as_policy_apply pa;
			as_apply_policy_copy(as, pb, ba, &pa);

			status = aerospike_key_apply_async_internal(as, err, &pa, &rec->key, ba->module, ba->function,
				ba->arglist, as_single_value_listener, data, exec->event_loop, NULL, batch_sampled);
			break;
		}

		case AS_BATCH_REMOVE: {
			as_batch_remove_record* br = (as_batch_remove_record*)rec;

			as_policy_remove pr;
			as_remove_policy_copy(as, pb, br, &pr);

			status = aerospike_key_remove_async_internal(as, err, &pr, &rec->key, as_single_write_listener, data,
				exec->event_loop, NULL, batch_sampled);
			break;
		}

		case AS_BATCH_TXN_VERIFY: {
			status = as_txn_verify_single_async(as, err, pb, &rec->key, executor->versions[offset],
				as_txn_verify_listener, data, exec->event_loop, batch_sampled);
			break;
		}

		case AS_BATCH_TXN_ROLL: {
			status = as_txn_roll_single_async(as, err, executor->txn, pb, &rec->key,
				executor->versions[offset], executor->txn_attr, as_txn_roll_listener, data, exec->event_loop,
				batch_sampled);
			break;
		}

		default:
			status = as_error_update(err, AEROSPIKE_ERR_PARAM, "Invalid batch rec type: %u", rec->type);
			break;
	}

	if (status != AEROSPIKE_OK) {
		rec->result = status;
		rec->in_doubt = false;
		executor->error_row = true;
		as_single_executor_complete(data);
	}
}

//---------------------------------
// Sync Batch Worker Threads
//---------------------------------

static void
as_batch_worker(void* data)
{
	as_batch_task* task = (as_batch_task*)data;
	
	as_batch_complete_task complete_task;
	complete_task.node = task->node;

	as_error err;
	as_error_init(&err);

	if (task->type == BATCH_TYPE_RECORDS) {
		// Execute batch referenced in aerospike_batch_read().
		if (task->offsets.size == 1) {
			complete_task.result = as_single_execute_record((as_batch_task_records*)task, &err);
		}
		else {
			complete_task.result = as_batch_execute_records((as_batch_task_records*)task, &err, NULL);
		}
	}
	else {
		// Execute batch referenced in aerospike_batch_get(), aerospike_batch_get_bins()
		// and aerospike_batch_exists().
		if (task->offsets.size == 1) {
			complete_task.result = as_single_execute_key((as_batch_task_keys*)task, &err);
		}
		else {
			complete_task.result = as_batch_execute_keys((as_batch_task_keys*)task, &err, NULL);
		}
	}

	if (complete_task.result != AEROSPIKE_OK) {
		// Copy error to main error only once.
		if (as_fas_uint32(task->error_mutex, 1) == 0) {
			as_error_copy(task->err, &err);
		}
	}
	cf_queue_push(task->complete_q, &complete_task);
}

static as_batch_node*
as_batch_node_find(as_vector* batch_nodes, as_node* node)
{
	as_batch_node* batch_node = batch_nodes->list;
	uint32_t n_batch_nodes = batch_nodes->size;

	for (uint32_t i = 0; i < n_batch_nodes; i++) {
		if (batch_node->node == node) {
			return batch_node;
		}
		batch_node++;
	}
	return NULL;
}

static void
as_batch_release_nodes(as_vector* batch_nodes)
{
	as_batch_node* batch_node = batch_nodes->list;
	uint32_t n_batch_nodes = batch_nodes->size;
	
	for (uint32_t i = 0; i < n_batch_nodes; i++) {
		as_node_release(batch_node->node);
		as_vector_destroy(&batch_node->offsets);
		batch_node++;
	}
	as_vector_destroy(batch_nodes);
}

static inline void
as_batch_release_nodes_cancel_async(as_vector* batch_nodes, uint32_t start)
{
	as_batch_node* batch_node = batch_nodes->list;
	uint32_t n_batch_nodes = batch_nodes->size;

	// Release each node that was not processed.
	for (uint32_t i = start; i < n_batch_nodes; i++) {
		as_node_release(batch_node[i].node);
	}
}

static inline void
as_batch_release_nodes_after_async(as_vector* batch_nodes)
{
	// Do not release each node here because those nodes are released
	// after each async command completes.
	as_batch_node* batch_node = batch_nodes->list;
	uint32_t n_batch_nodes = batch_nodes->size;

	for (uint32_t i = 0; i < n_batch_nodes; i++) {
		as_vector_destroy(&batch_node->offsets);
		batch_node++;
	}
	as_vector_destroy(batch_nodes);
}

static as_status
as_batch_keys_execute_seq(
	as_error* err, as_batch_task_keys* btk, as_vector* batch_nodes, as_command* parent
	)
{
	as_status status = AEROSPIKE_OK;
	as_error e;
	as_status s;

	for (uint32_t i = 0; i < batch_nodes->size; i++) {
		as_batch_node* batch_node = as_vector_get(batch_nodes, i);
		as_error_init(&e);

		btk->base.node = batch_node->node;
		memcpy(&btk->base.offsets, &batch_node->offsets, sizeof(as_vector));

		if (batch_node->offsets.size == 1) {
			s = as_single_execute_key(btk, &e);
		}
		else {
			s = as_batch_execute_keys(btk, &e, parent);
		}

		if (s != AEROSPIKE_OK) {
			if (btk->base.policy->respond_all_keys) {
				if (status == AEROSPIKE_OK) {
					as_error_copy(err, &e);
					status = s;
				}
			}
			else {
				as_error_copy(err, &e);
				status = s;
				break;
			}
		}
	}
	return status;
}

#define batch_results_init(_item_sz, _n_keys) (_n_keys > AS_BATCH_MAX_STACK_ITEMS) ? \
	(as_batch_result*)cf_malloc(_item_sz * _n_keys) : \
	(as_batch_result*)alloca(_item_sz * _n_keys)

#define batch_results_free(_results, _n_keys) if (_n_keys > AS_BATCH_MAX_STACK_ITEMS) {cf_free(_results);}

static as_status
as_batch_keys_execute(
	aerospike* as, as_error* err, const as_policy_batch* policy, const as_batch* batch,
	as_batch_base_record* rec, uint64_t* versions, as_batch_attr* attr, as_batch_listener listener,
	void* udata
	)
{
	as_cluster* cluster = as->cluster;
	uint64_t call_begin;
	bool sampled = as_cluster_sample_command(cluster, &call_begin);
	uint32_t n_keys = batch->keys.size;
	
	if (n_keys == 0) {
		destroy_versions(versions);

		if (listener) {
			listener(0, 0, udata);
		}
		return AEROSPIKE_OK;
	}
	
	as_nodes* nodes = as_nodes_reserve(cluster);
	uint32_t n_nodes = nodes->size;
	as_nodes_release(nodes);

	if (n_nodes == 0) {
		destroy_versions(versions);
		return as_error_set_message(err, AEROSPIKE_ERR_SERVER, cluster_empty_error);
	}

	as_batch_result* results = batch_results_init(sizeof(as_batch_result), n_keys);

	as_vector batch_nodes;
	as_vector_inita(&batch_nodes, sizeof(as_batch_node), n_nodes);

	char* ns = batch->keys.entries[0].ns;
	as_status status = AEROSPIKE_OK;
	
	// Create initial key capacity for each node as average + 25%.
	uint32_t offsets_capacity = n_keys / n_nodes;
	offsets_capacity += offsets_capacity >> 2;

	// The minimum key capacity is 10.
	if (offsets_capacity < 10) {
		offsets_capacity = 10;
	}

	as_batch_replica rep;
	as_batch_replica_init(cluster, &rep, policy, rec->has_write);

	bool error_row = false;

	// Map keys to server nodes.
	for (uint32_t i = 0; i < n_keys; i++) {
		as_key* key = &batch->keys.entries[i];

		as_batch_result* result = &results[i];
		result->key = key;
		result->result = AEROSPIKE_NO_RESPONSE;
		result->subcode = 0;
		result->message = NULL;
		result->in_doubt = false;
		as_record_init(&result->record, 0);

		status = as_key_set_digest(err, key);
		
		if (status != AEROSPIKE_OK) {
			destroy_versions(versions);
			batch_results_free(results, n_keys);
			as_batch_release_nodes(&batch_nodes);
			return status;
		}

		as_node* node;
		status = as_batch_get_node(cluster, key, &rep, rec->has_write, NULL, &node);

		if (status != AEROSPIKE_OK) {
			result->result = status;
			error_row = true;
			continue;
		}

		as_batch_node* batch_node = as_batch_node_find(&batch_nodes, node);
		
		if (! batch_node) {
			// Add batch node.
			as_node_reserve(node);
			batch_node = as_vector_reserve(&batch_nodes);
			batch_node->node = node;  // Transfer node

			if (n_keys <= AS_BATCH_MAX_STACK_ITEMS) {
				// All keys and offsets should fit on stack.
				as_vector_inita(&batch_node->offsets, sizeof(uint32_t), offsets_capacity);
			}
			else {
				// Allocate vector on heap to avoid stack overflow.
				as_vector_init(&batch_node->offsets, sizeof(uint32_t), offsets_capacity);
			}
		}
		as_vector_append(&batch_node->offsets, &i);
	}

	// Fatal if no key requests were generated on initialization.
	if (batch_nodes.size == 0) {
		destroy_versions(versions);

		if (listener) {
			listener(results, n_keys, udata);
		}
		batch_results_free(results, n_keys);
		return as_error_set_message(err, AEROSPIKE_BATCH_FAILED, "Batch failed");
	}

	uint32_t error_mutex = 0;

	// Initialize task.
	as_batch_task_keys btk;
	memset(&btk, 0, sizeof(as_batch_task_keys));
	btk.base.as = as;
	btk.base.policy = policy;
	btk.base.txn = policy->base.txn;
	btk.base.versions = versions;
	btk.base.err = err;
	btk.base.error_mutex = &error_mutex;
	btk.base.error_row = &error_row;
	btk.base.n_keys = n_keys;
	btk.base.replica = rep.replica;
	btk.base.replica_sc = rep.replica_sc;
	btk.base.type = BATCH_TYPE_KEYS;
	btk.base.has_write = rec->has_write;
	btk.base.replica_index = rep.replica_index;
	btk.base.replica_index_sc = rep.replica_index_sc;
	btk.base.txn_attr = 0;
	btk.base.metrics_sampled = sampled;
	btk.ns = ns;
	btk.keys = batch->keys.entries;
	btk.batch = batch;
	btk.results = results;
	btk.listener = listener;
	btk.udata = udata;
	btk.rec = rec;
	btk.attr = attr;

	if (policy->concurrent && batch_nodes.size > 1) {
		// Run batch requests in parallel in separate threads.
		btk.base.complete_q = cf_queue_create(sizeof(as_batch_complete_task), true);
		
		uint32_t n_wait_nodes = 0;
		
		// Run task for each node.
		for (uint32_t i = 0; i < batch_nodes.size; i++) {
			// Stack allocate task for each node.  It should be fine since the task
			// only needs to be valid within this function.
			as_batch_task_keys* btk_node = alloca(sizeof(as_batch_task_keys));
			memcpy(btk_node, &btk, sizeof(as_batch_task_keys));
			
			as_batch_node* batch_node = as_vector_get(&batch_nodes, i);
			btk_node->base.node = batch_node->node;
			memcpy(&btk_node->base.offsets, &batch_node->offsets, sizeof(as_vector));

			int rc = as_thread_pool_queue_task(&cluster->thread_pool, as_batch_worker, btk_node);
			
			if (rc == 0) {
				n_wait_nodes++;
			}
			else {
				// Thread could not be added.
				if (as_fas_uint32(btk.base.error_mutex, 1) == 0) {
					status = as_error_update(btk.base.err, AEROSPIKE_ERR_CLIENT,
											 "Failed to add batch thread: %d", rc);
				}
			}
		}
		
		// Wait for tasks to complete.
		for (uint32_t i = 0; i < n_wait_nodes; i++) {
			as_batch_complete_task complete;
			cf_queue_pop(btk.base.complete_q, &complete, CF_QUEUE_FOREVER);
			
			if (complete.result != AEROSPIKE_OK && status == AEROSPIKE_OK) {
				status = complete.result;
			}
		}
		
		// Release temporary queue.
		cf_queue_destroy(btk.base.complete_q);
	}
	else {
		// Run batch requests sequentially in same thread.
		status = as_batch_keys_execute_seq(err, &btk, &batch_nodes, NULL);
	}

	// Release each node.
	as_batch_release_nodes(&batch_nodes);
	destroy_versions(versions);

	// Call user defined function with results.
	if (listener) {
		listener(btk.results, n_keys, udata);
	}

	// Destroy records. User is responsible for destroying keys with as_batch_destroy().
	for (uint32_t i = 0; i < n_keys; i++) {
		as_batch_result* br = &btk.results[i];
		as_record_destroy(&br->record);
		as_batch_message_free(&br->message);
	}
	batch_results_free(results, n_keys);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	// A batch with per-key errors still completed.
	as_cluster_add_call_latency(cluster, AS_LATENCY_TYPE_BATCH, call_begin);

	if (error_row) {
		return as_error_set_message(err, AEROSPIKE_BATCH_FAILED,
			"One or more batch sub-commands failed");
	}
	return status;
}

static as_status
as_batch_execute_sync(
	aerospike* as, as_error* err, const as_policy_batch* policy, as_txn* txn, uint64_t* versions,
	uint8_t txn_attr, bool has_write, as_batch_replica* rep, as_vector* records, uint32_t n_keys,
	as_vector* batch_nodes, as_command* parent, bool* error_row, bool metrics_sampled
	)
{
	as_config* config = aerospike_load_config(as);
	as_policies* defs = &config->policies;

	as_status status = AEROSPIKE_OK;
	uint32_t error_mutex = 0;
	uint32_t n_batch_nodes = batch_nodes->size;

	// Initialize task.
	as_batch_task_records btr;
	memset(&btr, 0, sizeof(as_batch_task_records));
	btr.base.as = as;
	btr.base.policy = policy;
	btr.base.txn = txn;
	btr.base.versions = versions;
	btr.base.err = err;
	btr.base.error_mutex = &error_mutex;
	btr.base.error_row = error_row;
	btr.base.n_keys = n_keys;
	btr.base.replica = rep->replica;
	btr.base.replica_sc = rep->replica_sc;
	btr.base.type = BATCH_TYPE_RECORDS;
	btr.base.has_write = has_write;
	btr.base.replica_index = rep->replica_index;
	btr.base.replica_index_sc = rep->replica_index_sc;
	btr.base.txn_attr = txn_attr;
	btr.base.metrics_sampled = metrics_sampled;
	btr.defs = defs;
	btr.records = records;

	as_cluster* cluster = as->cluster;

	if (policy->concurrent && n_batch_nodes > 1 && parent == NULL) {
		// Run batch requests in parallel in separate threads.
		btr.base.complete_q = cf_queue_create(sizeof(as_batch_complete_task), true);
		
		uint32_t n_wait_nodes = 0;
		
		// Run task for each node.
		for (uint32_t i = 0; i < n_batch_nodes; i++) {
			// Stack allocate task for each node.  It should be fine since the task
			// only needs to be valid within this function.
			as_batch_task_records* btr_node = alloca(sizeof(as_batch_task_records));
			memcpy(btr_node, &btr, sizeof(as_batch_task_records));
			
			as_batch_node* batch_node = as_vector_get(batch_nodes, i);
			btr_node->base.node = batch_node->node;
			memcpy(&btr_node->base.offsets, &batch_node->offsets, sizeof(as_vector));

			int rc = as_thread_pool_queue_task(&cluster->thread_pool, as_batch_worker, btr_node);

			if (rc == 0) {
				n_wait_nodes++;
			}
			else {
				// Thread could not be added.
				if (as_fas_uint32(btr.base.error_mutex, 1) == 0) {
					status = as_error_update(btr.base.err, AEROSPIKE_ERR_CLIENT,
											 "Failed to add batch thread: %d", rc);
				}
			}
		}
		
		// Wait for tasks to complete.
		for (uint32_t i = 0; i < n_wait_nodes; i++) {
			as_batch_complete_task complete;
			cf_queue_pop(btr.base.complete_q, &complete, CF_QUEUE_FOREVER);
			
			if (complete.result != AEROSPIKE_OK && status == AEROSPIKE_OK) {
				status = complete.result;
			}
		}
		
		// Release temporary queue.
		cf_queue_destroy(btr.base.complete_q);
	}
	else {
		// Run batch requests sequentially in same thread.
		as_error e;

		for (uint32_t i = 0; i < n_batch_nodes; i++) {
			as_batch_node* batch_node = as_vector_get(batch_nodes, i);
			as_error_init(&e);
			as_status s;

			btr.base.node = batch_node->node;
			memcpy(&btr.base.offsets, &batch_node->offsets, sizeof(as_vector));

			if (batch_node->offsets.size == 1) {
				s = as_single_execute_record(&btr, &e);
			}
			else {
				s = as_batch_execute_records(&btr, &e, parent);
			}

			if (s != AEROSPIKE_OK) {
				if (policy->respond_all_keys) {
					if (status == AEROSPIKE_OK) {
						as_error_copy(err, &e);
						status = s;
					}
				}
				else {
					as_error_copy(err, &e);
					status = s;
					break;
				}
			}
		}
	}
	
	// Release each node.
	as_batch_release_nodes(batch_nodes);
	return status;
}

static inline as_async_batch_command*
as_batch_command_create(
	as_cluster* cluster, const as_policy_batch* policy, as_batch_replica* rep, as_node* node,
	const char* ns, as_async_batch_executor* executor, size_t size, uint8_t flags, uint8_t* ubuf,
	uint32_t ubuf_size
	)
{
	// Allocate enough memory to cover, then, round up memory size in 8KB increments to reduce
	// fragmentation and to allow socket read to reuse buffer.
	size_t s = (sizeof(as_async_batch_command) + size + AS_AUTHENTICATION_MAX_SIZE + 8191) & ~8191;
	as_async_batch_command* bc = cf_malloc(s);
	as_event_command* cmd = &bc->command;
	cmd->total_timeout = policy->base.total_timeout;
	cmd->connect_timeout = policy->base.connect_timeout;
	cmd->socket_timeout = policy->base.socket_timeout;
	cmd->timeout_delay = policy->base.timeout_delay;
	cmd->max_retries = policy->base.max_retries;
	cmd->iteration = 0;
	cmd->replica = rep->replica;
	cmd->event_loop = executor->executor.event_loop;
	cmd->cluster = cluster;
	cmd->node = node;
	cmd->ns = ns;
	cmd->partition = NULL;
	cmd->udata = executor;  // Overload udata to be the executor.
	cmd->parse_results = as_batch_async_parse_records;
	cmd->pipe_listener = NULL;
	cmd->buf = ((as_async_batch_command*)cmd)->space;
	cmd->read_capacity = (uint32_t)(s - size - sizeof(as_async_batch_command));
	cmd->type = AS_ASYNC_TYPE_BATCH;
	cmd->proto_type = AS_MESSAGE_TYPE;
	cmd->state = AS_ASYNC_STATE_UNREGISTERED;
	cmd->flags = flags;

	if (policy->deserialize) {
		cmd->flags |= AS_ASYNC_FLAGS_DESERIALIZE;
	}

	// Batch does not reference cmd->replica_size because it varies per key.
	// cmd->replica_size = 1;
	cmd->replica_index = rep->replica_index;
	cmd->replica_index_sc = rep->replica_index_sc;
	cmd->txn = executor->txn;
	cmd->ubuf = ubuf;
	cmd->ubuf_size = ubuf_size;
	cmd->latency_type = AS_LATENCY_TYPE_BATCH;
	// Reuse the user-batch sampler decision. The user batch already counted command.count.
	// See as_event_command_apply_sample().
	as_event_command_apply_sample(cmd, executor->executor.metrics_sample_decision, false);
	// The caller sets row_bytes_by_ns once the command is ready to execute.
	bc->row_bytes_by_ns = NULL;
	return bc;
}

static as_status
as_batch_execute_async(
	aerospike* as, as_error* err, const as_policy_batch* policy, as_batch_replica* rep,
	as_vector* records, as_vector* batch_nodes, as_async_batch_executor* executor
	)
{
	as_config* config = aerospike_load_config(as);

	uint32_t n_batch_nodes = batch_nodes->size;
	as_event_executor* exec = &executor->executor;
	exec->max_concurrent = exec->max = exec->queued = n_batch_nodes;
	executor->replica = rep->replica;
	executor->replica_sc = rep->replica_sc;

	// Note: Do not set flags to AS_ASYNC_FLAGS_LINEARIZE because AP and SC replicas
	// are tracked separately for batch. SC replica_index switch is done in as_batch_retry_async().
	uint8_t flags = 0;

	if (! executor->has_write) {
		flags |= AS_ASYNC_FLAGS_READ;
	}

	as_queue buffers;
	as_queue_inita(&buffers, sizeof(as_buffer), 8);

	as_batch_builder bb = {
		.defs = &config->policies,
		.config_bitmap = as->config_bitmap,
		.filter_exp = policy->base.filter_exp,
		.buffers = &buffers,
		.txn = executor->txn,
		.versions = executor->versions,
		.txn_attr = executor->txn_attr
	};

	as_status status = AEROSPIKE_OK;

	for (uint32_t i = 0; i < n_batch_nodes; i++) {
		as_batch_node* batch_node = as_vector_get(batch_nodes, i);

		if (batch_node->offsets.size == 1) {
			as_single_execute_record_async(as, err, executor, policy, records, batch_node);
		}
		else {
			as_batch_builder_set_node(&bb, batch_node->node);

			const char* ns = as_batch_offsets_ns(as->cluster, &batch_node->offsets, records, NULL);
			as_vector* row_bytes_by_ns = as_batch_ns_bytes_create(exec->metrics_sample_decision, ns);
			bb.row_bytes_by_ns = row_bytes_by_ns;

			// Estimate buffer size.
			status = as_batch_records_size(records, &batch_node->offsets, &bb, err);

			if (status != AEROSPIKE_OK) {
				as_batch_ns_bytes_destroy(row_bytes_by_ns);
				as_event_executor_cancel(exec, i);
				as_batch_release_nodes_cancel_async(batch_nodes, i);
				break;
			}

			if (! (policy->base.compress && bb.size > AS_COMPRESS_THRESHOLD)) {
				// Send uncompressed command.
				as_async_batch_command* bc = as_batch_command_create(as->cluster, policy, rep,
					batch_node->node, ns, executor, bb.size, flags, NULL, 0);

				as_event_command* cmd = &bc->command;

				cmd->write_len = (uint32_t)as_batch_records_write(policy, records, &batch_node->offsets, &bb,
					cmd->buf);

				if (cmd->write_len > bb.size) {
					as_log_warn("Batch command buffer size %u exceeded capacity %zu", cmd->write_len, bb.size);
				}
				bc->row_bytes_by_ns = row_bytes_by_ns;
				status = as_event_command_execute(cmd, err);
			}
			else {
				// Send compressed command.
				// First write uncompressed buffer.
				size_t capacity = bb.size;
				uint8_t* ubuf = cf_malloc(capacity);
				size_t size = as_batch_records_write(policy, records, &batch_node->offsets, &bb, ubuf);

				// Allocate command with compressed upper bound.
				size_t comp_size = as_command_compress_max_size(size);

				as_async_batch_command* bc = as_batch_command_create(as->cluster, policy, rep,
					batch_node->node, ns, executor, comp_size, flags, ubuf, (uint32_t)size);

				as_event_command* cmd = &bc->command;

				// Compress buffer and execute.
				status = as_command_compress(err, ubuf, size, cmd->buf, &comp_size);

				if (status != AEROSPIKE_OK) {
					as_batch_ns_bytes_destroy(row_bytes_by_ns);
					as_event_executor_cancel(exec, i);
					// Current node not released, so start at current node.
					as_batch_release_nodes_cancel_async(batch_nodes, i);
					cf_free(ubuf);
					cf_free(cmd);
					break;
				}
				cmd->write_len = (uint32_t)comp_size;
				bc->row_bytes_by_ns = row_bytes_by_ns;
				status = as_event_command_execute(cmd, err);
			}
		}

		if (status != AEROSPIKE_OK) {
			as_event_executor_cancel(exec, i);
			// Current node was released in as_event_command_execute(), so start at current node + 1.
			as_batch_release_nodes_cancel_async(batch_nodes, i + 1);
			break;
		}
	}
	as_batch_builder_destroy(&bb);
	as_batch_release_nodes_after_async(batch_nodes);
	return status;
}

static void
as_batch_records_cleanup(
	uint64_t* versions, as_async_batch_executor* async_executor, as_vector* batch_nodes
	)
{
	destroy_versions(versions);

	if (batch_nodes) {
		as_batch_release_nodes(batch_nodes);
	}

	if (async_executor) {
		// Destroy batch async resources.
		// Assume no async commands have been queued.
		cf_free(async_executor);
	}
}

static as_status
as_batch_records_execute(
	aerospike* as, as_error* err, const as_policy_batch* policy, as_batch_records* records,
	as_txn* txn, uint64_t* versions, as_async_batch_executor* async_executor, uint8_t txn_attr,
	bool has_write
	)
{
	as_cluster* cluster = as->cluster;
	uint64_t call_begin = AS_LATENCY_NOT_STARTED;
	bool sampled = false;

	// The async entry point already counted this user batch.
	if (!async_executor) {
		sampled = as_cluster_sample_command(cluster, &call_begin);
	}

	as_vector* list = &records->list;
	uint32_t n_keys = records->list.size;
	
	if (n_keys == 0) {
		as_batch_records_cleanup(versions, NULL, NULL);
		return AEROSPIKE_OK;
	}

	as_nodes* nodes = as_nodes_reserve(cluster);
	uint32_t n_nodes = nodes->size;
	as_nodes_release(nodes);
	
	if (n_nodes == 0) {
		as_batch_records_cleanup(versions, async_executor, NULL);
		return as_error_set_message(err, AEROSPIKE_ERR_SERVER, cluster_empty_error);
	}
	
	as_vector batch_nodes;
	as_vector_inita(&batch_nodes, sizeof(as_batch_node), n_nodes);

	as_status status = AEROSPIKE_OK;
	
	// Create initial key capacity for each node as average + 25%.
	uint32_t offsets_capacity = n_keys / n_nodes;
	offsets_capacity += offsets_capacity >> 2;
	
	// The minimum key capacity is 10.
	if (offsets_capacity < 10) {
		offsets_capacity = 10;
	}
	
	as_batch_replica rep;
	as_batch_replica_init(cluster, &rep, policy, has_write);

	bool error_row = false;

	// Map keys to server nodes.
	for (uint32_t i = 0; i < n_keys; i++) {
		as_batch_base_record* rec = as_vector_get(list, i);
		as_key* key = &rec->key;
		
		rec->result = AEROSPIKE_NO_RESPONSE;
		as_record_init(&rec->record, 0);
		
		status = as_key_set_digest(err, key);
		
		if (status != AEROSPIKE_OK) {
			as_batch_records_cleanup(versions, async_executor, &batch_nodes);
			return status;
		}
		
		as_node* node;
		status = as_batch_get_node(cluster, key, &rep, rec->has_write, NULL, &node);

		if (status != AEROSPIKE_OK) {
			rec->result = status;
			error_row = true;
			continue;
		}

		as_batch_node* batch_node = as_batch_node_find(&batch_nodes, node);
		
		if (! batch_node) {
			// Add batch node.
			as_node_reserve(node);
			batch_node = as_vector_reserve(&batch_nodes);
			batch_node->node = node;  // Transfer node
			
			if (n_keys <= AS_BATCH_MAX_STACK_ITEMS) {
				// All keys and offsets should fit on stack.
				as_vector_inita(&batch_node->offsets, sizeof(uint32_t), offsets_capacity);
			}
			else {
				// Allocate vector on heap to avoid stack overflow.
				as_vector_init(&batch_node->offsets, sizeof(uint32_t), offsets_capacity);
			}
		}
		as_vector_append(&batch_node->offsets, &i);
	}

	// Fatal if no key requests were generated on initialization.
	if (batch_nodes.size == 0) {
		as_batch_records_cleanup(versions, async_executor, NULL);
		return as_error_set_message(err, AEROSPIKE_BATCH_FAILED, "Batch failed");
	}

	if (async_executor) {
		async_executor->error_row = error_row;
		return as_batch_execute_async(as, err, policy, &rep, list, &batch_nodes, async_executor);
	}
	else {
		status = as_batch_execute_sync(as, err, policy, txn, versions, txn_attr, has_write, &rep, list,
			n_keys, &batch_nodes, NULL, &error_row, sampled);

		destroy_versions(versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		// A batch with per-key errors still completed.
		as_cluster_add_call_latency(cluster, AS_LATENCY_TYPE_BATCH, call_begin);

		if (error_row) {
			return as_error_set_message(err, AEROSPIKE_BATCH_FAILED,
				"One or more batch sub-commands failed");
		}
		return AEROSPIKE_OK;
	}
}

static as_status
as_batch_records_execute_async(
	aerospike* as, as_error* err, const as_policy_batch* policy, as_batch_records* records,
	as_txn* txn, uint64_t* versions, as_async_batch_listener listener, void* udata,
	as_event_loop* event_loop, uint8_t txn_attr, bool has_write
	)
{
	uint64_t call_begin;
	bool sampled = as_cluster_sample_command(as->cluster, &call_begin);
	// Check for empty batch.
	if (records->list.size == 0) {
		destroy_versions(versions);
		listener(0, records, udata, event_loop);
		return AEROSPIKE_OK;
	}
	
	// Batch will be split up into a command for each node.
	// Allocate batch data shared by each command.
	as_async_batch_executor* be = cf_malloc(sizeof(as_async_batch_executor));
	be->cluster = as->cluster;
	be->records = records;
	be->txn = txn;
	be->versions = versions;
	be->listener = listener;
	// replica/replica_sc are set later in as_batch_execute_async().
	be->read_mode_sc = policy->read_mode_sc;
	be->txn_attr = txn_attr;
	be->has_write = has_write;
	be->error_row = false;

	as_event_executor* exec = &be->executor;
	pthread_mutex_init(&exec->lock, NULL);
	exec->commands = 0;
	exec->event_loop = as_event_assign(event_loop);
	exec->complete_fn = as_batch_complete_async;
	exec->udata = udata;
	exec->err = NULL;
	exec->ns = NULL;
	exec->cluster_key = 0;
	exec->max_concurrent = 0;
	exec->max = 0;
	exec->count = 0;
	exec->queued = 0;
	exec->notify = true;
	exec->valid = true;
	exec->metrics_sample_decision = sampled;
	exec->metrics_call_begin = call_begin;

	return as_batch_records_execute(as, err, policy, records, txn, versions, be, txn_attr, has_write);
}

//---------------------------------
// Retry Functions
//---------------------------------

static as_status
as_batch_retry_records(as_batch_task_records* btr, as_command* parent, as_error* err)
{
	as_batch_task* task = &btr->base;
	as_vector* list = btr->records;
	as_cluster* cluster = task->as->cluster;
	as_nodes* nodes = as_nodes_reserve(cluster);
	uint32_t n_nodes = nodes->size;
	as_nodes_release(nodes);

	if (n_nodes == 0) {
		return as_error_set_message(err, AEROSPIKE_ERR_SERVER, cluster_empty_error);
	}

	as_vector batch_nodes;
	as_vector_inita(&batch_nodes, sizeof(as_batch_node), n_nodes);

	// Create initial key capacity for each node as average + 25%.
	uint32_t offsets_size = task->offsets.size;
	uint32_t offsets_capacity = offsets_size / n_nodes;
	offsets_capacity += offsets_capacity >> 2;

	// The minimum key capacity is 10.
	if (offsets_capacity < 10) {
		offsets_capacity = 10;
	}

	as_batch_replica rep;
	rep.replica = task->replica;
	rep.replica_sc = task->replica_sc;
	rep.replica_index = parent->replica_index;
	rep.replica_index_sc = parent->replica_index_sc;

	// Map keys to server nodes.
	for (uint32_t i = 0; i < offsets_size; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(&task->offsets, i);
		as_batch_read_record* rec = as_vector_get(btr->records, offset);

		if (rec->result != AEROSPIKE_NO_RESPONSE) {
			// Do not retry keys that already have a response.
			continue;
		}

		as_key* key = &rec->key;

		as_node* node;
		as_status status = as_batch_get_node(cluster, key, &rep, rec->has_write, parent->node, &node);

		if (status != AEROSPIKE_OK) {
			rec->result = status;
			*task->error_row = true;
			continue;
		}

		as_batch_node* batch_node = as_batch_node_find(&batch_nodes, node);

		if (! batch_node) {
			// Add batch node.
			as_node_reserve(node);
			batch_node = as_vector_reserve(&batch_nodes);
			batch_node->node = node;  // Transfer node

			// Allocate vector on heap to avoid stack overflow.
			as_vector_init(&batch_node->offsets, sizeof(uint32_t), offsets_capacity);
		}
		as_vector_append(&batch_node->offsets, &offset);
	}

	if (batch_nodes.size == 0) {
		return AEROSPIKE_USE_NORMAL_RETRY;
	}

	if (batch_nodes.size == 1) {
		as_batch_node* batch_node = as_vector_get(&batch_nodes, 0);

		if (batch_node->node == task->node) {
			// Batch node is the same.
			as_batch_release_nodes(&batch_nodes);
			return AEROSPIKE_USE_NORMAL_RETRY;
		}
	}
	
	if (parent->metrics_sample_decision) {
		as_cluster_add_retries(cluster, batch_nodes.size);
	}
	parent->flags |= AS_COMMAND_FLAGS_SPLIT_RETRY;

	return as_batch_execute_sync(task->as, err, task->policy, btr->base.txn, btr->base.versions,
		btr->base.txn_attr, task->has_write, &rep, list, task->n_keys, &batch_nodes, parent,
		task->error_row, parent->metrics_sample_decision);
}

static as_status
as_batch_retry_keys(as_batch_task_keys* btk, as_command* parent, as_error* err)
{
	as_batch_task* task = &btk->base;
	as_cluster* cluster = task->as->cluster;
	as_nodes* nodes = as_nodes_reserve(cluster);
	uint32_t n_nodes = nodes->size;
	as_nodes_release(nodes);

	if (n_nodes == 0) {
		return as_error_set_message(err, AEROSPIKE_ERR_SERVER, cluster_empty_error);
	}

	as_vector batch_nodes;
	as_vector_inita(&batch_nodes, sizeof(as_batch_node), n_nodes);

	as_status status = AEROSPIKE_OK;

	// Create initial key capacity for each node as average + 25%.
	uint32_t offsets_size = task->offsets.size;
	uint32_t offsets_capacity = offsets_size / n_nodes;
	offsets_capacity += offsets_capacity >> 2;

	// The minimum key capacity is 10.
	if (offsets_capacity < 10) {
		offsets_capacity = 10;
	}

	as_batch_replica rep;
	rep.replica = task->replica;
	rep.replica_sc = task->replica_sc;
	rep.replica_index = parent->replica_index;
	rep.replica_index_sc = parent->replica_index_sc;

	as_batch_base_record* rec = btk->rec;

	// Map keys to server nodes.
	for (uint32_t i = 0; i < offsets_size; i++) {
		uint32_t offset = *(uint32_t*)as_vector_get(&task->offsets, i);
		as_key* key = &btk->batch->keys.entries[offset];
		as_batch_result* res = &btk->results[offset];

		if (res->result != AEROSPIKE_NO_RESPONSE) {
			// Do not retry keys that already have a response.
			continue;
		}

		as_node* node;
		status = as_batch_get_node(cluster, key, &rep, rec->has_write, parent->node, &node);

		if (status != AEROSPIKE_OK) {
			res->result = status;
			*task->error_row = true;
			continue;
		}

		as_batch_node* batch_node = as_batch_node_find(&batch_nodes, node);

		if (! batch_node) {
			// Add batch node.
			as_node_reserve(node);
			batch_node = as_vector_reserve(&batch_nodes);
			batch_node->node = node;  // Transfer node

			// Allocate vector on heap to avoid stack overflow.
			as_vector_init(&batch_node->offsets, sizeof(uint32_t), offsets_capacity);
		}
		as_vector_append(&batch_node->offsets, &offset);
	}

	if (batch_nodes.size == 1) {
		as_batch_node* batch_node = as_vector_get(&batch_nodes, 0);

		if (batch_node->node == task->node) {
			// Batch node is the same.
			as_batch_release_nodes(&batch_nodes);
			return AEROSPIKE_USE_NORMAL_RETRY;
		}
	}
	
	if (parent->metrics_sample_decision) {
		as_cluster_add_retries(cluster, batch_nodes.size);
	}
	parent->flags |= AS_COMMAND_FLAGS_SPLIT_RETRY;

	// Run batch retries sequentially in same thread.
	status = as_batch_keys_execute_seq(err, btk, &batch_nodes, parent);

	// Release each node.
	as_batch_release_nodes(&batch_nodes);
	return status;
}

as_status
as_batch_retry(as_command* parent, as_error* err)
{
	// Retry requires keys for this node to be split among other nodes.
	// This is both recursive and exponential.
	as_batch_task* task = parent->udata;

	if (task->replica == AS_POLICY_REPLICA_MASTER) {
		// Node assignment will not change.
		return AEROSPIKE_USE_NORMAL_RETRY;
	}

	if (err->code != AEROSPIKE_ERR_TIMEOUT ||
		task->policy->read_mode_sc != AS_POLICY_READ_MODE_SC_LINEARIZE) {
		parent->replica_index_sc++;
	}

	if (task->type == BATCH_TYPE_RECORDS) {
		return as_batch_retry_records((as_batch_task_records*)task, parent, err);
	}
	else {
		return as_batch_retry_keys((as_batch_task_keys*)task, parent, err);
	}
}

static inline as_async_batch_command*
as_batch_retry_command_create(
	as_event_command* parent, as_node* node, as_batch_replica* rep, size_t size, uint8_t flags,
	uint8_t* ubuf, uint32_t ubuf_size
	)
{
	// Allocate enough memory to cover, then, round up memory size in 8KB increments to reduce
	// fragmentation and to allow socket read to reuse buffer.
	size_t s = (sizeof(as_async_batch_command) + size + AS_AUTHENTICATION_MAX_SIZE + 8191) & ~8191;
	as_async_batch_command* bc = cf_malloc(s);
	as_event_command* cmd = &bc->command;
	cmd->total_timeout = parent->total_timeout;
	cmd->connect_timeout = parent->connect_timeout;
	cmd->socket_timeout = parent->socket_timeout;
	cmd->timeout_delay = parent->timeout_delay;
	cmd->max_retries = parent->max_retries;
	cmd->iteration = parent->iteration;
	cmd->replica = parent->replica;
	cmd->event_loop = parent->event_loop;
	cmd->cluster = parent->cluster;
	cmd->node = node;
	// See as_batch_offsets_ns().
	cmd->ns = parent->ns;
	cmd->partition = NULL;
	cmd->udata = parent->udata;  // Overload udata to be the executor.
	cmd->parse_results = parent->parse_results;
	cmd->pipe_listener = parent->pipe_listener;
	cmd->buf = ((as_async_batch_command*)cmd)->space;
	cmd->command_sent_counter = parent->command_sent_counter;
	cmd->write_len = (uint32_t)size;
	cmd->read_capacity = (uint32_t)(s - size - sizeof(as_async_batch_command));
	cmd->type = AS_ASYNC_TYPE_BATCH;
	cmd->proto_type = AS_MESSAGE_TYPE;
	cmd->state = AS_ASYNC_STATE_UNREGISTERED;
	cmd->flags = flags;
	// Batch does not reference cmd->replica_size because it varies per key.
	// cmd->replica_size = 1;
	cmd->replica_index = rep->replica_index;
	cmd->replica_index_sc = rep->replica_index_sc;
	cmd->txn = parent->txn;
	cmd->ubuf = ubuf;
	cmd->ubuf_size = ubuf_size;
	cmd->latency_type = AS_LATENCY_TYPE_BATCH;
	// Remaining keys are a new sub-batch under the same user-batch decision.
	// See as_event_command_apply_sample().
	as_event_command_apply_sample(cmd, parent->metrics_sample_decision, false);
	// The caller sets row_bytes_by_ns once the command is ready to schedule.
	bc->row_bytes_by_ns = NULL;
	return bc;
}

static as_batch_retry_node*
as_batch_retry_node_find(as_vector* bnodes, as_node* node)
{
	as_batch_retry_node* bnode = bnodes->list;
	uint32_t n_bnodes = bnodes->size;

	for (uint32_t i = 0; i < n_bnodes; i++) {
		if (bnode->node == node) {
			return bnode;
		}
		bnode++;
	}
	return NULL;
}

// Not static so batch_async tests can verify the retry command buffer.
AS_EXTERN size_t
as_batch_retry_write(
	uint8_t* buf, uint8_t* header, uint32_t header_size, uint8_t header_flags, uint8_t* batch_field,
	as_vector* offsets
	)
{
	uint8_t* p = buf;
	memcpy(p, header, header_size);
	p += header_size;

	*(uint32_t*)p = cf_swap_to_be32(offsets->size);
	p += sizeof(uint32_t);

	*p++ = header_flags;

	for (uint32_t i = 0; i < offsets->size; i++) {
		as_batch_retry_offset* off = as_vector_get(offsets, i);

		if (off->copy) {
			size_t hsz = sizeof(uint32_t) + AS_DIGEST_VALUE_SIZE;
			memcpy(p, off->begin, hsz);
			p += hsz;
			size_t sz = off->size - hsz;
			memcpy(p, off->copy + hsz, sz);
			p += sz;
		}
		else {
			memcpy(p, off->begin, off->size);
			p += off->size;
		}
	}
	return as_batch_trailer_write(buf, p, buf + (batch_field - header));
}

static void
as_batch_retry_release_nodes(as_vector* bnodes)
{
	as_batch_retry_node* bnode = bnodes->list;
	uint32_t n_bnodes = bnodes->size;
	
	for (uint32_t i = 0; i < n_bnodes; i++) {
		as_node_release(bnode->node);
		as_vector_destroy(&bnode->offsets);
		as_batch_ns_bytes_destroy(bnode->row_bytes_by_ns);
		bnode++;
	}
	as_vector_destroy(bnodes);
}

static inline void
as_batch_retry_release_nodes_cancel_async(as_vector* bnodes, uint32_t start)
{
	as_batch_retry_node* bnode = bnodes->list;
	uint32_t n_bnodes = bnodes->size;

	// Release each node that was not processed.
	for (uint32_t i = start; i < n_bnodes; i++) {
		as_node_release(bnode[i].node);
	}
}

static void
as_batch_retry_release_nodes_after_async(as_vector* bnodes)
{
	// Do not release each node here because those nodes are released
	// after each async command completes.
	as_batch_retry_node* bnode = bnodes->list;
	uint32_t n_bnodes = bnodes->size;

	for (uint32_t i = 0; i < n_bnodes; i++) {
		as_vector_destroy(&bnode->offsets);
		// NULL when the retry command took it.
		as_batch_ns_bytes_destroy(bnode->row_bytes_by_ns);
		bnode++;
	}
	as_vector_destroy(bnodes);
}

static uint8_t*
as_batch_retry_parse_row(uint8_t* p, uint8_t* type)
{
	p += sizeof(uint32_t) + AS_DIGEST_VALUE_SIZE;

	uint8_t t = *p++;
	*type = t;

	if (t == BATCH_MSG_REPEAT) {
		return p;
	}
	
	if (t == BATCH_MSG_READ) {
		p++;
	}
	else {
		if (t & BATCH_MSG_INFO) {
			p += 3;
		}
		
		if (t & BATCH_MSG_INFO4) {
			p += 1;
		}

		if (t & BATCH_MSG_GEN) {
			p += 2;
		}
		
		if (t & BATCH_MSG_TTL) {
			p += 4;
		}
	}

	uint16_t n_fields = cf_swap_from_be16(*(uint16_t*)p);
	p += sizeof(uint16_t);
	uint16_t n_bins = cf_swap_from_be16(*(uint16_t*)p);
	p += sizeof(uint16_t);

	for (uint16_t j = 0; j < n_fields; j++) {
		uint32_t sz = cf_swap_from_be32(*(uint32_t*)p);
		p += sizeof(uint32_t) + sz;
	}

	for (uint32_t j = 0; j < n_bins; j++) {
		uint32_t sz = cf_swap_from_be32(*(uint32_t*)p);
		p += sizeof(uint32_t) + sz;
	}
	return p;
}

int
as_batch_retry_async(as_event_command* parent, bool timeout)
{
	as_async_batch_executor* be = parent->udata; // udata is overloaded to contain executor.

	if (parent->replica == AS_POLICY_REPLICA_MASTER) {
		// Node assignment will not change. Go through normal retry.
		return 1;
	}

	as_cluster* cluster = parent->cluster;
	as_nodes* nodes = as_nodes_reserve(cluster);
	uint32_t n_nodes = nodes->size;
	as_nodes_release(nodes);

	if (n_nodes == 0) {
		return 1;  // Go through normal retry.
	}

	if (! timeout || (!be->has_write && be->read_mode_sc != AS_POLICY_READ_MODE_SC_LINEARIZE)) {
		parent->replica_index++;
	}

	// Batch offsets, read/write operations and other arguments are out of scope in async batch
	// retry, so they must be parsed from the parent command's send buffer.
	uint8_t* header = as_event_get_ubuf(parent);
	uint8_t* p = header;

	p += AS_HEADER_SIZE;

	// Field ID is located after field size.
	if (*(p + sizeof(uint32_t)) == AS_FIELD_FILTER) {
		p += cf_swap_from_be32(*(uint32_t*)p) + sizeof(uint32_t);
	}

	// Field ID must be AS_FIELD_BATCH_INDEX at this point.
	if (*(p + sizeof(uint32_t)) != AS_FIELD_BATCH_INDEX) {
		as_log_error("Batch retry buffer is corrupt");
		return -2;  // Defer to original error.
	}

	uint8_t* batch_field = p;
	p += AS_FIELD_HEADER_SIZE;

	uint32_t header_size = (uint32_t)(p - header);
	uint32_t n_offsets = cf_swap_from_be32(*(uint32_t*)p);
	p += sizeof(uint32_t);

	uint8_t header_flags = *p++;

	as_vector bnodes;
	as_vector_inita(&bnodes, sizeof(as_batch_retry_node), n_nodes);

	as_batch_replica rep;
	rep.replica = be->replica;
	rep.replica_sc = be->replica_sc;
	rep.replica_index = parent->replica_index;
	rep.replica_index_sc = parent->replica_index_sc;

	as_vector* records = &be->records->list;

	as_batch_retry_offset full = {0};
	as_batch_retry_offset off;

	// Map keys to server nodes.
	for (uint32_t i = 0; i < n_offsets; i++) {
		off.begin = p;
		off.copy = NULL;

		uint32_t offset = cf_swap_from_be32(*(uint32_t*)p);

		uint8_t type;
		p = as_batch_retry_parse_row(p, &type);

		off.size = (uint32_t)(p - off.begin);

		as_batch_base_record* rec = as_vector_get(records, offset);

		if (type != BATCH_MSG_REPEAT) {
			// Full message.
			full.size = off.size;
			full.begin = off.begin;

			// Disallow repeat on new nodes.
			for (uint32_t j = 0; j < bnodes.size; j++) {
				as_batch_retry_node* bn = as_vector_get(&bnodes, j);
				bn->can_repeat = false;
			}
		}

		if (rec->result != AEROSPIKE_NO_RESPONSE) {
			// Do not retry keys that already have a response.
			continue;
		}

		as_key* key = &rec->key;
		as_node* node;

		as_status status = as_batch_get_node(cluster, key, &rep, rec->has_write, parent->node, &node);

		if (status != AEROSPIKE_OK) {
			rec->result = status;
			be->error_row = true;
			continue;
		}

		as_batch_retry_node* bnode = as_batch_retry_node_find(&bnodes, node);

		if (! bnode) {
			// Add batch node.
			as_node_reserve(node);
			bnode = as_vector_reserve(&bnodes);
			bnode->node = node;  // Transfer node
			bnode->size = header_size + 5;  // Add n_offsets(4) + flags(1) to header.
			as_vector_init(&bnode->offsets, sizeof(as_batch_retry_offset), n_offsets);
			bnode->row_bytes_by_ns = as_batch_ns_bytes_create(parent->metrics_sample_decision, parent->ns);
		}

		if (type != BATCH_MSG_REPEAT) {
			// Full message. Allow repeat on assigned node.
			// full size/begin has already been set.
			bnode->can_repeat = true;
		}
		else {
			// Repeat message.
			if (!bnode->can_repeat) {
				// Copy last full message.
				off.copy = full.begin;
				off.size = full.size;

				// Allow repeat on assigned node.
				bnode->can_repeat = true;
			}
		}
		bnode->size += off.size;
		as_vector_append(&bnode->offsets, &off);
		as_batch_ns_bytes_add(bnode->row_bytes_by_ns, key->ns, off.size, 0);
	}

	if (bnodes.size == 0) {
		return 1;  // Go through normal retry.
	}

	if (bnodes.size == 1) {
		as_batch_retry_node* bnode = as_vector_get(&bnodes, 0);

		if (bnode->node == parent->node) {
			// Batch node is the same.  Go through normal retry.
			as_batch_retry_release_nodes(&bnodes);
			return 1;  // Go through normal retry.
		}
	}

	if (parent->total_deadline > 0) {
		uint64_t now = cf_getms();

		if (now > parent->total_deadline) {
			// Timeout occurred.
			as_batch_retry_release_nodes(&bnodes);
			return -2;  // Timeout occurred, defer to original error.
		}
	}

	if (parent->metrics_sample_decision) {
		as_cluster_add_retries(cluster, bnodes.size);
	}

	as_event_executor* e = &be->executor;
	pthread_mutex_lock(&e->lock);
	e->max += bnodes.size - 1;
	e->max_concurrent = e->max;
	e->queued = e->max;
	pthread_mutex_unlock(&e->lock);

	uint8_t flags = parent->flags &
		(AS_ASYNC_FLAGS_READ | AS_ASYNC_FLAGS_DESERIALIZE | AS_ASYNC_FLAGS_HEAP_REC);

	for (uint32_t i = 0; i < bnodes.size; i++) {
		as_batch_retry_node* bnode = as_vector_get(&bnodes, i);

		if (! (parent->ubuf && bnode->size > AS_COMPRESS_THRESHOLD)) {
			as_async_batch_command* bc = as_batch_retry_command_create(parent, bnode->node, &rep,
				bnode->size, flags, NULL, 0);

			as_event_command* cmd = &bc->command;

			cmd->write_len = (uint32_t)as_batch_retry_write(cmd->buf, header, header_size,
				header_flags, batch_field, &bnode->offsets);

			bc->row_bytes_by_ns = bnode->row_bytes_by_ns;
			bnode->row_bytes_by_ns = NULL;

			// Retry command at the end of the queue so other commands have a chance to run first.
			as_event_command_schedule(cmd);
		}
		else {
			// Send compressed command.
			// First write uncompressed buffer.
			size_t capacity = bnode->size;
			uint8_t* ubuf = cf_malloc(capacity);
			size_t size = as_batch_retry_write(ubuf, header, header_size, header_flags, batch_field,
				&bnode->offsets);

			// Allocate command with compressed upper bound.
			size_t comp_size = as_command_compress_max_size(bnode->size);

			as_async_batch_command* bc = as_batch_retry_command_create(parent, bnode->node, &rep,
				comp_size, flags, ubuf, (uint32_t)size);

			as_event_command* cmd = &bc->command;

			// Compress buffer and execute.
			as_error err;
			as_status status = as_command_compress(&err, ubuf, size, cmd->buf, &comp_size);

			if (status != AEROSPIKE_OK) {
				as_event_executor_error(e, &err, bnodes.size - i);
				// Current node not released, so start at current node.
				as_batch_retry_release_nodes_cancel_async(&bnodes, i);
				cf_free(ubuf);
				cf_free(bc);
				break;
			}
			cmd->write_len = (uint32_t)comp_size;

			bc->row_bytes_by_ns = bnode->row_bytes_by_ns;
			bnode->row_bytes_by_ns = NULL;

			// Retry command at the end of the queue so other commands have a chance to run first.
			as_event_command_schedule(cmd);
		}
	}
	as_batch_retry_release_nodes_after_async(&bnodes);

	// Close parent command.
	as_event_timer_stop(parent);
	as_event_command_release(parent);
	return 0;  // Split retry was initiated.
}

void
as_async_batch_error(as_event_command* cmd, as_error* err)
{
	as_async_batch_executor* be = cmd->udata;  // udata is overloaded to contain executor.

	be->error_row = true;

	if (!err->in_doubt) {
		return;
	}

	// Set error/in_doubt in each key contained in the command.
	// Batch offsets are out of scope, so they must be parsed
	// from the parent command's send buffer.
	uint8_t* p = as_event_get_ubuf(cmd);

	p += AS_HEADER_SIZE;

	// Field ID is located after field size.
	if (*(p + sizeof(uint32_t)) == AS_FIELD_FILTER) {
		p += cf_swap_from_be32(*(uint32_t*)p) + sizeof(uint32_t);
	}

	// Field ID must be AS_FIELD_BATCH_INDEX at this point.
	if (*(p + sizeof(uint32_t)) != AS_FIELD_BATCH_INDEX) {
		as_log_error("Batch retry buffer is corrupt");
		return;
	}
	p += AS_FIELD_HEADER_SIZE;

	uint32_t n_offsets = cf_swap_from_be32(*(uint32_t*)p);
	p += sizeof(uint32_t) + 1; // Skip over n_offsets and header flags.

	as_vector* records = &be->records->list;

	for (uint32_t i = 0; i < n_offsets; i++) {
		uint32_t offset = cf_swap_from_be32(*(uint32_t*)p);
		as_batch_base_record* rec = as_vector_get(records, offset);

		if (rec->result == AEROSPIKE_NO_RESPONSE && rec->has_write) {
			rec->in_doubt = true;
		}

		uint8_t type;
		p = as_batch_retry_parse_row(p, &type);
	}
}

//---------------------------------
// Batch Policy
//---------------------------------

static const as_policy_batch*
as_policy_batch_parent_read_merge(aerospike* as, const as_policy_batch* src, as_policy_batch* mrg)
{
	if (!src) {
		as_config* config = aerospike_load_config(as);
		return &config->policies.batch;
	}
	else if (as->config_bitmap) {
		uint8_t* bitmap = as->config_bitmap;
		as_config* config = aerospike_load_config(as);
		as_policy_batch* cfg = &config->policies.batch;

		mrg->base.connect_timeout = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_CONNECT_TIMEOUT)?
			cfg->base.connect_timeout : src->base.connect_timeout;
		mrg->base.socket_timeout = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_SOCKET_TIMEOUT)?
			cfg->base.socket_timeout : src->base.socket_timeout;
		mrg->base.total_timeout = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_TOTAL_TIMEOUT)?
			cfg->base.total_timeout : src->base.total_timeout;
		mrg->base.timeout_delay = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_TIMEOUT_DELAY)?
			cfg->base.timeout_delay : src->base.timeout_delay;
		mrg->base.max_retries = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_MAX_RETRIES)?
			cfg->base.max_retries : src->base.max_retries;
		mrg->base.sleep_between_retries = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_SLEEP_BETWEEN_RETRIES)?
			cfg->base.sleep_between_retries : src->base.sleep_between_retries;
		mrg->base.error_detail_verbosity = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_ERROR_DETAIL)?
			cfg->base.error_detail_verbosity : src->base.error_detail_verbosity;
		mrg->replica = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_REPLICA)?
			cfg->replica : src->replica;
		mrg->read_mode_ap = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_READ_MODE_AP)?
			cfg->read_mode_ap : src->read_mode_ap;
		mrg->read_mode_sc = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_READ_MODE_SC)?
			cfg->read_mode_sc : src->read_mode_sc;
		mrg->concurrent = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_CONCURRENT)?
			cfg->concurrent : src->concurrent;
		mrg->allow_inline = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_ALLOW_INLINE)?
			cfg->allow_inline : src->allow_inline;
		mrg->allow_inline_ssd = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_ALLOW_INLINE_SSD)?
			cfg->allow_inline_ssd : src->allow_inline_ssd;
		mrg->respond_all_keys = as_field_is_set(bitmap, AS_BATCH_PARENT_READ + AS_BATCH_RESPOND_ALL_KEYS)?
			cfg->respond_all_keys : src->respond_all_keys;

		mrg->base.filter_exp = src->base.filter_exp;
		mrg->base.txn = src->base.txn;
		mrg->base.compress = src->base.compress;
		mrg->read_touch_ttl_percent = src->read_touch_ttl_percent;
		mrg->send_set_name = src->send_set_name;
		mrg->deserialize = src->deserialize;
		return mrg;
	}
	else {
		return src;
	}
}

static const as_policy_batch*
as_policy_batch_parent_write_merge(aerospike* as, const as_policy_batch* src, as_policy_batch* mrg)
{
	if (!src) {
		as_config* config = aerospike_load_config(as);
		return &config->policies.batch_parent_write;
	}
	else if (as->config_bitmap) {
		uint8_t* bitmap = as->config_bitmap;
		as_config* config = aerospike_load_config(as);
		as_policy_batch* cfg = &config->policies.batch_parent_write;

		mrg->base.connect_timeout = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_CONNECT_TIMEOUT)?
			cfg->base.connect_timeout : src->base.connect_timeout;
		mrg->base.socket_timeout = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_SOCKET_TIMEOUT)?
			cfg->base.socket_timeout : src->base.socket_timeout;
		mrg->base.total_timeout = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_TOTAL_TIMEOUT)?
			cfg->base.total_timeout : src->base.total_timeout;
		mrg->base.timeout_delay = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_TIMEOUT_DELAY)?
			cfg->base.timeout_delay : src->base.timeout_delay;
		mrg->base.max_retries = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_MAX_RETRIES)?
			cfg->base.max_retries : src->base.max_retries;
		mrg->base.sleep_between_retries = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_SLEEP_BETWEEN_RETRIES)?
			cfg->base.sleep_between_retries : src->base.sleep_between_retries;
		mrg->base.error_detail_verbosity = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_ERROR_DETAIL)?
			cfg->base.error_detail_verbosity : src->base.error_detail_verbosity;
		mrg->replica = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_REPLICA)?
			cfg->replica : src->replica;
		mrg->read_mode_ap = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_READ_MODE_AP)?
			cfg->read_mode_ap : src->read_mode_ap;
		mrg->read_mode_sc = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_READ_MODE_SC)?
			cfg->read_mode_sc : src->read_mode_sc;
		mrg->concurrent = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_CONCURRENT)?
			cfg->concurrent : src->concurrent;
		mrg->allow_inline = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_ALLOW_INLINE)?
			cfg->allow_inline : src->allow_inline;
		mrg->allow_inline_ssd = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_ALLOW_INLINE_SSD)?
			cfg->allow_inline_ssd : src->allow_inline_ssd;
		mrg->respond_all_keys = as_field_is_set(bitmap, AS_BATCH_PARENT_WRITE + AS_BATCH_RESPOND_ALL_KEYS)?
			cfg->respond_all_keys : src->respond_all_keys;

		mrg->base.filter_exp = src->base.filter_exp;
		mrg->base.txn = src->base.txn;
		mrg->base.compress = src->base.compress;
		mrg->read_touch_ttl_percent = src->read_touch_ttl_percent;
		mrg->send_set_name = src->send_set_name;
		mrg->deserialize = src->deserialize;
		return mrg;
	}
	else {
		return src;
	}
}

static const as_policy_batch_write*
as_policy_batch_write_merge(
	aerospike* as, const as_policy_batch_write* src, as_policy_batch_write* mrg, as_policy_key* pkey
	)
{
	as_config* config = aerospike_load_config(as);
	as_policy_batch_write* cfg = &config->policies.batch_write;

	if (!src) {
		*pkey = cfg->key;
		return cfg;
	}

	*pkey = as_policy_key_resolve(cfg->key, src->key);

	if (as->config_bitmap) {
		uint8_t* bitmap = as->config_bitmap;

		mrg->key = *pkey;
		mrg->durable_delete = as_field_is_set(bitmap, AS_BATCH_WRITE_DURABLE_DELETE)?
			cfg->durable_delete : src->durable_delete;

		mrg->filter_exp = src->filter_exp;
		mrg->commit_level = src->commit_level;
		mrg->gen = src->gen;
		mrg->exists = src->exists;
		mrg->ttl = src->ttl;
		mrg->on_locking_only = src->on_locking_only;
		return mrg;
	}
	return src;
}

static const as_policy_batch_apply*
as_policy_batch_apply_merge(
	aerospike* as, const as_policy_batch_apply* src, as_policy_batch_apply* mrg, as_policy_key* pkey
	)
{
	as_config* config = aerospike_load_config(as);
	as_policy_batch_apply* cfg = &config->policies.batch_apply;

	if (!src) {
		*pkey = cfg->key;
		return cfg;
	}

	*pkey = as_policy_key_resolve(cfg->key, src->key);

	if (as->config_bitmap) {
		uint8_t* bitmap = as->config_bitmap;

		mrg->key = *pkey;
		mrg->durable_delete = as_field_is_set(bitmap, AS_BATCH_UDF_DURABLE_DELETE)?
			cfg->durable_delete : src->durable_delete;

		mrg->filter_exp = src->filter_exp;
		mrg->commit_level = src->commit_level;
		mrg->ttl = src->ttl;
		mrg->on_locking_only = src->on_locking_only;
		return mrg;
	}
	return src;
}

static const as_policy_batch_remove*
as_policy_batch_remove_merge(
	aerospike* as, const as_policy_batch_remove* src, as_policy_batch_remove* mrg, as_policy_key* pkey
	)
{
	as_config* config = aerospike_load_config(as);
	as_policy_batch_remove* cfg = &config->policies.batch_remove;

	if (!src) {
		*pkey = cfg->key;
		return cfg;
	}

	*pkey = as_policy_key_resolve(cfg->key, src->key);

	if (as->config_bitmap) {
		uint8_t* bitmap = as->config_bitmap;

		mrg->key = *pkey;
		mrg->durable_delete = as_field_is_set(bitmap, AS_BATCH_DELETE_DURABLE_DELETE)?
			cfg->durable_delete : src->durable_delete;

		mrg->filter_exp = src->filter_exp;
		mrg->commit_level = src->commit_level;
		mrg->gen = src->gen;
		mrg->generation = src->generation;
		return mrg;
	}
	return src;
}

//---------------------------------
// Private Transaction Functions
//---------------------------------

static void
as_batch_txn_callback(as_error* err, as_record* rec, void* udata, as_event_loop* event_loop)
{
	as_batch_txn* bt = udata;

	if (err) {
		destroy_versions(bt->versions);
		bt->listener(err, bt->records, bt->udata, event_loop);
		cf_free(bt);
		return;
	}

	// Add txn monitor keys succeeded. Run original batch write.
	as_error e;
	as_status status = as_batch_records_execute_async(bt->as, &e, &bt->policy, bt->records,
		bt->txn, bt->versions, bt->listener, bt->udata, event_loop, 0, true);

	if (status != AEROSPIKE_OK) {
		bt->listener(&e, bt->records, bt->udata, event_loop);
	}
	cf_free(bt);
}

as_status
as_txn_verify(aerospike* as, as_error* err, as_txn* txn)
{
	uint32_t n_keys = as_txn_reads_size(txn);

	if (n_keys == 0)  {
		return AEROSPIKE_OK;
	}

	as_batch_records records;

	if (n_keys <= AS_BATCH_MAX_STACK_ITEMS) {
		as_batch_records_inita(&records, n_keys);
	}
	else {
		as_batch_records_init(&records, n_keys);
	}

	uint64_t* versions = cf_malloc(sizeof(uint64_t) * n_keys);

	as_txn_iter iter;
	as_txn_iter_reads(&iter, txn);
	as_txn_key* key;
	uint32_t count = 0;

	while ((key = as_txn_iter_next(&iter)) != NULL) {
		as_batch_base_record* r = (as_batch_base_record*)as_vector_reserve(&records.list);
		r->type = AS_BATCH_TXN_VERIFY;
		as_key_init_digest(&r->key, txn->ns, key->set, key->digest);
		versions[count++] = key->version;
	}

	as_config* config = aerospike_load_config(as);
	as_policy_txn_verify* policy = &config->policies.txn_verify;

	// Do not pass txn instance for verify.
	as_status status = as_batch_records_execute(as, err, policy, &records, NULL, versions, NULL, 0, false);
	as_batch_records_destroy(&records);
	return status;
}

as_status
as_txn_roll(aerospike* as, as_error* err, as_policy_txn_roll* policy, as_txn* txn, uint8_t txn_attr)
{
	uint32_t n_keys = as_txn_writes_size(txn);

	if (n_keys == 0)  {
		return AEROSPIKE_OK;
	}

	as_batch_records records;

	if (n_keys <= AS_BATCH_MAX_STACK_ITEMS) {
		as_batch_records_inita(&records, n_keys);
	}
	else {
		as_batch_records_init(&records, n_keys);
	}

	uint64_t* versions = cf_malloc(sizeof(uint64_t) * n_keys);
	as_txn_iter iter;
	as_txn_iter_writes(&iter, txn);
	as_txn_key* key;
	uint32_t count = 0;

	while ((key = as_txn_iter_next(&iter)) != NULL) {
		as_batch_base_record* r = (as_batch_base_record*)as_vector_reserve(&records.list);
		r->type = AS_BATCH_TXN_ROLL;
		r->has_write = true;
		as_key_init_digest(&r->key, txn->ns, key->set, key->digest);
		versions[count++] = as_txn_get_read_version(txn, key->digest);
	}

	as_status status = as_batch_records_execute(as, err, policy, &records, txn, versions, NULL, txn_attr, true);
	as_batch_records_destroy(&records);
	return status;
}

as_status
as_txn_verify_async(
	aerospike* as, as_error* err, as_txn* txn, as_async_batch_listener listener, void* udata,
	as_event_loop* event_loop
	)
{
	uint32_t n_keys = as_txn_reads_size(txn);

	if (n_keys == 0)  {
		listener(NULL, NULL, udata, event_loop);
		return AEROSPIKE_OK;
	}

	as_batch_records* records = as_batch_records_create(n_keys);
	uint64_t* versions = cf_malloc(sizeof(uint64_t) * n_keys);

	as_txn_iter iter;
	as_txn_iter_reads(&iter, txn);
	as_txn_key* key;
	uint32_t count = 0;

	while ((key = as_txn_iter_next(&iter)) != NULL) {
		as_batch_base_record* r = (as_batch_base_record*)as_vector_reserve(&records->list);
		r->type = AS_BATCH_TXN_VERIFY;
		as_key_init_digest(&r->key, txn->ns, key->set, key->digest);
		versions[count++] = key->version;
	}

	as_config* config = aerospike_load_config(as);
	as_policy_txn_verify* policy = &config->policies.txn_verify;

	// Do not pass txn instance for verify.
	as_status status = as_batch_records_execute_async(as, err, policy, records, NULL, versions,
		listener, udata, event_loop, 0, false);

	if (status != AEROSPIKE_OK) {
		as_batch_records_destroy(records);
	}
	return status;
}

as_status
as_txn_roll_async(
	aerospike* as, as_error* err, as_policy_txn_roll* policy, as_txn* txn, uint8_t txn_attr,
	as_async_batch_listener listener, void* udata, as_event_loop* event_loop
	)
{
	uint32_t n_keys = as_txn_writes_size(txn);

	if (n_keys == 0)  {
		listener(NULL, NULL, udata, event_loop);
		return AEROSPIKE_OK;
	}

	as_batch_records* records = as_batch_records_create(n_keys);
	uint64_t* versions = cf_malloc(sizeof(uint64_t) * n_keys);
	as_txn_iter iter;
	as_txn_iter_writes(&iter, txn);
	as_txn_key* key;
	uint32_t count = 0;

	while ((key = as_txn_iter_next(&iter)) != NULL) {
		as_batch_base_record* r = (as_batch_base_record*)as_vector_reserve(&records->list);
		r->type = AS_BATCH_TXN_ROLL;
		r->has_write = true;
		as_key_init_digest(&r->key, txn->ns, key->set, key->digest);
		versions[count++] = as_txn_get_read_version(txn, key->digest);
	}

	as_status status = as_batch_records_execute_async(as, err, policy, records, txn, versions,
		listener, udata, event_loop, txn_attr, true);

	if (status != AEROSPIKE_OK) {
		as_batch_records_destroy(records);
	}
	return status;
}

//---------------------------------
// Public Functions
//---------------------------------

as_status
aerospike_batch_read(
	aerospike* as, as_error* err, const as_policy_batch* policy, as_batch_records* records
	)
{
	as_metrics_add_api_blocking(as);

	as_error_reset(err);

	as_policy_batch merged;
	policy = as_policy_batch_parent_read_merge(as, policy, &merged);

	as_txn* txn = policy->base.txn;
	uint64_t* versions = NULL;

	if (txn) {
		as_status status = as_batch_records_prepare_txn(txn, records, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}

	return as_batch_records_execute(as, err, policy, records, txn, versions, NULL, 0, false);
}

as_status
aerospike_batch_read_async(
	aerospike* as, as_error* err, const as_policy_batch* policy, as_batch_records* records,
	as_async_batch_listener listener, void* udata, as_event_loop* event_loop
	)
{
	as_metrics_add_api_deferred(as);

	as_error_reset(err);
	
	as_policy_batch merged;
	policy = as_policy_batch_parent_read_merge(as, policy, &merged);

	as_txn* txn = policy->base.txn;
	uint64_t* versions = NULL;

	if (txn) {
		as_status status = as_batch_records_prepare_txn(txn, records, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}

	return as_batch_records_execute_async(as, err, policy, records, txn, versions, listener, udata,
		event_loop, 0, false);
}

as_status
aerospike_batch_write(
	aerospike* as, as_error* err, const as_policy_batch* policy, as_batch_records* records
	)
{
	as_metrics_add_api_blocking(as);

	as_error_reset(err);

	as_policy_batch merged;
	policy = as_policy_batch_parent_write_merge(as, policy, &merged);

	as_txn* txn = policy->base.txn;
	uint64_t* versions = NULL;

	if (txn) {
		as_status status = as_batch_records_prepare_txn(txn, records, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		status = as_txn_monitor_add_keys_records(as, &policy->base, records, err);

		if (status != AEROSPIKE_OK) {
			destroy_versions(versions);
			return status;
		}
	}

	return as_batch_records_execute(as, err, policy, records, txn, versions, NULL, 0, true);
}

as_status
aerospike_batch_write_async(
	aerospike* as, as_error* err, const as_policy_batch* policy, as_batch_records* records,
	as_async_batch_listener listener, void* udata, as_event_loop* event_loop
	)
{
	as_metrics_add_api_deferred(as);

	as_error_reset(err);
	
	as_policy_batch merged;
	policy = as_policy_batch_parent_write_merge(as, policy, &merged);

	as_txn* txn = policy->base.txn;

	if (txn) {
		uint64_t* versions = NULL;
		as_status status = as_batch_records_prepare_txn(txn, records, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		// Add keys to transaction monitor record. Original batch write will be performed when this completes.
		as_batch_txn* bt = cf_malloc(sizeof(as_batch_txn));
		bt->as = as; // Assume "as" is either global or was allocated on the heap.
		bt->records = records; // Already required to be allocated on the heap.
		bt->listener = listener;
		bt->txn = txn;
		bt->versions = versions;
		bt->udata = udata; // Already required to be global or allocated on the heap.
		// Since the policy is allowed to be placed on stack, it must be copied to the heap.
		as_policy_batch_copy(policy, &bt->policy);

		return as_txn_monitor_add_keys_records_async(as, err, txn, &policy->base, records,
			as_batch_txn_callback, bt, event_loop);
	}
	else {
		// Perform batch write.
		return as_batch_records_execute_async(as, err, policy, records, NULL, NULL, listener, udata, event_loop,
			0, true);
	}
}

void
as_batch_records_destroy(as_batch_records* records)
{
	as_vector* list = &records->list;
	
	for (uint32_t i = 0; i < list->size; i++) {
		as_batch_base_record* record = as_vector_get(list, i);
		
		as_key_destroy(&record->key);
		as_record_destroy(&record->record);
		as_batch_message_free(&record->message);
	}
	as_vector_destroy(list);
}

as_status
aerospike_batch_get(
	aerospike* as, as_error* err, const as_policy_batch* policy, const as_batch* batch,
	as_batch_listener listener, void* udata
	)
{
	as_metrics_add_api_blocking(as);
	return aerospike_batch_get_internal(as, err, policy, batch, listener, udata);
}

// Skips feature.api.blocking. The public function increments it. The Node.js client
// calls this and then increments deferred. See as_metrics_internal.h.
as_status
aerospike_batch_get_internal(
	aerospike* as, as_error* err, const as_policy_batch* policy, const as_batch* batch,
	as_batch_listener listener, void* udata
	)
{
	as_error_reset(err);
	
	as_policy_batch merged;
	policy = as_policy_batch_parent_read_merge(as, policy, &merged);

	uint64_t* versions = NULL;

	if (policy->base.txn) {
		as_status status = as_batch_keys_prepare_txn(policy->base.txn, batch, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}

	as_batch_read_record rec = {
		.type = AS_BATCH_READ,
		.read_all_bins = true
	};

	as_batch_attr attr;
	as_batch_attr_read_header(&attr, policy);
	attr.read_attr |= AS_MSG_INFO1_GET_ALL;

	return as_batch_keys_execute(as, err, policy, batch, (as_batch_base_record*)&rec, versions, &attr,
		listener, udata);
}

as_status
aerospike_batch_get_bins(
	aerospike* as, as_error* err, const as_policy_batch* policy, const as_batch* batch,
	const char** bins, uint32_t n_bins, as_batch_listener listener, void* udata
	)
{
	as_metrics_add_api_blocking(as);
	return aerospike_batch_get_bins_internal(as, err, policy, batch, bins, n_bins, listener, udata);
}

as_status
aerospike_batch_get_bins_internal(
	aerospike* as, as_error* err, const as_policy_batch* policy, const as_batch* batch,
	const char** bins, uint32_t n_bins, as_batch_listener listener, void* udata
	)
{
	as_error_reset(err);
	
	as_policy_batch merged;
	policy = as_policy_batch_parent_read_merge(as, policy, &merged);

	uint64_t* versions = NULL;

	if (policy->base.txn) {
		as_status status = as_batch_keys_prepare_txn(policy->base.txn, batch, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}

	as_batch_read_record rec = {
		.type = AS_BATCH_READ,
		// Cast to maintain backwards compatibility. Field is not really modified.
		.bin_names = (char**)bins,
		.n_bin_names = n_bins
	};

	as_batch_attr attr;
	as_batch_attr_read_header(&attr, policy);

	return as_batch_keys_execute(as, err, policy, batch, (as_batch_base_record*)&rec, versions, &attr,
		listener, udata);
}

as_status
aerospike_batch_get_ops(
	aerospike* as, as_error* err, const as_policy_batch* policy, const as_batch* batch,
	as_operations* ops, as_batch_listener listener, void* udata
	)
{
	as_metrics_add_api_blocking(as);

	as_error_reset(err);
	
	as_policy_batch merged;
	policy = as_policy_batch_parent_read_merge(as, policy, &merged);

	uint64_t* versions = NULL;

	if (policy->base.txn) {
		as_status status = as_batch_keys_prepare_txn(policy->base.txn, batch, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}

	as_batch_read_record rec = {
		.type = AS_BATCH_READ,
		.ops = ops
	};

	as_batch_attr attr;
	as_batch_attr_read_header(&attr, policy);
	as_batch_attr_read_adjust_ops(&attr, ops);

	return as_batch_keys_execute(as, err, policy, batch, (as_batch_base_record*)&rec, versions, &attr,
		listener, udata);
}

as_status
aerospike_batch_exists(
	aerospike* as, as_error* err, const as_policy_batch* policy, const as_batch* batch,
	as_batch_listener listener, void* udata
	)
{
	as_metrics_add_api_blocking(as);
	return aerospike_batch_exists_internal(as, err, policy, batch, listener, udata);
}

as_status
aerospike_batch_exists_internal(
	aerospike* as, as_error* err, const as_policy_batch* policy, const as_batch* batch,
	as_batch_listener listener, void* udata
	)
{
	as_error_reset(err);
	
	as_policy_batch merged;
	policy = as_policy_batch_parent_read_merge(as, policy, &merged);

	uint64_t* versions = NULL;

	if (policy->base.txn) {
		as_status status = as_batch_keys_prepare_txn(policy->base.txn, batch, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}
	}

	as_batch_read_record rec = {
		.type = AS_BATCH_READ
	};

	as_batch_attr attr;
	as_batch_attr_read_header(&attr, policy);
	attr.read_attr |= AS_MSG_INFO1_GET_NOBINDATA;

	return as_batch_keys_execute(as, err, policy, batch, (as_batch_base_record*)&rec, versions, &attr,
		listener, udata);
}

as_status
aerospike_batch_operate(
	aerospike* as, as_error* err, const as_policy_batch* policy,
	const as_policy_batch_write* policy_write, const as_batch* batch,
	as_operations* ops, as_batch_listener listener, void* udata
	)
{
	as_metrics_add_api_blocking(as);

	as_error_reset(err);
	
	uint32_t n_operations = ops->binops.size;
	bool has_write = false;

	for (uint32_t i = 0; i < n_operations; i++) {
		as_binop* op = &ops->binops.entries[i];

		if (as_op_is_write[op->op]) {
			has_write = true;
			break;
		}
	}

	if (has_write) {
		as_policy_batch merged;
		policy = as_policy_batch_parent_write_merge(as, policy, &merged);

		as_policy_batch_write merged_write;
		as_policy_key pkey;
		policy_write = as_policy_batch_write_merge(as, policy_write, &merged_write, &pkey);

		uint64_t* versions = NULL;

		if (policy->base.txn) {
			as_status status = as_batch_keys_prepare_txn(policy->base.txn, batch, err, &versions);

			if (status != AEROSPIKE_OK) {
				return status;
			}

			status = as_txn_monitor_add_keys_batch(as, &policy->base, batch, err);

			if (status != AEROSPIKE_OK) {
				destroy_versions(versions);
				return status;
			}
		}

		as_batch_write_record rec = {
			.type = AS_BATCH_WRITE,
			.has_write = true,
			.policy = policy_write,
			.ops = ops
		};

		as_batch_attr attr;
		as_batch_attr_write(&attr, ops, policy_write, policy->base.error_detail_verbosity, pkey,
			policy_write->durable_delete);

		return as_batch_keys_execute(as, err, policy, batch, (as_batch_base_record*)&rec, versions, &attr,
			listener, udata);
	}
	else {
		as_policy_batch merged;
		policy = as_policy_batch_parent_read_merge(as, policy, &merged);

		uint64_t* versions = NULL;

		if (policy->base.txn) {
			as_status status = as_batch_keys_prepare_txn(policy->base.txn, batch, err, &versions);

			if (status != AEROSPIKE_OK) {
				return status;
			}
		}

		as_batch_read_record rec = {
			.type = AS_BATCH_READ,
			.ops = ops
		};

		as_batch_attr attr;
		as_batch_attr_read_header(&attr, policy);
		as_batch_attr_read_adjust_ops(&attr, ops);

		return as_batch_keys_execute(as, err, policy, batch, (as_batch_base_record*)&rec, versions, &attr,
			listener, udata);
	}
}

as_status
aerospike_batch_apply(
	aerospike* as, as_error* err, const as_policy_batch* policy,
	const as_policy_batch_apply* policy_apply, const as_batch* batch,
	const char* module, const char* function, as_list* arglist,
	as_batch_listener listener, void* udata
	)
{
	as_metrics_add_api_blocking(as);
	return aerospike_batch_apply_internal(as, err, policy, policy_apply, batch, module, function, arglist, listener, udata);
}

as_status
aerospike_batch_apply_internal(
	aerospike* as, as_error* err, const as_policy_batch* policy,
	const as_policy_batch_apply* policy_apply, const as_batch* batch,
	const char* module, const char* function, as_list* arglist,
	as_batch_listener listener, void* udata
	)
{
	as_error_reset(err);
	
	as_policy_batch merged;
	policy = as_policy_batch_parent_write_merge(as, policy, &merged);
	
	as_policy_batch_apply merged_apply;
	as_policy_key pkey;
	policy_apply = as_policy_batch_apply_merge(as, policy_apply, &merged_apply, &pkey);

	uint64_t* versions = NULL;

	if (policy->base.txn) {
		as_status status = as_batch_keys_prepare_txn(policy->base.txn, batch, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		status = as_txn_monitor_add_keys_batch(as, &policy->base, batch, err);
		
		if (status != AEROSPIKE_OK) {
			destroy_versions(versions);
			return status;
		}
	}

	as_batch_apply_record rec = {
		.type = AS_BATCH_APPLY,
		.has_write = true,
		.policy = policy_apply,
		.module = module,
		.function = function,
		.arglist = arglist
	};

	as_batch_attr attr;
	as_batch_attr_apply(&attr, policy_apply, policy->base.error_detail_verbosity, pkey,
		policy_apply->durable_delete);

	return as_batch_keys_execute(as, err, policy, batch, (as_batch_base_record*)&rec, versions, &attr,
		listener, udata);
}

as_status
aerospike_batch_remove(
	aerospike* as, as_error* err, const as_policy_batch* policy,
	const as_policy_batch_remove* policy_remove, const as_batch* batch,
	as_batch_listener listener, void* udata
	)
{
	as_metrics_add_api_blocking(as);
	return aerospike_batch_remove_internal(as, err, policy, policy_remove, batch, listener, udata);
}

as_status
aerospike_batch_remove_internal(
	aerospike* as, as_error* err, const as_policy_batch* policy,
	const as_policy_batch_remove* policy_remove, const as_batch* batch,
	as_batch_listener listener, void* udata
	)
{
	as_error_reset(err);
	
	as_policy_batch merged;
	policy = as_policy_batch_parent_write_merge(as, policy, &merged);

	as_policy_batch_remove merged_remove;
	as_policy_key pkey;
	policy_remove = as_policy_batch_remove_merge(as, policy_remove, &merged_remove, &pkey);

	uint64_t* versions = NULL;

	if (policy->base.txn) {
		as_status status = as_batch_keys_prepare_txn(policy->base.txn, batch, err, &versions);

		if (status != AEROSPIKE_OK) {
			return status;
		}

		status = as_txn_monitor_add_keys_batch(as, &policy->base, batch, err);
		
		if (status != AEROSPIKE_OK) {
			destroy_versions(versions);
			return status;
		}
	}

	as_batch_remove_record rec = {
		.type = AS_BATCH_REMOVE,
		.has_write = true,
		.policy = policy_remove
	};

	as_batch_attr attr;
	as_batch_attr_remove(&attr, policy_remove, policy->base.error_detail_verbosity, pkey,
		policy_remove->durable_delete);

	return as_batch_keys_execute(as, err, policy, batch, (as_batch_base_record*)&rec, versions, &attr,
		listener, udata);
}
