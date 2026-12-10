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

#include <aerospike/as_bin.h>
#include <aerospike/as_buffer.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_key.h>
#include <aerospike/as_operations.h>
#include <aerospike/as_proto.h>
#include <aerospike/as_random.h>
#include <aerospike/as_record.h>
#include <aerospike/as_subcode.h>
#include <citrusleaf/cf_byte_order.h>

#ifdef __cplusplus
extern "C" {
#endif

//---------------------------------
// Macros
//---------------------------------

// Command Flags
#define AS_COMMAND_FLAGS_READ 1
#define AS_COMMAND_FLAGS_BATCH 2
#define AS_COMMAND_FLAGS_LINEARIZE 4
#define AS_COMMAND_FLAGS_SPLIT_RETRY 8
#define AS_COMMAND_FLAGS_TXN_MONITOR 16

// Field IDs
#define AS_FIELD_NAMESPACE 0
#define AS_FIELD_SETNAME 1
#define AS_FIELD_KEY 2
#define AS_FIELD_RECORD_VERSION 3
#define AS_FIELD_DIGEST 4
#define AS_FIELD_TXN_ID 5
#define AS_FIELD_TXN_DEADLINE 6
#define AS_FIELD_TASK_ID 7
#define AS_FIELD_SOCKET_TIMEOUT 9
#define AS_FIELD_RPS 10
#define AS_FIELD_PID_ARRAY 11
#define AS_FIELD_DIGEST_ARRAY 12
#define AS_FIELD_MAX_RECORDS 13
#define AS_FIELD_LUT 14
#define AS_FIELD_BVAL_ARRAY 15
#define AS_FIELD_INDEX_NAME 21
#define AS_FIELD_INDEX_RANGE 22
#define AS_FIELD_INDEX_CONTEXT 23
#define AS_FIELD_INDEX_EXPRESSION 24
#define AS_FIELD_INDEX_TYPE 26
#define AS_FIELD_UDF_PACKAGE_NAME 30
#define AS_FIELD_UDF_FUNCTION 31
#define AS_FIELD_UDF_ARGLIST 32
#define AS_FIELD_UDF_OP 33
#define AS_FIELD_QUERY_BINS 40
#define AS_FIELD_BATCH_INDEX 41
#define AS_FIELD_FILTER 43
#define AS_FIELD_ERROR_DETAILS 45
#define AS_FIELD_ORDER_BY 46
#define AS_FIELD_TOP_K 47

// Message info1 bits
#define AS_MSG_INFO1_READ				(1 << 0) // contains a read operation
#define AS_MSG_INFO1_GET_ALL			(1 << 1) // get all bins, period
#define AS_MSG_INFO1_SHORT_QUERY		(1 << 2) // short query
#define AS_MSG_INFO1_BATCH_INDEX		(1 << 3) // batch
#define AS_MSG_INFO1_XDR				(1 << 4) // operation is being performed by XDR
#define AS_MSG_INFO1_GET_NOBINDATA		(1 << 5) // do not get information about bins and its data
#define AS_MSG_INFO1_READ_MODE_AP_ALL	(1 << 6) // read mode all for AP namespaces.
#define AS_MSG_INFO1_COMPRESS_RESPONSE	(1 << 7) // tell server to compress it's response.

// Message info2 bits
#define AS_MSG_INFO2_WRITE				(1 << 0) // contains a write semantic
#define AS_MSG_INFO2_DELETE				(1 << 1) // delete record
#define AS_MSG_INFO2_GENERATION			(1 << 2) // pay attention to the generation
#define AS_MSG_INFO2_GENERATION_GT		(1 << 3) // apply write if new generation >= old, good for restore
#define AS_MSG_INFO2_DURABLE_DELETE		(1 << 4) // command resulting in record deletion leaves tombstone (Enterprise only).
#define AS_MSG_INFO2_CREATE_ONLY		(1 << 5) // write record only if it doesn't exist
#define AS_MSG_INFO2_RELAX_AP_LONG_QUERY (1 << 6) // treat as long query, but relax read consistency.
#define AS_MSG_INFO2_RESPOND_ALL_OPS	(1 << 7) // return a result for every operation.

// Message info3 bits
#define AS_MSG_INFO3_LAST				(1 << 0) // this is the last of a multi-part message
#define AS_MSG_INFO3_COMMIT_MASTER  	(1 << 1) // write commit level - bit 0
// On send: Do not return partition done in scan/query.
// On receive: Specified partition is done in scan/query.
#define AS_MSG_INFO3_PARTITION_DONE  	(1 << 2)
#define AS_MSG_INFO3_UPDATE_ONLY		(1 << 3) // update existing record only, do not create new record
#define AS_MSG_INFO3_CREATE_OR_REPLACE	(1 << 4) // completely replace existing record, or create new record
#define AS_MSG_INFO3_REPLACE_ONLY		(1 << 5) // completely replace existing record, do not create new record
#define AS_MSG_INFO3_SC_READ_TYPE		(1 << 6) // see below
#define AS_MSG_INFO3_SC_READ_RELAX		(1 << 7) // see below
// Interpret SC_READ bits in info3.
//
// RELAX   TYPE
//                strict
//                ------
//   0      0     sequential (default)
//   0      1     linearize
//
//                relaxed
//                -------
//   1      0     allow prole
//   1      1     allow unavailable

// Transaction
#define AS_MSG_INFO4_TXN_VERIFY_READ		(1 << 0) // Send transaction version to the server to be verified.
#define AS_MSG_INFO4_TXN_ROLL_FORWARD		(1 << 1) // Roll forward transaction.
#define AS_MSG_INFO4_TXN_ROLL_BACK			(1 << 2) // Roll back transaction.
#define AS_MSG_INFO4_TXN_ON_LOCKING_ONLY	(1 << 4) // Must be able to lock record in transaction.

// Error detail verbosity in info4 bits 5-6
#define AS_MSG_INFO4_ERROR_VERBOSITY_SHIFT	5
#define AS_MSG_INFO4_ERROR_VERBOSITY_MASK	0x60

static inline uint8_t
as_command_info4_error_detail(uint8_t verbosity)
{
	if (verbosity > AS_ERROR_DETAIL_EXP_TRACE) {
		verbosity = AS_ERROR_DETAIL_EXP_TRACE;
	}
	return (verbosity << AS_MSG_INFO4_ERROR_VERBOSITY_SHIFT) & AS_MSG_INFO4_ERROR_VERBOSITY_MASK;
}

// Misc
#define AS_HEADER_SIZE 30
#define AS_FIELD_HEADER_SIZE 5
#define AS_OPERATION_HEADER_SIZE 8

#define AS_STACK_BUF_SIZE (1024 * 16)
#define AS_COMPRESS_THRESHOLD 128

/**
 * @private
 * Macros use these stand-ins for cf_malloc() / cf_free(), so that
 * instrumentation properly substitutes them.
 */
static inline void*
local_malloc(size_t size)
{
	return cf_malloc(size);
}

static inline void
local_free(void* memory)
{
	cf_free(memory);
}

/**
 * @private
 * Allocate command buffer on stack or heap depending on given size.
 */
#define as_command_buffer_init(_sz) (_sz > AS_STACK_BUF_SIZE) ? (uint8_t*)local_malloc(_sz) : (uint8_t*)alloca(_sz)

/**
 * @private
 * Free command buffer.
 */
#define as_command_buffer_free(_buf, _sz) if (_sz > AS_STACK_BUF_SIZE) {local_free(_buf);}

/**
 * @private
 * Bin and operation counts at or above this are kept on the heap. A command can have up to 65,535
 * operations, and stacks can be small: 2 MB for python.exe's main thread on Windows and 512 KB for
 * secondary threads on macOS.
 *
 * Below 1,000, a command's bins (56 bytes each) and operation buffers (16 bytes each) take at most
 * about 70 KB of stack, which leaves most of a 512 KB stack for the caller. Commands this small
 * are the common case, and they avoid a heap allocation per record.
 */
#define AS_STACK_BINS_MAX 1000

/**
 * @private
 * Initialize a record for _nbins bins, on the stack or heap depending on the count.
 * Release it with as_record_destroy().
 */
#define as_record_init_auto(_rec, _nbins) \
	do {\
		if ((_nbins) < AS_STACK_BINS_MAX) {\
			as_record_inita(_rec, _nbins);\
		}\
		else {\
			as_record_init(_rec, _nbins);\
		}\
	} while (0)

/**
 * @private
 * Initialize a queue for _capacity items of _item_size bytes, on the stack or heap depending on
 * the capacity. Release it with as_queue_destroy(), or as_buffers_destroy() for a queue of
 * as_buffer.
 */
#define as_queue_init_auto(_queue, _item_size, _capacity) \
	do {\
		if ((_capacity) < AS_STACK_BINS_MAX) {\
			as_queue_inita(_queue, _item_size, _capacity);\
		}\
		else {\
			as_queue_init(_queue, _item_size, _capacity);\
		}\
	} while (0)

//---------------------------------
// Types
//---------------------------------

/**
 * @private
 * Write buffer callback used in as_command_send().
 */
typedef size_t (*as_write_fn) (void* udata, uint8_t* buf);

struct as_command_s;
struct as_txn;

/**
 * @private
 * Parse results callback used in as_command_execute().
 */
typedef as_status (*as_parse_results_fn) (
	as_error* err, struct as_command_s* cmd, as_node* node, uint8_t* buf, size_t size
	);

/**
 * @private
 * Synchronous command data.
 */
typedef struct as_command_s {
	as_cluster* cluster;
	const as_policy_base* policy;
	as_node* node;
	const as_key* key;
	const char* ns;
	void* partition;
	as_parse_results_fn parse_results_fn;
	void* udata;
	uint8_t* buf;
	size_t buf_size;
	uint32_t partition_id;
	as_policy_replica replica;
	// Monotonic nanoseconds from cf_getns() at the start of this command.
	// 0 when the v3 command latency sample is not taken.
	// Elapsed time is cf_getns() minus this value and includes retries.
	// A successful command records that elapsed time as v3 command latency
	// when metrics_whole_call is true.
	// Namespace latency starts here only for a batch sub-batch.
	// See as_node_rpc_latency_begin().
	uint64_t command_begin;
	uint64_t deadline_ms;
	uint32_t socket_timeout;
	uint32_t total_timeout;
	uint32_t max_retries;
	uint32_t iteration;
	uint32_t sent;
	uint8_t flags;
	uint8_t replica_size;
	uint8_t replica_index;
	uint8_t replica_index_sc; // Used in batch only.
	as_latency_type latency_type;
	// Stored operational sampler decision. Reused for retries of this command
	// and for every node command of one user batch.
	// False when operational metrics are off, or when the sampler skips this call.
	// Gates the cluster command_count, the retry counter, v3 command latency, and
	// per-namespace histograms, bytes, and error counts. Namespace error counters
	// are recorded on each failed attempt. See as_node_add_attempt_failure().
	// See as_cluster_sample_operational() and as_command_execute_key().
	bool metrics_sample_decision;
	// True when this command is the whole user call, so its success records v3
	// command latency. False for batch, scan, and query node commands and
	// single-key batch fallbacks. Their user call records it once instead.
	// See as_cluster_add_call_latency().
	bool metrics_whole_call;
} as_command;

/**
 * @private
 */
typedef struct as_command_txn_data_s {
	uint64_t version;
	uint32_t deadline_offset;
	uint16_t n_fields;
	bool send_deadline;
} as_command_txn_data;

/**
 * @private
 * Data used in as_command_parse_result().
 */
typedef struct as_command_parse_result_data_s {
	as_record** record;
	bool deserialize;
} as_command_parse_result_data;

//---------------------------------
// Functions
//---------------------------------

/**
 * @private
 * Destroy buffers when error occurs before bins have been written.
 */
static inline void
as_buffers_destroy(as_queue* buffers)
{
	as_buffer b;

	while (as_queue_pop(buffers, &b)) {
		cf_free(b.data);
	}
	as_queue_destroy(buffers);
}

/**
 * @private
 * Calculate size of user key.
 */
size_t
as_command_user_key_size(const as_key* key);

/**
 * @private
 * Calculate size of command header plus key fields.
 */
size_t
as_command_key_size(
	const as_policy_base* policy, as_policy_key pol_key, const as_key* key, bool send_deadline,
	as_command_txn_data* tdata
	);

/**
 * @private
 * Calculate size of string field.
 */
static inline size_t
as_command_string_field_size(const char* value)
{
	return strlen(value) + AS_FIELD_HEADER_SIZE;
}

/**
 * @private
 * Calculate size of field structure given field value size.
 */
static inline size_t
as_command_field_size(size_t size)
{
	return size + AS_FIELD_HEADER_SIZE;
}

/**
 * @private
 * Increment size by bin size.
 */
as_status
as_command_bin_size(const as_bin* bin, as_queue* buffers, size_t* size, as_error* err);

/**
 * @private
 * Calculate size of bin name. Return error is bin name greater than AS_BIN_NAME_MAX_LEN characters.
 */
static inline as_status
as_command_bin_name_size(as_error* err, const char* name, size_t* size)
{
	size_t s = strlen(name);
	
	if (s > AS_BIN_NAME_MAX_LEN) {
		return as_error_update(err, AEROSPIKE_ERR_PARAM, "Bin name too long: %s", name);
	}
	(*size) += s + AS_OPERATION_HEADER_SIZE;
	return AEROSPIKE_OK;
}

/**
 * @private
 * Calculate size of string operation.
 */
static inline size_t
as_command_string_operation_size(const char* value)
{
	return strlen(value) + AS_OPERATION_HEADER_SIZE;
}

/**
 * @private
 * Set read attributes for read header commands.
 */
static inline void
as_command_set_attr_read_header(
	as_policy_read_mode_ap read_mode_ap, as_policy_read_mode_sc read_mode_sc,
	uint8_t* read_attr, uint8_t* info_attr
	)
{
	switch (read_mode_sc) {
		default:
		case AS_POLICY_READ_MODE_SC_SESSION:
			break;

		case AS_POLICY_READ_MODE_SC_LINEARIZE:
			*info_attr |= AS_MSG_INFO3_SC_READ_TYPE;
			break;

		case AS_POLICY_READ_MODE_SC_ALLOW_REPLICA:
			*info_attr |= AS_MSG_INFO3_SC_READ_RELAX;
			break;

		case AS_POLICY_READ_MODE_SC_ALLOW_UNAVAILABLE:
			*info_attr |= AS_MSG_INFO3_SC_READ_TYPE | AS_MSG_INFO3_SC_READ_RELAX;
			break;
	}

	if (read_mode_ap == AS_POLICY_READ_MODE_AP_ALL) {
		*read_attr |= AS_MSG_INFO1_READ_MODE_AP_ALL;
	}
}

/**
 * @private
 * Set compress attributes when compress is true.
 */
static inline void
as_command_set_attr_compress(bool compress, uint8_t* read_attr)
{
	if (compress) {
		*read_attr |= AS_MSG_INFO1_COMPRESS_RESPONSE;
	}
}

/**
 * @private
 * Set read attributes for read commands.
 */
static inline void
as_command_set_attr_read(
	as_policy_read_mode_ap read_mode_ap, as_policy_read_mode_sc read_mode_sc, bool compress,
	uint8_t* read_attr, uint8_t* info_attr
	)
{
	as_command_set_attr_read_header(read_mode_ap, read_mode_sc, read_attr, info_attr);
	as_command_set_attr_compress(compress, read_attr);
}
	
/**
 * @private
 * Write command header for write commands.
 */
AS_EXTERN uint8_t*
as_command_write_header_write(
	uint8_t* cmd, const as_policy_base* policy, as_policy_commit_level commit_level,
	as_policy_exists exists, as_policy_gen gen_policy, uint32_t gen, uint32_t ttl,
	uint16_t n_fields, uint16_t n_bins, bool durable_delete, bool on_locking_only,
	uint8_t read_attr, uint8_t write_attr, uint8_t info_attr
	);

/**
 * @private
 * Write command header for read commands.
 */
AS_EXTERN uint8_t*
as_command_write_header_read(
	uint8_t* cmd, const as_policy_base* policy, as_policy_read_mode_ap read_mode_ap,
	as_policy_read_mode_sc read_mode_sc, int read_ttl, uint32_t timeout, uint16_t n_fields,
	uint16_t n_bins, uint8_t read_attr, uint8_t write_attr, uint8_t info_attr
	);

/**
 * @private
 * Write command header for read header commands.
 */
AS_EXTERN uint8_t*
as_command_write_header_read_header(
	uint8_t* cmd, const as_policy_base* policy, as_policy_read_mode_ap read_mode_ap,
	as_policy_read_mode_sc read_mode_sc, int read_ttl, uint16_t n_fields, uint16_t n_bins,
	uint8_t read_attr
	);

/**
 * @private
 * Write field header.
 */
static inline uint8_t*
as_command_write_field_header(uint8_t* p, uint8_t id, uint32_t size)
{
	*(uint32_t*)p = cf_swap_to_be32(size+1);
	p += 4;
	*p++ = id;
	return p;
}

/**
 * @private
 * Write string field.
 */
static inline uint8_t*
as_command_write_field_string(uint8_t* begin, uint8_t id, const char* val)
{
	uint8_t* p = begin + AS_FIELD_HEADER_SIZE;
	
	// Copy string, but do not transfer null byte.
	while (*val) {
		*p++ = *val++;
	}
	as_command_write_field_header(begin, id, (uint32_t)(p - begin - AS_FIELD_HEADER_SIZE));
	return p;
}

/**
 * @private
 * Write uint32_t field.
 */
static inline uint8_t*
as_command_write_field_uint32(uint8_t* p, uint8_t id, uint32_t val)
{
	p = as_command_write_field_header(p, id, sizeof(uint32_t));
	*(uint32_t*)p = cf_swap_to_be32(val);
	return p + sizeof(uint32_t);
}

/**
 * @private
 * Write uint32_t field in little endian format.
 */
static inline uint8_t*
as_command_write_field_uint32_le(uint8_t* p, uint8_t id, uint32_t val)
{
	p = as_command_write_field_header(p, id, sizeof(uint32_t));
	*(uint32_t*)p = cf_swap_to_le32(val);
	return p + sizeof(uint32_t);
}

/**
 * @private
 * Write uint64_t field.
 */
static inline uint8_t*
as_command_write_field_uint64(uint8_t* p, uint8_t id, uint64_t val)
{
	p = as_command_write_field_header(p, id, sizeof(uint64_t));
	*(uint64_t*)p = cf_swap_to_be64(val);
	return p + sizeof(uint64_t);
}

/**
 * @private
 * Write uint64_t field in little endian format.
 */
static inline uint8_t*
as_command_write_field_uint64_le(uint8_t* p, uint8_t id, uint64_t val)
{
	p = as_command_write_field_header(p, id, sizeof(uint64_t));
	*(uint64_t*)p = cf_swap_to_le64(val);
	return p + sizeof(uint64_t);
}

/**
 * @private
 * Write as_buffer field.
 */
static inline uint8_t*
as_command_write_field_buffer(uint8_t* p, uint8_t id, as_buffer* buffer)
{
	p = as_command_write_field_header(p, id, buffer->size);
	memcpy(p, buffer->data, buffer->size);
	return p + buffer->size;
}

/**
 * @private
 * Write digest field.
 */
static inline uint8_t*
as_command_write_field_digest(uint8_t* p, const as_digest* val)
{
	p = as_command_write_field_header(p, AS_FIELD_DIGEST, AS_DIGEST_VALUE_SIZE);
	memcpy(p, val->value, AS_DIGEST_VALUE_SIZE);
	return p + AS_DIGEST_VALUE_SIZE;
}

/**
 * @private
 * Write 7 byte record version field.
 */
static inline uint8_t*
as_command_write_field_version(uint8_t* p, uint64_t ver)
{
	p = as_command_write_field_header(p, AS_FIELD_RECORD_VERSION, 7);
	uint64_t v = cf_swap_to_le64(ver);
	memcpy(p, &v, 7);
	return p + 7;
}

/**
 * @private
 * Write user key.
 */
uint8_t*
as_command_write_user_key(uint8_t* begin, const as_key* key);

/**
 * @private
 * Write key structure.
 */
uint8_t*
as_command_write_key(
	uint8_t* p, const as_policy_base* policy, as_policy_key pol_key, const as_key* key,
	as_command_txn_data* tdata
 	);

/**
 * @private
 * Write bin header and bin name.
 */
uint8_t*
as_command_write_bin_name(uint8_t* cmd, const char* name);

/**
 * @private
 * Write bin.
 */
uint8_t*
as_command_write_bin(
	uint8_t* begin, as_operator operation_type, const as_bin* bin, as_queue* buffers
	);

/**
 * @private
 * Finish writing command.
 */
static inline size_t
as_command_write_end(uint8_t* begin, uint8_t* end)
{
	uint64_t len = end - begin;
	uint64_t proto = (len - 8) | ((uint64_t)AS_PROTO_VERSION << 56) | ((uint64_t)AS_MESSAGE_TYPE << 48);
	*(uint64_t*)begin = cf_swap_to_be64(proto);
	return len;
}

/**
 * @private
 * Finish writing compressed command.
 */
static inline size_t
as_command_compress_write_end(uint8_t* begin, uint8_t* end, uint64_t uncompressed_sz)
{
	uint64_t len = end - begin;
	uint64_t proto = (len - 8) | ((uint64_t)AS_PROTO_VERSION << 56) | ((uint64_t)AS_COMPRESSED_MESSAGE_TYPE << 48);
	*(uint64_t*)begin = cf_swap_to_be64(proto);
	((as_compressed_proto *)begin)->uncompressed_sz = cf_swap_to_be64(uncompressed_sz);
	return len;
}

/**
 * @private
 * Calculate max size the compressed command buffer.
 */
size_t
as_command_compress_max_size(size_t cmd_sz);

/**
 * @private
 * Compress command buffer.
 */
as_status
as_command_compress(as_error* err, uint8_t* cmd, size_t cmd_sz, uint8_t* compressed_cmd, size_t* compressed_size);

/**
 * @private
 * Return timeout to be sent to server for single record commands.
 */
static inline uint32_t
as_command_server_timeout(const as_policy_base* policy)
{
	return (policy->socket_timeout < policy->total_timeout && policy->socket_timeout != 0)?
			policy->socket_timeout : policy->total_timeout;
}

/**
 * @private
 * Start command timer.
 */
static inline void
as_command_start_timer(as_command* cmd)
{
	const as_policy_base* policy = cmd->policy;

	cmd->max_retries = policy->max_retries;
	cmd->iteration = 0;
	cmd->sent = 0;

	if (policy->total_timeout > 0) {
		cmd->socket_timeout = (policy->socket_timeout == 0 ||
							   policy->socket_timeout > policy->total_timeout)?
								   policy->total_timeout : policy->socket_timeout;

		cmd->total_timeout = policy->total_timeout;
		cmd->deadline_ms = cf_getms() + policy->total_timeout;
	}
	else {
		cmd->socket_timeout = policy->socket_timeout;
		cmd->total_timeout = policy->total_timeout;
		cmd->deadline_ms = 0;
	}
}

/**
 * @private
 * Write buffer and send command to the server.
 * See as_command_execute_key() for batch_sampled.
 */
as_status
as_command_send(
	as_command* cmd, as_error* err, uint32_t comp_threshold, as_write_fn write_fn, void* udata,
	const bool* batch_sampled
	);

/**
 * @private
 * Send command to the server.
 * When inherit_sample is false, this command draws the sampler and increments
 * command_count when sampled, the same as as_command_execute(). When
 * inherit_sample is true, metrics_sampled is the user-call decision, and this
 * command does not draw again, increment command_count, or record v3 command
 * latency. See as_command.metrics_whole_call.
 */
as_status
as_command_execute_sample(as_command* cmd, as_error* err, bool inherit_sample, bool metrics_sampled);

/**
 * @private
 * Send command to the server.
 */
as_status
as_command_execute(as_command* cmd, as_error* err);

/**
 * @private
 * Send a single-key command to the server.
 * batch_sampled is NULL when this command is its own user call, which draws the
 * sampler like as_command_execute(). Otherwise, this command is a single-key
 * batch fallback and batch_sampled points to the user-batch sampler decision.
 * The fallback reuses that decision, records batch latency, and does not
 * increment command_count again. The decision travels with this command, so
 * other commands created on the same thread are not affected.
 * Async key commands follow the same rule. See as_event_command_sample_key().
 */
as_status
as_command_execute_key(as_command* cmd, as_error* err, const bool* batch_sampled);

/**
 * @private
 * Parse header of server response.
 */
as_status
as_command_parse_header(as_error* err, as_command* cmd, as_node* node, uint8_t* buf, size_t size);

/**
 * @private
 * Skip over fields section in returned data.
 */
uint8_t*
as_command_ignore_fields(uint8_t* p, uint32_t n_fields);

/**
 * @private
 * Iterate fields, parse error details from field type 45 if present, skip others.
 */
AS_EXTERN uint8_t*
as_command_parse_fields_err(uint8_t* p, as_error* err, as_node* node, as_msg* msg);

/**
 * @private
 * Parse returned fields and update err from result_code when the result is non-OK.
 * Used by no-record response paths that can still carry field 45 details.
 */
AS_EXTERN as_status
as_command_parse_error(as_error* err, as_node* node, as_msg* msg, uint8_t* p);

/**
 * @private
 * Parse msgpack-encoded error details (field type 45 payload).
 * Populates err->subcode and err->message. Expression trace details are rendered
 * as a bounded, escaped `; exp_trace={...}` suffix on err->message.
 */
AS_EXTERN void
as_command_parse_error_details(
	as_error* err, as_node* node, uint8_t* buf, uint32_t len, uint8_t result_code
	);

/**
 * @private
 * Parse record fields given digest/set.
 */
as_status
as_command_parse_fields_txn(
	uint8_t** pp, as_error* err, as_node* node, as_msg* msg, struct as_txn* txn, const uint8_t* digest,
	const char* set, bool is_write
	);

/**
 * @private
 * Parse record fields given key.
 */
static inline as_status
as_command_parse_fields(
	uint8_t** pp, as_error* err, as_node* node, as_msg* msg, struct as_txn* txn, const as_key* key,
	bool is_write
	)
{
	if (txn) {
		return as_command_parse_fields_txn(pp, err, node, msg, txn, key->digest.value, key->set, is_write);
	}
	else {
		*pp = as_command_parse_fields_err(*pp, err, node, msg);
		return AEROSPIKE_OK;
	}
}

/**
 * @private
 * Parse server record.  Used for reads.
 */
as_status
as_command_parse_result(as_error* err, as_command* cmd, as_node* node, uint8_t* buf, size_t size);

/**
 * @private
 * Parse server success or failure result.
 */
as_status
as_command_parse_success_failure(as_error* err, as_command* cmd, as_node* node, uint8_t* buf, size_t size);

/**
 * @private
 * Parse server success or failure bins.
 */
as_status
as_command_parse_success_failure_bins(uint8_t** pp, as_error* err, as_msg* msg, as_val** value);

/**
 * @private
 * Parse bins received from the server.
 */
as_status
as_command_parse_bins(uint8_t** pp, as_error* err, as_record* rec, uint32_t n_bins, bool deserialize);

/**
 * @private
 * Parse user defined function error.
 */
AS_EXTERN as_status
as_command_parse_udf_failure(uint8_t* p, as_error* err, as_node* node, as_msg* msg, as_status status);

/**
 * @private
 * Skip over bins in returned data.
 */
uint8_t*
as_command_ignore_bins(uint8_t* p, uint32_t n_bins);

/**
 * @private
 * Parse key fields received from server.  Used for reads.
 */
uint8_t*
as_command_parse_key(uint8_t* p, uint32_t n_fields, as_key* key, uint64_t* bval);

/**
 * @private
 * Return the share of total that rows of cumulative bytes have of rows of sum bytes. A node
 * command whose keys are in more than one namespace uses it to split its bytes between the
 * namespaces. Defined in aerospike_batch.c. Exported for the Windows test link.
 */
AS_EXTERN uint64_t
as_batch_ns_bytes_share(uint64_t total, uint64_t cumulative, uint64_t sum);

/**
 * @private
 * Return random task id if not specified.
 */
static inline uint64_t
as_task_id_resolve(uint64_t* task_id_ptr)
{
	if (! task_id_ptr) {
		return as_random_get_uint64();
	}

	if (*task_id_ptr == 0) {
		*task_id_ptr = as_random_get_uint64();
	}
	return *task_id_ptr;
}

/**
 * @private
 * Return starting replica index for read commands.
 */
uint8_t
as_replica_index_init_read(as_cluster* cluster, as_policy_replica replica);

/**
 * @private
 * Return starting replica index for write commands and change replica when necessary.
 */
uint8_t
as_replica_index_init_write(as_cluster* cluster, as_policy_replica replica);

/**
 * @private
 * Convert replica target for write commands.
 */
static inline as_policy_replica
as_command_write_replica(as_policy_replica replica)
{
	return (replica == AS_POLICY_REPLICA_MASTER || replica == AS_POLICY_REPLICA_RANDOM)? replica : AS_POLICY_REPLICA_SEQUENCE;
}

/**
 * @private
 * Parse response with deadline field when adding keys to the transaction monitor record.
 */
as_status
as_command_parse_deadline(as_error* err, as_command* cmd, as_node* node, uint8_t* buf, size_t size);

/**
 * @private
 * Parse deadline field.
 */
as_status
as_command_parse_fields_deadline(uint8_t** pp, as_error* err, as_msg* msg, struct as_txn* txn);

#ifdef __cplusplus
} // end extern "C"
#endif
