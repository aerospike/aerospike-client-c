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
#include <aerospike/as_command.h>
#include <aerospike/as_cluster.h>
#include <aerospike/as_conn_recover.h>
#include <aerospike/as_event.h>
#include <aerospike/as_key.h>
#include <aerospike/as_log_macros.h>
#include <aerospike/as_msgpack.h>
#include <aerospike/as_partition_tracker.h>
#include <aerospike/as_queue_mt.h>
#include <aerospike/as_record.h>
#include <aerospike/as_serializer.h>
#include <aerospike/as_sleep.h>
#include <aerospike/as_socket.h>
#include <aerospike/as_string_builder.h>
#include <aerospike/as_txn.h>
#include <citrusleaf/alloc.h>
#include <citrusleaf/cf_clock.h>
#include <citrusleaf/cf_digest.h>
#include <stdlib.h>
#include <string.h>
#include <zlib.h>

//---------------------------------
// Static Variables
//---------------------------------

// These values must line up with as_operator enum.
static uint8_t as_protocol_types[] = {1, 2, 3, 4, 3, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19};

//---------------------------------
// Functions
//---------------------------------

uint8_t
as_replica_index_init_read(as_cluster* cluster, as_policy_replica replica)
{
	switch (replica) {
		case AS_POLICY_REPLICA_ANY: {
			uint32_t index = as_faa_uint32(&cluster->replica_index_any, 1);
			return (uint8_t)(index % AS_MAX_REPLICATION_FACTOR);
		}

		case AS_POLICY_REPLICA_RANDOM: {
			uint32_t index = as_faa_uint32(&cluster->replica_index_random, 1);
			return (uint8_t)(index % AS_MAX_REPLICATION_FACTOR);
		}

		default:
			return 0;
	}
}

uint8_t
as_replica_index_init_write(as_cluster* cluster, as_policy_replica replica)
{
	if (replica == AS_POLICY_REPLICA_RANDOM) {
		uint32_t index = as_faa_uint32(&cluster->replica_index_random, 1);
		return (uint8_t)(index % AS_MAX_REPLICATION_FACTOR);
	}
	return 0;
}

static as_status
as_command_read_messages(
	as_error* err, as_command* cmd, as_socket* sock, as_node* node, uint64_t* bytes_in,
	as_socket_context* ctx
	);

static as_status
as_command_read_message(
	as_error* err, as_command* cmd, as_socket* sock, as_node* node, uint64_t* bytes_in,
	as_socket_context* ctx
	);

as_status
as_batch_retry(as_command* cmd, as_error* err);

bool
as_batch_add_ns_bytes(as_command* cmd, as_node* node, as_ns_metrics* metrics, uint64_t bytes_in);

void
as_batch_ns_bytes_begin_attempt(as_command* cmd);

bool
as_batch_add_ns_latency(as_command* cmd, as_node* node, uint64_t elapsed_nanos);

size_t
as_command_user_key_size(const as_key* key)
{
	size_t size = AS_FIELD_HEADER_SIZE + 1;  // Add 1 for key's value type.
	as_val* val = (as_val*)key->valuep;
	
	// Key must not be list or map.
	switch (val->type) {
		case AS_NIL: {
			break;
		}
		case AS_INTEGER: {
			size += 8;
			break;
		}
		case AS_DOUBLE: {
			size += 8;
			break;
		}
		case AS_STRING: {
			as_string* v = as_string_fromval(val);
			// v->len should have been already set when calculating the digest.
			size += v->len;
			break;
		}
		case AS_BYTES: {
			as_bytes* v = as_bytes_fromval(val);
			size += v->size;
			break;
		}
		default: {
			break;
		}
	}
	return size;
}

size_t
as_command_key_size(
	const as_policy_base* policy, as_policy_key pol_key, const as_key* key, bool send_deadline,
	as_command_txn_data* tdata
	)
{
	tdata->n_fields = 3;
	tdata->send_deadline = send_deadline;
	tdata->deadline_offset = 0;

	size_t size = strlen(key->ns) + strlen(key->set) + sizeof(cf_digest) + 45;
	
	if (policy->txn) {
		size += AS_FIELD_HEADER_SIZE + sizeof(uint64_t);
		tdata->n_fields++;

		as_txn* txn = policy->txn;
		tdata->version = as_txn_get_read_version(txn, key->digest.value);

		if (tdata->version != 0) {
			// Version is a 7 byte integer.
			size += AS_FIELD_HEADER_SIZE + 7;
			tdata->n_fields++;
		}

		if (send_deadline) {
			size += AS_FIELD_HEADER_SIZE;
			tdata->deadline_offset = (uint32_t)size;
			size += sizeof(uint32_t);
			tdata->n_fields++;
		}
	}

	if (pol_key == AS_POLICY_KEY_SEND && key->valuep) {
		size += as_command_user_key_size(key);
		tdata->n_fields++;
	}
	return size;
}

as_status
as_command_bin_size(const as_bin* bin, as_queue* buffers, size_t* sizep, as_error* err)
{
	size_t size = *sizep + strlen(bin->name) + 8;
	as_val* val = (as_val*)bin->valuep;

	if (!val) {
		*sizep = size;
		return AEROSPIKE_OK;
	}

	switch (val->type) {
		case AS_NIL: {
			break;
		}
		case AS_BOOLEAN: {
			size += 1;
			break;
		}
		case AS_INTEGER: {
			size += 8;
			break;
		}
		case AS_DOUBLE: {
			size += 8;
			break;
		}
		case AS_STRING: {
			as_string* v = as_string_fromval(val);
			size += as_string_len(v);
			break;
		}
		case AS_GEOJSON: {
			as_geojson* v = as_geojson_fromval(val);
			size +=
				1 +					// as_particle_geojson_mem::flags
				2 +					// as_particle_geojson_mem::ncells
				(0 * 8) +			// <placeholder-cellids> EMPTY!
				as_geojson_len(v);
			break;
		}
		case AS_BYTES: {
			as_bytes* v = as_bytes_fromval(val);
			size += v->size;
			break;
		}
		case AS_LIST:
		case AS_MAP: {
			as_buffer buffer;
			as_serializer ser;
			as_msgpack_init(&ser);
			int rv = as_serializer_serialize(&ser, val, &buffer);
			as_serializer_destroy(&ser);

			if (rv != 0) {
				return as_error_update(err, AEROSPIKE_ERR_CLIENT,
					"map/list serialization failed: %d", rv);
			}
			as_queue_push(buffers, &buffer);
			size += buffer.size;
			break;
		}
		default: {
			return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Invalid value type: %u", val->type);
		}
	}
	*sizep = size;
	return AEROSPIKE_OK;
}

uint8_t*
as_command_write_header_write(
	uint8_t* cmd, const as_policy_base* policy, as_policy_commit_level commit_level,
	as_policy_exists exists, as_policy_gen gen_policy, uint32_t gen, uint32_t ttl,
	uint16_t n_fields, uint16_t n_bins, bool durable_delete, bool on_locking_only,
	uint8_t read_attr, uint8_t write_attr, uint8_t info_attr
	)
{
	switch (exists) {
		default:
		case AS_POLICY_EXISTS_IGNORE:
			break;
			
		case AS_POLICY_EXISTS_UPDATE:
			info_attr |= AS_MSG_INFO3_UPDATE_ONLY;
			break;
			
		case AS_POLICY_EXISTS_CREATE_OR_REPLACE:
			info_attr |= AS_MSG_INFO3_CREATE_OR_REPLACE;
			break;
			
		case AS_POLICY_EXISTS_REPLACE:
			info_attr |= AS_MSG_INFO3_REPLACE_ONLY;
			break;
			
		case AS_POLICY_EXISTS_CREATE:
			write_attr |= AS_MSG_INFO2_CREATE_ONLY;
			break;
	}

	uint32_t generation;

	switch (gen_policy) {
		default:
		case AS_POLICY_GEN_IGNORE:
			generation = 0;
			break;
			
		case AS_POLICY_GEN_EQ:
			generation = gen;
			write_attr |= AS_MSG_INFO2_GENERATION;
			break;
			
		case AS_POLICY_GEN_GT:
			generation = gen;
			write_attr |= AS_MSG_INFO2_GENERATION_GT;
			break;
	}

	if (commit_level == AS_POLICY_COMMIT_LEVEL_MASTER) {
		info_attr |= AS_MSG_INFO3_COMMIT_MASTER;
	}

	if (durable_delete) {
		write_attr |= AS_MSG_INFO2_DURABLE_DELETE;
	}

	uint8_t txn_attr = on_locking_only ? AS_MSG_INFO4_TXN_ON_LOCKING_ONLY : 0;
	txn_attr |= as_command_info4_error_detail(policy->error_detail_verbosity);

#if defined USE_XDR
	read_attr |= AS_MSG_INFO1_XDR;
#endif

	cmd[8] = 22;
	cmd[9] = read_attr;
	cmd[10] = write_attr;
	cmd[11] = info_attr;
	cmd[12] = txn_attr;
	cmd[13] = 0;
	*(uint32_t*)&cmd[14] = cf_swap_to_be32(generation);
	*(uint32_t*)&cmd[18] = cf_swap_to_be32(ttl);
	uint32_t timeout = as_command_server_timeout(policy);
	*(uint32_t*)&cmd[22] = cf_swap_to_be32(timeout);
	*(uint16_t*)&cmd[26] = cf_swap_to_be16(n_fields);
	*(uint16_t*)&cmd[28] = cf_swap_to_be16(n_bins);
	return cmd + AS_HEADER_SIZE;
}

uint8_t*
as_command_write_header_read(
	uint8_t* cmd, const as_policy_base* policy, as_policy_read_mode_ap read_mode_ap,
	as_policy_read_mode_sc read_mode_sc, int read_ttl, uint32_t timeout, uint16_t n_fields,
	uint16_t n_bins, uint8_t read_attr, uint8_t write_attr, uint8_t info_attr
	)
{
	as_command_set_attr_read(read_mode_ap, read_mode_sc, policy->compress, &read_attr,
							 &info_attr);

	cmd[8] = 22;
	cmd[9] = read_attr;
	cmd[10] = write_attr;
	cmd[11] = info_attr;
	cmd[12] = as_command_info4_error_detail(policy->error_detail_verbosity);
	cmd[13] = 0;
	*(uint32_t*)&cmd[14] = 0;
	*(int*)&cmd[18] = cf_swap_to_be32(read_ttl);
	*(uint32_t*)&cmd[22] = cf_swap_to_be32(timeout);
	*(uint16_t*)&cmd[26] = cf_swap_to_be16(n_fields);
	*(uint16_t*)&cmd[28] = cf_swap_to_be16(n_bins);
	return cmd + AS_HEADER_SIZE;
}

uint8_t*
as_command_write_header_read_header(
	uint8_t* cmd, const as_policy_base* policy, as_policy_read_mode_ap read_mode_ap,
	as_policy_read_mode_sc read_mode_sc, int read_ttl, uint16_t n_fields, uint16_t n_bins,
	uint8_t read_attr
	)
{
	uint8_t info_attr = 0;
	as_command_set_attr_read_header(read_mode_ap, read_mode_sc, &read_attr, &info_attr);

	cmd[8] = 22;
	cmd[9] = read_attr;
	cmd[10] = 0;
	cmd[11] = info_attr;
	cmd[12] = as_command_info4_error_detail(policy->error_detail_verbosity);
	cmd[13] = 0;
	*(uint32_t*)&cmd[14] = 0;
	*(int*)&cmd[18] = cf_swap_to_be32(read_ttl);
	uint32_t timeout = as_command_server_timeout(policy);
	*(uint32_t*)&cmd[22] = cf_swap_to_be32(timeout);
	*(uint16_t*)&cmd[26] = cf_swap_to_be16(n_fields);
	*(uint16_t*)&cmd[28] = cf_swap_to_be16(n_bins);
	return cmd + AS_HEADER_SIZE;
}

uint8_t*
as_command_write_user_key(uint8_t* begin, const as_key* key)
{
	uint8_t* p = begin + AS_FIELD_HEADER_SIZE;
	as_val* val = (as_val*)key->valuep;
	uint32_t len;
	
	// Key must not be list or map.
	switch (val->type) {
		default:
		case AS_NIL: {
			*p++ = AS_BYTES_UNDEF;
			len = 0;
			break;
		}
		case AS_INTEGER: {
			as_integer* v = as_integer_fromval(val);
			*p++ = AS_BYTES_INTEGER;
			*(uint64_t*)p = cf_swap_to_be64(v->value);
			p += 8;
			len = 8;
			break;
		}
		case AS_DOUBLE: {
			as_double* v = as_double_fromval(val);
			*p++ = AS_BYTES_DOUBLE;
			*(double*)p = cf_swap_to_big_float64(v->value);
			p += 8;
			len = 8;
			break;
		}
		case AS_STRING: {
			as_string* v = as_string_fromval(val);
			*p++ = AS_BYTES_STRING;
			// v->len should have been already set when calculating the digest.
			memcpy(p, v->value, v->len);
			p += v->len;
			len = (uint32_t)v->len;
			break;
		}
		case AS_BYTES: {
			as_bytes* v = as_bytes_fromval(val);
			// Note: v->type must be a blob type (AS_BYTES_BLOB, AS_BYTES_JAVA, AS_BYTES_PYTHON ...).
			// Otherwise, the particle type will be reassigned to a non-blob which causes a
			// mismatch between type and value.
			*p++ = v->type;
			memcpy(p, v->value, v->size);
			p += v->size;
			len = v->size;
			break;
		}
	}
	as_command_write_field_header(begin, AS_FIELD_KEY, ++len);
	return p;
}

uint8_t*
as_command_write_key(
	uint8_t* p, const as_policy_base* policy, as_policy_key pol_key, const as_key* key,
	as_command_txn_data* tdata
	)
{
	p = as_command_write_field_string(p, AS_FIELD_NAMESPACE, key->ns);
	p = as_command_write_field_string(p, AS_FIELD_SETNAME, key->set);
	p = as_command_write_field_digest(p, &key->digest);
	
	if (policy->txn) {
		as_txn* txn = policy->txn;

		p = as_command_write_field_uint64_le(p, AS_FIELD_TXN_ID, txn->id);

		if (tdata->version != 0) {
			p = as_command_write_field_version(p, tdata->version);
		}

		if (tdata->send_deadline) {
			p = as_command_write_field_uint32_le(p, AS_FIELD_TXN_DEADLINE, txn->deadline);
		}
	}

	if (pol_key == AS_POLICY_KEY_SEND && key->valuep) {
		p = as_command_write_user_key(p, key);
	}
	return p;
}

uint8_t*
as_command_write_bin_name(uint8_t* cmd, const char* name)
{
	uint8_t* p = cmd + AS_OPERATION_HEADER_SIZE;
	
	// Copy string, but do not transfer null byte.
	while (*name) {
		*p++ = *name++;
	}
	uint8_t name_len = (uint8_t)(p - cmd - AS_OPERATION_HEADER_SIZE);
	*(uint32_t*)cmd = cf_swap_to_be32((uint32_t)name_len + 4);
	cmd += 4;
	*cmd++ = as_protocol_types[AS_OPERATOR_READ];
	*cmd++ = 0;
	*cmd++ = 0;
	*cmd++ = name_len;
	return p;
}

uint8_t*
as_command_write_bin(uint8_t* begin, as_operator op_type, const as_bin* bin, as_queue* buffers)
{
	uint8_t* p = begin + AS_OPERATION_HEADER_SIZE;
	const char* name = bin->name;

	// Copy string, but do not transfer null byte.
	while (*name) {
		*p++ = *name++;
	}
	uint8_t name_len = (uint8_t)(p - begin - AS_OPERATION_HEADER_SIZE);
	as_val* val = (as_val*)bin->valuep;
	uint32_t val_len;
	uint8_t val_type;

	if (!val) {
		val_len = 0;
		val_type = AS_BYTES_UNDEF;
		goto WriteFieldHeader;
	}

	switch (val->type) {
		default:
		case AS_NIL: {
			val_len = 0;
			val_type = AS_BYTES_UNDEF;
			break;
		}
		case AS_BOOLEAN: {
			as_boolean* v = as_boolean_fromval(val);
			*p++ = v->value;
			val_len = 1;
			val_type = AS_BYTES_BOOL;
			break;
		}
		case AS_INTEGER: {
			as_integer* v = as_integer_fromval(val);
			*(uint64_t*)p = cf_swap_to_be64(v->value);
			p += 8;
			val_len = 8;
			val_type = AS_BYTES_INTEGER;
			break;
		}
		case AS_DOUBLE: {
			as_double* v = as_double_fromval(val);
			*(double*)p = cf_swap_to_big_float64(v->value);
			p += 8;
			val_len = 8;
			val_type = AS_BYTES_DOUBLE;
			break;
		}
		case AS_STRING: {
			as_string* v = as_string_fromval(val);
			// v->len should have been already set by as_command_value_size().
			memcpy(p, v->value, v->len);
			p += v->len;
			val_len = (uint32_t)v->len;
			val_type = AS_BYTES_STRING;
			break;
		}
		case AS_GEOJSON: {
			// We send a cellid placeholder so we can fill in points
			// in place on the server w/o changing object size.

			as_geojson* v = as_geojson_fromval(val);
			// v->len should have been already set by as_command_value_size().

			// as_particle_geojson_mem::flags
			*p++ = 0;

			// as_particle_geojson_mem::ncells
			*(uint16_t *) p = cf_swap_to_be16(0);
			p += sizeof(uint16_t);
			
			// placeholder cellid
			// THIS LOOP EXECUTES 0 TIMES (still, it belongs here ...)
			for (int ii = 0; ii < 0; ++ii) {
				*(uint64_t *) p = cf_swap_to_be64(0);
				p += sizeof(uint64_t);
			}

			// json data itself
			memcpy(p, v->value, v->len);
			p += v->len;

			val_len = (uint32_t)(1 + 2 + (0 * 8) + v->len);
			val_type = AS_BYTES_GEOJSON;
			break;
		}
		case AS_BYTES: {
			as_bytes* v = as_bytes_fromval(val);
			memcpy(p, v->value, v->size);
			p += v->size;
			val_len = v->size;
			// Note: v->type must be a blob type (AS_BYTES_BLOB, AS_BYTES_JAVA, AS_BYTES_PYTHON ...).
			// Otherwise, the particle type will be reassigned to a non-blob which causes a
			// mismatch between type and value.
			val_type = v->type;
			break;
		}
		case AS_LIST: {
			as_buffer buffer;
			as_queue_pop(buffers, &buffer);
			memcpy(p, buffer.data, buffer.size);
			p += buffer.size;
			val_len = buffer.size;
			val_type = AS_BYTES_LIST;
			cf_free(buffer.data);
			break;
		}
		case AS_MAP: {
			as_buffer buffer;
			as_queue_pop(buffers, &buffer);
			memcpy(p, buffer.data, buffer.size);
			p += buffer.size;
			val_len = buffer.size;
			val_type = AS_BYTES_MAP;
			cf_free(buffer.data);
			break;
		}
	}

WriteFieldHeader:
	*(uint32_t*)begin = cf_swap_to_be32(name_len + val_len + 4);
	begin += 4;
	*begin++ = as_protocol_types[op_type];
	*begin++ = val_type;
	*begin++ = 0;
	*begin++ = name_len;
	return p;
}

size_t
as_command_compress_max_size(size_t cmd_sz)
{
	return compressBound((uLong)cmd_sz) + sizeof(as_compressed_proto);
}

as_status
as_command_compress(as_error* err, uint8_t* cmd, size_t cmd_sz, uint8_t* compressed_cmd, size_t* compressed_size)
{
	*compressed_size -= sizeof(as_compressed_proto);
	int ret_val = compress2(compressed_cmd + sizeof(as_compressed_proto), (uLongf*)compressed_size,
							cmd, (uLong)cmd_sz, Z_BEST_SPEED);
	
	if (ret_val) {
		return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Compress failed: %d", ret_val);
	}
	
	// compressed_size will now have to actual compressed size from compress2()
	as_command_compress_write_end(compressed_cmd, compressed_cmd + sizeof(as_compressed_proto) +
								  *compressed_size, cmd_sz);
	
	// Adjust the compressed size to include the header size
	*compressed_size += sizeof(as_compressed_proto);
	return AEROSPIKE_OK;
}

as_status
as_command_send(
	as_command* cmd, as_error* err, uint32_t comp_threshold, as_write_fn write_fn, void* udata,
	const bool* batch_sampled
	)
{
	size_t capacity = cmd->buf_size;
	cmd->buf = as_command_buffer_init(capacity);
	cmd->buf_size = write_fn(udata, cmd->buf);

	if (comp_threshold > 0 && cmd->buf_size > comp_threshold) {
		// Compress command.
		size_t comp_capacity = as_command_compress_max_size(cmd->buf_size);
		size_t comp_size = comp_capacity;
		uint8_t* comp_buf = as_command_buffer_init(comp_capacity);
		as_status status = as_command_compress(err, cmd->buf, cmd->buf_size, comp_buf, &comp_size);
		as_command_buffer_free(cmd->buf, capacity);

		if (status != AEROSPIKE_OK) {
			as_command_buffer_free(comp_buf, comp_capacity);
			return status;
		}
		capacity = comp_capacity;
		cmd->buf = comp_buf;
		cmd->buf_size = comp_size;
	}

	as_command_start_timer(cmd);

	as_status status = as_command_execute_key(cmd, err, batch_sampled);
	as_command_buffer_free(cmd->buf, capacity);
	return status;
}

static inline bool
is_server_timeout(as_error* err)
{
	// Server timeouts have a message.  Client timeouts do not have a message.
	return err->message[0];
}

static void
as_command_prepare_error(as_command* cmd, as_error* err)
{
	as_error_set_in_doubt(err, cmd->flags & AS_COMMAND_FLAGS_READ, cmd->sent);

	// It's important that as_txn_on_write_in_doubt() is only executed for commands in a transaction,
	// but not transaction operations (add transaction key, commit, abort). Add transaction key sets
	// AS_COMMAND_FLAGS_TXN_MONITOR and commit/abort do not set cmd->policy->txn.
	// Do nothing for batch commands as they are handled in aerospike_batch.
	if (err->in_doubt && cmd->policy->txn && (cmd->flags & AS_COMMAND_FLAGS_TXN_MONITOR) == 0
		&& (cmd->flags & AS_COMMAND_FLAGS_BATCH) == 0) {
		as_txn_on_write_in_doubt(cmd->policy->txn, cmd->key->digest.value, cmd->key->set);
	}
}

static inline void
as_command_add_bytes(as_command* cmd, as_node* node, as_ns_metrics* metrics, uint64_t bytes_in)
{
	// Only a successful RPC adds bytes. See as_metrics_namespace_snapshot.bytes_in.
	if (!metrics) {
		return;
	}

	// A batch whose keys are in more than one namespace splits its bytes between them.
	if ((cmd->flags & AS_COMMAND_FLAGS_BATCH) && as_batch_add_ns_bytes(cmd, node, metrics, bytes_in)) {
		return;
	}

	as_node_add_bytes_out(metrics, cmd->buf_size);
	as_node_add_bytes_in(metrics, bytes_in);
}

static void
as_command_add_latencies(as_command* cmd, as_node* node, as_ns_metrics* metrics, uint64_t rpc_begin)
{
	if (cmd->latency_type == AS_LATENCY_TYPE_NONE || cmd->command_begin == AS_LATENCY_NOT_STARTED) {
		return;
	}

	uint64_t now = cf_getns();

	// Elapsed time from the first attempt, including retries.
	// The cluster sample has no node. A retry can move to another node.
	if (cmd->metrics_whole_call) {
		uint64_t command_elapsed = now - cmd->command_begin;
		as_cluster_add_command_latency(cmd->cluster, cmd->latency_type, command_elapsed);
	}

	if (!cmd->metrics_sample_decision) {
		return;
	}

	uint64_t rpc_elapsed = now - rpc_begin;

	// A batch whose keys are in more than one namespace adds the sample to each of them.
	if ((cmd->flags & AS_COMMAND_FLAGS_BATCH) && as_batch_add_ns_latency(cmd, node, rpc_elapsed)) {
		return;
	}

	if (!metrics) {
		metrics = as_node_prepare_metrics(node, cmd->ns);
	}

	as_node_add_rpc_latency(metrics, cmd->latency_type, rpc_elapsed);
}

as_status
as_command_execute(as_command* cmd, as_error* err)
{
	return as_command_execute_sample(cmd, err, false, false);
}

as_status
as_command_execute_key(as_command* cmd, as_error* err, const bool* batch_sampled)
{
	if (!batch_sampled) {
		return as_command_execute(cmd, err);
	}

	// A single-key batch fallback already counted the batch. Record batch latency.
	if (cmd->latency_type != AS_LATENCY_TYPE_NONE) {
		cmd->latency_type = AS_LATENCY_TYPE_BATCH;
	}
	return as_command_execute_sample(cmd, err, true, *batch_sampled);
}

as_status
as_command_execute_sample(as_command* cmd, as_error* err, bool inherit_sample, bool metrics_sampled)
{
	as_socket_context ctx = {
		.cluster = cmd->cluster,
		.timeout_delay = cmd->policy->timeout_delay
	};

	as_node* node = NULL;
	as_status status;
	bool sampled;
	bool count_command;

	// One sampler decision for this user call, before retries. Re-sends of this
	// command reuse it. A user batch draws once and passes that decision here.
	// See as_command.metrics_sample_decision and as_command_execute_key().
	if (inherit_sample) {
		sampled = metrics_sampled;
		count_command = false;
	}
	else {
		sampled = as_cluster_sample_operational(cmd->cluster);
		count_command = true;
	}

	cmd->metrics_sample_decision = sampled;
	cmd->metrics_whole_call = count_command;
	// Command latency starts once and includes retries.
	cmd->command_begin = AS_LATENCY_NOT_STARTED;

	// A null node is a single-record command. Batch, scan, and query set node
	// on each node command and already counted the user call.
	if (count_command && cmd->metrics_sample_decision && !cmd->node) {
		as_incr_uint64(&cmd->cluster->command_count);
	}

	if (cmd->metrics_sample_decision && cmd->latency_type != AS_LATENCY_TYPE_NONE) {
		cmd->command_begin = cf_getns();
	}

	// Start of the namespace latency sample. See as_node_add_rpc_latency().
	uint64_t rpc_begin = AS_LATENCY_NOT_STARTED;
	// Whether a full connection pool was counted. See as_node_add_attempt_failure().
	bool pool_refused = false;

	// Execute command until successful, timed out or maximum iterations have been reached.
	while (true) {
		as_node* prev_node = node;

		if (cmd->node) {
			node = cmd->node;
			ctx.is_single = false;
		}
		else {
			// node might already be destroyed on retry and is still set as the previous node.
			// This works because the previous node is only used for pointer comparison
			// and the previous node's contents are not examined during this call.
			node = as_partition_get_node(cmd->cluster, cmd->ns, cmd->partition, node, cmd->replica,
										 cmd->replica_size, &cmd->replica_index);

			if (! node) {
				as_error_update(err, AEROSPIKE_ERR_INVALID_NODE,
					"Node not found for partition %s:%u", cmd->ns, cmd->partition_id);

				as_command_prepare_error(cmd, err);
				return err->code;
			}
			as_node_reserve(node);
			ctx.is_single = true;
		}

		as_ns_metrics* metrics = NULL;

		if (cmd->metrics_sample_decision) {
			metrics = as_node_prepare_metrics(node, cmd->ns);

			// prev_node is only compared. See as_partition_get_node() above.
			if (rpc_begin == AS_LATENCY_NOT_STARTED || node != prev_node) {
				rpc_begin = cf_getns();
			}
		}

		if (! as_node_valid_error_rate(node)) {
			status = as_error_set_message(err, AEROSPIKE_MAX_ERROR_RATE, "Max error rate exceeded");
			as_node_add_attempt_failure(metrics, status, false);
			goto Retry;
		}

		as_socket socket;
		ctx.state = AS_READ_STATE_AUTH_HEADER;
		// in_recovery describes the socket of the current attempt only. A stale true value
		// from a previous attempt's recovered timeout would make this attempt skip closing
		// its socket on error (leaking the fd and the pool slot).
		ctx.in_recovery = false;

		status = as_node_get_connection(err, node, cmd, cmd->deadline_ms, &socket, &ctx);

		if (status != AEROSPIKE_OK) {
			// A full pool counts once per call. A connection timeout is a client timeout.
			if (status != AEROSPIKE_ERR_NO_MORE_CONNECTIONS || !pool_refused) {
				as_node_add_attempt_failure(metrics, status, false);
			}

			if (status == AEROSPIKE_ERR_NO_MORE_CONNECTIONS) {
				pool_refused = true;
			}

			// Timeouts retry. A positive status such as invalid user/password does not.
			if (status == AEROSPIKE_ERR_TIMEOUT) {
				as_node_add_timeout(node, cmd->ns, metrics);
				goto Retry;
			}
			else if (status > 0) {
				// Do not retry on server error response such as invalid user/password.
				if (ctx.is_single) {
					as_node_release(node);
				}
				as_command_prepare_error(cmd, err);
				return status;
			}
			goto Retry;
		}
		
		// Send command.
		status = as_socket_write_deadline(err, &socket, node, cmd->buf, cmd->buf_size,
										  cmd->socket_timeout, cmd->deadline_ms);
		
		if (status != AEROSPIKE_OK) {
			as_node_add_attempt_failure(metrics, status, false);

			// Socket errors are considered temporary anomalies.  Retry.
			// Close socket to flush out possible garbage.	Do not put back in pool.
			as_node_close_conn_error(node, &socket, socket.pool);
			goto Retry;
		}
		cmd->sent++;

		uint64_t bytes_in = 0;

		if (cmd->flags & AS_COMMAND_FLAGS_BATCH) {
			as_batch_ns_bytes_begin_attempt(cmd);
		}

		// Parse results returned by server.
		if (ctx.is_single) {
			status = as_command_read_message(err, cmd, &socket, node, &bytes_in, &ctx);
		}
		else {
			status = as_command_read_messages(err, cmd, &socket, node, &bytes_in, &ctx);
		}

		if (status == AEROSPIKE_OK) {
			as_command_add_bytes(cmd, node, metrics, bytes_in);
			as_command_add_latencies(cmd, node, metrics, rpc_begin);

			// Reset error code if retry had occurred.
			if (cmd->iteration > 0) {
				as_error_reset(err);
			}
		}
		else {
			err->code = status;
			as_node_add_attempt_failure(metrics, status, is_server_timeout(err));

			// Close socket on errors that can leave unread data in socket.
			switch (status) {
				case AEROSPIKE_ERR_CLUSTER:
					as_node_add_error(node, cmd->ns, metrics);
					as_node_put_conn_error(node, &socket);
					goto Retry;

				case AEROSPIKE_ERR_DEVICE_OVERLOAD:
					as_node_add_error(node, cmd->ns, metrics);
					as_node_put_conn_error(node, &socket);
					goto Retry;

				case AEROSPIKE_ERR_CONNECTION:
					as_node_add_error(node, cmd->ns, metrics);

					if (socket.tls_alert) {
						// The server rejected the client certificate with a TLS alert before it
						// processed the command (TLS 1.3 reports the rejection on the first read).
						// Treat it as a connection failure, not as an in doubt command.
						if (cmd->sent > 0) {
							cmd->sent--;
						}
						as_node_add_conn_tls_handshake_failure(node);
					}
					as_node_close_conn_error(node, &socket, socket.pool);
					goto Retry;

				case AEROSPIKE_ERR_TIMEOUT:
					as_node_add_timeout(node, cmd->ns, metrics);

					if (is_server_timeout(err)) {
						as_node_put_conn_error(node, &socket);
					}
					else if (! ctx.in_recovery) {
						as_node_close_conn_error(node, &socket, socket.pool);
					}
					goto Retry;

				case AEROSPIKE_NOT_AUTHENTICATED:
				case AEROSPIKE_ERR_TLS_ERROR:
				case AEROSPIKE_ERR_QUERY_ABORTED:
				case AEROSPIKE_ERR_SCAN_ABORTED:
				case AEROSPIKE_ERR_CLIENT_ABORT:
				case AEROSPIKE_ERR_CLIENT:
					as_node_add_error(node, cmd->ns, metrics);
					as_node_close_conn_error(node, &socket, socket.pool);
					if (ctx.is_single) {
						as_node_release(node);
					}
					as_command_prepare_error(cmd, err);
					return status;
				
				case AEROSPIKE_ERR_RECORD_NOT_FOUND:
					// Do not increment error count on record not found.
					// Add bytes and latency metrics instead.
					as_command_add_bytes(cmd, node, metrics, bytes_in);
					as_command_add_latencies(cmd, node, metrics, rpc_begin);
					as_command_prepare_error(cmd, err);
					break;

				case AEROSPIKE_ERR_RECORD_BUSY:
					as_node_add_key_busy(node, cmd->ns, metrics);
					as_command_prepare_error(cmd, err);
					break;

				case AEROSPIKE_ERR_RECORD_TOO_BIG:
					as_node_add_error(node, cmd->ns, metrics);
					as_command_prepare_error(cmd, err);
					break;

				default:
					as_node_add_error(node, cmd->ns, metrics);
					as_command_prepare_error(cmd, err);
					break;
			}
		}

		// Put connection back in pool.
		as_node_put_connection(node, &socket);

		// Release resources.
		if (ctx.is_single) {
			as_node_release(node);
		}
		return status;

Retry:
		// Check if max retries reached.
		if (++cmd->iteration > cmd->max_retries) {
			break;
		}

		uint32_t sleep_between_retries;

		// Alternate between master and prole on socket errors or database reads.
		// Timeouts/NO_MORE_CONNECTIONS are not a good indicator of impending data migration.
		if (cmd->replica != AS_POLICY_REPLICA_MASTER && (
			((cmd->flags & AS_COMMAND_FLAGS_READ) && !(cmd->flags & AS_COMMAND_FLAGS_LINEARIZE)) ||
			(status != AEROSPIKE_ERR_TIMEOUT && status != AEROSPIKE_ERR_NO_MORE_CONNECTIONS &&
			 status != AEROSPIKE_MAX_ERROR_RATE)
			)) {
			// Note: SC session read will ignore this setting because it uses master only.
			cmd->replica_index++;

			// Disable sleep on first failure because target node is likely to change.
			sleep_between_retries = (cmd->iteration == 1)? 0 : cmd->policy->sleep_between_retries;
		}
		else {
			// Sleep as defined because target node is not likely to change.
			sleep_between_retries = cmd->policy->sleep_between_retries;
		}

		if (cmd->deadline_ms > 0) {
			// Check for total timeout.
			int64_t remaining = cmd->deadline_ms - cf_getms() - sleep_between_retries;

			if (remaining <= 0) {
				break;
			}

			if (remaining < cmd->total_timeout) {
				cmd->total_timeout = (uint32_t)remaining;

				if (cmd->socket_timeout > cmd->total_timeout) {
					cmd->socket_timeout = cmd->total_timeout;
				}
			}
		}

		// Prepare for retry.
		if (ctx.is_single) {
			as_node_release(node);
		}

		if (sleep_between_retries > 0) {
			// Sleep before trying again.
			as_sleep(sleep_between_retries);
		}

		if (cmd->flags & AS_COMMAND_FLAGS_BATCH) {
			status = as_batch_retry(cmd, err);

			if (status != AEROSPIKE_USE_NORMAL_RETRY) {
				return status;
			}
		}

		if (cmd->metrics_sample_decision) {
			as_cluster_add_retry(cmd->cluster);
		}
	}

	// Retries have been exhausted.
	// Fill in timeout stats if timeout occurred.
	if (err->code == AEROSPIKE_ERR_TIMEOUT) {
		// Server timeouts have a message.  Client timeouts do not have a message.
		const char* type = is_server_timeout(err)? "Server" : "Client";
		as_error_update(err, AEROSPIKE_ERR_TIMEOUT,
			"%s timeout: socket=%u total=%u iterations=%u lastNode=%s",
			type, cmd->policy->socket_timeout, cmd->policy->total_timeout, cmd->iteration,
			as_node_get_address_string(node));
	}

	if (ctx.is_single) {
		as_node_release(node);
	}
	as_command_prepare_error(cmd, err);
	return err->code;
}

static as_status
as_command_read_messages(
	as_error* err, as_command* cmd, as_socket* sock, as_node* node, uint64_t* bytes_in,
	as_socket_context* ctx
	)
{
	size_t capacity = 0;
	uint8_t* buf = NULL;
	size_t size;
	size_t capacity2 = 0;
	uint8_t* buf2 = NULL;
	size_t size2;
	as_proto proto;
	as_status status;

	while (true) {
		// Read header
		ctx->state = AS_READ_STATE_PROTO;
		status = as_socket_read_deadline(err, sock, node, (uint8_t*)&proto, sizeof(as_proto),
			cmd->socket_timeout, cmd->deadline_ms, ctx);

		if (status != AEROSPIKE_OK) {
			break;
		}

		*bytes_in += sizeof(as_proto);
		status = as_proto_parse(err, &proto);

		if (status != AEROSPIKE_OK) {
			break;
		}

		size = proto.sz;

		if (size == 0) {
			continue;
		}

		// Prepare buffer
		if (size > capacity) {
			as_command_buffer_free(buf, capacity);
			capacity = (size + 16383) & ~16383; // Round up in 16KB increments.
			buf = as_command_buffer_init(capacity);
		}
		
		// Read remaining message bytes in group
		ctx->state = AS_READ_STATE_DETAIL;
		status = as_socket_read_deadline(err, sock, node, buf, size, cmd->socket_timeout,
			cmd->deadline_ms, ctx);

		if (status != AEROSPIKE_OK) {
			break;
		}
		
		*bytes_in += size;

		if (proto.type == AS_MESSAGE_TYPE) {
			status = cmd->parse_results_fn(err, cmd, node, buf, size);
		}
		else if (proto.type == AS_COMPRESSED_MESSAGE_TYPE) {
			status = as_compressed_size_parse(err, buf, &size2);

			if (status != AEROSPIKE_OK) {
				break;
			}

			if (size2 > capacity2) {
				as_command_buffer_free(buf2, capacity2);
				capacity2 = (size2 + 16383) & ~16383; // Round up in 16KB increments.
				buf2 = as_command_buffer_init(capacity2);
			}

			status = as_proto_decompress(err, buf2, size2, buf, size);

			if (status != AEROSPIKE_OK) {
				break;
			}

			status = cmd->parse_results_fn(err, cmd, node, buf2 + sizeof(as_proto),
										   size2 - sizeof(as_proto));
		}
		else {
			status = as_proto_type_error(err, &proto, AS_MESSAGE_TYPE);
			break;
		}

		if (status != AEROSPIKE_OK) {
			if (status == AEROSPIKE_NO_MORE_RECORDS) {
				status = AEROSPIKE_OK;
			}
			break;
		}
	}
	as_command_buffer_free(buf, capacity);
	as_command_buffer_free(buf2, capacity2);
	return status;
}

static as_status
as_command_read_message(
	as_error* err, as_command* cmd, as_socket* sock, as_node* node, uint64_t* bytes_in,
	as_socket_context* ctx
	)
{
	ctx->state = AS_READ_STATE_PROTO;

	as_proto proto;
	as_status status = as_socket_read_deadline(err, sock, node, (uint8_t*)&proto, sizeof(as_proto),
		cmd->socket_timeout, cmd->deadline_ms, ctx);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	*bytes_in += sizeof(as_proto);
	status = as_proto_parse(err, &proto);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	size_t size = proto.sz;

	if (size == 0) {
		return as_proto_size_error(err, size);
	}

	uint8_t* buf = as_command_buffer_init(size);
	ctx->state = AS_READ_STATE_DETAIL;
	status = as_socket_read_deadline(err, sock, node, buf, size, cmd->socket_timeout, cmd->deadline_ms, ctx);

	if (status != AEROSPIKE_OK) {
		as_command_buffer_free(buf, size);
		return status;
	}

	*bytes_in += size;

	if (proto.type == AS_MESSAGE_TYPE) {
		status = cmd->parse_results_fn(err, cmd, node, buf, size);
		as_command_buffer_free(buf, size);
		return status;
	}
	else if (proto.type == AS_COMPRESSED_MESSAGE_TYPE) {
		size_t size2;
		status = as_compressed_size_parse(err, buf, &size2);

		if (status != AEROSPIKE_OK) {
			as_command_buffer_free(buf, size);
			return status;
		}

		uint8_t* buf2 = as_command_buffer_init(size2);
		status = as_proto_decompress(err, buf2, size2, buf, size);
		as_command_buffer_free(buf, size);

		if (status != AEROSPIKE_OK) {
			as_command_buffer_free(buf2, size2);
			return status;
		}
		status = cmd->parse_results_fn(err, cmd, node, buf2 + sizeof(as_proto),
			size2 - sizeof(as_proto));
		as_command_buffer_free(buf2, size2);
		return status;
	}
	else {
		as_command_buffer_free(buf, size);
		return as_proto_type_error(err, &proto, AS_MESSAGE_TYPE);
	}
}

as_status
as_command_parse_header(as_error* err, as_command* cmd, as_node* node, uint8_t* buf, size_t size)
{
	as_msg* msg = (as_msg*)buf;
	as_status status = as_msg_parse(err, msg, size);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	uint8_t* p = buf + sizeof(as_msg);

	status = as_command_parse_fields(&p, err, node, msg, cmd->policy->txn, cmd->key, cmd->flags == 0);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	if (msg->result_code) {
		as_error_set_node(err, node, msg->result_code);
		return msg->result_code;
	}

	as_record** rec = cmd->udata;

	if (rec) {
		as_record* r = *rec;

		if (r == NULL) {
			r = as_record_new(0);
			*rec = r;
		}
		r->gen = (uint16_t)msg->generation;
		r->ttl = cf_server_void_time_to_ttl(msg->record_ttl);
	}
	return AEROSPIKE_OK;
}

as_status
as_command_parse_fields_txn(
	uint8_t** pp, as_error* err, as_node* node, as_msg* msg, as_txn* txn, const uint8_t* digest,
	const char* set, bool is_write
	)
{
	as_error_clear_server_detail(err);

	uint8_t* p = *pp;
	uint64_t version = 0;
	uint32_t len;
	uint8_t type;

	for (uint32_t i = 0; i < msg->n_fields; i++) {
		len = cf_swap_from_be32(*(uint32_t*)p) - 1;
		p += 4;
		type = *p++;

		if (type == AS_FIELD_RECORD_VERSION) {
			if (len == 7) {
				uint64_t ver = 0;
				memcpy(&ver, p, 7);
				version = cf_swap_from_le64(ver);
				version |= (UINT64_C(1) << 63);
			}
			else {
				return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Record version field has invalid size: %u", len);
			}
		}
		else if (type == AS_FIELD_ERROR_DETAILS && len > 0) {
			as_command_parse_error_details(err, node, p, len, msg->result_code);
		}
		p += len;
	}

	if (is_write) {
		as_txn_on_write(txn, digest, set, version, msg->result_code);
	}
	else {
		as_txn_on_read(txn, digest, set, version);
	}
	*pp = p;
	return AEROSPIKE_OK;
}

static int
as_command_bytes_to_int(uint8_t	*buf, int sz, int64_t *value)
{
	if (sz == 8) {
		// No need to worry about sign extension
		*value = cf_swap_from_be64(*(uint64_t *)buf);
		return 0;
	}
	
	// The server always returns sz == 8, so the rest of this function is just for legacy reasons.
	if (sz == 0) {
		*value = 0;
		return 0;
	}
	
	if (sz > 8)	{
		return -1;
	}
	
	if (sz == 1 && *buf < 0x7f) {
		*value = *buf;
		return 0;
	}
	
	// Negative numbers must be sign extended
	if (*buf & 0x80) {
		uint8_t	lg_buf[8];
		int i;
		for (i = 0; i < 8 - sz; i++) {
			lg_buf[i]=0xff;
		}
		memcpy(&lg_buf[i], buf, sz);
		*value = cf_swap_from_be64(*(uint64_t *)buf);
		return 0;
	}
	// Positive numbers don't.
	else {
		int64_t	v = 0;
		for (int i = 0; i < sz; i++, buf++) {
			v <<= 8;
			v |= *buf;
		}
		*value = v;
		return 0;
	}
	return 0;
}

static bool
as_command_skip_msgpack_value(uint8_t** pp, uint8_t* end)
{
	if (*pp >= end) {
		return false;
	}

	uint8_t type = **pp;
	(*pp)++;

	if ((type & 0x80) == 0 || (type & 0xe0) == 0xe0) {
		return true;
	}

	if ((type & 0xe0) == 0xa0) {
		uint32_t len = type & 0x1f;
		*pp += len;
		return *pp <= end;
	}

	if ((type & 0xf0) == 0x90) {
		uint32_t count = type & 0x0f;
		for (uint32_t i = 0; i < count; i++) {
			if (!as_command_skip_msgpack_value(pp, end)) {
				return false;
			}
		}
		return true;
	}

	if ((type & 0xf0) == 0x80) {
		uint32_t count = type & 0x0f;
		for (uint32_t i = 0; i < count; i++) {
			if (!as_command_skip_msgpack_value(pp, end) ||
				!as_command_skip_msgpack_value(pp, end)) {
				return false;
			}
		}
		return true;
	}

	switch (type) {
		case 0xc0: // nil
		case 0xc2: // false
		case 0xc3: // true
			return true;

		case 0xcc: // uint8
		case 0xd0: // int8
			*pp += 1;
			return *pp <= end;

		case 0xcd: // uint16
		case 0xd1: // int16
			*pp += 2;
			return *pp <= end;

		case 0xce: // uint32
		case 0xca: // float32
		case 0xd2: // int32
			*pp += 4;
			return *pp <= end;

		case 0xcf: // uint64
		case 0xcb: // float64
		case 0xd3: // int64
			*pp += 8;
			return *pp <= end;

		case 0xd4: // fixext 1
			*pp += 2; // type + data
			return *pp <= end;

		case 0xd5: // fixext 2
			*pp += 3; // type + data
			return *pp <= end;

		case 0xd6: // fixext 4
			*pp += 5; // type + data
			return *pp <= end;

		case 0xd7: // fixext 8
			*pp += 9; // type + data
			return *pp <= end;

		case 0xd8: // fixext 16
			*pp += 17; // type + data
			return *pp <= end;

		case 0xd9: // str8
		case 0xc4: { // bin8
			if (*pp >= end) return false;
			uint32_t len = **pp;
			(*pp) += 1 + len;
			return *pp <= end;
		}

		case 0xc7: { // ext8
			if (*pp >= end) return false;
			uint32_t len = **pp;
			(*pp) += 2 + len; // len + type + data
			return *pp <= end;
		}

		case 0xda: // str16
		case 0xc5: { // bin16
			if (*pp + 2 > end) return false;
			uint32_t len = cf_swap_from_be16(*(uint16_t*)*pp);
			*pp += 2 + len;
			return *pp <= end;
		}

		case 0xc8: { // ext16
			if (*pp + 2 > end) return false;
			uint32_t len = cf_swap_from_be16(*(uint16_t*)*pp);
			*pp += 3 + len; // len + type + data
			return *pp <= end;
		}

		case 0xdb: // str32
		case 0xc6: { // bin32
			if (*pp + 4 > end) return false;
			uint32_t len = cf_swap_from_be32(*(uint32_t*)*pp);
			*pp += 4 + len;
			return *pp <= end;
		}

		case 0xc9: { // ext32
			if (*pp + 4 > end) return false;
			uint32_t len = cf_swap_from_be32(*(uint32_t*)*pp);
			*pp += 5 + len; // len + type + data
			return *pp <= end;
		}

		case 0xdc: { // array16
			if (*pp + 2 > end) return false;
			uint32_t count = cf_swap_from_be16(*(uint16_t*)*pp);
			*pp += 2;
			for (uint32_t i = 0; i < count; i++) {
				if (!as_command_skip_msgpack_value(pp, end)) return false;
			}
			return true;
		}

		case 0xdd: { // array32
			if (*pp + 4 > end) return false;
			uint32_t count = cf_swap_from_be32(*(uint32_t*)*pp);
			*pp += 4;
			for (uint32_t i = 0; i < count; i++) {
				if (!as_command_skip_msgpack_value(pp, end)) return false;
			}
			return true;
		}

		case 0xde: { // map16
			if (*pp + 2 > end) return false;
			uint32_t count = cf_swap_from_be16(*(uint16_t*)*pp);
			*pp += 2;
			for (uint32_t i = 0; i < count; i++) {
				if (!as_command_skip_msgpack_value(pp, end) ||
					!as_command_skip_msgpack_value(pp, end)) {
					return false;
				}
			}
			return true;
		}

		case 0xdf: { // map32
			if (*pp + 4 > end) return false;
			uint32_t count = cf_swap_from_be32(*(uint32_t*)*pp);
			*pp += 4;
			for (uint32_t i = 0; i < count; i++) {
				if (!as_command_skip_msgpack_value(pp, end) ||
					!as_command_skip_msgpack_value(pp, end)) {
					return false;
				}
			}
			return true;
		}

		default:
			return false;
	}
}

static bool
as_command_read_msgpack_uint(uint8_t** pp, uint8_t* end, uint64_t* out)
{
	if (*pp >= end) {
		return false;
	}

	uint8_t type = **pp;
	(*pp)++;

	if ((type & 0x80) == 0) {
		*out = type;
		return true;
	}

	switch (type) {
		case 0xcc:
			if (*pp + 1 > end) return false;
			*out = **pp;
			(*pp)++;
			return true;

		case 0xcd:
			if (*pp + 2 > end) return false;
			*out = cf_swap_from_be16(*(uint16_t*)*pp);
			*pp += 2;
			return true;

		case 0xce:
			if (*pp + 4 > end) return false;
			*out = cf_swap_from_be32(*(uint32_t*)*pp);
			*pp += 4;
			return true;

		case 0xcf:
			if (*pp + 8 > end) return false;
			*out = cf_swap_from_be64(*(uint64_t*)*pp);
			*pp += 8;
			return true;

		default:
			return false;
	}
}

static bool
as_command_read_msgpack_map_header(uint8_t** pp, uint8_t* end, uint32_t* out)
{
	if (*pp >= end) {
		return false;
	}

	uint8_t type = **pp;
	(*pp)++;

	if ((type & 0xf0) == 0x80) {
		*out = type & 0x0f;
		return true;
	}

	if (type == 0xde) {
		if (*pp + 2 > end) return false;
		*out = cf_swap_from_be16(*(uint16_t*)*pp);
		*pp += 2;
		return true;
	}

	if (type == 0xdf) {
		if (*pp + 4 > end) return false;
		*out = cf_swap_from_be32(*(uint32_t*)*pp);
		*pp += 4;
		return true;
	}
	return false;
}

static bool
as_command_read_msgpack_array_header(uint8_t** pp, uint8_t* end, uint32_t* out)
{
	if (*pp >= end) {
		return false;
	}

	uint8_t type = **pp;
	(*pp)++;

	if ((type & 0xf0) == 0x90) {
		*out = type & 0x0f;
		return true;
	}

	if (type == 0xdc) {
		if (*pp + 2 > end) return false;
		*out = cf_swap_from_be16(*(uint16_t*)*pp);
		*pp += 2;
		return true;
	}

	if (type == 0xdd) {
		if (*pp + 4 > end) return false;
		*out = cf_swap_from_be32(*(uint32_t*)*pp);
		*pp += 4;
		return true;
	}
	return false;
}

static bool
as_command_read_msgpack_str(uint8_t** pp, uint8_t* end, char** out, uint32_t* out_len)
{
	if (*pp >= end) {
		return false;
	}

	uint8_t type = **pp;
	(*pp)++;

	uint32_t len;

	if ((type & 0xe0) == 0xa0) {
		len = type & 0x1f;
	}
	else if (type == 0xd9) {
		if (*pp >= end) return false;
		len = **pp;
		(*pp)++;
	}
	else if (type == 0xda) {
		if (*pp + 2 > end) return false;
		len = cf_swap_from_be16(*(uint16_t*)*pp);
		*pp += 2;
	}
	else if (type == 0xdb) {
		if (*pp + 4 > end) return false;
		len = cf_swap_from_be32(*(uint32_t*)*pp);
		*pp += 4;
	}
	else {
		return false;
	}

	if (*pp + len > end) {
		return false;
	}

	*out = (char*)*pp;
	*out_len = len;
	*pp += len;
	return true;
}

static inline void
as_command_copy_msgpack_str(char* dst, size_t capacity, const char* src, uint32_t len)
{
	if (capacity == 0) {
		return;
	}

	size_t copy_len = len < capacity - 1 ? len : capacity - 1;
	memcpy(dst, src, copy_len);
	dst[copy_len] = '\0';
}

enum {
	AS_ERROR_DETAIL_KEY_SUBCODE = 1,
	AS_ERROR_DETAIL_KEY_MESSAGE = 2,
	AS_ERROR_DETAIL_KEY_EXP_TRACE = 3,

	AS_EXP_TRACE_KEY_PHASE = 1,
	AS_EXP_TRACE_KEY_BYTE_OFFSET = 2,
	AS_EXP_TRACE_KEY_OP = 3,
	AS_EXP_TRACE_KEY_DEPTH = 4,
	AS_EXP_TRACE_KEY_PATH = 5,
	AS_EXP_TRACE_KEY_SNIPPET = 6,
	AS_EXP_TRACE_KEY_OUTCOME = 7,
	AS_EXP_TRACE_KEY_LANG = 8,
	AS_EXP_TRACE_KEY_AEL_OFFSET = 9,
	AS_EXP_TRACE_KEY_AEL_SPAN = 10,
	AS_EXP_TRACE_KEY_PRIVATE_AEL_LINE = 11,
	AS_EXP_TRACE_KEY_PRIVATE_AEL_COL = 12,
	AS_EXP_TRACE_KEY_OPERANDS = 13,

	AS_EXP_TRACE_PHASE_BUILD = 1,
	AS_EXP_TRACE_PHASE_EVAL = 2,

	AS_EXP_TRACE_OUTCOME_FAULT = 1,
	AS_EXP_TRACE_OUTCOME_FALSE = 2,
	AS_EXP_TRACE_OUTCOME_ABSENT = 3,

	AS_EXP_TRACE_LANG_MSGPACK = 1,
	AS_EXP_TRACE_LANG_AEL = 2,

	AS_EXP_TRACE_OP_MAX_SIZE = 32,
	AS_EXP_TRACE_PATH_MAX_DEPTH = 16,
	// Server may splice a "..." sentinel in addition to the 16-frame cap.
	AS_EXP_TRACE_PATH_MAX_SIZE = AS_EXP_TRACE_PATH_MAX_DEPTH + 1,
	AS_EXP_TRACE_SNIPPET_MAX_SIZE = 256,
	AS_EXP_TRACE_OPERAND_MAX_SIZE = 49
};

typedef struct as_exp_trace_detail_s {
	bool has_phase;
	uint8_t phase;

	bool has_byte_offset;
	uint64_t byte_offset;

	bool has_op;
	char op[AS_EXP_TRACE_OP_MAX_SIZE];

	bool has_depth;
	uint16_t depth;

	bool has_path;
	uint8_t path_size;
	char path[AS_EXP_TRACE_PATH_MAX_SIZE][AS_EXP_TRACE_OP_MAX_SIZE];

	bool has_snippet;
	char snippet[AS_EXP_TRACE_SNIPPET_MAX_SIZE];

	bool has_outcome;
	uint8_t outcome;

	bool has_lang;
	uint8_t lang;

	bool has_ael_offset;
	uint32_t ael_offset;

	bool has_ael_span;
	uint32_t ael_span;

	bool has_operands;
	char lhs[AS_EXP_TRACE_OPERAND_MAX_SIZE];
	char rhs[AS_EXP_TRACE_OPERAND_MAX_SIZE];
} as_exp_trace_detail;

typedef struct as_trace_writer_s {
	char* buf;
	size_t capacity;
	size_t pos;
	bool truncated;
} as_trace_writer;

static inline void
as_exp_trace_detail_reset(as_exp_trace_detail* trace)
{
	memset(trace, 0, sizeof(as_exp_trace_detail));
}

static inline bool
as_exp_trace_has_data(const as_exp_trace_detail* trace)
{
	return trace->has_phase || trace->has_byte_offset || trace->has_op || trace->has_depth ||
		trace->has_path || trace->has_snippet || trace->has_outcome || trace->has_lang ||
		trace->has_ael_offset || trace->has_ael_span || trace->has_operands;
}

static bool
as_trace_write_raw(as_trace_writer* w, const char* str, size_t reserve)
{
	size_t len = strlen(str);

	if (w->capacity == 0 || w->pos >= w->capacity - 1) {
		w->truncated = true;
		return false;
	}

	size_t avail = w->capacity - 1 - w->pos;

	if (avail <= reserve || len > avail - reserve) {
		w->truncated = true;
		return false;
	}

	memcpy(w->buf + w->pos, str, len);
	w->pos += len;
	w->buf[w->pos] = '\0';
	return true;
}

static bool
as_trace_write_u64(as_trace_writer* w, uint64_t val, size_t reserve)
{
	char tmp[32];
	snprintf(tmp, sizeof(tmp), "%" PRIu64, val);
	return as_trace_write_raw(w, tmp, reserve);
}

static bool
as_trace_write_escaped(as_trace_writer* w, const char* str, uint32_t len, size_t reserve)
{
	static const char hex[] = "0123456789ABCDEF";

	for (uint32_t i = 0; i < len && str[i] != '\0'; i++) {
		unsigned char c = (unsigned char)str[i];
		char esc[4];
		size_t esc_len;

		switch (c) {
		case '\\':
			esc[0] = '\\';
			esc[1] = '\\';
			esc_len = 2;
			break;
		case '"':
			esc[0] = '\\';
			esc[1] = '"';
			esc_len = 2;
			break;
		case '\n':
			esc[0] = '\\';
			esc[1] = 'n';
			esc_len = 2;
			break;
		case '\r':
			esc[0] = '\\';
			esc[1] = 'r';
			esc_len = 2;
			break;
		case '\t':
			esc[0] = '\\';
			esc[1] = 't';
			esc_len = 2;
			break;
		default:
			if (c < 0x20) {
				esc[0] = '\\';
				esc[1] = 'x';
				esc[2] = hex[c >> 4];
				esc[3] = hex[c & 0x0f];
				esc_len = 4;
			}
			else {
				esc[0] = (char)c;
				esc_len = 1;
			}
			break;
		}

		size_t avail = w->capacity - 1 - w->pos;

		if (avail <= reserve || esc_len > avail - reserve) {
			w->truncated = true;
			return false;
		}

		memcpy(w->buf + w->pos, esc, esc_len);
		w->pos += esc_len;
		w->buf[w->pos] = '\0';
	}
	return true;
}

static bool
as_trace_write_field_prefix(as_trace_writer* w, bool* has_field, const char* name)
{
	if (*has_field && !as_trace_write_raw(w, " ", 1)) {
		return false;
	}

	if (!as_trace_write_raw(w, name, 1) || !as_trace_write_raw(w, "=", 1)) {
		return false;
	}

	*has_field = true;
	return true;
}

static bool
as_trace_write_string_field(
	as_trace_writer* w, bool* has_field, const char* name, const char* value
	)
{
	if (!as_trace_write_field_prefix(w, has_field, name) || !as_trace_write_raw(w, "\"", 2)) {
		return false;
	}

	as_trace_write_escaped(w, value, (uint32_t)strlen(value), 2);
	return as_trace_write_raw(w, "\"", 1);
}

static bool
as_trace_write_u64_field(
	as_trace_writer* w, bool* has_field, const char* name, uint64_t value
	)
{
	return as_trace_write_field_prefix(w, has_field, name) &&
		as_trace_write_u64(w, value, 1);
}

static const char*
as_exp_trace_phase_string(uint8_t phase)
{
	switch (phase) {
	case AS_EXP_TRACE_PHASE_BUILD:
		return "build";
	case AS_EXP_TRACE_PHASE_EVAL:
		return "eval";
	default:
		return NULL;
	}
}

static const char*
as_exp_trace_outcome_string(uint8_t outcome)
{
	switch (outcome) {
	case AS_EXP_TRACE_OUTCOME_FAULT:
		return "fault";
	case AS_EXP_TRACE_OUTCOME_FALSE:
		return "false";
	case AS_EXP_TRACE_OUTCOME_ABSENT:
		return "absent";
	default:
		return NULL;
	}
}

static const char*
as_exp_trace_lang_string(uint8_t lang)
{
	switch (lang) {
	case AS_EXP_TRACE_LANG_MSGPACK:
		return "msgpack";
	case AS_EXP_TRACE_LANG_AEL:
		return "ael";
	default:
		return NULL;
	}
}

static bool
as_trace_write_array_string(as_trace_writer* w, const char* value, size_t reserve)
{
	if (!as_trace_write_raw(w, "\"", reserve + 1)) {
		return false;
	}

	as_trace_write_escaped(w, value, (uint32_t)strlen(value), reserve + 1);
	return as_trace_write_raw(w, "\"", reserve);
}

static bool
as_trace_write_path_field(as_trace_writer* w, bool* has_field, const as_exp_trace_detail* trace)
{
	if (!as_trace_write_field_prefix(w, has_field, "path") || !as_trace_write_raw(w, "[", 2)) {
		return false;
	}

	for (uint8_t i = 0; i < trace->path_size; i++) {
		if (i > 0 && !as_trace_write_raw(w, ",", 2)) {
			break;
		}

		if (!as_trace_write_array_string(w, trace->path[i], 2)) {
			break;
		}
	}
	return as_trace_write_raw(w, "]", 1);
}

static bool
as_trace_write_operands_field(as_trace_writer* w, bool* has_field, const as_exp_trace_detail* trace)
{
	if (!as_trace_write_field_prefix(w, has_field, "operands") || !as_trace_write_raw(w, "[", 2)) {
		return false;
	}

	(void)as_trace_write_array_string(w, trace->lhs, 3);
	(void)as_trace_write_raw(w, ",", 2);
	(void)as_trace_write_array_string(w, trace->rhs, 2);
	return as_trace_write_raw(w, "]", 1);
}

static void
as_command_render_exp_trace_suffix(char* dst, size_t capacity, const as_exp_trace_detail* trace)
{
	as_trace_writer w = {
		.buf = dst,
		.capacity = capacity,
		.pos = 0,
		.truncated = false
	};
	bool has_field = false;

	dst[0] = '\0';

	if (!as_trace_write_raw(&w, "; exp_trace={", 1)) {
		return;
	}

	if (trace->has_phase) {
		const char* phase = as_exp_trace_phase_string(trace->phase);

		if (phase) {
			(void)as_trace_write_string_field(&w, &has_field, "phase", phase);
		}
		else {
			(void)as_trace_write_u64_field(&w, &has_field, "phase", trace->phase);
		}
	}

	if (trace->has_byte_offset) {
		(void)as_trace_write_u64_field(&w, &has_field, "byte_offset", trace->byte_offset);
	}

	if (trace->has_op) {
		(void)as_trace_write_string_field(&w, &has_field, "op", trace->op);
	}

	if (trace->has_depth) {
		(void)as_trace_write_u64_field(&w, &has_field, "depth", trace->depth);
	}

	if (trace->has_path) {
		(void)as_trace_write_path_field(&w, &has_field, trace);
	}

	if (trace->has_snippet) {
		(void)as_trace_write_string_field(&w, &has_field, "snippet", trace->snippet);
	}

	if (trace->has_outcome) {
		const char* outcome = as_exp_trace_outcome_string(trace->outcome);

		if (outcome) {
			(void)as_trace_write_string_field(&w, &has_field, "outcome", outcome);
		}
		else {
			(void)as_trace_write_u64_field(&w, &has_field, "outcome", trace->outcome);
		}
	}

	if (trace->has_lang) {
		const char* lang = as_exp_trace_lang_string(trace->lang);

		if (lang) {
			(void)as_trace_write_string_field(&w, &has_field, "lang", lang);
		}
		else {
			(void)as_trace_write_u64_field(&w, &has_field, "lang", trace->lang);
		}
	}

	if (trace->has_ael_offset) {
		(void)as_trace_write_u64_field(&w, &has_field, "ael_offset", trace->ael_offset);
	}

	if (trace->has_ael_span) {
		(void)as_trace_write_u64_field(&w, &has_field, "ael_span", trace->ael_span);
	}

	if (trace->has_operands) {
		(void)as_trace_write_operands_field(&w, &has_field, trace);
	}

	(void)as_trace_write_raw(&w, "}", 0);
}

static bool
as_command_parse_exp_trace_operands(uint8_t** pp, uint8_t* end, as_exp_trace_detail* trace)
{
	uint8_t* value = *pp;
	uint8_t* p = value;
	uint32_t count;

	if (!as_command_read_msgpack_array_header(&p, end, &count) || count != 2) {
		return as_command_skip_msgpack_value(pp, end);
	}

	char* lhs;
	uint32_t lhs_len;
	char* rhs;
	uint32_t rhs_len;

	if (!as_command_read_msgpack_str(&p, end, &lhs, &lhs_len) ||
		!as_command_read_msgpack_str(&p, end, &rhs, &rhs_len)) {
		*pp = value;
		return as_command_skip_msgpack_value(pp, end);
	}

	trace->has_operands = true;
	as_command_copy_msgpack_str(trace->lhs, sizeof(trace->lhs), lhs, lhs_len);
	as_command_copy_msgpack_str(trace->rhs, sizeof(trace->rhs), rhs, rhs_len);
	*pp = p;
	return true;
}

static bool
as_command_parse_exp_trace(uint8_t** pp, uint8_t* end, as_exp_trace_detail* trace)
{
	uint8_t* p = *pp;
	uint32_t n_entries;

	if (!as_command_read_msgpack_map_header(&p, end, &n_entries)) {
		return false;
	}
	as_exp_trace_detail_reset(trace);

	for (uint32_t i = 0; i < n_entries; i++) {
		uint64_t key;

		if (!as_command_read_msgpack_uint(&p, end, &key)) {
			return false;
		}

		switch (key) {
		case AS_EXP_TRACE_KEY_PHASE: {
			uint64_t val;

			if (!as_command_read_msgpack_uint(&p, end, &val)) {
				return false;
			}
			trace->has_phase = true;
			trace->phase = (uint8_t)val;
			break;
		}
		case AS_EXP_TRACE_KEY_BYTE_OFFSET: {
			uint64_t val;

			if (!as_command_read_msgpack_uint(&p, end, &val)) {
				return false;
			}
			trace->has_byte_offset = true;
			trace->byte_offset = val;
			break;
		}
		case AS_EXP_TRACE_KEY_OP: {
			char* str;
			uint32_t str_len;

			if (!as_command_read_msgpack_str(&p, end, &str, &str_len)) {
				return false;
			}
			trace->has_op = true;
			as_command_copy_msgpack_str(trace->op, sizeof(trace->op), str, str_len);
			break;
		}
		case AS_EXP_TRACE_KEY_DEPTH: {
			uint64_t val;

			if (!as_command_read_msgpack_uint(&p, end, &val)) {
				return false;
			}
			trace->has_depth = true;
			trace->depth = (uint16_t)val;
			break;
		}
		case AS_EXP_TRACE_KEY_PATH: {
			uint32_t count;

			if (!as_command_read_msgpack_array_header(&p, end, &count)) {
				return false;
			}
			trace->has_path = true;
			trace->path_size = 0;

			for (uint32_t j = 0; j < count; j++) {
				char* str;
				uint32_t str_len;

				if (!as_command_read_msgpack_str(&p, end, &str, &str_len)) {
					return false;
				}

				if (trace->path_size < AS_EXP_TRACE_PATH_MAX_SIZE) {
					as_command_copy_msgpack_str(trace->path[trace->path_size],
						sizeof(trace->path[trace->path_size]), str, str_len);
					trace->path_size++;
				}
			}
			break;
		}
		case AS_EXP_TRACE_KEY_SNIPPET: {
			char* str;
			uint32_t str_len;

			if (!as_command_read_msgpack_str(&p, end, &str, &str_len)) {
				return false;
			}
			trace->has_snippet = true;
			as_command_copy_msgpack_str(trace->snippet, sizeof(trace->snippet), str, str_len);
			break;
		}
		case AS_EXP_TRACE_KEY_OUTCOME: {
			uint64_t val;

			if (!as_command_read_msgpack_uint(&p, end, &val)) {
				return false;
			}
			trace->has_outcome = true;
			trace->outcome = (uint8_t)val;
			break;
		}
		case AS_EXP_TRACE_KEY_LANG: {
			uint64_t val;

			if (!as_command_read_msgpack_uint(&p, end, &val)) {
				return false;
			}
			trace->has_lang = true;
			trace->lang = (uint8_t)val;
			break;
		}
		case AS_EXP_TRACE_KEY_AEL_OFFSET: {
			uint64_t val;

			if (!as_command_read_msgpack_uint(&p, end, &val)) {
				return false;
			}
			trace->has_ael_offset = true;
			trace->ael_offset = (uint32_t)val;
			break;
		}
		case AS_EXP_TRACE_KEY_AEL_SPAN: {
			uint64_t val;

			if (!as_command_read_msgpack_uint(&p, end, &val)) {
				return false;
			}
			trace->has_ael_span = true;
			trace->ael_span = (uint32_t)val;
			break;
		}
		case AS_EXP_TRACE_KEY_OPERANDS:
			if (!as_command_parse_exp_trace_operands(&p, end, trace)) {
				return false;
			}
			break;
		case AS_EXP_TRACE_KEY_PRIVATE_AEL_LINE:
		case AS_EXP_TRACE_KEY_PRIVATE_AEL_COL:
			if (!as_command_skip_msgpack_value(&p, end)) {
				return false;
			}
			break;
		default:
			if (!as_command_skip_msgpack_value(&p, end)) {
				return false;
			}
			break;
		}
	}

	*pp = p;
	return true;
}

void
as_command_parse_error_details(as_error* err, as_node* node, uint8_t* buf, uint32_t len, uint8_t result_code)
{
	if (len == 0 || buf == NULL) {
		return;
	}

	uint8_t* p = buf;
	uint8_t* end = buf + len;
	uint32_t n_entries;

	if (!as_command_read_msgpack_map_header(&p, end, &n_entries)) {
		return;
	}

	bool has_subcode = false;
	uint64_t subcode = 0;
	bool has_message = false;
	char* msg_str = NULL;
	uint32_t msg_len = 0;
	bool has_exp_trace = false;
	as_exp_trace_detail exp_trace;

	for (uint32_t i = 0; i < n_entries; i++) {
		uint64_t key;

		if (!as_command_read_msgpack_uint(&p, end, &key)) {
			break;
		}

		if (key == AS_ERROR_DETAIL_KEY_SUBCODE) {
			uint64_t val;

			if (!as_command_read_msgpack_uint(&p, end, &val)) {
				break;
			}
			subcode = val;
			has_subcode = true;
		}
		else if (key == AS_ERROR_DETAIL_KEY_MESSAGE) {
			if (!as_command_read_msgpack_str(&p, end, &msg_str, &msg_len)) {
				break;
			}
			has_message = true;
		}
		else if (key == AS_ERROR_DETAIL_KEY_EXP_TRACE) {
			uint8_t* trace_pos = p;
			as_exp_trace_detail trace;

			if (as_command_parse_exp_trace(&trace_pos, end, &trace)) {
				if (as_exp_trace_has_data(&trace)) {
					exp_trace = trace;
					has_exp_trace = true;
				}
				p = trace_pos;
			}
			else if (!as_command_skip_msgpack_value(&p, end)) {
				break;
			}
		}
		else {
			if (!as_command_skip_msgpack_value(&p, end)) {
				break;
			}
		}
	}

	if (has_subcode) {
		err->subcode = (uint32_t)subcode;
	}

	as_string_builder sb;
	as_string_builder_assign(&sb, sizeof(err->message), err->message);

	if (node) {
		as_string_builder_append(&sb, as_node_get_address_string(node));
		as_string_builder_append_char(&sb, ' ');
	}

	if (has_message) {
		as_string_builder_append_chars(&sb, msg_str, msg_len);
	}
	else {
		as_string_builder_append(&sb, as_error_string(result_code));
	}

	if (has_exp_trace) {
		char suffix[AS_ERROR_MESSAGE_MAX_SIZE];
		as_command_render_exp_trace_suffix(suffix, sizeof(suffix), &exp_trace);
		as_string_builder_append(&sb, suffix);
	}
}

uint8_t*
as_command_parse_fields_err(uint8_t* p, as_error* err, as_node* node, as_msg* msg)
{
	as_error_clear_server_detail(err);

	for (uint32_t i = 0; i < msg->n_fields; i++) {
		uint32_t field_size = cf_swap_from_be32(*(uint32_t*)p);
		p += 4;

		if (field_size > 0) {
			uint8_t field_type = *p;

			if (field_type == AS_FIELD_ERROR_DETAILS && field_size > 1) {
				as_command_parse_error_details(err, node, p + 1, field_size - 1, msg->result_code);
			}
		}

		p += field_size;
	}
	return p;
}

as_status
as_command_parse_error(as_error* err, as_node* node, as_msg* msg, uint8_t* p)
{
	as_command_parse_fields_err(p, err, node, msg);
	as_error_set_node(err, node, msg->result_code);
	return err->code;
}

uint8_t*
as_command_ignore_fields(uint8_t* p, uint32_t n_fields)
{
	for (uint32_t i = 0; i < n_fields; i++) {
		p += cf_swap_from_be32(*(uint32_t*)p) + 4;
	}
	return p;
}

uint8_t*
as_command_ignore_bins(uint8_t* p, uint32_t n_bins)
{
	for (uint32_t i = 0; i < n_bins; i++) {
		p += cf_swap_from_be32(*(uint32_t*)p) + 4;
	}
	return p;
}

uint8_t*
as_command_parse_key(uint8_t* p, uint32_t n_fields, as_key* key, uint64_t* bval)
{
	uint32_t len;
	uint32_t size;
	
	for (uint32_t i = 0; i < n_fields; i++) {
		len = cf_swap_from_be32(*(uint32_t*)p) - 1;
		p += 4;
		
		switch (*p++) {
			case AS_FIELD_DIGEST:
				size = (len < AS_DIGEST_VALUE_SIZE) ? len : AS_DIGEST_VALUE_SIZE;
				key->digest.init = true;
				memcpy(key->digest.value, p, size);
				break;
				
			case AS_FIELD_NAMESPACE:
				size = (len < (AS_NAMESPACE_MAX_SIZE-1)) ? len : (AS_NAMESPACE_MAX_SIZE-1);
				memcpy(key->ns, p, size);
				key->ns[size] = 0;
				break;
				
			case AS_FIELD_SETNAME:
				size = (len < (AS_SET_MAX_SIZE-1)) ? len : (AS_SET_MAX_SIZE-1);
				memcpy(key->set, p, size);
				key->set[size] = 0;
				break;
				
			case AS_FIELD_KEY:
				len--;
				uint8_t type = *p++;
				
				switch (type) {
					case AS_BYTES_INTEGER: {
						int64_t value;
						if (as_command_bytes_to_int(p, len, &value) == 0) {
							as_integer_init((as_integer*)&key->value, value);
							key->valuep = &key->value;
						}
						break;
					}
					case AS_BYTES_DOUBLE: {
						double value = cf_swap_from_big_float64(*(double*)p);
						as_double_init((as_double*)&key->value, value);
						key->valuep = &key->value;
						break;
					}
					case AS_BYTES_STRING: {
						char* value = cf_malloc(len+1);
						memcpy(value, p, len);
						value[len] = 0;
						as_string_init_wlen((as_string*)&key->value, value, len, true);
						key->valuep = &key->value;
						break;
					}
					case AS_BYTES_BLOB: {
						void* value = cf_malloc(len);
						memcpy(value, p, len);
						as_bytes_init_wrap((as_bytes*)&key->value, (uint8_t*)value, len, true);
						key->valuep = &key->value;
						break;
					}
					default: {
						as_log_error("Invalid key type: %d", type);
						break;
					}
				}
				break;

			case AS_FIELD_BVAL_ARRAY:
				*bval = cf_swap_from_le64(*(uint64_t*)p);
				break;
		}
		p += len;
	}
	return p;
}

static void
as_command_parse_value(uint8_t* p, uint8_t type, uint32_t value_size, as_val** value)
{
	// Allocate values on heap.
	switch (type) {
		case AS_BYTES_UNDEF: {
			*value = (as_val*)&as_nil;
			break;
		}
		case AS_BYTES_BOOL: {
			bool v = *p;
			*value = (as_val*)as_boolean_new(v);
			break;
		}
		case AS_BYTES_INTEGER: {
			int64_t v = 0;
			as_command_bytes_to_int(p, value_size, &v);
			*value = (as_val*)as_integer_new(v);
			break;
		}
		case AS_BYTES_DOUBLE: {
			double v = cf_swap_from_big_float64(*(double*)p);
			*value = (as_val*)as_double_new(v);
			break;
		}
		case AS_BYTES_STRING: {
			char* v = cf_malloc(value_size + 1);
			memcpy(v, p, value_size);
			v[value_size] = 0;
			*value = (as_val*)as_string_new_wlen(v, value_size, true);
			break;
		}
		case AS_BYTES_GEOJSON: {
			uint8_t * ptr = p;

			// skip flags
			ptr++;

			// ncells
			uint16_t ncells = cf_swap_from_be16(* (uint16_t *) ptr);
			ptr += sizeof(uint16_t);

			// skip any cells
			ptr += sizeof(uint64_t) * ncells;

			// Use the json bytes.
			size_t jsonsz = value_size - 1 - 2 - (ncells * sizeof(uint64_t));
			char* v = cf_malloc(jsonsz + 1);
			memcpy(v, ptr, jsonsz);
			v[jsonsz] = 0;
			*value = (as_val*) as_geojson_new_wlen(v, jsonsz, true);
			break;
		}
		case AS_BYTES_LIST:
		case AS_BYTES_MAP: {
			as_buffer buffer;
			buffer.data = p;
			buffer.size = value_size;
			
			as_serializer ser;
			as_msgpack_init(&ser);
			as_serializer_deserialize(&ser, &buffer, value);
			as_serializer_destroy(&ser);
			break;
		}
		case AS_BYTES_HLL: {
			void* v = cf_malloc(value_size);
			memcpy(v, p, value_size);
			as_bytes* b = as_bytes_new_wrap(v, value_size, true);
			b->type = AS_BYTES_HLL;
			*value = (as_val*)b;
			break;
		}
		case AS_BYTES_VECTOR: {
			void* v = cf_malloc(value_size);
			memcpy(v, p, value_size);
			as_bytes* b = as_bytes_new_wrap(v, value_size, true);
			b->type = AS_BYTES_VECTOR;
			*value = (as_val*)b;
			break;
		}
		default: {
			void* v = cf_malloc(value_size);
			memcpy(v, p, value_size);
			*value = (as_val*)as_bytes_new_wrap(v, value_size, true);
			break;
		}
	}
}

as_status
as_command_parse_success_failure_bins(uint8_t** pp, as_error* err, as_msg* msg, as_val** value)
{
	uint8_t* p = *pp;
	as_bin_name name;
	
	for (uint32_t i = 0; i < msg->n_ops; i++) {
		uint32_t op_size = cf_swap_from_be32(*(uint32_t*)p);
		p += 5;
		uint8_t type = *p;
		p += 2;
		
		uint8_t name_size = *p++;
		uint8_t name_len = (name_size <= AS_BIN_NAME_MAX_LEN)? name_size : AS_BIN_NAME_MAX_LEN;
		memcpy(name, p, name_len);
		name[name_len] = 0;
		p += name_size;
		
		uint32_t value_size = (op_size - (name_size + 4));

		// If strcmp() was used and gcc -O3 option is enabled, valgrind reports
		// a "Conditional jump or move depends on uninitialised value(s)" on the name.
		// The compiler optimized the bin name string comparison below into a word sized load
		// that reads past the null terminator.
		//
		// Fix by comparing the length and using memcmp().
		if (name_len == 7 && memcmp(name, "SUCCESS", name_len) == 0) {
			if (value) {
				as_command_parse_value(p, type, value_size, value);
			}
			*pp = p + value_size;
			return AEROSPIKE_OK;
		}
		
		if (name_len == 7 && memcmp(name, "FAILURE", name_len) == 0) {
			as_val* val = 0;
			as_command_parse_value(p, type, value_size, &val);
			
			if (val == 0) {
				as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "Received null FAILURE bin.");
			}
			else if (val->type == AS_STRING) {
				as_error_set_message(err, AEROSPIKE_ERR_CLIENT, ((as_string*)val)->value);
			}
			else {
				as_error_update(err, AEROSPIKE_ERR_CLIENT, "Expected string for FAILURE bin. Received %d", val->type);
			}
			as_val_destroy(val);
			return err->code;
		}
		p += value_size;
	}
	return as_error_set_message(err, AEROSPIKE_ERR_CLIENT, "Failed to find SUCCESS or FAILURE bin.");
}

static as_status
as_command_parse_udf_error(as_error* err, as_node* node, as_status status, as_val* val)
{
	if (val && val->type == AS_STRING) {
		char* begin = ((as_string*)val)->value;
		char* p = strrchr(begin, ':');
		
		if (p) {
			p = strrchr(++p, ':');
			
			if (p) {
				int code = atoi(++p);
				
				if (code > 0) {
					return as_error_set_udf(err, node, code, begin);
				}
			}
		}
		return as_error_set_udf(err, node, status, begin);
	}
	return as_error_set_node(err, node, status);
}

as_status
as_command_parse_udf_failure(
	uint8_t* p, as_error* err, as_node* node, as_msg* msg, as_status status
	)
{
	as_bin_name name;

	for (uint32_t i = 0; i < msg->n_ops; i++) {
		uint32_t op_size = cf_swap_from_be32(*(uint32_t*)p);
		p += 5;
		uint8_t type = *p;
		p += 2;
		
		uint8_t name_size = *p++;
		uint8_t name_len = (name_size <= AS_BIN_NAME_MAX_LEN)? name_size : AS_BIN_NAME_MAX_LEN;
		memcpy(name, p, name_len);
		name[name_len] = 0;
		p += name_size;
		
		uint32_t value_size = (op_size - (name_size + 4));

		// If strcmp() was used and gcc -O3 option is enabled, valgrind reports
		// a "Conditional jump or move depends on uninitialised value(s)" on the name.
		// The compiler optimized the bin name string comparison below into a word sized load
		// that reads past the null terminator.
		//
		// Fix by comparing the length and using memcmp().
		if (name_len == 7 && memcmp(name, "FAILURE", name_len) == 0) {
			as_val* val = 0;
			as_command_parse_value(p, type, value_size, &val);
			status = as_command_parse_udf_error(err, node, status, val);
			as_val_destroy(val);
			return status;
		}
		p += value_size;
	}
	return as_error_set_node(err, node, status);
}

static as_status
abort_record_memory(as_error* err, as_record* rec, size_t size)
{
	// Bin values prior to failure will be destroyed later when entire record is destroyed.
	return as_error_update(err, AEROSPIKE_ERR_CLIENT, "malloc failure: %zu", size);
}

as_status
as_command_parse_bins(uint8_t** pp, as_error* err, as_record* rec, uint32_t n_bins, bool deserialize)
{
	uint8_t* p = *pp;
	as_bin* bin = rec->bins.entries;

	// Reset size in case we are reusing a record.
	rec->bins.size = 0;

	// Parse bins
	for (uint32_t i = 0; i < n_bins; i++, bin++) {
		uint32_t op_size = cf_swap_from_be32(*(uint32_t*)p);
		p += 5;
		uint8_t type = *p;
		p += 2;
		
		uint8_t name_size = *p++;
		uint8_t name_len = (name_size <= AS_BIN_NAME_MAX_LEN)? name_size : AS_BIN_NAME_MAX_LEN;
		memcpy(bin->name, p, name_len);
		bin->name[name_len] = 0;
		p += name_size;
		
		uint32_t value_size = (op_size - (name_size + 4));
		
		switch (type) {
			case AS_BYTES_UNDEF: {
				bin->valuep = (as_bin_value*)&as_nil;
				break;
			}
			case AS_BYTES_BOOL: {
				bool value = *p;
				as_boolean_init((as_boolean*)&bin->value, value);
				bin->valuep = &bin->value;
				break;
			}
			case AS_BYTES_INTEGER: {
				int64_t value;
				if (as_command_bytes_to_int(p, value_size, &value) == 0) {
					as_integer_init((as_integer*)&bin->value, value);
					bin->valuep = &bin->value;
				}
				break;
			}
			case AS_BYTES_DOUBLE: {
				double value = cf_swap_from_big_float64(*(double*)p);
				as_double_init((as_double*)&bin->value, value);
				bin->valuep = &bin->value;
				break;
			}
			case AS_BYTES_STRING: {
				char* value = cf_malloc(value_size + 1);

				if (! value) {
					return abort_record_memory(err, rec, value_size + 1);
				}
				memcpy(value, p, value_size);
				value[value_size] = 0;
				as_string_init_wlen((as_string*)&bin->value, (char*)value, value_size, true);
				bin->valuep = &bin->value;
				break;
			}
			case AS_BYTES_GEOJSON: {
				uint8_t * ptr = p;

				// skip flags
				ptr++;

				// ncells
				uint16_t ncells = cf_swap_from_be16(* (uint16_t *) ptr);
				ptr += sizeof(uint16_t);

				// skip any cells
				ptr += sizeof(uint64_t) * ncells;

				// Use the json bytes.
				size_t jsonsz = value_size - 1 - 2 - (ncells * sizeof(uint64_t));
				char* v = cf_malloc(jsonsz + 1);

				if (! v) {
					return abort_record_memory(err, rec, jsonsz + 1);
				}
				memcpy(v, ptr, jsonsz);
				v[jsonsz] = 0;
				as_geojson_init_wlen((as_geojson*)&bin->value,
									 (char*)v, jsonsz, true);
				bin->valuep = &bin->value;
				break;
			}
			case AS_BYTES_LIST:
			case AS_BYTES_MAP: {
				if (deserialize) {
					as_val* value = 0;
					
					as_buffer buffer;
					buffer.data = p;
					buffer.size = value_size;
					
					as_serializer ser;
					as_msgpack_init(&ser);
					int rv = as_serializer_deserialize(&ser, &buffer, &value);
					as_serializer_destroy(&ser);

					if (rv != 0) {
						return as_error_update(err, AEROSPIKE_ERR_CLIENT, "deserialize error: %d", rv);
					}
					bin->valuep = (as_bin_value*)value;
				}
				else {
					void* value = cf_malloc(value_size);

					if (! value) {
						return abort_record_memory(err, rec, value_size);
					}
					memcpy(value, p, value_size);
					as_bytes_init_wrap((as_bytes*)&bin->value, value, value_size, true);
					bin->value.bytes.type = (as_bytes_type)type;
					bin->valuep = &bin->value;
				}
				break;
			}
			default: {
				void* value = cf_malloc(value_size);

				if (! value) {
					return abort_record_memory(err, rec, value_size);
				}
				memcpy(value, p, value_size);
				as_bytes_init_wrap((as_bytes*)&bin->value, value, value_size, true);
				bin->value.bytes.type = (as_bytes_type)type;
				bin->valuep = &bin->value;
				break;
			}
		}
		rec->bins.size++;
		p += value_size;
	}
	*pp = p;
	return AEROSPIKE_OK;
}

as_status
as_command_parse_result(as_error* err, as_command* cmd, as_node* node, uint8_t* buf, size_t size)
{
	as_command_parse_result_data* data = cmd->udata;
	as_msg* msg = (as_msg*)buf;
	as_status status = as_msg_parse(err, msg, size);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	uint8_t* p = buf + sizeof(as_msg);
	status = as_command_parse_fields(&p, err, node, msg, cmd->policy->txn, cmd->key, cmd->flags == 0);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	status = msg->result_code;

	switch (status) {
		case AEROSPIKE_OK: {
			if (data->record) {
				as_record* rec = *data->record;
				bool free_on_error;
				
				if (rec) {
					// Must destroy existing record bin values before populating new bin values.
					as_bin* bin = rec->bins.entries;
					for (uint16_t i = 0; i < rec->bins.size; i++, bin++) {
						as_val_destroy((as_val*)bin->valuep);
						bin->valuep = NULL;
					}

					if (msg->n_ops > rec->bins.capacity) {
						if (rec->bins._free) {
							cf_free(rec->bins.entries);
						}
						rec->bins.capacity = msg->n_ops;
						rec->bins.size = 0;
						rec->bins.entries = cf_malloc(sizeof(as_bin) * msg->n_ops);
						rec->bins._free = true;
					}
					free_on_error = false;
				}
				else {
					rec = as_record_new(msg->n_ops);
					*data->record = rec;
					free_on_error = true;
				}
				rec->gen = msg->generation;
				rec->ttl = cf_server_void_time_to_ttl(msg->record_ttl);

				status = as_command_parse_bins(&p, err, rec, msg->n_ops, data->deserialize);

				if (status != AEROSPIKE_OK && free_on_error) {
					as_record_destroy(rec);
				}
			}
			break;
		}

		case AEROSPIKE_ERR_UDF: {
			status = as_command_parse_udf_failure(p, err, node, msg, status);
			break;
		}

		default:
			as_error_set_node(err, node, status);
			break;
	}
	return status;
}

as_status
as_command_parse_success_failure(
	as_error* err, as_command* cmd, as_node* node, uint8_t* buf, size_t size
	)
{
	as_val** val = cmd->udata;
	as_msg* msg = (as_msg*)buf;
	as_status status = as_msg_parse(err, msg, size);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	uint8_t* p = buf + sizeof(as_msg);
	status = as_command_parse_fields(&p, err, node, msg, cmd->policy->txn, cmd->key, cmd->flags == 0);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	status = msg->result_code;

	switch (status) {
		case AEROSPIKE_OK: {
			status = as_command_parse_success_failure_bins(&p, err, msg, val);
			
			if (status != AEROSPIKE_OK) {
				if (val) {
					*val = 0;
				}
			}
			break;
		}
			
		case AEROSPIKE_ERR_UDF: {
			status = as_command_parse_udf_failure(p, err, node, msg, status);
			if (val) {
				*val = 0;
			}
			break;
		}

		default:
			as_error_set_node(err, node, status);
			if (val) {
				*val = 0;
			}
			break;
	}
	return status;
}

as_status
as_command_parse_deadline(as_error* err, as_command* cmd, as_node* node, uint8_t* buf, size_t size)
{
	as_txn* txn = cmd->udata;
	as_msg* msg = (as_msg*)buf;
	as_status status = as_msg_parse(err, msg, size);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	uint8_t* p = buf + sizeof(as_msg);

	status = as_command_parse_fields_deadline(&p, err, msg, txn);

	if (status != AEROSPIKE_OK) {
		return status;
	}

	status = msg->result_code;

	if (status != AEROSPIKE_OK) {
		return as_error_update(err, status, "%s %s", as_node_get_address_string(node),
			as_error_string(status));
	}

	return AEROSPIKE_OK;
}

as_status
as_command_parse_fields_deadline(uint8_t** pp, as_error* err, as_msg* msg, as_txn* txn)
{
	uint8_t* p = *pp;
	uint32_t len;
	uint8_t type;

	for (uint32_t i = 0; i < msg->n_fields; i++) {
		len = cf_swap_from_be32(*(uint32_t*)p) - 1;
		p += 4;
		type = *p++;

		if (type == AS_FIELD_TXN_DEADLINE) {
			if (len == 4) {
				txn->deadline = cf_swap_from_le32(*(uint32_t*)p);
			}
			else {
				return as_error_update(err, AEROSPIKE_ERR_CLIENT, "Transaction deadline field has invalid size: %u", len);
			}
		}
		p += len;
	}

	*pp = p;
	return AEROSPIKE_OK;
}
