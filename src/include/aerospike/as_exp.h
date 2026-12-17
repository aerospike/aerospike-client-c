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

/**
 * @defgroup expression Expression Filters
 *
 * Expression filters are applied on each applicable server record.
 * Expression filters require server version >= 5.2.0.4.
 *
 * If the filter exists and evaluates to false in a single record command,
 * the command is ignored and AEROSPIKE_FILTERED_OUT is returned as an error code.
 *
 * If the filter exists and evaluates to false in a batch record row, AEROSPIKE_FILTERED_OUT
 * is returned as a status for that record row in the batch.
 *
 * If the filter exists and evaluates to false on a scan/query record, that record is not
 * returned.
 *
 * Expression filters can now be defined on all commands through the command policy
 * (as_policy_base contained in as_policy_read, as_policy_write, ...).
 *
 * Example:
 * @code
 * as_exp_build(filter,
 *   as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(10)));
 *
 * as_policy_read p;
 * as_policy_read_init(&p);
 * p.filter_exp = filter;
 * ...
 * as_exp_destroy(filter);
 * @endcode
 */

#include <aerospike/as_bit_operations.h>
#include <aerospike/as_cdt_internal.h>
#include <aerospike/as_hll_operations.h>
#include <aerospike/as_list_operations.h>
#include <aerospike/as_map_operations.h>
#include <aerospike/as_msgpack_ext.h>
#include <aerospike/as_nil.h>
#include <aerospike/as_std.h>
#include <aerospike/as_string_operations.h>

#ifdef __cplusplus
extern "C" {
#endif

//---------------------------------
// Types
//---------------------------------

typedef enum {
	_AS_EXP_CODE_UNKNOWN = 0,

	_AS_EXP_CODE_CMP_EQ = 1,
	_AS_EXP_CODE_CMP_NE = 2,
	_AS_EXP_CODE_CMP_GT = 3,
	_AS_EXP_CODE_CMP_GE = 4,
	_AS_EXP_CODE_CMP_LT = 5,
	_AS_EXP_CODE_CMP_LE = 6,

	_AS_EXP_CODE_CMP_REGEX = 7,
	_AS_EXP_CODE_CMP_GEO = 8,
	_AS_EXP_CODE_IN_LIST = 9,

	_AS_EXP_CODE_AND = 16,
	_AS_EXP_CODE_OR = 17,
	_AS_EXP_CODE_NOT = 18,
	_AS_EXP_CODE_EXCLUSIVE = 19,

	_AS_EXP_CODE_ADD = 20,
	_AS_EXP_CODE_SUB = 21,
	_AS_EXP_CODE_MUL = 22,
	_AS_EXP_CODE_DIV = 23,
	_AS_EXP_CODE_POW = 24,
	_AS_EXP_CODE_LOG = 25,
	_AS_EXP_CODE_MOD = 26,
	_AS_EXP_CODE_ABS = 27,
	_AS_EXP_CODE_FLOOR = 28,
	_AS_EXP_CODE_CEIL = 29,

	_AS_EXP_CODE_TO_INT = 30,
	_AS_EXP_CODE_TO_FLOAT = 31,

	_AS_EXP_CODE_INT_AND = 32,
	_AS_EXP_CODE_INT_OR = 33,
	_AS_EXP_CODE_INT_XOR = 34,
	_AS_EXP_CODE_INT_NOT = 35,
	_AS_EXP_CODE_INT_LSHIFT = 36,
	_AS_EXP_CODE_INT_RSHIFT = 37,
	_AS_EXP_CODE_INT_ARSHIFT = 38,
	_AS_EXP_CODE_INT_COUNT = 39,
	_AS_EXP_CODE_INT_LSCAN = 40,
	_AS_EXP_CODE_INT_RSCAN = 41,

	_AS_EXP_CODE_MIN = 50,
	_AS_EXP_CODE_MAX = 51,
	_AS_EXP_CODE_VECTOR_DIST = 52,

	_AS_EXP_CODE_DIGEST_MODULO = 64,
	_AS_EXP_CODE_DEVICE_SIZE = 65,
	_AS_EXP_CODE_LAST_UPDATE = 66,
	_AS_EXP_CODE_SINCE_UPDATE = 67,
	_AS_EXP_CODE_VOID_TIME = 68,
	_AS_EXP_CODE_TTL = 69,
	_AS_EXP_CODE_SET_NAME = 70,
	_AS_EXP_CODE_KEY_EXIST = 71,
	_AS_EXP_CODE_IS_TOMBSTONE = 72,
	_AS_EXP_CODE_MEMORY_SIZE = 73,
	_AS_EXP_CODE_RECORD_SIZE = 74,

	_AS_EXP_CODE_KEY = 80,
	_AS_EXP_CODE_BIN = 81,
	_AS_EXP_CODE_BIN_TYPE = 82,

	_AS_EXP_CODE_TO_STRING = 99,
	_AS_EXP_CODE_REMOVE_RESULT = 100,
	_AS_EXP_CODE_MAP_KEYS_IN = 101,
	_AS_EXP_CODE_MAP_VALUES_IN = 102,

	_AS_EXP_CODE_LOOPVAR = 122,

	_AS_EXP_CODE_COND = 123,
	_AS_EXP_CODE_VAR = 124,
	_AS_EXP_CODE_LET = 125,
	_AS_EXP_CODE_QUOTE = 126,
	_AS_EXP_CODE_CALL = 127,

	// Begin virtual ops, these do not go on the wire.
	_AS_EXP_CODE_AS_VAL,
	_AS_EXP_CODE_VAL_GEO,
	_AS_EXP_CODE_VAL_PK,
	_AS_EXP_CODE_VAL_INT,
	_AS_EXP_CODE_VAL_UINT,
	_AS_EXP_CODE_VAL_FLOAT,
	_AS_EXP_CODE_VAL_BOOL,
	_AS_EXP_CODE_VAL_STR,
	_AS_EXP_CODE_VAL_BYTES,
	_AS_EXP_CODE_VAL_RAWSTR,
	_AS_EXP_CODE_VAL_RTYPE,

	_AS_EXP_CODE_CALL_VOP_START,
	_AS_EXP_CODE_CDT_LIST_CRMOD,
	_AS_EXP_CODE_CDT_LIST_MOD,
	_AS_EXP_CODE_CDT_MAP_CRMOD,
	_AS_EXP_CODE_CDT_MAP_CR,
	_AS_EXP_CODE_CDT_MAP_MOD,
	_AS_EXP_CODE_MERGE,
	_AS_EXP_CODE_CTX,

	_AS_EXP_CODE_END_OF_VA_ARGS
} as_exp_ops;

typedef enum {
	_AS_EXP_SYS_CALL_CDT = 0,
	_AS_EXP_SYS_CALL_BITS = 1,
	_AS_EXP_SYS_CALL_HLL = 2,
	_AS_EXP_SYS_CALL_STRING = 3,

	_AS_EXP_SYS_FLAG_MODIFY_LOCAL = 0x40
} as_exp_call_system_type;

typedef enum {
	AS_EXP_TYPE_NIL = 0,
	AS_EXP_TYPE_BOOL = 1,
	AS_EXP_TYPE_INT = 2,
	AS_EXP_TYPE_STR = 3,
	AS_EXP_TYPE_LIST = 4,
	AS_EXP_TYPE_MAP = 5,
	AS_EXP_TYPE_BLOB = 6,
	AS_EXP_TYPE_FLOAT = 7,
	AS_EXP_TYPE_GEOJSON = 8,
	AS_EXP_TYPE_HLL = 9,
	AS_EXP_TYPE_VECTOR = 10,

	AS_EXP_TYPE_AUTO,
	AS_EXP_TYPE_ERROR
} as_exp_type;

typedef enum {
	AS_EXP_LOOPVAR_KEY = 0,
	AS_EXP_LOOPVAR_VALUE = 1,
	AS_EXP_LOOPVAR_INDEX = 2
} as_exp_loopvar_type;

typedef struct as_exp {
	uint32_t packed_sz;
	uint8_t packed[];
} as_exp;

typedef struct {
	as_exp_ops op;
	uint32_t count;
	uint32_t sz;
	int32_t prev_va_args;

	union {
		as_val* val;
		const char* str_val;
		uint8_t* bytes_val;
		int64_t int_val;
		uint64_t uint_val;
		double float_val;
		bool bool_val;

		as_cdt_ctx* ctx; // for CALL
		as_list_policy* list_pol; // for LIST_POL_*
		as_map_policy* map_pol;
		as_exp* expr;
	} v;
} as_exp_entry;

//---------------------------------
// Private Functions
//---------------------------------

AS_EXTERN as_exp* as_exp_compile(as_exp_entry* table, uint32_t n);
AS_EXTERN char* as_exp_compile_b64(as_exp* exp);
AS_EXTERN void as_exp_destroy_b64(char* b64);
AS_EXTERN uint8_t* as_exp_write(as_exp* exp, uint8_t* ptr);
AS_EXTERN uint8_t* as_exp_write_index(as_exp* exp, uint8_t* ptr);
AS_EXTERN int64_t as_exp_get_ctx_type(const as_cdt_ctx* ctx, as_exp_type default_type);
AS_EXTERN int64_t as_exp_get_list_type(as_exp_type default_type, as_list_return_type rtype, bool is_multi);
AS_EXTERN int64_t as_exp_get_map_type(as_exp_type type, as_map_return_type rtype, bool is_multi);

//---------------------------------
// Public Functions
//---------------------------------

/**
 * Encode expression to null-terminated base64 string.
 * Call as_exp_destroy_base64() when done with base64 string.
 *
 * @ingroup expression
 */
static inline char*
as_exp_to_base64(as_exp* exp)
{
	return as_exp_compile_b64(exp);
}

/**
 * Decode null-terminated base64 string to expression.
 * Call as_exp_destroy() when done with expression.
 *
 * @ingroup expression
 */
AS_EXTERN as_exp* as_exp_from_base64(const char* base64);

/**
 * Free expression bytes.
 *
 * @ingroup expression
 */
AS_EXTERN void as_exp_destroy(as_exp* exp);

/**
 * Free base64 string.
 *
 * @ingroup expression
 */
static inline void
as_exp_destroy_base64(char* base64)
{
	as_exp_destroy_b64(base64);
}

//---------------------------------
// Value Expressions
//---------------------------------

/**
 * Create an 'unknown' value. Used to intentionally fail an expression.
 * The failure can be ignored with AS_EXP_WRITE_EVAL_NO_FAIL or
 * AS_EXP_READ_NO_FAIL.
 * Requires server version 5.6.0+.
 *
 * @code
 * // If var("v") (bin("balance") - 100.0) is greater that or equal to 0.0 then
 * // return var("v") else fail operation.
 * as_exp_build(expression,
 *     as_exp_let(
 *         as_exp_def("v", as_exp_sub(
 *             as_exp_bin_float("balance"), as_exp_float(100.0))),
 *         as_exp_cond(
 *             as_exp_ge(as_exp_var("v"), as_exp_float(0)), as_exp_var("v"),
 *             as_exp_unknown())));
 * @endcode
 *
 * @return (unknown value)
 * @ingroup expression
 */
#define as_exp_unknown() {.op=_AS_EXP_CODE_UNKNOWN, .count=1}

/**
 * Create boolean value.
 *
 * @param __val			boolean value.
 * @ingroup expression
 */
#define as_exp_bool(__val) {.op=_AS_EXP_CODE_VAL_BOOL, .v.bool_val=__val}

/**
 * Create 64 bit signed integer value.
 *
 * @param __val			integer value.
 * @ingroup expression
 */
#define as_exp_int(__val) {.op=_AS_EXP_CODE_VAL_INT, .v.int_val=__val}

/**
 * Create 64 bit unsigned integer value.
 *
 * @param __val			unsigned integer value.
 * @ingroup expression
 */
#define as_exp_uint(__val) {.op=_AS_EXP_CODE_VAL_UINT, .v.uint_val=__val}

/**
 * Create 64 bit floating point value.
 *
 * @param __val			floating point value.
 * @ingroup expression
 */
#define as_exp_float(__val) {.op=_AS_EXP_CODE_VAL_FLOAT, .v.float_val=__val}

/**
 * Create string value.
 *
 * @param __val			string value.
 * @ingroup expression
 */
#define as_exp_str(__val) {.op=_AS_EXP_CODE_VAL_STR, .v.str_val=__val}

/**
 * Create byte array value.
 *
 * @param __val			byte array value.
 * @param __size		number of bytes.
 * @ingroup expression
 */
#define as_exp_bytes(__val, __size) {.op=_AS_EXP_CODE_VAL_BYTES, .sz=__size, .v.bytes_val=__val}

/**
 * Create geojson value.
 *
 * @param __val			geojson value.
 * @ingroup expression
 */
#define as_exp_geo(__val) {.op=_AS_EXP_CODE_VAL_GEO, .v.val=(as_val*)as_geojson_new(__val, false)}

/**
 * Create value from an as_val.
 *
 * @param __val			as_val value.
 * @ingroup expression
 */
#define as_exp_val(__val) {.op=_AS_EXP_CODE_AS_VAL, .v.val=(as_val*)(__val)}

/**
 * Create 'nil' value.
 * @ingroup expression
 */
#define as_exp_nil() as_exp_val(&as_nil)

/**
 * Create infinity value.
 * @ingroup expression
 */
#define as_exp_inf() as_exp_val(&as_cmp_inf)

/**
 * Create wildcard value.
 * @ingroup expression
 */
#define as_exp_wildcard() as_exp_val(&as_cmp_wildcard)

//---------------------------------
// Key Expressions
//---------------------------------

/**
 * Create expression that returns the key as an integer. Returns 'unknown' if
 * the key is not an integer.
 *
 * @code
 * // Integer record key >= 10000
 * as_exp_build(expression,
 *     as_exp_cmp_ge(as_exp_key_int(), as_exp_int(10000)));
 * @endcode
 *
 * @return (integer value) Integer value of the key if the key is an integer.
 * @ingroup expression
 */
#define as_exp_key_int() {.op=_AS_EXP_CODE_KEY, .count=2}, \
		as_exp_int(AS_EXP_TYPE_INT)

/**
 * Create expression that returns the key as an string. Returns 'unknown' if
 * the key is not a string.
 *
 * @code
 * // String record key == "aaa"
 * as_exp_build(expression,
 *     as_exp_cmp_eq(as_exp_key_str(), as_exp_str("aaa")));
 * @endcode
 *
 * @return (string value) String value of the key if the key is a string.
 * @ingroup expression
 */
#define as_exp_key_str() {.op=_AS_EXP_CODE_KEY, .count=2}, \
		as_exp_int(AS_EXP_TYPE_STR)

/**
 * Create expression that returns the key as an blob. Returns 'unknown' if
 * the key is not an blob.
 *
 * @code
 * // Blob record key <= { 0x65, 0x65 }
 * uint8_t val[] = {0x65, 0x65}
 * as_exp_build(expression,
 *     as_exp_cmp_le(as_exp_key_blob(), as_exp_bytes(val, sizeof(val))));
 * @endcode
 *
 * @return (blob value) Blob value of the key if the key is a blob.
 * @ingroup expression
 */
#define as_exp_key_blob() {.op=_AS_EXP_CODE_KEY, .count=2}, \
		as_exp_int(AS_EXP_TYPE_BLOB)

/**
 * Create expression that returns if the primary key is stored in the record meta
 * data as a boolean expression. This would occur when "as_policy_write.key" is
 * AS_POLICY_KEY_SEND on record write.
 *
 * @code
 * // Key exists in record meta data
 * as_exp_build(expression, as_exp_key_exists());
 * @endcode
 *
 * @return (boolean value) True if the record has a stored key, false otherwise.
 * @ingroup expression
 */
#define as_exp_key_exist() {.op=_AS_EXP_CODE_KEY_EXIST, .count=1}

//---------------------------------
// Bin Expressions
//---------------------------------

#define _AS_EXP_VAL_RAWSTR(__val) {.op=_AS_EXP_CODE_VAL_RAWSTR, .v.str_val=__val}

/**
 * Create expression that returns a bin as a boolean value. Returns 'unknown'
 * if the bin is not a boolean.
 *
 * @code
 * // Check if the value in bin "a" is true.
 * as_exp_build(expression, as_exp_bin_bool("a"));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (boolean bin)
 * @ingroup expression
 */
#define as_exp_bin_bool(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_BOOL), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns a bin as a signed integer. Returns 'unknown'
 * if the bin is not an integer.
 *
 * @code
 * // Integer bin "a" == 200
 * as_exp_build(expression,
 *     as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(200)));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (integer bin)
 * @ingroup expression
 */
#define as_exp_bin_int(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_INT), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns a bin as a float. Returns 'unknown' if the bin
 * is not an float.
 *
 * @code
 * // Float bin "a" >= 2.71
 * as_exp_build(expression,
 *     as_exp_cmp_ge(as_exp_bin_int("a"), as_exp_float(2.71)));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (float bin)
 * @ingroup expression
 */
#define as_exp_bin_float(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_FLOAT), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns a bin as a string. Returns 'unknown' if the
 * bin is not an string.
 *
 * @code
 * // String bin "a" == "b"
 * as_exp_build(expression,
 *     as_exp_cmp_eq(as_exp_bin_str("a"), as_exp_str("b")));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (string bin)
 * @ingroup expression
 */
#define as_exp_bin_str(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_STR), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns a bin as a blob. Returns 'unknown' if the bin
 * is not an blob.
 *
 * @code
 * // Integer bin "a" == { 0x65, 0x65 }
 * uint8_t val[] = {0x65, 0x65}
 * as_exp_build(expression,
 *     as_exp_cmp_eq(as_exp_bin_blob("a"), as_exp_bytes(val, sizeof(val))));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (blob bin)
 * @ingroup expression
 */
#define as_exp_bin_blob(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_BLOB), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns a bin as a geojson. Returns 'unknown' if the
 * bin is not geojson.
 *
 * @code
 * // GeoJSON bin "a" contained by GeoJSON bin "b"
 * as_exp_build(expression,
 *     as_exp_cmp_geo(as_exp_bin_geo("a"), as_exp_bin_geo("b")));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (geojson bin)
 * @ingroup expression
 */
#define as_exp_bin_geo(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_GEOJSON), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns a bin as a list. Returns 'unknown' if the bin
 * is not an list.
 *
 * @code
 * // List bin "a" contains at least one item == "abc"
 * as_exp_build(filter,
 *     as_exp_cmp_gt(
 *         as_exp_list_get_by_value(NULL, AS_LIST_RETURN_COUNT,
 *             as_exp_str("abc"), as_exp_bin_list("a")),
 *         as_exp_int(0)));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (list bin)
 * @ingroup expression
 */
#define as_exp_bin_list(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_LIST), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns a bin as a map. Returns 'unknown' if the bin
 * is not an map.
 *
 * @code
 * // Map bin "a" size > 7.
 * as_exp_build(expression,
 *     as_exp_cmp_gt(as_exp_map_size(NULL, as_exp_bin_map("a")),
 *     as_exp_int(7)));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (map bin)
 * @ingroup expression
 */
#define as_exp_bin_map(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_MAP), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns a bin as a HyperLogLog (hll). Returns
 * 'unknown' if the bin is not a HyperLogLog (hll).
 *
 * @code
 * // HLL bin "a" have an hll_count > 1000000
 * as_exp_build(expression,
 *     as_exp_cmp_gt(as_exp_hll_get_count(AS_BIN_HLL("a")),
 *          as_exp_int(1000000)));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (hll bin)
 * @ingroup expression
 */
#define as_exp_bin_hll(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_HLL), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns a vector bin for use with as_exp_vector_dist().
 * The vector is evaluated as an opaque blob containing its complete serialized
 * vector wire value.
 *
 * @code
 * // Cosine similarity between vector bin "v" and a query vector > 0.8
 * as_exp_build(expression,
 *     as_exp_cmp_gt(
 *         as_exp_vector_dist(AS_VECTOR_DISTANCE_COSINE_SIMILARITY, query, query_size,
 *             as_exp_bin_vector("v")),
 *         as_exp_float(0.8)));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (vector bin)
 * @ingroup expression
 */
#define as_exp_bin_vector(__bin_name) \
		{.op=_AS_EXP_CODE_BIN, .count=3}, \
		as_exp_int(AS_EXP_TYPE_VECTOR), \
		_AS_EXP_VAL_RAWSTR(__bin_name)

/**
 * Create expression that returns the distance between a stored vector bin and a
 * query vector as a 64 bit float, using the given distance metric. The query
 * vector must contain the complete serialized vector wire value (6-byte header
 * followed by little-endian elements). Its element type and dimension count
 * must match the stored vector. Incompatible vectors evaluate to NIL.
 *
 * @code
 * as_error err;
 * as_vector_value* q = as_vector_value_new_float32(&err, data, 128);
 * as_bytes qbytes;
 * as_vector_value_to_bytes(q, &qbytes);
 * as_exp_build(expression,
 *     as_exp_cmp_ge(
 *         as_exp_vector_dist(AS_VECTOR_DISTANCE_COSINE_SIMILARITY,
 *             as_bytes_get(&qbytes), as_bytes_size(&qbytes),
 *             as_exp_bin_vector("embedding")),
 *         as_exp_float(0.8)));
 * as_bytes_destroy(&qbytes);
 * @endcode
 *
 * @param __metric		Distance metric (as_vector_distance_metric), sent to the
 *						server as an integer. The server rejects any other value with
 *						AEROSPIKE_ERR_REQUEST_INVALID.
 * @param __query		Complete serialized query vector, including its header.
 * @param __query_size	Number of serialized query-vector bytes.
 * @param __bin			Vector bin expression, typically as_exp_bin_vector().
 * @return (float value)
 * @ingroup expression
 */
#define as_exp_vector_dist(__metric, __query, __query_size, __bin) \
		{.op=_AS_EXP_CODE_VECTOR_DIST, .count=4}, \
		as_exp_int(__metric), \
		as_exp_bytes((uint8_t*)(__query), __query_size), \
		__bin

/**
 * Create expression that returns if bin of specified name exists.
 *
 * @code
 * // Bin "a" exists in record.
 * as_exp_build(expression, as_exp_bin_exists("a"));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (boolean value) True if the bin exists, false otherwise.
 * @ingroup expression
 */
#define as_exp_bin_exists(__bin_name) \
		as_exp_cmp_ne(as_exp_bin_type(__bin_name), as_exp_int(AS_BYTES_UNDEF))

/**
 * Create expression that returns the type of a bin as a integer.
 *
 * @code
 * // bin "a" == type.string
 * as_exp_build(expression,
 *     as_exp_cmp_eq(as_exp_bin_type("a"), as_exp_int(AS_BYTES_STRING)));
 * @endcode
 *
 * @param __bin_name			Bin name.
 * @return (integer value) returns the bin_type as an as_bytes_type.
 * @ingroup expression
 */
#define as_exp_bin_type(__bin_name) \
		{.op=_AS_EXP_CODE_BIN_TYPE, .count=2}, \
		_AS_EXP_VAL_RAWSTR(__bin_name)

//---------------------------------
// Metadata Expressions
//---------------------------------

/**
 * Create expression that returns record set name string. This expression usually
 * evaluates quickly because record meta data is cached in memory.
 *
 * @code
 * // Record set name == "myset"
 * as_exp_build(expression,
 *     as_exp_cmp_eq(as_exp_set_name(), as_exp_str("myset")));
 * @endcode
 *
 * @return (string value) Name of the set this record belongs to.
 * @ingroup expression
 */
#define as_exp_set_name() {.op=_AS_EXP_CODE_SET_NAME, .count=1}

/**
 * Create expression that returns the record size. This expression usually evaluates
 * quickly because record meta data is cached in memory.
 *
 * Requires server version 7.0+. This expression replaces as_exp_device_size() and
 * as_exp_memory_size().
 *
 * @code
 * // Record size >= 100 KB
 * as_exp_build(expression,
 * 		as_exp_cmp_ge(as_exp_record_size(), as_exp_int(100 * 1024)));
 * @endcode
 *
 * @return (integer value) Uncompressed size of the record.
 * @ingroup expression
 */
#define as_exp_record_size() {.op=_AS_EXP_CODE_RECORD_SIZE, .count=1}

/**
 * Create expression that returns record size on disk. If server storage-engine is
 * memory, then zero is returned. This expression usually evaluates quickly
 * because record meta data is cached in memory.
 *
 * This expression should only be used for server versions less than 7.0. Use
 * `as_exp_record_size()` for server version 7.0+.
 *
 * @deprecated Use `as_exp_record_size()` instead.
 *
 * @code
 * // Record device size >= 100 KB
 * as_exp_build(expression,
 * 		as_exp_cmp_ge(as_exp_device_size(), as_exp_int(100 * 1024)));
 * @endcode
 *
 * @return (integer value) Uncompressed storage size of the record.
 * @ingroup expression
 */
#define as_exp_device_size() {.op=_AS_EXP_CODE_DEVICE_SIZE, .count=1}

/**
 * Create expression that returns record last update time expressed as 64 bit
 * integer nanoseconds since 1970-01-01 epoch.
 *
 * @code
 * // Record last update time >= 2020-01-15
 * as_exp_build(expression,
 * 		as_exp_cmp_ge(as_exp_last_update(), as_exp_uint(1577836800)));
 * @endcode
 *
 * @return (integer value) When the record was last updated.
 * @ingroup expression
 */
#define as_exp_last_update() {.op=_AS_EXP_CODE_LAST_UPDATE, .count=1}

/**
 * Create expression that returns milliseconds since the record was last updated.
 * This expression usually evaluates quickly because record meta data is cached
 * in memory.
 *
 * @code
 * // Record last updated more than 2 hours ago
 * as_exp_build(expression,
 *     as_exp_cmp_gt(as_exp_since_update(),
 *         as_exp_int(2 * 60 * 60 * 1000)))
 * @endcode
 *
 * @return (integer value) Number of milliseconds since last updated.
 * @ingroup expression
 */
#define as_exp_since_update() {.op=_AS_EXP_CODE_SINCE_UPDATE, .count=1}

/**
 * Create expression that returns record expiration time expressed as 64 bit
 * integer nanoseconds since 1970-01-01 epoch.
 *
 * @code
 * // Record expires on 2021-01-01
 * as_exp_build(expression,
 *     as_exp_and(
 *         as_exp_cmp_ge(as_exp_void_time(), as_exp_int(1609459200)),
 *         as_exp_cmp_lt(as_exp_void_time(), as_exp_int(1609545600))));
 * @endcode
 *
 * @return (integer value) Expiration time in nanoseconds since 1970-01-01.
 * @ingroup expression
 */
#define as_exp_void_time() {.op=_AS_EXP_CODE_VOID_TIME, .count=1}

/**
 * Create expression that returns record expiration time (time to live) in integer
 * seconds.
 *
 * @code
 * // Record expires in less than 1 hour
 * as_exp_build(expression,
 *     as_exp_cmp_lt(as_exp_ttl(), as_exp_int(60 * 60)));
 * @endcode
 *
 * @return (integer value) Number of seconds till the record will expire,
 *                         returns -1 if the record never expires.
 * @ingroup expression
 */
#define as_exp_ttl() {.op=_AS_EXP_CODE_TTL, .count=1}

/**
 * Create expression that returns if record has been deleted and is still in
 * tombstone state. This expression usually evaluates quickly because record
 * meta data is cached in memory.
 *
 * This expression works for XDR filters and when used from a write request within
 * as_operations_exp_write() or as_operations_exp_read(). This expression does not
 * work with normal filtering of records because the tombstone record will be filtered
 * out before this expression is evaluated.
 *
 * @code
 * // Deleted records that are in tombstone state.
 * as_exp_build(expression, as_exp_is_tombstone());
 * @endcode
 *
 * @return (boolean value) True if the record is a tombstone, false otherwise.
 * @ingroup expression
 */
#define as_exp_is_tombstone() {.op=_AS_EXP_CODE_IS_TOMBSTONE, .count=1}

/**
 * Create expression that returns record size in memory when either the
 * storage-engine is memory or data-in-memory is true, otherwise returns 0.
 * This expression usually evaluates quickly because record meta data is cached
 * in memory.
 *
 * Requires server version between 5.3 inclusive and 7.0 exclusive.
 * Use `as_exp_record_size()` for server version 7.0+.
 *
 * @deprecated Use `as_exp_record_size()` instead.
 *
 * @code
 * // Record memory size >= 100 KB
 * as_exp_build(expression,
 * 		as_exp_cmp_ge(as_exp_memory_size(), as_exp_int(100 * 1024)));
 * @endcode
 *
 * @return (integer value) memory size of the record.
 * @ingroup expression
 */
#define as_exp_memory_size() {.op=_AS_EXP_CODE_MEMORY_SIZE, .count=1}

/**
 * Create expression that returns record digest modulo as integer.
 *
 * @code
 * // Records that have digest(key) % 3 == 1
 * as_exp_build(expression,
 * 		as_exp_cmp_eq(as_exp_digest_modulo(3), as_exp_int(1)));
 * @endcode
 *
 * @param __mod			Divisor used to divide the digest to get a remainder.
 * @return (integer value) Value in range 0 and mod (exclusive)..
 * @ingroup expression
 */
#define as_exp_digest_modulo(__mod) \
		{.op=_AS_EXP_CODE_DIGEST_MODULO, .count=2}, \
		as_exp_int(__mod)

//---------------------------------
// Comparison Expressions
//---------------------------------

/**
 * Create equals (==) expression.
 *
 * @code
 * // Integer bin "a" == 11.
 * as_exp_build(expression, as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(11)));
 * @endcode
 *
 * @param __left			left expression in comparison.
 * @param __right			right expression in comparison.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_cmp_eq(__left, __right) \
		{.op=_AS_EXP_CODE_CMP_EQ, .count=3}, __left, __right

/**
 * Create not equal (!=) expression.
 *
 * @code
 * // Integer bin "a" != 13.
 * as_exp_build(expression, as_exp_cmp_ne(as_exp_bin_int("a"), as_exp_int(13)));

 * @endcode
 *
 * @param __left			left expression in comparison.
 * @param __right			right expression in comparison.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_cmp_ne(__left, __right) \
		{.op=_AS_EXP_CODE_CMP_NE, .count=3}, __left, __right

/**
 * Create a greater than (>) expression.
 *
 * @code
 * // Integer bin "a" > 8.
 * as_exp_build(expression, as_exp_cmp_gt(as_exp_bin_int("a"), as_exp_int(8)));
 * @endcode
 *
 * @param __left			left expression in comparison.
 * @param __right			right expression in comparison.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_cmp_gt(__left, __right) \
		{.op=_AS_EXP_CODE_CMP_GT, .count=3}, __left, __right

/**
 * Create a greater than or equals (>=) expression.
 *
 * @code
 * // Integer bin "a" >= 88.
 * as_exp_build(expression, as_exp_cmp_ge(as_exp_bin_int("a"), as_exp_int(88)));
 * @endcode
 *
 * @param __left			left expression in comparison.
 * @param __right			right expression in comparison.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_cmp_ge(__left, __right) \
		{.op=_AS_EXP_CODE_CMP_GE, .count=3}, __left, __right

/**
 * Create a less than (<) expression.
 *
 * @code
 * // Integer bin "a" < 1000.
 * as_exp_build(expression, as_exp_cmp_lt(as_exp_bin_int("a"), as_exp_int(1000)));
 * @endcode
 *
 * @param __left			left expression in comparison.
 * @param __right			right expression in comparison.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_cmp_lt(__left, __right) \
		{.op=_AS_EXP_CODE_CMP_LT, .count=3}, __left, __right

/**
 * Create a less than or equals (<=) expression.
 *
 * @code
 * // Integer bin "a" <= 1.
 * as_exp_build(expression, as_exp_cmp_le(as_exp_bin_int("a"), as_exp_int(1)));
 * @endcode
 *
 * @param __left			left expression in comparison.
 * @param __right			right expression in comparison.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_cmp_le(__left, __right) \
		{.op=_AS_EXP_CODE_CMP_LE, .count=3}, __left, __right

/**
 * True if the value of @a __left is contained in @a __list (by value).
 *
 * @a __left may be any expression. @a __list must be an @c as_list (for example
 * @c as_arraylist). The list is serialized when the expression is compiled; the
 * caller retains ownership of @a __list and should destroy it after @c as_exp_build.
 *
 * @code
 * as_arraylist* lst = as_arraylist_new(3, 3);
 * as_arraylist_append_str(lst, "red");
 * as_arraylist_append_str(lst, "blue");
 * as_arraylist_append_str(lst, "green");
 *
 * as_exp_build(e1, as_exp_in_list(as_exp_bin_str("color"), as_exp_val((as_val*)lst));
 * as_exp_build(e2, as_exp_in_list(as_exp_bin_str("color"), as_exp_bin_list("palette"));
 *
 * as_arraylist_destroy(lst);
 * @endcode
 *
 * @param __left	Value expression to test for membership.
 * @param __list	Expression that evaluates to a list of values to search.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_in_list(__left, __list) \
		{.op=_AS_EXP_CODE_IN_LIST, .count=3}, __left, __list

/**
 * Return a list of keys from a map-valued subexpression.
 *
 * @a __map must evaluate to a map, for example @c as_exp_bin_map("name") for a
 * map bin, or @c as_exp_val((as_val*)m) for a literal @c as_map / @c as_orderedmap.
 * Literal maps are serialized at compile time; the caller retains ownership and
 * should destroy them after @c as_exp_build.
 *
 * @code
 * as_orderedmap m;
 * as_orderedmap_init(&m, 2);
 * as_orderedmap_set(&m, (as_val*)as_string_new((char*)"k", false),
 *     (as_val*)as_integer_new(1));
 * as_exp_build(e, as_exp_map_keys_in(as_exp_val((as_val*)&m)));
 * as_exp_destroy(e);
 * as_orderedmap_destroy(&m);
 * @endcode
 *
 * Note that this macro is also available under an older, deprecated name:
 * @c as_exp_map_keys.
 *
 * @param __map	Map-valued expression (e.g. bin or constant).
 * @return (list value)
 * @ingroup expression
 */
#define as_exp_map_keys_in(__map) \
		{.op=_AS_EXP_CODE_MAP_KEYS_IN, .count=2}, __map

// Retain compatibility with 7.4.0 release.
// Defined with the same body as as_exp_map_keys_in (not a forward) so that
// operands which expand to comma-separated as_exp_entry initializers work.
#define as_exp_map_keys(__map) \
		{.op=_AS_EXP_CODE_MAP_KEYS_IN, .count=2}, __map

/**
 * Return a list of values from a map-valued subexpression.
 *
 * @a __map must evaluate to a map; see @ref as_exp_map_keys_in for operand forms.
 *
 * Note that this macro is also available under an older, deprecated name:
 * @c as_exp_map_values.
 *
 * @param __map	Map-valued expression (e.g. bin or constant).
 * @return (list value)
 * @ingroup expression
 */
#define as_exp_map_values_in(__map) \
		{.op=_AS_EXP_CODE_MAP_VALUES_IN, .count=2}, __map

// Retain compatibility with 7.4.0 release.
// Defined with the same body as as_exp_map_values_in (not a forward) so that
// operands which expand to comma-separated as_exp_entry initializers work.
#define as_exp_map_values(__map) \
		{.op=_AS_EXP_CODE_MAP_VALUES_IN, .count=2}, __map

/**
 * Create expression that performs a regex match on a string bin or value
 * expression.
 * @deprecated Use as_exp_string_regex_compare() instead. This legacy expression
 * uses POSIX regex and is not Unicode/DBCS-aware; the string-package equivalent
 * uses ICU regex.
 *
 * @code
 * // Select string bin "a" that starts with "prefix" and ends with "suffix".
 * // Ignore case and do not match newline.
 * as_exp_build(expression,
 *     as_exp_cmp_regex(REG_ICASE | REG_NEWLINE, as_exp_str("prefix.*suffix"), as_exp_bin_str("a")));
 * @endcode
 *
 * @param __options			POSIX regex flags defined in regex.h.
 * @param __regex_str		POSIX regex string.
 * @param __cmp_str			String expression to compare against.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_cmp_regex(__options, __regex_str, __cmp_str) \
		{.op=_AS_EXP_CODE_CMP_REGEX, .count=4}, \
		as_exp_int(__options), _AS_EXP_VAL_RAWSTR(__regex_str), \
		__cmp_str

/**
 * Create a point within region or region contains point expression.
 *
 * @code
 * // Geo bin "point" is within geo bin "region".
 * as_exp_build(expression,
 *     as_exp_cmp_geo(as_exp_bin_geo("point"), as_exp_bin_geo("region")));
 * @endcode
 *
 * @param __left			left expression in comparison.
 * @param __right			right expression in comparison.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_cmp_geo(__left, __right) \
		{.op=_AS_EXP_CODE_CMP_GEO, .count=3}, __left, __right

//---------------------------------
// Logical Expressions
//---------------------------------

/**
 * Create "not" (!) operator expression.
 *
 * @code
 * // ! (a == 0 || a == 10)
 * as_exp_build(expression,
 *     as_exp_not(as_exp_or(
 *         as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(0)),
 *         as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(10)))));
  * @endcode
 *
 * @param __expr			Boolean expression to negate.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_not(__expr) {.op=_AS_EXP_CODE_NOT, .count=2}, __expr

/**
 * Create "and" (&&) operator that applies to a variable number of expressions.
 *
 * @code
 * // (a > 5 || a == 0) && b < 3
 * as_exp_build(expression,
 *     as_exp_and(
 *         as_exp_or(
 *             as_exp_cmp_gt(as_exp_bin_int("a"), as_exp_int(5)),
 *             as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(0)))
 *         as_exp_cmp_lt(as_exp_bin_int("b"), as_exp_int(3))));
 * @endcode
 *
 * @param ...			Variable number of boolean expressions.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_and(...) {.op=_AS_EXP_CODE_AND}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create "or" (||) operator that applies to a variable number of expressions.
 *
 * @code
 * // a == 0 || b == 0
 * as_exp_build(expression,
 *     as_exp_or(
 *         as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(0)),
 *         as_exp_cmp_eq(as_exp_bin_int("b"), as_exp_int(0))));
 * @endcode
 *
 * @param ...			Variable number of boolean expressions.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_or(...) {.op=_AS_EXP_CODE_OR}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create expression that returns true if only one of the expressions are true.
 * Requires server version 5.6.0+.
 *
 * @code
 * // exclusive(a == 0, b == 0)
 * as_exp_build(expression,
 *     as_exp_exclusive(
 *         as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(0)),
 *         as_exp_cmp_eq(as_exp_bin_int("b"), as_exp_int(0))));
 * @endcode
 *
 * @param ...			Variable number of boolean expressions.
 * @return (boolean value)
 * @ingroup expression
 */
#define as_exp_exclusive(...) {.op=_AS_EXP_CODE_EXCLUSIVE}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

//---------------------------------
// Arithmetic Expressions
//---------------------------------

/**
 * Create "add" (+) operator that applies to a variable number of expressions.
 * Return the sum of all arguments.
 * All arguments must be the same type (integer or float).
 * Requires server version 5.6.0+.
 *
 * @code
 * // a + b + c == 10
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_add(as_exp_bin_int("a"), as_exp_bin_int("b"), as_exp_bin_int("c")),
 *         as_exp_int(10)));
 * @endcode
 *
 * @param ...			Variable number of integer or float expressions.
 * @return (integer or float value)
 * @ingroup expression
 */
#define as_exp_add(...) {.op=_AS_EXP_CODE_ADD}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create "subtract" (-) operator that applies to a variable number of expressions.
 * If only one argument is provided, return the negation of that argument.
 * Otherwise, return the sum of the 2nd to Nth argument subtracted from the 1st
 * argument. All arguments must resolve to the same type (integer or float).
 * Requires server version 5.6.0+.
 *
 * @code
 * // a - b - c > 10
 * as_exp_build(expression,
 *     as_exp_cmp_gt(
 *         as_exp_sub(as_exp_bin_int("a"), as_exp_bin_int("b"), as_exp_bin_int("c")),
 *         as_exp_int(10)));
 * @endcode
 *
 * @param ...			Variable number of integer or float expressions.
 * @return (integer or float value)
 * @ingroup expression
 */
#define as_exp_sub(...) {.op=_AS_EXP_CODE_SUB}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create "multiply" (*) operator that applies to a variable number of expressions.
 * Return the product of all arguments. If only one argument is supplied, return
 * that argument. All arguments must resolve to the same type (integer or float).
 * Requires server version 5.6.0+.
 *
 * @code
 * // a * b * c < 100
 * as_exp_build(expression,
 *     as_exp_cmp_lt(
 *         as_exp_mul(as_exp_bin_int("a"), as_exp_bin_int("b"), as_exp_bin_int("c")),
 *         as_exp_int(100)));
 * @endcode
 *
 * @param ...			Variable number of integer or float expressions.
 * @return (integer or float value)
 * @ingroup expression
 */
#define as_exp_mul(...) {.op=_AS_EXP_CODE_MUL}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create "divide" (/) operator that applies to a variable number of expressions.
 * If there is only one argument, returns the reciprocal for that argument.
 * Otherwise, return the first argument divided by the product of the rest.
 * All arguments must resolve to the same type (integer or float).
 * Requires server version 5.6.0+.
 *
 * @code
 * // a / b / c == 1
 * as_exp_build(expression,
 *     as_exp_cmp_gt(
 *         as_exp_div(as_exp_bin_int("a"), as_exp_bin_int("b"), as_exp_bin_int("c")),
 *         as_exp_int(1)));
 * @endcode
 *
 * @param ...			Variable number of integer or float expressions.
 * @return (integer or float value)
 * @ingroup expression
 */
#define as_exp_div(...) {.op=_AS_EXP_CODE_DIV}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create "pow" operator that raises a "base" to the "exponent" power.
 * All arguments must resolve to floats.
 * Requires server version 5.6.0+.
 *
 * @code
 * // pow(a, 2.0) == 4.0
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_pow(as_exp_bin_float("a"), as_exp_float(2.0)),
 *         as_exp_float(4.0)));
 * @endcode
 *
 * @param __base		Base value.
 * @param __exponent	Exponent value.
 * @return (float value)
 * @ingroup expression
 */
#define as_exp_pow(__base, __exponent) \
		{.op=_AS_EXP_CODE_POW, .count=3}, __base, __exponent

/**
 * Create "log" operator for logarithm of "num" with base "base".
 * All arguments must resolve to floats.
 * Requires server version 5.6.0+.
 *
 * @code
 * // log(a, 2) == 4.0
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_log(as_exp_bin_float("a"), as_exp_float(2.0)),
 *         as_exp_float(4.0)));
 * @endcode
 *
 * @param __num			Number.
 * @param __base		Base value.
 * @return (float value)
 * @ingroup expression
 */
#define as_exp_log(__num, __base) \
		{.op=_AS_EXP_CODE_LOG, .count=3}, __num, __base

/**
 * Create "modulo" (%) operator that determines the remainder of "numerator"
 * divided by "denominator". All arguments must resolve to integers.
 * Requires server version 5.6.0+.
 *
 * @code
 * // a % 10 == 0
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_mod(as_exp_bin_int("a"), as_exp_int(10)),
 *         as_exp_int(0)));
 * @endcode
 *
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_mod(__numerator, __denominator) \
		{.op=_AS_EXP_CODE_MOD, .count=3}, __numerator, __denominator

/**
 * Create operator that returns absolute value of a number.
 * All arguments must resolve to integer or float.
 * Requires server version 5.6.0+.
 *
 * @code
 * // abs(a) == 1
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_abs(as_exp_bin_int("a")),
 *         as_exp_int(1)));
 * @endcode
 *
 * @return (number value)
 * @ingroup expression
 */
#define as_exp_abs(__value) \
		{.op=_AS_EXP_CODE_ABS, .count=2}, __value

/**
 * Create expression that rounds a floating point number down to the closest integer value.
 * Requires server version 5.6.0+.
 *
 * @code
 * // floor(2.95) == 2.0
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_floor(as_exp_float(2.95)),
 *         as_exp_float(2.0)));
 * @endcode
 *
 * @param __num			Floating point value to round down.
 * @return (float-value)
 * @ingroup expression
 */
#define as_exp_floor(__num) \
		{.op=_AS_EXP_CODE_FLOOR, .count=2}, __num

/**
 * Create expression that rounds a floating point number up to the closest integer value.
 * Requires server version 5.6.0+.
 *
 * @code
 * // ceil(2.15) == 3.0
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_ceil(as_exp_float(2.15)),
 *         as_exp_float(3.0)));
 * @endcode
 *
 * @param __num			Floating point value to round up.
 * @return (integer-value)
 * @ingroup expression
 */
#define as_exp_ceil(__num) \
	{.op=_AS_EXP_CODE_CEIL, .count=2}, __num

/**
 * Create expression that converts a float to an integer.
 * Requires server version 5.6.0+.
 *
 * @code
 * // int(2.5) == 2
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_to_int(as_exp_float(2.5)),
 *         as_exp_int(2)));
 * @endcode
 *
 * @param __num			Integer to convert to a float
 * @return (float-value)
 * @ingroup expression
 */
#define as_exp_to_int(__num) \
	{.op=_AS_EXP_CODE_TO_INT, .count=2}, __num

/**
 * Create expression that converts an integer to a float.
 * Requires server version 5.6.0+.
 *
 * @code
 * // float(2) == 2.0
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_to_float(as_exp_int(2)),
 *         as_exp_int(2.0)));
 * @endcode
 *
 * @param __num			Integer to convert to a float
 * @return (float-value)
 * @ingroup expression
 */
#define as_exp_to_float(__num) \
	{.op=_AS_EXP_CODE_TO_FLOAT, .count=2}, __num

/**
 * Create integer "and" (&) operator that is applied to two or more integers.
 * All arguments must resolve to integers.
 * Requires server version 5.6.0+.
 *
 * @code
 * // a & 0xff == 0x11
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_int_and(as_exp_bin_int("a"), as_exp_int(0xff)),
 *         as_exp_int(0x11)));
 * @endcode
 *
 * @param ...			Variable number of integer expressions.
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_and(...) {.op=_AS_EXP_CODE_INT_AND}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create integer "or" (|) operator that is applied to two or more integers.
 * All arguments must resolve to integers.
 * Requires server version 5.6.0+.
 *
 * @code
 * // a | 0x10 != 0
 * as_exp_build(expression,
 *     as_exp_cmp_ne(
 *         as_exp_int_or(as_exp_bin_int("a"), as_exp_int(0x10)),
 *         as_exp_int(0)));
 * @endcode
 *
 * @param ...			Variable number of integer expressions.
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_or(...) {.op=_AS_EXP_CODE_INT_OR}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create integer "xor" (^) operator that is applied to two or more integers.
 * All arguments must resolve to integers.
 * Requires server version 5.6.0+.
 *
 * @code
 * // a ^ b == 16
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_int_xor(as_exp_bin_int("a"), as_exp_bin_int("b")),
 *         as_exp_int(16)));
 * @endcode
 *
 * @param ...			Variable number of integer expressions.
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_xor(...) {.op=_AS_EXP_CODE_INT_XOR}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create integer "not" (~) operator.
 * Requires server version 5.6.0+.
 *
 * @code
 * // ~a == 7
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_int_not(as_exp_bin_int("a")),
 *         as_exp_int(7)));
 * @endcode
 *
 * @param __expr		Integer expression.
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_not(__expr) {.op=_AS_EXP_CODE_INT_NOT, .count=2}, \
		__expr

/**
 * Create integer "left shift" (<<) operator.
 * Requires server version 5.6.0+.
 *
 * @code
 * // a << 8 > 0xff
 * as_exp_build(expression,
 *     as_exp_cmp_gt(
 *         as_exp_int_lshift(as_exp_bin_int("a"), as_exp_int(8)),
 *         as_exp_int(0xff)));
 * @endcode
 *
 * @param __value		Integer expression.
 * @param __shift		Number of bits to shift by.
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_lshift(__value, __shift) \
		{.op=_AS_EXP_CODE_INT_LSHIFT, .count=3}, __value, __shift

/**
 * Create integer "logical right shift" (>>>) operator.
 * Requires server version 5.6.0+.
 *
 * @code
 * // a >>> 8 > 0xff
 * as_exp_build(expression,
 *     as_exp_cmp_gt(
 *         as_exp_int_rshift(as_exp_bin_int("a"), as_exp_int(8)),
 *         as_exp_int(0xff)));
 * @endcode
 *
 * @param __value		Integer expression.
 * @param __shift		Number of bits to shift by.
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_rshift(__value, __shift) \
		{.op=_AS_EXP_CODE_INT_RSHIFT, .count=3}, __value, __shift

/**
 * Create integer "arithmetic right shift" (>>) operator.
 * Requires server version 5.6.0+.
 *
 * @code
 * // a >> 8 > 0xff
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_int_arshift(as_exp_bin_int("a"), as_exp_int(8)),
 *         as_exp_int(0xff)));
 * @endcode
 *
 * @param __value		Integer expression.
 * @param __shift		Number of bits to shift by.
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_arshift(__value, __shift) \
		{.op=_AS_EXP_CODE_INT_ARSHIFT, .count=3}, __value, __shift

/**
 * Create expression that returns count of integer bits that are set to 1.
 * Requires server version 5.6.0+.
 *
 * @code
 * // count(a) == 4
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_int_count(as_exp_bin_int("a")),
 *         as_exp_int(4)));
 * @endcode
 *
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_count(__expr) \
		{.op=_AS_EXP_CODE_INT_COUNT, .count=2}, __expr

/**
 * Create expression that scans integer bits from left (most significant bit) to
 * right (least significant bit), looking for a search bit value. When the
 * search value is found, the index of that bit (where the most significant bit is
 * index 0) is returned. If "search" is true, the scan will search for the bit
 * value 1. If "search" is false it will search for bit value 0.
 * Requires server version 5.6.0+.
 *
 * @code
 * // lscan(a, true) == 4
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_int_lscan(as_exp_bin_int("a"), as_exp_bool(true)),
 *         as_exp_int(4)));
 * @endcode
 *
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_lscan(__value, __search) \
		{.op=_AS_EXP_CODE_INT_LSCAN, .count=3}, __value, __search

/**
 * Create expression that scans integer bits from right (least significant bit) to
 * left (most significant bit), looking for a search bit value. When the
 * search value is found, the index of that bit (where the most significant bit is
 * index 0) is returned. If "search" is true, the scan will search for the bit
 * value 1. If "search" is false it will search for bit value 0.
 * Requires server version 5.6.0+.
 *
 * @code
 * // rscan(a, true) == 4
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_int_rscan(as_exp_bin_int("a"), as_exp_bool(true)),
 *         as_exp_int(4)));
 * @endcode
 *
 * @return (integer value)
 * @ingroup expression
 */
#define as_exp_int_rscan(__value, __search) \
		{.op=_AS_EXP_CODE_INT_RSCAN, .count=3}, __value, __search

/**
 * Create expression that returns the minimum value in a variable number of expressions.
 * All arguments must be the same type (integer or float).
 * Requires server version 5.6.0+.
 *
 * @code
 * // min(a, b, c) > 0
 * as_exp_build(expression,
 *     as_exp_cmp_gt(
 *         as_exp_min(as_exp_bin_int("a"), as_exp_bin_int("b"), as_exp_bin_int("c")),
 *         as_exp_int(0)));
 * @endcode
 *
 * @param ...			Variable number of integer or float expressions.
 * @return (integer or float value)
 * @ingroup expression
 */
#define as_exp_min(...) {.op=_AS_EXP_CODE_MIN}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Create expression that returns the maximum value in a variable number of expressions.
 * All arguments must be the same type (integer or float).
 * Requires server version 5.6.0+.
 *
 * @code
 * // max(a, b, c) > 100
 * as_exp_build(expression,
 *     as_exp_cmp_eq(
 *         as_exp_max(as_exp_bin_int("a"), as_exp_bin_int("b"), as_exp_bin_int("c")),
 *         as_exp_int(100)));
 * @endcode
 *
 * @param ...			Variable number of integer or float expressions.
 * @return (integer or float value)
 * @ingroup expression
 */
#define as_exp_max(...) {.op=_AS_EXP_CODE_MAX}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

//--------------------------------------
// Flow Control and Variable Expressions
//--------------------------------------

/**
 * Conditionally select an action expression from a variable number of expression pairs
 * followed by a default action expression. Every action expression must return the same type.
 * The only exception is as_exp_unknown() which can be mixed with other types.
 *
 * Requires server version 5.6.0+.
 *
 * @code
 * Args Format: bool exp1, action exp1, bool exp2, action exp2, ..., action-default
 *
 * // Apply operator based on type and test if greater than 100
 * as_exp_build(expression,
 *     as_exp_cmp_gt(
 *         as_exp_cond(
 *             as_exp_eq(as_exp_bin_int("type"), as_exp_int(0)),
 *                 as_exp_add(as_exp_bin_int("val1"), as_exp_bin_int("val2")),
 *             as_exp_eq(as_exp_bin_int("type"), as_exp_int(1)),
 *                 as_exp_sub(as_exp_bin_int("val1"), as_exp_bin_int("val2")),
 *             as_exp_eq(as_exp_bin_int("type"), as_exp_int(2)),
 *                 as_exp_mul(as_exp_bin_int("val1"), as_exp_bin_int("val2")),
 *             as_exp_int(-1)),
 *         as_exp_int(100)));
 * @endcode
 *
 * @return first action expression where bool expression is true or action-default.
 * @ingroup expression
 */
#define as_exp_cond(...) {.op=_AS_EXP_CODE_COND}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Define variables and expressions in scope.
 * Requires server version 5.6.0+.
 *
 * @code
 * // 5 < a < 10
 * as_exp_build(expression,
 *     as_exp_let(as_exp_def("x", as_exp_bin_int("a")),
 *         as_exp_and(
 *             as_exp_lt(as_exp_int(5), as_exp_var("x")),
 *             as_exp_lt(as_exp_var("x"), as_exp_int(10)))));
 * @endcode
 *
 * @param ...			Variable number of as_exp_def followed by a scoped
 *  expression.
 * @return result of scoped expression.
 * @ingroup expression
 */
#define as_exp_let(...) \
		{.op=_AS_EXP_CODE_LET}, __VA_ARGS__, \
		{.op=_AS_EXP_CODE_END_OF_VA_ARGS}

/**
 * Assign variable to an expression that can be accessed later.
 * Requires server version 5.6.0+.
 *
 * @code
 * // 5 < a < 10
 * as_exp_build(expression,
 *     as_exp_let(as_exp_def("x", as_exp_bin_int("a")),
 *         as_exp_and(
 *             as_exp_lt(as_exp_int(5), as_exp_var("x")),
 *             as_exp_lt(as_exp_var("x"), as_exp_int(10)))));
 * @endcode
 *
 * @param __var_name		Variable name.
 * @param __expr			The variable is set to the result of __expr.
 * @return A variable name expression pair.
 * @ingroup expression
 */
#define as_exp_def(__var_name, __expr) \
		_AS_EXP_VAL_RAWSTR(__var_name), __expr

/**
 * Retrieve expression value from a variable.
 * Requires server version 5.6.0+.
 *
 * @code
 * // 5 < a < 10
 * as_exp_build(expression,
 *     as_exp_let(as_exp_def("x", as_exp_bin_int("a")),
 *         as_exp_and(
 *             as_exp_lt(as_exp_int(5), as_exp_var("x")),
 *             as_exp_lt(as_exp_var("x"), as_exp_int(10)))));
 * @endcode
 *
 * @param __var_name		Variable name.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_var(__var_name) \
		{.op=_AS_EXP_CODE_VAR, .count=2}, _AS_EXP_VAL_RAWSTR(__var_name)

/**
 * @private
 * Internal macro for making new loopvar variants easier.
 *
 * @param __var_id  Variable ID.
 * @param __kind    The suffix of the return type; if you write BOOL, then
 *                  the return type will be AS_EXP_TYPE_BOOL.
 * @ingroup expression
 */
#define _as_exp_loopvar_make(__var_id, __kind) \
		{.op=_AS_EXP_CODE_LOOPVAR, .count=3}, \
		as_exp_int(AS_EXP_TYPE_##__kind), \
		as_exp_int(__var_id)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_map(__var_id) \
		_as_exp_loopvar_make(__var_id, MAP)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_list(__var_id) \
		_as_exp_loopvar_make(__var_id, LIST)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_str(__var_id) \
		_as_exp_loopvar_make(__var_id, STR)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_int(__var_id) \
		_as_exp_loopvar_make(__var_id, INT)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_float(__var_id) \
		_as_exp_loopvar_make(__var_id, FLOAT)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_blob(__var_id) \
		_as_exp_loopvar_make(__var_id, BLOB)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_bool(__var_id) \
		_as_exp_loopvar_make(__var_id, BOOL)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_nil(__var_id) \
		_as_exp_loopvar_make(__var_id, NIL)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_geojson(__var_id) \
		_as_exp_loopvar_make(__var_id, GEOJSON)

/**
 * Retrieve expression value from a path expression loop variable.
 * @param __var_id		Variable id.
 * @return value stored in variable.
 * @ingroup expression
 */
#define as_exp_loopvar_hll(__var_id) \
		_as_exp_loopvar_make(__var_id, HLL)

/**
 * Return a remove_result object to indicate entry deletion for cdt_apply.
 * @return the remove_result value.
 * @ingroup expression
 */
#define as_exp_remove_result() {.op=_AS_EXP_CODE_REMOVE_RESULT, .count=1}

/**
 * Return a remove_result object to indicate entry deletion for cdt_apply.
 * This name is deprecated; please use as_exp_remove_result() going forward.
 *
 * @return the remove_result value.
 * @ingroup expression
 * @see as_exp_remove_result()
 */
#define as_exp_result_remove() as_exp_remove_result()

//---------------------------------
// List Modify Expressions
//---------------------------------

#define _AS_EXP_VAL_RTYPE(__val) {.op=_AS_EXP_CODE_VAL_RTYPE, .v.int_val=__val}

#define _AS_EXP_LIST_MOD(__ctx, __pol, __op, __param, __extra_param) \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(as_exp_get_ctx_type(__ctx, AS_EXP_TYPE_LIST)), \
		as_exp_int(_AS_EXP_SYS_CALL_CDT | _AS_EXP_SYS_FLAG_MODIFY_LOCAL), \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + __param + ((uintptr_t)(__pol) == (uintptr_t)NULL ? 0 : __extra_param), .v.ctx=__ctx}, \
		as_exp_int(__op)

/**
 * Create expression that appends value to end of list.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __pol			Optional list write policy (as_list_policy).
 * @param __val			Value expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_append(__ctx, __pol, __val, __bin) \
		_AS_EXP_LIST_MOD(__ctx, __pol, AS_CDT_OP_LIST_APPEND, 1, 2), \
		__val, \
		{.op=_AS_EXP_CODE_CDT_LIST_CRMOD, .v.list_pol = __pol}, \
		__bin

/**
 * Create expression that appends list items to end of list.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __pol			Optional list write policy (as_list_policy).
 * @param __val			List items expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_append_items(__ctx, __pol, __val, __bin) \
		_AS_EXP_LIST_MOD(__ctx, __pol, AS_CDT_OP_LIST_APPEND_ITEMS, 1, 2), \
		__val, \
		{.op=_AS_EXP_CODE_CDT_LIST_CRMOD, .v.list_pol = __pol}, \
		__bin

/**
 * Create expression that inserts value to specified index of list.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __pol			Optional list write policy (as_list_policy).
 * @param __idx			Index integer expression.
 * @param __val			Value expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_insert(__ctx, __pol, __idx, __val, __bin) \
		_AS_EXP_LIST_MOD(__ctx, __pol, AS_CDT_OP_LIST_INSERT, 2, 1), \
		__idx, __val, \
		{.op=_AS_EXP_CODE_CDT_LIST_MOD, .v.list_pol = __pol}, \
		__bin

/**
 * Create expression that inserts each input list item starting at specified index of list.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __pol			Optional list write policy (as_list_policy).
 * @param __idx			Index integer expression.
 * @param __val			List items expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_insert_items(__ctx, __pol, __idx, __val, __bin) \
		_AS_EXP_LIST_MOD(__ctx, __pol, AS_CDT_OP_LIST_INSERT_ITEMS, 2, 1), \
		__idx, __val, \
		{.op=_AS_EXP_CODE_CDT_LIST_MOD, .v.list_pol = __pol}, \
		__bin

/**
 * Create expression that increments list[index] by value.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __pol			Optional list write policy (as_list_policy).
 * @param __idx			Index integer expression.
 * @param __val			Value expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_increment(__ctx, __pol, __idx, __val, __bin) \
		_AS_EXP_LIST_MOD(__ctx, __pol, AS_CDT_OP_LIST_INCREMENT, 2, 2), \
		__idx, __val, \
		{.op=_AS_EXP_CODE_CDT_LIST_CRMOD, .v.list_pol = __pol}, \
		__bin

/**
 * Create expression that sets item value at specified index in list.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __pol			Optional list write policy (as_list_policy).
 * @param __idx			Index integer expression.
 * @param __val			Value expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_set(__ctx, __pol, __idx, __val, __bin) \
		_AS_EXP_LIST_MOD(__ctx, __pol, AS_CDT_OP_LIST_SET, 2, 1), \
		__idx, __val, \
		{.op=_AS_EXP_CODE_CDT_LIST_MOD, .v.list_pol = __pol}, \
		__bin

/**
 * Create expression that removes all items in list.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_clear(__ctx, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_CLEAR, 0, 0), \
		__bin

/**
 * Create expression that sorts list.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __order		Sort flags (as_list_sort_flags): AS_LIST_SORT_DEFAULT,
 *						AS_LIST_SORT_DESCENDING or AS_LIST_SORT_DROP_DUPLICATES.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_sort(__ctx, __order, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_SORT, 1, 0), \
		as_exp_int(__order), \
		__bin

/**
 * Create expression that removes list items identified by value.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_LIST_RETURN_NONE or AS_LIST_RETURN_INVERTED.
 * @param __val			Value expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_value(__ctx, __rtype, __val, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_ALL_BY_VALUE, 2, 0), \
		as_exp_int(__rtype), \
		__val, \
		__bin

/**
 * Create expression that removes list items identified by values.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_LIST_RETURN_NONE or AS_LIST_RETURN_INVERTED.
 * @param __values		Values list expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_value_list(__ctx, __rtype, __values, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_VALUE_LIST, 2, 0), \
		as_exp_int(__rtype), \
		__values, \
		__bin

/**
 * Create expression that removes list items identified by value range
 * (begin inclusive, end exclusive). If begin is nil, the range is less than end.
 * If end is infinity, the range is greater than equal to begin.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_LIST_RETURN_NONE or AS_LIST_RETURN_INVERTED.
 * @param __begin		Begin value expression.
 * @param __end			End value expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_value_range(__ctx, __rtype, __begin, __end, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_VALUE_INTERVAL, 3, 0), \
		as_exp_int(__rtype), \
		__begin, __end, \
		__bin

/**
 * Create expression that removes list items nearest to value and greater by relative rank.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_LIST_RETURN_NONE or AS_LIST_RETURN_INVERTED.
 * @param __val			Value expression.
 * @param __rank		Rank integer expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_rel_rank_range_to_end(__ctx, __rtype, __val, __rank, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_VALUE_REL_RANK_RANGE, 3, 0), \
		as_exp_int(__rtype), \
		__val, __rank, \
		__bin

/**
 * Create expression that removes list items nearest to value and greater by relative rank with a
 * count limit.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_LIST_RETURN_NONE or AS_LIST_RETURN_INVERTED.
 * @param __val			Value expression.
 * @param __rank		Rank integer expression.
 * @param __count		Count integer expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_rel_rank_range(__ctx, __rtype, __val, __rank, __count, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_VALUE_REL_RANK_RANGE, 4, 0), \
		as_exp_int(__rtype), \
		__val, __rank, __count, \
		__bin

/**
 * Create expression that removes list item identified by index.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __idx			Index integer expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_index(__ctx, __idx, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_INDEX, 2, 0), \
		as_exp_int(AS_LIST_RETURN_NONE), \
		__idx, \
		__bin

/**
 * Create expression that removes list items starting at specified index to the end of list.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_LIST_RETURN_NONE or AS_LIST_RETURN_INVERTED.
 * @param __idx			Index integer expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_index_range_to_end(__ctx, __rtype, __idx, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_INDEX_RANGE, 2, 0), \
		as_exp_int(__rtype), \
		__idx, \
		__bin

/**
 * Create expression that removes "count" list items starting at specified index.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_LIST_RETURN_NONE or AS_LIST_RETURN_INVERTED.
 * @param __idx			Index integer expression.
 * @param __count		Count integer expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_index_range(__ctx, __rtype, __idx, __count, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_INDEX_RANGE, 3, 0), \
		as_exp_int(__rtype), \
		__idx, __count, \
		__bin

/**
 * Create expression that removes list item identified by rank.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rank		Rank integer expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_rank(__ctx, __rank, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_RANK, 2, 0), \
		as_exp_int(AS_LIST_RETURN_NONE), \
		__rank, \
		__bin

/**
 * Create expression that removes list items starting at specified rank to the last ranked item.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_LIST_RETURN_NONE or AS_LIST_RETURN_INVERTED.
 * @param __rank		Rank integer expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_rank_range_to_end(__ctx, __rtype, __rank, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_RANK_RANGE, 2, 0), \
		as_exp_int(__rtype), \
		__rank, \
		__bin

/**
 * Create expression that removes "count" list items starting at specified rank.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_LIST_RETURN_NONE or AS_LIST_RETURN_INVERTED.
 * @param __rank		Rank integer expression.
 * @param __count		Count integer expression.
 * @param __bin			List bin or list value expression.
 * @return (list expression)
 * @ingroup expression
 */
#define as_exp_list_remove_by_rank_range(__ctx, __rtype, __rank, __count, __bin) \
		_AS_EXP_LIST_MOD(__ctx, NULL, AS_CDT_OP_LIST_REMOVE_BY_RANK_RANGE, 3, 0), \
		as_exp_int(__rtype), \
		__rank, __count, \
		__bin

//---------------------------------
// List Read Expressions
//---------------------------------

#define _AS_EXP_CDT_LIST_READ(__type, __rtype, __is_multi) \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(as_exp_get_list_type(__type, __rtype, __is_multi)), \
		as_exp_int(_AS_EXP_SYS_CALL_CDT)

#define _AS_EXP_LIST_START(__ctx, __op, __param) \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + __param, .v.ctx=__ctx}, \
		as_exp_int(__op)

#define _AS_EXP_CDT_LIST_READ_STR \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(AS_EXP_TYPE_STR), \
		as_exp_int(_AS_EXP_SYS_CALL_CDT)

/**
 * Create expression that returns list size.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __bin			List bin or list value expression.
 * @return (integer expression)
 * @ingroup expression
 */
#define as_exp_list_size(__ctx, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, AS_LIST_RETURN_COUNT, false), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_SIZE, 0), \
		__bin

/**
 * Create expression that concatenates the string items of a list and returns the
 * result as a single string, with no separator between items. Every item must be
 * a string. An empty list yields an empty string.
 * Requires server version 8.2.0 or later.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __bin			List bin or list value expression.
 * @return (string expression)
 * @ingroup expression
 */
#define as_exp_list_join(__ctx, __bin) \
		_AS_EXP_CDT_LIST_READ_STR, \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_STRING_LIST_JOIN, 0), \
		__bin

/**
 * Create expression that concatenates the string items of a list, placing
 * __separator between consecutive items, and returns the result as a single
 * string. Every item must be a string. An empty list yields an empty string,
 * and a single-item list yields that item with no separator applied.
 * Requires server version 8.2.0 or later.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __separator	Separator string expression.
 * @param __bin			List bin or list value expression.
 * @return (string expression)
 * @ingroup expression
 */
#define as_exp_list_join_separator(__ctx, __separator, __bin) \
		_AS_EXP_CDT_LIST_READ_STR, \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_STRING_LIST_JOIN, 1), \
		as_exp_str(__separator), \
		__bin

/**
 * Create expression that selects list items identified by value and returns selected
 * data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __val			Value expression.
 * @param __bin			List bin or list value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_value(__ctx, __rtype, __val, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_ALL_BY_VALUE, 2), \
		as_exp_int(__rtype), \
		__val, \
		__bin

/**
 * Create expression that selects list items identified by value range and returns selected
 * data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __begin		Begin value expression.
 * @param __end			End value expression.
 * @param __bin			List bin or list value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_value_range(__ctx, __rtype, __begin, __end, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_VALUE_INTERVAL, 3), \
		as_exp_int(__rtype), \
		__begin, __end, \
		__bin

/**
 * Create expression that selects list items identified by values and returns selected
 * data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __val			Values list expression.
 * @param __bin			List bin or list value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_value_list(__ctx, __rtype, __val, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_VALUE_LIST, 2), \
		as_exp_int(__rtype), \
		__val, \
		__bin

/**
 * Create expression that selects list items nearest to value and greater by relative rank
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __val			Values list expression.
 * @param __rank		Rank integer expression.
 * @param __bin			List bin or list value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_rel_rank_range_to_end(__ctx, __rtype, __val, __rank, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_VALUE_REL_RANK_RANGE, 3), \
		as_exp_int(__rtype), \
		__val, __rank, \
		__bin

/**
 * Create expression that selects list items nearest to value and greater by relative rank with a
 * count limit and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __val			Values list expression.
 * @param __rank		Rank integer expression.
 * @param __count		Count integer expression.
 * @param __bin			List bin or list value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_rel_rank_range(__ctx, __rtype, __val, __rank, __count, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_VALUE_REL_RANK_RANGE, 4), \
		as_exp_int(__rtype), \
		__val, __rank, __count, \
		__bin

/**
 * Create expression that selects list item identified by index
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __vtype		Value type (as_exp_type).
 * @param __idx			Index integer expression.
 * @param __bin			List bin or list value expression.
 * @return (vtype expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_index(__ctx, __rtype, __vtype, __idx, __bin) \
		_AS_EXP_CDT_LIST_READ(__vtype, __rtype, false), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_INDEX, 2), \
		as_exp_int(__rtype), \
		__idx, \
		__bin

/**
 * Create expression that selects list items starting at specified index to the end of list
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __idx			Index integer expression.
 * @param __bin			List bin or list value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_index_range_to_end(__ctx, __rtype, __idx, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_INDEX_RANGE, 2), \
		as_exp_int(__rtype), \
		__idx, \
		__bin

/**
 * Create expression that selects "count" list items starting at specified index
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __idx			Index integer expression.
 * @param __count		Count integer expression.
 * @param __bin			List bin or list value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_index_range(__ctx, __rtype, __idx, __count, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_INDEX_RANGE, 3), \
		as_exp_int(__rtype), \
		__idx, __count, \
		__bin

/**
 * Create expression that selects list item identified by rank
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __vtype		Value type (as_exp_type).
 * @param __rank		Rank integer expression.
 * @param __bin			List bin or list value expression.
 * @return (vtype expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_rank(__ctx, __rtype, __vtype, __rank, __bin) \
		_AS_EXP_CDT_LIST_READ(__vtype, __rtype, false), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_RANK, 2), \
		as_exp_int(__rtype), \
		__rank, \
		__bin

/**
 * Create expression that selects list items starting at specified rank to the last ranked item
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __rank		Rank integer expression.
 * @param __bin			List bin or list value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_rank_range_to_end(__ctx, __rtype, __rank, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_RANK_RANGE, 2), \
		as_exp_int(__rtype), \
		__rank, \
		__bin

/**
 * Create expression that selects "count" list items starting at specified rank
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_list_return_type).
 * @param __rank		Rank integer expression.
 * @param __count		Count integer expression.
 * @param __bin			List bin or list value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_list_get_by_rank_range(__ctx, __rtype, __rank, __count, __bin) \
		_AS_EXP_CDT_LIST_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_LIST_START(__ctx, AS_CDT_OP_LIST_GET_BY_RANK_RANGE, 3), \
		as_exp_int(__rtype), \
		__rank, __count, \
		__bin

//---------------------------------
// Map Modify Expressions
//---------------------------------

#define _AS_EXP_MAP_MOD(__ctx, __pol, __op, __param, __extra_param) \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(as_exp_get_ctx_type(__ctx, AS_EXP_TYPE_MAP)), \
		as_exp_int(_AS_EXP_SYS_CALL_CDT | _AS_EXP_SYS_FLAG_MODIFY_LOCAL), \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + __param + ((uintptr_t)(__pol) == (uintptr_t)NULL ? 0 : __extra_param), .v.ctx=__ctx}, \
		as_exp_int(__op)

/**
 * Create expression that writes key/val item to map bin.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __pol			Optional map write policy (as_map_policy).
 * @param __key			Key expression.
 * @param __val			Value expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_put(__ctx, __pol, __key, __val, __bin) \
		_AS_EXP_MAP_MOD(__ctx, __pol, AS_CDT_OP_MAP_PUT, 2, 2), \
		__key, __val, \
		{.op=_AS_EXP_CODE_CDT_MAP_CRMOD, .v.map_pol = __pol}, \
		__bin

/**
 * Create expression that writes each map item to map bin.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __pol			Optional map write policy (as_map_policy).
 * @param __map			Source map expression.
 * @param __bin			Target map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_put_items(__ctx, __pol, __map, __bin) \
		_AS_EXP_MAP_MOD(__ctx, __pol, AS_CDT_OP_MAP_PUT_ITEMS, 1, 2), \
		__map, \
		{.op=_AS_EXP_CODE_CDT_MAP_CRMOD, .v.map_pol = __pol}, \
		__bin

/**
 * Create expression that increments values by incr for all items identified by key.
 * Valid only for numbers.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __pol			Optional map write policy (as_map_policy).
 * @param __key			Key expression.
 * @param __val			Increment value number expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_increment(__ctx, __pol, __key, __val, __bin) \
		_AS_EXP_MAP_MOD(__ctx, __pol, AS_CDT_OP_MAP_INCREMENT, 2, 1), \
		__key, __val, \
		{.op=_AS_EXP_CODE_CDT_MAP_MOD, .v.map_pol = __pol}, \
		__bin

/**
 * Create expression that removes all items in map.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_clear(__ctx, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_CLEAR, 0, 0), \
		__bin

/**
 * Create expression that removes map item identified by key.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __key			Key expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_key(__ctx, __key, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_KEY, 2, 0), \
		as_exp_int(AS_MAP_RETURN_NONE), \
		__key, \
		__bin

/**
 * Create expression that removes map items identified by keys.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __keys		List expression of keys to remove.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_key_list(__ctx, __rtype, __keys, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_KEY_LIST, 2, 0), \
		as_exp_int(__rtype), \
		__keys, \
		__bin

/**
 * Create expression that removes map items identified by key range
 * (begin inclusive, end exclusive). If begin is nil, the range is less than end.
 * If end is infinity, the range is greater than equal to begin.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __begin		Begin value expression.
 * @param __end			End value expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_key_range(__ctx, __rtype, __begin, __end, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_KEY_INTERVAL, 3, 0), \
		as_exp_int(__rtype), \
		__begin, __end, \
		__bin

/**
 * Create expression that removes map items nearest to key and greater by index.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __key			Key expression.
 * @param __idx			Index integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_key_rel_index_range_to_end(__ctx, __rtype, __key, __idx, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_KEY_REL_INDEX_RANGE, 3, 0), \
		as_exp_int(__rtype), \
		__key, __idx, \
		__bin

/**
 * Create expression that removes map items nearest to key and greater by index with a count limit.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __key			Key expression.
 * @param __idx			Index integer expression.
 * @param __count		Count integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_key_rel_index_range(__ctx, __rtype, __key, __idx, __count, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_KEY_REL_INDEX_RANGE, 4, 0), \
		as_exp_int(__rtype), \
		__key, __idx, __count, \
		__bin

/**
 * Create expression that removes map items identified by value.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __val			Value expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_value(__ctx, __rtype, __val, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_ALL_BY_VALUE, 2, 0), \
		as_exp_int(__rtype), \
		__val, \
		__bin

/**
 * Create expression that removes map items identified by values.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __values		Values list expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_value_list(__ctx, __rtype, __values, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_VALUE_LIST, 2, 0), \
		as_exp_int(__rtype), \
		__values, \
		__bin

/**
 * Create expression that removes map items identified by value range
 * (begin inclusive, end exclusive). If begin is nil, the range is less than end.
 * If end is infinity, the range is greater than equal to begin.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __begin		Begin value expression.
 * @param __end			End value expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_value_range(__ctx, __rtype, __begin, __end, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_VALUE_INTERVAL, 3, 0), \
		as_exp_int(__rtype), \
		__begin, __end, \
		__bin

/**
 * Create expression that removes map items nearest to value and greater by relative rank.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __val			Value expression.
 * @param __rank		Rank integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_value_rel_rank_range_to_end(__ctx, __rtype, __val, __rank, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_VALUE_REL_RANK_RANGE, 3, 0), \
		as_exp_int(__rtype), \
		__val, __rank, \
		__bin

/**
 * Create expression that removes map items nearest to value and greater by relative rank with a
 * count limit.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __val			Value expression.
 * @param __rank		Rank integer expression.
 * @param __count		Count integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_value_rel_rank_range(__ctx, __rtype, __val, __rank, __count, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_VALUE_REL_RANK_RANGE, 4, 0), \
		as_exp_int(__rtype), \
		__val, __rank, __count, \
		__bin

/**
 * Create expression that removes map item identified by index.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __idx			Index integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_index(__ctx, __idx, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_INDEX, 2, 0), \
		as_exp_int(AS_MAP_RETURN_NONE), \
		__idx, \
		__bin

/**
 * Create expression that removes map items starting at specified index to the end of map.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __idx			Index integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_index_range_to_end(__ctx, __rtype, __idx, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_INDEX_RANGE, 2, 0), \
		as_exp_int(__rtype), \
		__idx, \
		__bin

/**
 * Create expression that removes "count" map items starting at specified index.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __idx			Index integer expression.
 * @param __count		Count integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_index_range(__ctx, __rtype, __idx, __count, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_INDEX_RANGE, 3, 0), \
		as_exp_int(__rtype), \
		__idx, __count, \
		__bin

/**
 * Create expression that removes map item identified by rank.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rank		Rank integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_rank(__ctx, __rank, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_RANK, 2, 0), \
		as_exp_int(AS_MAP_RETURN_NONE), \
		__rank, \
		__bin

/**
 * Create expression that removes map items starting at specified rank to the last ranked item.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __rank		Rank integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_rank_range_to_end(__ctx, __rtype, __rank, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_RANK_RANGE, 2, 0), \
		as_exp_int(__rtype), \
		__rank, \
		__bin

/**
 * Create expression that removes "count" map items starting at specified rank.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type. Valid values are AS_MAP_RETURN_NONE or AS_MAP_RETURN_INVERTED.
 * @param __rank		Rank integer expression.
 * @param __count		Count integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (map expression)
 * @ingroup expression
 */
#define as_exp_map_remove_by_rank_range(__ctx, __rtype, __rank, __count, __bin) \
		_AS_EXP_MAP_MOD(__ctx, NULL, AS_CDT_OP_MAP_REMOVE_BY_RANK_RANGE, 3, 0), \
		as_exp_int(__rtype), \
		__rank, __count, \
		__bin

//---------------------------------
// Map Read Expressions
//---------------------------------

#define _AS_EXP_MAP_READ(__type__, __rtype, __is_multi) \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(as_exp_get_map_type(__type__, __rtype, __is_multi)), \
		as_exp_int(_AS_EXP_SYS_CALL_CDT)

#define _AS_EXP_MAP_START(__ctx, __op, __param) \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + __param, .v.ctx=__ctx}, \
		as_exp_int(__op)

/**
 * Create expression that returns map size.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __bin			Map bin or map value expression.
 * @return (integer expression)
 * @ingroup expression
 */
#define as_exp_map_size(__ctx, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, AS_MAP_RETURN_COUNT, false), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_SIZE, 0), \
		__bin

/**
 * Create expression that selects map item identified by key
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __vtype		Value type (as_exp_type).
 * @param __key			Key expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_key(__ctx, __rtype, __vtype, __key, __bin) \
		_AS_EXP_MAP_READ(__vtype, __rtype, false), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_KEY, 2), \
		as_exp_int(__rtype), \
		__key, \
		__bin

/**
 * Create expression that selects map items identified by key range
 * (begin inclusive, end exclusive). If begin is nil, the range is less than end.
 * If end is infinity, the range is greater than equal to begin.
 * Expression returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __begin		Begin key expression.
 * @param __end			End key expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_key_range(__ctx, __rtype, __begin, __end, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_KEY_INTERVAL, 3), \
		as_exp_int(__rtype), \
		__begin, __end, \
		__bin

/**
 * Create expression that selects map items identified by keys
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __keys		Keys list expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_key_list(__ctx, __rtype, __keys, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_KEY_LIST, 2), \
		as_exp_int(__rtype), \
		__keys, \
		__bin

/**
 * Create expression that selects map items nearest to key and greater by index
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __key			Key expression.
 * @param __idx			Index integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_key_rel_index_range_to_end(__ctx, __rtype, __key, __idx, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_KEY_REL_INDEX_RANGE, 3), \
		as_exp_int(__rtype), \
		__key, __idx, \
		__bin

/**
 * Create expression that selects map items nearest to key and greater by index with a count limit.
 * Expression returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __key			Key expression.
 * @param __idx			Index integer expression.
 * @param __count		Count integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_key_rel_index_range(__ctx, __rtype, __key, __idx, __count, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_KEY_REL_INDEX_RANGE, 4), \
		as_exp_int(__rtype), \
		__key, __idx, __count, \
		__bin

/**
 * Create expression that selects map items identified by value
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __val			Value expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_value(__ctx, __rtype, __val, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_ALL_BY_VALUE, 2), \
		as_exp_int(__rtype), \
		__val, \
		__bin

/**
 * Create expression that selects map items identified by value range
 * (begin inclusive, end exclusive). If begin is nil, the range is less than end.
 * If end is infinity, the range is greater than equal to begin.
 * Expression returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __begin		Begin value expression.
 * @param __end			End value expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_value_range(__ctx, __rtype, __begin, __end, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_VALUE_INTERVAL, 3), \
		as_exp_int(__rtype), \
		__begin, __end, \
		__bin

/**
 * Create expression that selects map items identified by values
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __values		Values list expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_value_list(__ctx, __rtype, __values, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_VALUE_LIST, 2), \
		as_exp_int(__rtype), \
		__values, \
		__bin

/**
 * Create expression that selects map items nearest to value and greater by relative rank.
 * Expression returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __val			Value expression.
 * @param __rank		Rank integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_value_rel_rank_range_to_end(__ctx, __rtype, __val, __rank, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_VALUE_REL_RANK_RANGE, 3), \
		as_exp_int(__rtype), \
		__val, __rank, \
		__bin

/**
 * Create expression that selects map items nearest to value and greater by relative rank with a
 * count limit. Expression returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __val			Value expression.
 * @param __rank		Rank integer expression.
 * @param __count		Count integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_value_rel_rank_range(__ctx, __rtype, __val, __rank, __count, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_VALUE_REL_RANK_RANGE, 4), \
		as_exp_int(__rtype), \
		__val, __rank, __count, \
		__bin

/**
 * Create expression that selects map item identified by index
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __vtype		Value type (as_exp_type).
 * @param __idx			Index integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_index(__ctx, __rtype, __vtype, __idx, __bin) \
		_AS_EXP_MAP_READ(__vtype, __rtype, false), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_INDEX, 2), \
		as_exp_int(__rtype), \
		__idx, \
		__bin

/**
 * Create expression that selects map items starting at specified index to the end of map
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __idx			Index integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_index_range_to_end(__ctx, __rtype, __idx, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_INDEX_RANGE, 2), \
		as_exp_int(__rtype), \
		__idx, \
		__bin

/**
 * Create expression that selects "count" map items starting at specified index
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __idx			Index integer expression.
 * @param __count		Count integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_index_range(__ctx, __rtype, __idx, __count, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_INDEX_RANGE, 3), \
		as_exp_int(__rtype), \
		__idx, __count, \
		__bin

/**
 * Create expression that selects map item identified by rank
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __vtype		Value type (as_exp_type).
 * @param __rank		Rank integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_rank(__ctx, __rtype, __vtype, __rank, __bin) \
		_AS_EXP_MAP_READ(__vtype, __rtype, false), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_RANK, 2), \
		as_exp_int(__rtype), \
		__rank, \
		__bin

/**
 * Create expression that selects map items starting at specified rank to the last ranked item
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __rank		Rank integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_rank_range_to_end(__ctx, __rtype, __rank, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_RANK_RANGE, 2), \
		as_exp_int(__rtype), \
		__rank, \
		__bin

/**
 * Create expression that selects "count" map items starting at specified rank
 * and returns selected data specified by rtype.
 *
 * @param __ctx			Optional context path for nested CDT (as_cdt_ctx).
 * @param __rtype		Return type (as_map_return_type).
 * @param __rank		Rank integer expression.
 * @param __count		Count integer expression.
 * @param __bin			Map bin or map value expression.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_map_get_by_rank_range(__ctx, __rtype, __rank, __count, __bin) \
		_AS_EXP_MAP_READ(AS_EXP_TYPE_AUTO, __rtype, true), \
		_AS_EXP_MAP_START(__ctx, AS_CDT_OP_MAP_GET_BY_RANK_RANGE, 3), \
		as_exp_int(__rtype), \
		__rank, __count, \
		__bin

//---------------------------------
// CDT Expressions
//---------------------------------

/**
 * Constructs a select by path operation.  This is used to retrieve a number of
 * records or fields of records, including those of structured types.
 *
 * @param __ctx    Pointer to a CDT context.  This cannot be NULL, nor can
 *                 the context be empty.
 * @param __rtype  Return value type specifier (e.g., AS_EXP_TYPE_MAP).
 * @param __flags  Flags (see enum as_exp_path_select_flags).
 * @param __bin    Bin expression this select query is performed against.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_select_by_path(__ctx, __rtype, __flags, __bin) \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(__rtype), \
		as_exp_int(_AS_EXP_SYS_CALL_CDT), \
		_AS_EXP_MAP_START(NULL, AS_CDT_OP_CONTEXT_SELECT, 2), \
		{.op=_AS_EXP_CODE_CTX, .v.ctx=__ctx}, \
		as_exp_int(__flags), \
		__bin

/**
 * Constructs an apply by path operation.
 *
 * The results of the evaluation of the modifying expression will replace the
 * selected map and the changes written back to storage.
 *
 * @param __ctx      Pointer to a CDT context.  This cannot be NULL, nor can
 *                   the context be empty.
 * @param __rtype    Return value type specifier (e.g., AS_EXP_TYPE_MAP).
 * @param __mod_exp  Expression to apply.
 * @param __flags    Flags (see enum as_exp_path_modify_flags).
 * @param __bin      Bin expression to which __mod_exp applies to.
 * @return (expression)
 * @ingroup expression
 */
#define as_exp_modify_by_path(__ctx, __rtype, __mod_exp, __flags, __bin) \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(__rtype), \
		as_exp_int(_AS_EXP_SYS_CALL_CDT | _AS_EXP_SYS_FLAG_MODIFY_LOCAL), \
		_AS_EXP_MAP_START(NULL, AS_CDT_OP_CONTEXT_SELECT, 3), \
		{.op=_AS_EXP_CODE_CTX, .v.ctx=__ctx}, \
		as_exp_int(__flags | 4), \
		{.op=_AS_EXP_CODE_MERGE, .v.expr=__mod_exp}, \
		__bin

//---------------------------------
// Bit Modify Expressions
//---------------------------------

#define _AS_EXP_BIT_MOD() \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(AS_EXP_TYPE_BLOB), \
		as_exp_int(_AS_EXP_SYS_CALL_BITS | _AS_EXP_SYS_FLAG_MODIFY_LOCAL)

#define _AS_EXP_BIT_MOD_START(__op, __n_params) \
		_AS_EXP_BIT_MOD(), \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + (__n_params) }, \
		as_exp_int(__op)

/**
 * Create an expression that performs an as_operations_bit_resize operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __byte_size	Number of bytes the resulting blob should occupy.
 * @param __flags		as_bit_resize_flags value.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) __byte_size bytes.
 * @ingroup expression
 */
#define as_exp_bit_resize(__policy, __byte_size, __flags, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_RESIZE, 3), \
		__byte_size, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		as_exp_uint(__flags), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_insert operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __byte_offset	Byte index of where to insert the value.
 * @param __value		Blob expression containing the bytes to insert.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob containing the inserted bytes.
 * @ingroup expression
 */
#define as_exp_bit_insert(__policy, __byte_offset, __value, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_INSERT, 3), \
		__byte_offset, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_remove operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __byte_offset	Byte index of where to remove from.
 * @param __byte_size	Number of bytes to remove.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes removed.
 * @ingroup expression
 */
#define as_exp_bit_remove(__policy, __byte_offset, __byte_size, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_REMOVE, 3), \
		__byte_offset, \
		__byte_size, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_set operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start writing.
 * @param __bit_size	Number of bytes to overwrite.
 * @param __value		Blob expression containing bytes to write.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes overwritten.
 * @ingroup expression
 */
#define as_exp_bit_set(__policy, __bit_offset, __bit_size, __value, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_SET, 4), \
		__bit_offset, \
		__bit_size, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_or operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bytes to be operated on.
 * @param __value		Blob expression containing bytes to write.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_or(__policy, __bit_offset, __bit_size, __value, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_OR, 4), \
		__bit_offset, \
		__bit_size, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_xor operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __value		Blob expression containing bytes to write.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_xor(__policy, __bit_offset, __bit_size, __value, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_XOR, 4), \
		__bit_offset, \
		__bit_size, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_and operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __value		Blob expression containing bytes to write.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_and(__policy, __bit_offset, __bit_size, __value, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_AND, 4), \
		__bit_offset, \
		__bit_size, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_not operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_not(__policy, __bit_offset, __bit_size, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_NOT, 3), \
		__bit_offset, \
		__bit_size, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_lshift operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __shift		Number of bits to shift by.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_lshift(__policy, __bit_offset, __bit_size, __shift, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_LSHIFT, 4), \
		__bit_offset, \
		__bit_size, \
		__shift, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_rshift operation.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __shift		Number of bits to shift by.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_rshift(__policy, __bit_offset, __bit_size, __shift, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_RSHIFT, 4), \
		__bit_offset, \
		__bit_size, \
		__shift, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_add operation.
 * Note: integers are stored big-endian.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __value		Integer expression for value to add.
 * @param __action		as_bit_overflow_action value.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_add(__policy, __bit_offset, __bit_size, __value, __action, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_ADD, 5), \
		__bit_offset, \
		__bit_size, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		as_exp_uint(__action), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_add operation.
 * Note: integers are stored big-endian.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __value		Integer expression for value to add.
 * @param __signed		Boolean indicating if bits should be treated as a signed number.
 * @param __action		as_bit_overflow_action value.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_add_signed(__policy, __bit_offset, __bit_size, __value, __signed, __action, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_ADD, 5), \
		__bit_offset, \
		__bit_size, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		as_exp_uint(__signed ? __action | 0x01 : __action), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_subtract operation.
 * Note: integers are stored big-endian.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __value		Integer expression for value to subtract.
 * @param __action		as_bit_overflow_action value.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_subtract(__policy, __bit_offset, __bit_size, __value, __action, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_SUBTRACT, 5), \
		__bit_offset, \
		__bit_size, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		as_exp_uint(__action), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_subtract operation.
 * Note: integers are stored big-endian.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __value		Integer expression for value to subtract.
 * @param __signed		Boolean indicating if bits should be treated as a signed number.
 * @param __action		as_bit_overflow_action value.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_subtract_signed(__policy, __bit_offset, __bit_size, __value, __signed, __action, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_SUBTRACT, 5), \
		__bit_offset, \
		__bit_size, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		as_exp_uint(__signed ? __action | 0x01 : __action), \
		__bin

/**
 * Create an expression that performs an as_operations_bit_set_int operation.
 * Note: integers are stored big-endian.
 *
 * @param __policy		An as_bit_policy value.
 * @param __bit_offset	Bit index of where to start operation.
 * @param __bit_size	Number of bits to be operated on.
 * @param __value		Integer expression for value to set.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) resulting blob with the bytes operated on.
 * @ingroup expression
 */
#define as_exp_bit_set_int(__policy, __bit_offset, __bit_size, __value, __bin) \
		_AS_EXP_BIT_MOD_START(AS_BIT_OP_SET_INT, 4), \
		__bit_offset, \
		__bit_size, \
		__value, \
		as_exp_uint(__policy ? ((as_bit_policy*)(__policy))->flags : 0), \
		__bin

//---------------------------------
// Bit Read Expressions
//---------------------------------

#define _AS_EXP_BIT_READ(__rtype) \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(__rtype), \
		as_exp_int(_AS_EXP_SYS_CALL_BITS)

#define _AS_EXP_BIT_READ_START(__rtype, __op, __n_params) \
		_AS_EXP_BIT_READ(__rtype), \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + (__n_params) }, \
		as_exp_int(__op)

/**
 * Create an expression that performs an as_operations_bit_get operation.
 *
 * @param __bit_offset	The bit index of where to start reading from.
 * @param __bit_size	Number of bits to read from the blob bin.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (blob bin) bit_size bits rounded up to the nearest byte size.
 * @ingroup expression
 */
#define as_exp_bit_get(__bit_offset, __bit_size, __bin) \
		_AS_EXP_BIT_READ_START(AS_EXP_TYPE_BLOB, AS_BIT_OP_GET, 2), \
		__bit_offset, \
		__bit_size, \
		__bin

/**
 * Create an expression that performs an as_operations_bit_count operation.
 *
 * @param __bit_offset	The bit index of where to start reading from.
 * @param __bit_size	Number of bits to read from the blob bin.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (integer value) number of bits set to 1 in the bit_size region.
 * @ingroup expression
 */
#define as_exp_bit_count(__bit_offset, __bit_size, __bin) \
		_AS_EXP_BIT_READ_START(AS_EXP_TYPE_INT, AS_BIT_OP_COUNT, 2), \
		__bit_offset, \
		__bit_size, \
		__bin

/**
 * Create an expression that performs an as_operations_bit_lscan operation.
 *
 * @param __bit_offset	The bit index of where to start reading from.
 * @param __bit_size	Number of bits to read from the blob bin.
 * @param __value		Boolean expression, true searches for 1, false for 0.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (integer value) Index of the left most bit starting from __offset set to __value.
 * @ingroup expression
 */
#define as_exp_bit_lscan(__bit_offset, __bit_size, __value, __bin) \
		_AS_EXP_BIT_READ_START(AS_EXP_TYPE_INT, AS_BIT_OP_LSCAN, 3), \
		__bit_offset, \
		__bit_size, \
		__value, \
		__bin

/**
 * Create an expression that performs an as_operations_bit_rscan operation.
 *
 * @param __bit_offset	The bit index of where to start reading from.
 * @param __bit_size	Number of bits to read from the blob bin.
 * @param __value		Boolean expression, true searches for 1, false for 0.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (integer value) Index of the right most bit starting from __offset set to __value.
 * @ingroup expression
 */
#define as_exp_bit_rscan(__bit_offset, __bit_size, __value, __bin) \
		_AS_EXP_BIT_READ_START(AS_EXP_TYPE_INT, AS_BIT_OP_RSCAN, 3), \
		__bit_offset, \
		__bit_size, \
		__value, \
		__bin

/**
 * Create an expression that performs an as_operations_bit_get_int operation.
 *
 * @param __bit_offset	The bit index of where to start reading from.
 * @param __bit_size	Number of bits to read from the blob bin.
 * @param __sign		Boolean value, true for signed, false for unsigned.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (integer value) Index of the left most bit starting from __offset set to __value.
 * @ingroup expression
 */
#define as_exp_bit_get_int(__bit_offset, __bit_size, __sign, __bin) \
		_AS_EXP_BIT_READ_START(AS_EXP_TYPE_INT, AS_BIT_OP_GET_INT, 3), \
		__bit_offset, \
		__bit_size, \
		as_exp_int(__sign ? 1 : 0), \
		__bin

/**
 * Create expression that returns the base64 text of the whole blob bin as a string.
 * Requires server version 8.2.0 or later.
 *
 * @param __bin			A blob bin expression to apply this function to.
 * @return (string expression)
 * @ingroup expression
 */
#define as_exp_bit_b64_encode(__bin) \
		_AS_EXP_BIT_READ_START(AS_EXP_TYPE_STR, AS_BIT_OP_B64_ENCODE, 0), \
		__bin

/**
 * Create expression that returns the base64 text from __byte_offset through the
 * end of the blob as a string. A negative __byte_offset counts back from the end
 * of the blob. This uses the 1-arg wire form. Use as_exp_bit_b64_encode_range()
 * when invert_size semantics are required. Note the span is expressed in bytes,
 * unlike the bit offsets and sizes other bit expressions take.
 * Requires server version 8.2.0 or later.
 *
 * @param __byte_offset	Byte offset into the blob. Negative values count from the end.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (string expression)
 * @ingroup expression
 */
#define as_exp_bit_b64_encode_from(__byte_offset, __bin) \
		_AS_EXP_BIT_READ_START(AS_EXP_TYPE_STR, AS_BIT_OP_B64_ENCODE, 1), \
		__byte_offset, \
		__bin

/**
 * Create expression that returns the base64 text of a byte range of the blob bin
 * as a string. A negative __byte_offset counts back from the end of the blob.
 * When __invert_size is true, __byte_size counts back from the blob end rather
 * than forward from __byte_offset, so a __byte_size of 0 means to the end of the
 * blob. Note the span is expressed in bytes, unlike the bit offsets and sizes
 * other bit expressions take.
 * Requires server version 8.2.0 or later.
 *
 * @param __byte_offset	Byte offset into the blob. Negative values count from the end.
 * @param __byte_size	Number of bytes to encode.
 * @param __invert_size	When true, __byte_size counts back from the blob end.
 * @param __bin			A blob bin expression to apply this function to.
 * @return (string expression)
 * @ingroup expression
 */
#define as_exp_bit_b64_encode_range(__byte_offset, __byte_size, __invert_size, __bin) \
		_AS_EXP_BIT_READ_START(AS_EXP_TYPE_STR, AS_BIT_OP_B64_ENCODE, 3), \
		__byte_offset, \
		__byte_size, \
		as_exp_int((__invert_size) ? 1 : 0), \
		__bin

//---------------------------------
// HLL Modify Expressions
//---------------------------------

#define _AS_EXP_HLL_MOD() \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(AS_EXP_TYPE_HLL), \
		as_exp_int(_AS_EXP_SYS_CALL_HLL | _AS_EXP_SYS_FLAG_MODIFY_LOCAL)

#define _AS_EXP_HLL_MOD_START(__op, __n_params) \
		_AS_EXP_HLL_MOD(), \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + (__n_params) }, \
		as_exp_int(__op)

/**
 * Create expression that creates a new HLL or resets an existing HLL with minhash bits.
 *
 * @param __policy			An as_hll_policy value.
 * @param __index_bit_count	Number of index bits. Must be between 4 and 16 inclusive.
 * @param __mh_bit_count	Number of min hash bits. Must be between 4 and 51 inclusive.
 *							Also, __index_bit_count + __mh_bit_count must be <= 64.
 * @param __bin				A bin expression to apply this function to.
 * @return (hll bin) Returns the resulting hll bin.
 * @ingroup expression
 */
#define as_exp_hll_init_mh(__policy, __index_bit_count, __mh_bit_count, __bin) \
		_AS_EXP_HLL_MOD_START(AS_HLL_OP_INIT, 3), \
		as_exp_int(__index_bit_count), \
		as_exp_int(__mh_bit_count), \
		as_exp_int(__policy == NULL ? 0 : ((as_hll_policy*)__policy)->flags), \
		__bin

/**
 * Create expression that creates a new HLL or resets an existing HLL.
 *
 * @param __policy			An as_hll_policy value.
 * @param __index_bit_count	Number of index bits. Must be between 4 and 16 inclusive.
 * @param __bin				A bin expression to apply this function to.
 * @return (hll bin) Returns the resulting hll bin.
 * @ingroup expression
 */
#define as_exp_hll_init(__policy, __index_bit_count, __bin) \
		_AS_EXP_HLL_MOD_START(AS_HLL_OP_INIT, 2), \
		as_exp_int(__index_bit_count), \
		as_exp_int(__policy == NULL ? 0 : ((as_hll_policy*)__policy)->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_hll_add_mh.
 *
 * @param __policy			An as_hll_policy value.
 * @param __list			A list expression of elements to add to the HLL.
 * @param __index_bit_count	Number of index bits. Must be between 4 and 16 inclusive.
 * @param __mh_bit_count	Number of min hash bits. Must be between 4 and 51 inclusive.
 *							Also, __index_bit_count + __mh_bit_count must be <= 64.
 * @param __bin				A bin expression to apply this function to.
 * @return (hll bin) Returns the resulting hll bin after adding elements from __list.
 * @ingroup expression
 */
#define as_exp_hll_add_mh(__policy, __list, __index_bit_count, __mh_bit_count, __bin) \
		_AS_EXP_HLL_MOD_START(AS_HLL_OP_ADD, 4), \
		__list, \
		as_exp_int(__index_bit_count), \
		as_exp_int(__mh_bit_count), \
		as_exp_int(__policy == NULL ? 0 : ((as_hll_policy*)__policy)->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_hll_add.
 *
 * @param __policy			An as_hll_policy value.
 * @param __list			A list expression of elements to add to the HLL.
 * @param __index_bit_count	Number of index bits. Must be between 4 and 16 inclusive.
 * @param __bin				A bin expression to apply this function to.
 * @return (hll bin) Returns the resulting hll bin after adding elements from __list.
 * @ingroup expression
 */
#define as_exp_hll_add(__policy, __list, __index_bit_count, __bin) \
		_AS_EXP_HLL_MOD_START(AS_HLL_OP_ADD, 4), \
		__list, \
		as_exp_int(__index_bit_count), \
		as_exp_int(-1), \
		as_exp_int(__policy == NULL ? 0 : ((as_hll_policy*)__policy)->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_hll_update.
 *
 * @param __policy		An as_hll_policy value.
 * @param __list		A list expression of elements to add to the HLL.
 * @param __bin			A bin expression to apply this function to.
 * @return (hll bin) Returns the resulting hll bin after adding elements from __list.
 * @ingroup expression
 */
#define as_exp_hll_update(__policy, __list, __bin) \
		_AS_EXP_HLL_MOD_START(AS_HLL_OP_ADD, 4), \
		__list, \
		as_exp_int(-1), \
		as_exp_int(-1), \
		as_exp_int(__policy == NULL ? 0 : ((as_hll_policy*)__policy)->flags), \
		__bin

//---------------------------------
// HLL Read Expressions
//---------------------------------

#define _AS_EXP_HLL_READ(__rtype) \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(__rtype), \
		as_exp_int(_AS_EXP_SYS_CALL_HLL)

#define _AS_EXP_HLL_READ_START(__rtype, __op, __n_params) \
		_AS_EXP_HLL_READ(__rtype), \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + (__n_params) }, \
		as_exp_int(__op)

/**
 * Create an expression that performs an as_operations_hll_get_count.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (integer bin) The estimated number of unique elements in an HLL.
 * @ingroup expression
 */
#define as_exp_hll_get_count(__bin) \
		_AS_EXP_HLL_READ_START(AS_EXP_TYPE_INT, AS_HLL_OP_COUNT, 0), \
		__bin

/**
 * Create an expression that performs an as_operations_hll_get_union.
 *
 * @param __list		A list expression of HLLs to union with.
 * @param __bin			A bin expression to apply this function to.
 * @return (hll bin) HLL bin representing the set union.
 * @ingroup expression
 */
#define as_exp_hll_get_union(__list, __bin) \
		_AS_EXP_HLL_READ_START(AS_EXP_TYPE_HLL, AS_HLL_OP_GET_UNION, 1), \
		__list, \
		__bin

/**
 * Create an expression that performs an as_operations_hll_get_union_count.
 *
 * @param __list		A list expression of HLLs to union with.
 * @param __bin			A bin expression to apply this function to.
 * @return (integer bin) Estimated number of elements in the set union.
 * @ingroup expression
 */
#define as_exp_hll_get_union_count(__list, __bin) \
		_AS_EXP_HLL_READ_START(AS_EXP_TYPE_INT, AS_HLL_OP_UNION_COUNT, 1), \
		__list, \
		__bin

/**
 * Create an expression that performs an as_operations_hll_get_inersect_count.
 *
 * @param __list		A list expression of HLLs to intersect with.
 * @param __bin			A bin expression to apply this function to.
 * @return (integer bin) Estimated number of elements in the set intersection.
 * @ingroup expression
 */
#define as_exp_hll_get_intersect_count(__list, __bin) \
		_AS_EXP_HLL_READ_START(AS_EXP_TYPE_INT, AS_HLL_OP_INTERSECT_COUNT, 1), \
		__list, \
		__bin

/**
 * Create an expression that performs an as_operations_hll_get_similarity.
 *
 * @param __list		A list expression of HLLs to calculate similarity with..
 * @param __bin			A bin expression to apply this function to.
 * @return (float bin) Estimated similarity between 0.0 and 1.0.
 * @ingroup expression
 */
#define as_exp_hll_get_similarity(__list, __bin) \
		_AS_EXP_HLL_READ_START(AS_EXP_TYPE_FLOAT, AS_HLL_OP_SIMILARITY, 1), \
		__list, \
		__bin

/**
 * Create an expression that performs an as_operations_hll_describe.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (list bin) A list containing the index_bit_count and minhash_bit_count.
 * @ingroup expression
 */
#define as_exp_hll_describe(__bin) \
		_AS_EXP_HLL_READ_START(AS_EXP_TYPE_LIST, AS_HLL_OP_DESCRIBE, 0), \
		__bin

/**
 * Create an expression that checks if the HLL __bin may contain all keys in
 *  __list..
 *
 * @param __list		A list expression of keys to check if the HLL may contain them.
 * @param __bin			A bin expression to apply this function to.
 * @return (integer bin) 1 __bin may contain all of __list, 0 otherwise.
 * @ingroup expression
 */
#define as_exp_hll_may_contain(__list, __bin) \
		_AS_EXP_HLL_READ_START(AS_EXP_TYPE_INT, AS_HLL_OP_MAY_CONTAIN, 1), \
		__list, \
		__bin

//---------------------------------
// String Expressions
//---------------------------------

/**
 * String expressions invoke the string operation module (see @ref string_operations)
 * inside an expression tree. Each as_exp_string_*() macro mirrors the
 * corresponding as_operations_string_*() operate API; as_exp_to_string() mirrors
 * as_operations_to_string().
 *
 * Requires server version 8.2.0 or later.
 *
 * Unlike operate-level string ops, these macros do not take as_cdt_ctx. To target
 * a string nested inside a list or map, extract the leaf with
 * as_exp_list_get_by_index() or as_exp_map_get_by_key() and pass the result as
 * the operand expression.
 *
 * On modify expressions, only AS_STRING_WRITE_FLAGS_NO_FAIL is meaningful in
 * __policy. AS_STRING_WRITE_FLAGS_CREATE_ONLY and AS_STRING_WRITE_FLAGS_UPDATE_ONLY
 * are bin-existence predicates and do not carry over to a source expression.
 * Modify expressions return a new value and do not change the underlying bin.
 */

//---------------------------------
// String Read Expressions
//---------------------------------

#define _AS_EXP_STRING_READ(__rtype) \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(__rtype), \
		as_exp_int(_AS_EXP_SYS_CALL_STRING)

#define _AS_EXP_STRING_READ_START(__rtype, __op, __n_params) \
		_AS_EXP_STRING_READ(__rtype), \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + (__n_params) }, \
		as_exp_int(__op)

/**
 * Create an expression that performs an as_operations_string_strlen operation.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (integer bin) The length of the string in the bin.
 * @ingroup expression
 */
#define as_exp_string_strlen(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_INT, AS_STRING_OP_STRLEN, 0), \
		__bin

/**
 * Create an expression that performs an as_operations_string_substr operation.
 *
 * @param __start		The starting index of the substring.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The substring of the string in the bin.
 * @ingroup expression
 */
#define as_exp_string_substr(__start, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_STR, AS_STRING_OP_SUBSTR, 1), \
		as_exp_int(__start), \
		__bin

/**
 * Create an expression that performs an as_operations_string_substr_range operation.
 *
 * @param __start		Starting codepoint index, inclusive.
 * @param __end			Ending codepoint index, exclusive.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The substring of the string in the bin.
 * @ingroup expression
 */

#define as_exp_string_substr_range(__start, __end, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_STR, AS_STRING_OP_SUBSTR, 2), \
		as_exp_int(__start), \
		as_exp_int(__end), \
		__bin

/**
 * Create an expression that performs an as_operations_string_char_at operation.
 *
 * @param __index		The index of the codepoint to return.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The codepoint at the index in the string in the bin.
 * @ingroup expression
 */
#define as_exp_string_char_at(__index, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_STR, AS_STRING_OP_CHAR_AT, 1), \
		as_exp_int(__index), \
		__bin

/**
 * Create an expression that performs an as_operations_string_find operation.
 * Matching is Unicode canonical, not byte-exact.
 *
 * @param __needle		The string to search for.
 * @param __bin			A bin expression to apply this function to.
 * @return (integer bin) The index of the first occurrence of the string in the bin.
 * @ingroup expression
 */
#define as_exp_string_find(__needle, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_INT, AS_STRING_OP_FIND, 1), \
		as_exp_str(__needle), \
		__bin

/**
 * Create an expression that performs an as_operations_string_find_occurrence operation.
 * Matching is Unicode canonical, not byte-exact. Negative occurrences search backward
 * (-1 is the last match).
 *
 * @param __needle		The string to search for.
 * @param __occurrence	The occurrence of the string to search for.
 * @param __bin			A bin expression to apply this function to.
 * @return (integer bin) The index of the occurrence of the string in the bin.
 * @ingroup expression
 */

#define as_exp_string_find_occurrence(__needle, __occurrence, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_INT, AS_STRING_OP_FIND, 2), \
		as_exp_str(__needle), \
		as_exp_int(__occurrence), \
		__bin

/**
 * Create an expression that performs an as_operations_string_contains operation.
 * Matching is Unicode canonical, not byte-exact.
 *
 * @param __needle		The string to search for.
 * @param __bin			A bin expression to apply this function to.
 * @return (bool bin) true if the string contains the string, false otherwise.
 * @ingroup expression
 */
#define as_exp_string_contains(__needle, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BOOL, AS_STRING_OP_CONTAINS, 1), \
		as_exp_str(__needle), \
		__bin

/**
 * Create an expression that performs an as_operations_string_starts_with operation.
 * Matching is Unicode canonical, not byte-exact.
 *
 * @param __prefix		The string to search for.
 * @param __bin			A bin expression to apply this function to.
 * @return (bool bin) true if the string starts with the string, false otherwise.
 * @ingroup expression
 */
#define as_exp_string_starts_with(__prefix, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BOOL, AS_STRING_OP_STARTS_WITH, 1), \
		as_exp_str(__prefix), \
		__bin

/**
 * Create an expression that performs an as_operations_string_ends_with operation.
 * Matching is Unicode canonical, not byte-exact.
 *
 * @param __suffix		The string to search for.
 * @param __bin			A bin expression to apply this function to.
 * @return (bool bin) true if the string ends with the string, false otherwise.
 * @ingroup expression
 */
#define as_exp_string_ends_with(__suffix, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BOOL, AS_STRING_OP_ENDS_WITH, 1), \
		as_exp_str(__suffix), \
		__bin

/**
 * Create an expression that performs an as_operations_string_to_integer operation.
 * Returns AEROSPIKE_ERR_OP_NOT_APPLICABLE with
 * AS_SUB_OPNOT_STRING_CONVERSION_FAILED (10) if the source cannot be parsed as an
 * integer.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (integer bin) The integer value of the string in the bin.
 * @ingroup expression
 */
#define as_exp_string_to_integer(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_INT, AS_STRING_OP_TO_INTEGER, 0), \
		__bin

/**
 * Create an expression that performs an as_operations_string_to_double operation.
 * Returns AEROSPIKE_ERR_OP_NOT_APPLICABLE with
 * AS_SUB_OPNOT_STRING_CONVERSION_FAILED (10) if the source cannot be parsed as a
 * double.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (double bin) The double value of the string in the bin.
 * @ingroup expression
 */
#define as_exp_string_to_double(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_FLOAT, AS_STRING_OP_TO_DOUBLE, 0), \
		__bin

/**
 * Create an expression that performs an as_operations_string_byte_length operation.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (integer bin) The number of bytes in the string in the bin.
 * @ingroup expression
 */
#define as_exp_string_byte_length(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_INT, AS_STRING_OP_BYTE_LENGTH, 0), \
		__bin

/**
 * Create expression that tests whether __bin contains a valid integer or float
 * literal. Returns true on match, false otherwise.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (bool expression)
 * @ingroup expression
 */
#define as_exp_string_is_numeric(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BOOL, AS_STRING_OP_IS_NUMERIC, 0), \
		__bin

/**
 * Create expression that tests whether __bin matches the requested
 * as_string_numeric_type. This is a spelling check, not "parses as a number of
 * that type": AS_STRING_NUMERIC_FLOAT requires a `.` followed by a digit, so
 * `"5"` is false under AS_STRING_NUMERIC_FLOAT even though it parses as a double.
 *
 * @param __numeric_type	The numeric type to filter for.
 * @param __bin			A bin expression to apply this function to.
 * @return (bool expression)
 * @ingroup expression
 */
#define as_exp_string_is_numeric_type(__numeric_type, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BOOL, AS_STRING_OP_IS_NUMERIC, 1), \
		as_exp_int(__numeric_type), \
		__bin

/**
 * Create an expression that performs an as_operations_string_is_upper operation.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (bool bin) true if the string is uppercase, false otherwise.
 * @ingroup expression
 */
#define as_exp_string_is_upper(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BOOL, AS_STRING_OP_IS_UPPER, 0), \
		__bin

/**
 * Create an expression that performs an as_operations_string_is_lower operation.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (bool bin) true if the string is lowercase, false otherwise.
 * @ingroup expression
 */
#define as_exp_string_is_lower(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BOOL, AS_STRING_OP_IS_LOWER, 0), \
		__bin

/**
 * Create an expression that performs an as_operations_string_to_blob operation.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (blob bin) The blob value of the string in the bin.
 * @ingroup expression
 */
#define as_exp_string_to_blob(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BLOB, AS_STRING_OP_TO_BLOB, 0), \
		__bin

/**
 * Create an expression that performs an as_operations_string_split operation.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (list bin) The list of strings in the bin.
 * @ingroup expression
 */
#define as_exp_string_split(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_LIST, AS_STRING_OP_SPLIT, 0), \
		__bin

/**
 * Create an expression that performs an as_operations_string_split_separator operation.
 *
 * @param __separator		The separator to split by.
 * @param __bin			A bin expression to apply this function to.
 * @return (list bin) The list of strings in the bin.
 * @ingroup expression
 */
#define as_exp_string_split_separator(__separator, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_LIST, AS_STRING_OP_SPLIT, 1), \
		as_exp_str(__separator), \
		__bin

/**
 * Create an expression that performs an as_operations_string_b64_decode operation.
 * Returns AEROSPIKE_ERR_OP_NOT_APPLICABLE with AS_SUB_OPNOT_STRING_B64_INVALID
 * (13) if the source does not hold valid base64.
 *
 * @param __bin			A bin expression to apply this function to.
 * @return (blob bin) The blob value of the string in the bin.
 * @ingroup expression
 */
#define as_exp_string_b64_decode(__bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BLOB, AS_STRING_OP_B64_DECODE, 0), \
		__bin

/**
 * Create an expression that performs an as_operations_string_regex_compare operation.
 *
 * @param __pattern		The regex pattern to match against.
 * @param __bin			A bin expression to apply this function to.
 * @return (bool bin) true if the pattern matches, false otherwise.
 * @ingroup expression
 */
#define as_exp_string_regex_compare(__pattern, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BOOL, AS_STRING_OP_REGEX_COMPARE, 1), \
		as_exp_str(__pattern), \
		__bin

/**
 * Create an expression that performs an as_operations_string_regex_compare_flags operation.
 *
 * @param __pattern		The regex pattern to match against.
 * @param __flags		The regex flags to use.
 * @param __bin			A bin expression to apply this function to.
 * @return (bool bin) true if the pattern matches, false otherwise.
 * @ingroup expression
 */
#define as_exp_string_regex_compare_flags(__pattern, __flags, __bin) \
		_AS_EXP_STRING_READ_START(AS_EXP_TYPE_BOOL, AS_STRING_OP_REGEX_COMPARE, 2), \
		as_exp_str(__pattern), \
		as_exp_int(__flags), \
		__bin

//---------------------------------
// String Modify Expressions
//---------------------------------

#define _AS_EXP_STRING_MOD() \
		{.op=_AS_EXP_CODE_CALL, .count=5}, \
		_AS_EXP_VAL_RTYPE(AS_EXP_TYPE_STR), \
		as_exp_int(_AS_EXP_SYS_CALL_STRING | _AS_EXP_SYS_FLAG_MODIFY_LOCAL)

#define _AS_EXP_STRING_MOD_START(__op, __n_params) \
		_AS_EXP_STRING_MOD(), \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1 + (__n_params) }, \
		as_exp_int(__op)

#define _AS_EXP_QUOTED_LIST_1(__value) \
		{.op=_AS_EXP_CODE_QUOTE, .count=2}, \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=1}, \
		__value

#define _AS_EXP_QUOTED_PAIR(__first, __second) \
		{.op=_AS_EXP_CODE_QUOTE, .count=2}, \
		{.op=_AS_EXP_CODE_CALL_VOP_START, .count=2}, \
		__first, \
		__second

/**
 * Create an expression that performs an as_operations_string_insert operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __index		The index of the codepoint to insert at.
 * @param __value		The value to insert.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value inserted.
 * @ingroup expression
 */
#define as_exp_string_insert(__policy, __index, __value, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_INSERT, 3), \
		as_exp_int(__index), \
		as_exp_str(__value), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_overwrite operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __index		The index of the codepoint to overwrite at.
 * @param __value		The value to overwrite.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value overwritten.
 * @ingroup expression
 */
#define as_exp_string_overwrite(__policy, __index, __value, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_OVERWRITE, 3), \
		as_exp_int(__index), \
		as_exp_str(__value), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_concat operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __value		The value to append.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value appended.
 * @ingroup expression
 */
#define as_exp_string_concat(__policy, __value, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_CONCAT, 2), \
		_AS_EXP_QUOTED_LIST_1(as_exp_str(__value)), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_concat_list operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __values		An expression that evaluates to the list of values to append
 *						(e.g. as_exp_val_list() or a sub-expression yielding a list).
 *						Unlike as_exp_string_concat(), this value is not auto-wrapped
 *						as a literal.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the values appended.
 * @ingroup expression
 */
#define as_exp_string_concat_list(__policy, __values, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_CONCAT, 2), \
		__values, \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_append operation.
 * Unlike legacy AS_OPERATOR_APPEND operations, this string-package expression
 * uses Unicode codepoint semantics.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __value		The value to append.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value appended.
 * @ingroup expression
 */
#define as_exp_string_append(__policy, __value, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_APPEND, 2), \
		as_exp_str(__value), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_prepend operation.
 * Unlike legacy AS_OPERATOR_PREPEND operations, this string-package expression
 * uses Unicode codepoint semantics.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __value		The value to prepend.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value prepended.
 * @ingroup expression
 */
#define as_exp_string_prepend(__policy, __value, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_PREPEND, 2), \
		as_exp_str(__value), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create expression that removes the codepoints of __bin from __start through the
 * end and returns the truncated string. Negative __start counts from the end of
 * the string. The server's snip argument list is positional — start, end, flags
 * — so this 1-arg form cannot carry policy flags without also supplying an
 * explicit end; __policy is accepted for signature parity with the other modify
 * expressions and is not transmitted. Use as_exp_string_snip() when write flags
 * must be honored.
 *
 * @param __policy		String policy. Ignored on the wire for this overload.
 * @param __start		First codepoint to remove, inclusive (negative counts from end).
 * @param __bin			A bin expression to apply this function to.
 * @return (string expression)
 * @ingroup expression
 */
#define as_exp_string_snip_start(__policy, __start, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_SNIP, 1), \
		as_exp_int(__start), \
		__bin

/**
 * Create an expression that performs an as_operations_string_snip operation.
 * Removes the half-open codepoint range [__start, __end).
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __start		First codepoint to remove, inclusive.
 * @param __end			One past the last codepoint to remove, exclusive.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value snipped.
 * @ingroup expression
 */
#define as_exp_string_snip(__policy, __start, __end, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_SNIP, 3), \
		as_exp_int(__start), \
		as_exp_int(__end), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_replace operation.
 * Needle matching is Unicode canonical, not byte-exact.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __needle		The string to replace.
 * @param __replacement	The string to replace with.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value replaced.
 * @ingroup expression
 */

#define as_exp_string_replace(__policy, __needle, __replacement, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_REPLACE, 2), \
		_AS_EXP_QUOTED_PAIR(as_exp_str(__needle), as_exp_str(__replacement)), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_replace_all operation.
 * Needle matching is Unicode canonical, not byte-exact.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __needle		The string to replace.
 * @param __replacement	The string to replace with.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value replaced.
 * @ingroup expression
 */
#define as_exp_string_replace_all(__policy, __needle, __replacement, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_REPLACE_ALL, 2), \
		_AS_EXP_QUOTED_PAIR(as_exp_str(__needle), as_exp_str(__replacement)), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_upper operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value uppercased.
 * @ingroup expression
 */
#define as_exp_string_upper(__policy, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_UPPER, 1), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_lower operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value lowercased.
 * @ingroup expression
 */
#define as_exp_string_lower(__policy, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_LOWER, 1), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_case_fold operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value case folded.
 * @ingroup expression
 */
#define as_exp_string_case_fold(__policy, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_CASE_FOLD, 1), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_normalize_nfc operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value normalized.
 * @ingroup expression
 */
#define as_exp_string_normalize_nfc(__policy, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_NORMALIZE_NFC, 1), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_trim_start operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value trimmed.
 * @ingroup expression
 */
#define as_exp_string_trim_start(__policy, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_TRIM_START, 1), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_trim_end operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value trimmed.
 * @ingroup expression
 */
#define as_exp_string_trim_end(__policy, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_TRIM_END, 1), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_trim operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value trimmed.
 * @ingroup expression
 */
#define as_exp_string_trim(__policy, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_TRIM, 1), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_pad_start operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __target_length	The target length of the string.
 * @param __pad_string		The string to pad with.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value padded.
 * @ingroup expression
 */
#define as_exp_string_pad_start(__policy, __target_length, __pad_string, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_PAD_START, 3), \
		as_exp_int(__target_length), \
		as_exp_str(__pad_string), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_pad_end operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __target_length	The target length of the string.
 * @param __pad_string		The string to pad with.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value padded.
 * @ingroup expression
 */
#define as_exp_string_pad_end(__policy, __target_length, __pad_string, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_PAD_END, 3), \
		as_exp_int(__target_length), \
		as_exp_str(__pad_string), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_repeat operation.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __count		The number of times to repeat the string.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value repeated.
 * @ingroup expression
 */
#define as_exp_string_repeat(__policy, __count, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_REPEAT, 2), \
		as_exp_int(__count), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create an expression that performs an as_operations_string_regex_replace operation.
 * AS_STRING_WRITE_FLAGS_NO_FAIL also suppresses a regex compile failure.
 *
 * @param __policy		String policy. Only AS_STRING_WRITE_FLAGS_NO_FAIL is
 *						meaningful here. AS_STRING_WRITE_FLAGS_CREATE_ONLY and
 *						AS_STRING_WRITE_FLAGS_UPDATE_ONLY are bin-existence
 *						predicates and do not carry over to a source expression.
 * @param __pattern		The regex pattern to match against.
 * @param __replacement	The string to replace with.
 * @param __flags		The regex flags to use.
 * @param __bin			A bin expression to apply this function to.
 * @return (string bin) The string in the bin with the value replaced.
 * @ingroup expression
 */
#define as_exp_string_regex_replace(__policy, __pattern, __replacement, __flags, __bin) \
		_AS_EXP_STRING_MOD_START(AS_STRING_OP_REGEX_REPLACE, 3), \
		_AS_EXP_QUOTED_PAIR(as_exp_str(__pattern), as_exp_str(__replacement)), \
		as_exp_uint(__flags), \
		as_exp_uint(__policy == NULL ? 0 : ((as_string_policy*)(__policy))->flags), \
		__bin

/**
 * Create expression that returns the string representation of __bin, where
 * __bin may be any expression yielding an integer, float, string, boolean, or
 * blob value. Returns AEROSPIKE_ERR_BIN_INCOMPATIBLE_TYPE for any other source
 * type. A blob source whose bytes are not valid UTF-8 returns
 * AEROSPIKE_ERR_OP_NOT_APPLICABLE with AS_SUB_OPNOT_STRING_UTF8_INVALID (11).
 *
 * @param __bin			Operand expression (INT, FLOAT, STR, BOOL, or BLOB).
 * @return (string expression)
 * @ingroup expression
 */
#define as_exp_to_string(__bin) \
		{.op=_AS_EXP_CODE_TO_STRING, .count=2}, \
		__bin

//---------------------------------
// Expression Merge
//---------------------------------

/*
 * Merge precompiled expression into a new expression tree.
 * Useful for storing common precompiled expressions and then reusing
 * these expressions as part of a greater expression.
 *
 * @code
 * // Merge precompiled expression into new expression.
 * as_exp_build(expr, as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(200)));
 * as_exp_build(merged,
 *		as_exp_and(
 *			as_exp_expr(expr),
 *			as_exp_cmp_eq(as_exp_bin_int("b"), as_exp_int(100))));
 * @endcode
 *
 * @param __e	Pre-compiled expression.
 * @ingroup expression
 */
#define as_exp_expr(__e) \
	{.op=_AS_EXP_CODE_MERGE, .v.expr=__e}

//---------------------------------
// Expression Builders
//---------------------------------

/**
 * Declare and build an expression variable.
 *
 * @code
 * // a == 10
 * as_exp_build(expression,
 *     as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(10)));
 * ...
 * as_exp_destroy(expression);
 * @endcode
 *
 * @param __name			Name of the variable to hold the expression
 * @ingroup expression
 */
#define as_exp_build(__name, ...) \
		as_exp* __name; \
		do { \
			as_exp_entry __table__[] = { __VA_ARGS__ }; \
			__name = as_exp_compile(__table__, sizeof(__table__) / sizeof(as_exp_entry)); \
		} while (false)

/**
 * Declare and build an base64 packed expression variable.
 *
 * @code
 * // a == 10
 * as_exp_build_b64(expression,
 *     as_exp_cmp_eq(as_exp_bin_int("a"), as_exp_int(10)));
 * ...
 * as_exp_destroy_b64(expression);
 * @endcode
 *
 * @param __name			Name of the variable to hold the expression
 * @ingroup expression
 */
#define as_exp_build_b64(__name, ...) \
		char* __name; \
		do { \
			as_exp_entry __table__[] = { __VA_ARGS__ }; \
			as_exp* temp = as_exp_compile(__table__, sizeof(__table__) / sizeof(as_exp_entry)); \
			__name = as_exp_compile_b64(temp); \
			as_exp_destroy(temp); \
		} while (false)

#ifdef __cplusplus
} // end extern "C"
#endif
