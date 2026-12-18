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

#include <aerospike/as_atomic.h>
#include <citrusleaf/alloc.h>

#ifdef __cplusplus
extern "C" {
#endif

//---------------------------------
// Types
//---------------------------------

typedef uint8_t as_latency_type;

/**
 * Connection-open latency is recorded per node in as_node.conn_latency. The
 * namespace and command latency[AS_LATENCY_TYPE_CONN] slots are deprecated.
 * They are not recorded, read as zero, and will be removed in a future major
 * release. AS_LATENCY_TYPE_CONN remains the type of as_node.conn_latency.
 */
#define AS_LATENCY_TYPE_CONN 0
#define AS_LATENCY_TYPE_WRITE 1
#define AS_LATENCY_TYPE_READ 2
#define AS_LATENCY_TYPE_BATCH 3
#define AS_LATENCY_TYPE_QUERY 4
#define AS_LATENCY_TYPE_NONE 5
#define AS_LATENCY_TYPE_MAX 5

/**
 * @private
 * Start time of a latency sample that is not taken. Start times come from
 * cf_getns(), which never returns 0.
 */
#define AS_LATENCY_NOT_STARTED 0

/**
 * Histogram bucket unit. Default is milliseconds, matching learn-metrics.
 */
typedef enum as_metrics_latency_unit_e {
	AS_METRICS_LATENCY_MILLISECONDS = 0,
	AS_METRICS_LATENCY_MICROSECONDS = 1
} as_metrics_latency_unit;

/**
 * Latency histogram for a command group.
 * Latency histogram counts are cumulative and not reset on each metrics snapshot interval
 */
typedef struct as_latency_s {
	uint32_t ref_count;
	uint8_t shift;
	uint8_t size;
	as_metrics_latency_unit unit;

	/**
	 * Sum, count, min, and max of the recorded samples, in the histogram unit.
	 * min is UINT64_MAX until the first sample. See as_metrics_latency_snapshot.
	 */
	uint64_t sum;
	uint64_t count;
	uint64_t min;
	uint64_t max;
	uint64_t buckets[];
} as_latency;

//---------------------------------
// Functions
//---------------------------------

/**
 * Reserver latency histogram.
 */
static inline as_latency*
as_latency_reserve(as_latency* latency)
{
	as_latency* lat = (as_latency*)as_load_ptr((void* const*)&latency);
	as_incr_uint32(&lat->ref_count);
	return lat;
}

/**
 * Release latency histogram.
 */
static inline void
as_latency_release(as_latency* latency)
{
	if (as_aaf_uint32_rls(&latency->ref_count, -1) == 0) {
		as_fence_acq();
		cf_free(latency);
	}
}

/**
 * Retrieve specified bucket using atomics.
 */
static inline uint64_t
as_latency_get_bucket(as_latency* latency, uint32_t index)
{
	return as_load_uint64(&latency->buckets[index]);
}

/**
 * Convert latency_type to string version for printing to the output file
 */
AS_EXTERN char*
as_latency_type_to_string(as_latency_type type);

struct as_cluster_s;
struct as_metrics_policy_s;

/**
 * @private
 * Allocate a zeroed latency histogram. The caller owns the initial reference.
 */
AS_EXTERN as_latency*
as_latency_create(uint8_t columns, uint8_t shift, as_metrics_latency_unit unit);

/**
 * @private
 * Add one elapsed sample. No-op when latency is NULL.
 */
AS_EXTERN void
as_latency_add(as_latency* latency, uint64_t elapsed_nanos);

/**
 * @private
 * Publish slot and garbage-collect the previous histogram on cluster.
 */
void
as_latency_gc_publish(struct as_cluster_s* cluster, as_latency** slot, as_latency* latency_new);

/**
 * @private
 * Reset slot to the policy shape. See as_latency_gc_publish() when the histogram is replaced.
 */
void
as_latency_gc_init(
	struct as_cluster_s* cluster, as_latency** slot, const struct as_metrics_policy_s* policy
	);

#ifdef __cplusplus
} // end extern "C"
#endif
