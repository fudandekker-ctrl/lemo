/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
namespace lemo {
// Shared metadata qualification before default frame resolution and during
// native compilation. The actual engine definition is restored by the caller.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> qualify_native_basic_window_aggregate(
    const catalyst::AggregateExpression &);
// Native ROWS uses BIGINT storage for Spark's signed INTEGER literal offsets.
// The source physical Window requires evaluated literals; no per-row controls.
std::optional<int64_t> native_row_window_offset(const catalyst::Expression::Ptr &);
// ROWS and GROUPS offset values as presented to the native window evaluator.
std::optional<int64_t> native_frame_count(const catalyst::SpecifiedWindowFrame &, bool start);
std::optional<bool> native_frame_count_preceding(const catalyst::SpecifiedWindowFrame &, bool start);
// Direction for a frozen numeric or component-monotone interval RANGE
// offset. NULL selects the peer boundary on either side. Use PRECEDING for
// a NULL start and FOLLOWING for a NULL end as its canonical direction.
std::optional<bool> native_range_window_preceding(const catalyst::Expression::Ptr &, bool start);
std::optional<bool> native_range_window_preceding(const catalyst::SpecifiedWindowFrame &, bool start);
bool native_basic_window_frame_supported(const catalyst::SpecifiedWindowFrame &, bool has_order);
void apply_native_basic_window_frame(duckdb::Connection &, duckdb::BoundWindowExpression &, const catalyst::SpecifiedWindowFrame &);
// Ordinary read profile: bound ranking, value and admitted native aggregates.
// DuckDB owns frame calculation and aggregate state; no state transport.
// Read validation may bind the argument shape directly. Actual tuple-Count
// consumers supply references to their once-evaluated native projection slots.
duckdb::unique_ptr<duckdb::BoundWindowExpression> compile_native_basic_window_expression(
    duckdb::Connection &, const catalyst::WindowExpression &, const catalyst::AttributeSeq &,
    const std::vector<duckdb::unique_ptr<duckdb::Expression>> *prepared_arguments = nullptr);
// EP has one frame description. Reject heterogeneous frames before compilation.
void validate_native_basic_window_frames(
    const std::vector<execution::PlanningBorrow<const catalyst::NamedExpression>> &);
}
