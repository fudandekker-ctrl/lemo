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
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace duckdb { class Connection; }
namespace cspark {
struct NativeTaskSource;
// Compile a metadata-only source occurrence for one explicit physical boundary.
// source.port is the Task input occurrence, not a table/SourceId. The Stage owner
// supplies its frozen full physical schema and optional logical-to-physical map.
// No paths, partitions, files, rows or tasks are discovered by this helper.
// Bind and region indexes must use the same Task Binder; independent occurrences
// need distinct ports and fresh native trees even when source identity is equal.
// Empty mapping means exact identity layout, never inferred name matching.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_scan_input(
    duckdb::Connection &, const execution::datasources::v2::BatchScanExec &,
    const NativeTaskSource &, duckdb::Binder &task_index_owner,
    const std::vector<uint32_t> &output_to_source_column = {});
} // namespace cspark
