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
#include "cspark/spark_task/scan.hpp"
#include "cspark/spark_task/input.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
namespace cspark {
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_scan_input(duckdb::Connection &connection,
    const execution::datasources::v2::BatchScanExec &scan, const NativeTaskSource &source,
    duckdb::Binder &owner, const std::vector<uint32_t> &mapping) {
    catalyst::validate_scan_output(*scan.scan(), scan.output());
    return compile_native_boundary_input(connection, scan.output(), source, owner, mapping);
}
}
