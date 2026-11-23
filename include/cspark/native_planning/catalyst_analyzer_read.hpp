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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include <duckdb/main/connection.hpp>
namespace cspark {
// Mandatory metadata/binding proof for the currently represented PG read LP.
// Borrows one exclusive idle query connection. This does not mark analyzed,
// read rows/files, rewrite a relation, or invoke the whole-query native planner.
// Bind/schema/internal failures propagate; unsupported input is never fallback.
void validate_native_analyzer_read_plan(duckdb::Connection &, const catalyst::LogicalPlan::Ptr &);
} // namespace cspark
