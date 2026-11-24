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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include <functional>
namespace cspark::catalyst {
class Aggregate;
// The aggregate-specific implementation is owned by the logical-plan library.
// Native type capability is supplied by the query's semantic binding context.
class ExprUtils {
public:
    using GroupingTypeCheck = PlanningClosure<TypeCheckResult(const duckdb::LogicalType &)>;
    static void assert_valid_aggregation(const Aggregate &, const GroupingTypeCheck & = {});
};
} // namespace cspark::catalyst
