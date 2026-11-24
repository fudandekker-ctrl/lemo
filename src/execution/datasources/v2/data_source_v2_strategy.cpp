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
#include "cspark/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
namespace cspark::execution::datasources::v2 {
namespace c = catalyst;
DataSourceV2Strategy::Candidates DataSourceV2Strategy::apply(const c::LogicalPlan::Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    if (!plan) throw std::invalid_argument("null DataSourceV2Strategy input");
    const auto operation = this->operation()->unapply(plan);
    if (!operation) return {};
    const auto relation = c::CurrentAccess::get().cast<const c::DataSourceV2ScanRelation>(operation->child);
    if (!relation) return {};
    for (const auto &filter : operation->filters) {
        if (filter->tree_pattern_bits().contains_pattern(c::TreePattern::DYNAMIC_PRUNING_EXPRESSION) ||
            filter->tree_pattern_bits().contains_pattern(c::TreePattern::DYNAMIC_PRUNING_SUBQUERY))
            throw c::UnsupportedScanPath("DataSourceV2Strategy runtime filtering is not installed");
    }
    auto scan = c::NodeFactory<BatchScanExec>::make(access, relation->output(), relation->scan(),
        SparkPlan::Expressions{}, relation->ordering(), relation->relation()->table(), relation->key_grouped_partitioning());
    SparkPlan::Ptr result = scan;
    if (!operation->filters.empty()) {
        auto condition = operation->filters.front();
        for (size_t i = 1; i < operation->filters.size(); ++i)
            condition = c::NodeFactory<c::And>::make(access, std::move(condition), operation->filters[i]);
        result = c::NodeFactory<FilterExec>::make(access, std::move(condition), result);
    }
    const auto output = result->output();
    bool same = output.size() == operation->projects.size();
    for (size_t i = 0; same && i < output.size(); ++i)
        same = output[i]->fast_equals(*operation->projects[i]);
    // The source non-columnar branch retains Project for its representation
    // boundary. Here it is a normal native projection, never a row converter.
    if (!same || !scan->supports_columnar()) result = c::NodeFactory<ProjectExec>::make(access, operation->projects, result);
    return {result};
}
} // namespace cspark::execution::datasources::v2
