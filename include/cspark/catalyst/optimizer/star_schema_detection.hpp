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
#include "cspark/catalyst/planning/operation_patterns.hpp"
#include "cspark/catalyst/planning/patterns.hpp"

namespace cspark::catalyst {
struct StarSchemaDetectionOptions {
    StatisticsOptions statistics;
    double fact_table_ratio = 0.9;
    double ndv_max_error = 0.05;
    CollapseProjectOptions collapse_project;
};
// Fixed StarSchemaDetection.scala. This inspects/reorders a sequence of items;
// it neither creates Join nodes nor executes data or installs optimizer rules.
class StarSchemaDetection final : public PredicateHelper {
public:
    using Plans = std::vector<LogicalPlan::Ptr>;
    using Input = ExtractFiltersAndInnerJoins::Input;
    explicit StarSchemaDetection(StarSchemaDetectionOptions options = {}) : options_(std::move(options)) {}
    Plans find_star_joins(const Plans &, const Expression::Children &) const;
    std::vector<Input> reorder_star_joins(const std::vector<Input> &, const Expression::Children &) const;
private:
    bool is_unique(const AttributePtr &, const LogicalPlan::Ptr &) const;
    AttributePtr find_leaf_node_col(const AttributePtr &, const LogicalPlan::Ptr &) const;
    bool has_statistics(const AttributePtr &, const LogicalPlan::Ptr &) const;
    static Expression::Children find_join_conditions(const LogicalPlan::Ptr &, const LogicalPlan::Ptr &,
        const Expression::Children &);
    bool is_selective_star_join(const Plans &, const Expression::Children &) const;
    std::optional<BigInt> get_table_access_cardinality(const LogicalPlan::Ptr &) const;
    const StarSchemaDetectionOptions options_;
};
} // namespace cspark::catalyst
