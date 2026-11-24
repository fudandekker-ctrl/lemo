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
#include "cspark/catalyst/optimizer/special_datetime_values.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr SpecialDatetimeValues::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null special datetime plan");
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::CAST);
    },unknown_rule_id,[&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
        const auto cast=CurrentAccess::get().cast<const Cast>(e);
        if (!cast || !cast->child()->foldable() || cast->child()->data_type().id()!=duckdb::LogicalTypeId::VARCHAR) return {};
        const auto target=cast->data_type();
        if (target!=duckdb::LogicalType::DATE && target!=duckdb::LogicalType::TIMESTAMP && target!=duckdb::LogicalType::TIMESTAMP_TZ) return {};
        const auto value=converter()->convert(cast);
        if (!value) return {};
        if (value->IsNull() || !value->type().EqualsIncludingCollation(target))
            throw CatalystInternalError("native special datetime converter returned an invalid value",cast->origin());
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, *value,cast->type_annotations()); }();
    });
}
} // namespace cspark::catalyst
