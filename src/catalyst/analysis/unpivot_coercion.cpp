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
#include "cspark/catalyst/analysis/unpivot_coercion.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr UnpivotCoercion::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null Unpivot coercion plan");
    return plan->resolve_operators([&](const Ptr &p) { return apply_locally(p); });
}
std::optional<LogicalPlan::Ptr> UnpivotCoercion::apply_locally(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null local Unpivot coercion plan");
    const auto up = CurrentAccess::get().cast<const Unpivot>(plan);
    if (!up || !up->can_be_coercioned() || up->values_type_coercioned()) return {};
    if (!finder()) throw std::logic_error("native Unpivot common type binding is not configured");
    const auto ids_snapshot = up->ids();
    const auto values_snapshot = up->values();
    std::vector<std::optional<AnnotatedType>> targets;
    for (size_t i = 0; i < values_snapshot->front().size(); ++i) {
        std::vector<AnnotatedType> inputs;
        for (const auto &row : *values_snapshot) inputs.emplace_back(row.at(i)->data_type(), row.at(i)->type_annotations());
        targets.push_back(finder()(inputs));
    }
    auto values = *values_snapshot;
    for (auto &row : values) for (size_t i = 0; i < row.size(); ++i) {
        const auto &target = targets.at(i); const auto value = row[i];
        if (target && !(AnnotatedType(value->data_type(), value->type_annotations()) == *target)) {
            auto converted = cast(value, target->native_type)->with_target_annotations(target->annotations);
            row[i] = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, std::move(converted), value->name()); }();
        }
    }
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Unpivot>::make(access, ids_snapshot, std::move(values), up->aliases(), up->variable_column_name(), up->value_column_names(), up->child()); }();
}
} // namespace cspark::catalyst
