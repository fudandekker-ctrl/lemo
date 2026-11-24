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
#include "cspark/catalyst/analysis/keep_legacy_outputs.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr KeepLegacyOutputs::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null KeepLegacyOutputs plan");
    if (!enabled_value()) return plan;
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::COMMAND);
    }, unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
        if (const auto *show = dynamic_cast<const ShowTables *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            auto output = show->output();
            if (output.size() != 3) throw std::logic_error("ShowTables output must have three attributes");
            output[0] = output[0]->with_name("database");
            return show->with_output(std::move(output));
        }
        if (const auto *show = dynamic_cast<const ShowNamespaces *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            auto output = show->output();
            if (output.size() != 1) throw std::logic_error("ShowNamespaces output must have one attribute");
            output[0] = output[0]->with_name("databaseName");
            return show->with_output(std::move(output));
        }
        if (const auto *describe = dynamic_cast<const DescribeNamespace *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            auto output = describe->output();
            if (output.size() != 2) throw std::logic_error("DescribeNamespace output must have two attributes");
            output[0] = output[0]->with_name("database_description_item");
            output[1] = output[1]->with_name("database_description_value");
            return describe->with_output(std::move(output));
        }
        if (const auto *show = dynamic_cast<const ShowTableProperties *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); show && show->property_key()) {
            const auto output = show->output();
            if (output.empty()) throw std::logic_error("ShowTableProperties output must not be empty");
            return show->with_output({output.back()});
        }
        return {};
    });
}
} // namespace cspark::catalyst
