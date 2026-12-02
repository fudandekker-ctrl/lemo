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
#include "lemo/execution/command_result.hpp"
namespace lemo::catalyst {
CommandResult::GCArgs CommandResult::prepare(PlanningOwnerAccess &access, Attributes output,
        LogicalPlan::Ptr logical, execution::SparkPlan::Ptr physical, execution::CollectedPlanResult::Ptr rows) {
    if (!logical || !physical || !rows) throw std::invalid_argument("CommandResult requires actual command provenance and completed rows");
    LocalRelation::validate_data_output(output, rows->data());
    return {capture_origin(), prepare_children(access, {}), {FieldCodec<Attributes>::store(access, output),
        access.member(logical), access.member(physical), access.member(rows)}};
}
Statistics CommandResult::compute_stats(const StatisticsOptions &) const {
    return Statistics(EstimationUtils::get_size_per_row(output()) * BigInt(rows()->row_count()));
}
std::string CommandResult::arg_string(int32_t maximum) const {
    std::string text;
    const auto attributes = output();
    for (size_t i = 0; i < attributes.size() && i < lemo::catalyst::diagnostic_field_count(maximum); ++i) {
        if (i) text += ", ";
        text += attributes[i]->simple_string(maximum);
    }
    return text;
}
std::string CommandResult::code_arguments() const {
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->as_code(); }
    return attributes + "]," + command_logical_plan()->as_code() + ',' + command_physical_plan()->as_code() +
        ",CompletedNativeRows(count=" + std::to_string(rows()->row_count()) + ')';
}
CommandResult::JsonFields CommandResult::json_fields() const {
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    return {{"output", attributes + ']'}, {"commandLogicalPlan", command_logical_plan()->to_json()},
        {"commandPhysicalPlan", command_physical_plan()->to_json()},
        {"rows", "{\"nativeRowCount\":" + std::to_string(rows()->row_count()) + '}'}};
}
LogicalPlan::Ptr CommandResult::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("CommandResult is a logical leaf");
    auto access = CurrentAccess::get();
    return NodeFactory<CommandResult>::make(access, output(), command_logical_plan(), command_physical_plan(), rows());
}
LogicalPlan::Ptr CommandResult::copy_with_expressions(Expressions expressions) const {
    Attributes attributes;
    if (expressions.size() != output().size()) throw std::invalid_argument("CommandResult output arity changed");
    for (const auto &value : expressions) {
        auto attribute = CurrentAccess::get().cast<const Attribute>(value);
        if (!attribute) throw std::invalid_argument("CommandResult output requires attributes");
        attributes.push_back(attribute);
    }
    auto access = CurrentAccess::get();
    return NodeFactory<CommandResult>::make(access, std::move(attributes), command_logical_plan(), command_physical_plan(), rows());
}
bool CommandResult::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const CommandResult &>(plan);
    const auto left = output(), right = other.output();
    if (left.size() != right.size() || rows()->row_count() != other.rows()->row_count() ||
        !command_logical_plan()->fast_equals(*other.command_logical_plan()) ||
        !command_physical_plan()->fast_equals(*other.command_physical_plan())) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return rows()->data() == other.rows()->data() || rows()->data()->equals(*other.rows()->data());
}
size_t CommandResult::parameter_hash() const {
    size_t hash = command_logical_plan()->hash_code() * 31U + command_physical_plan()->hash_code();
    for (const auto &attribute : output()) hash = hash * 31U + attribute->hash_code();
    return hash * 31U + rows()->row_count();
}
} // namespace lemo::catalyst
