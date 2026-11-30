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
// Apache Spark 4.0.1 DescribeColumnExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/describe_column_exec.hpp"

namespace lemo::execution::datasources::v2 {
DescribeColumnExec::GCArgs DescribeColumnExec::prepare(PlanningOwnerAccess &access,
        QueryExecutionSession::Ptr session, Attributes output, catalyst::AttributePtr column,
        bool is_extended, PlanningBorrow<const catalyst::Table> table) {
    if (!column || !table) throw std::invalid_argument("DescribeColumnExec requires its column and table");
    StoredOutput stored;
    stored.reserve(output.size());
    for (auto attribute : output) {
        if (!attribute) throw std::invalid_argument("DescribeColumnExec requires output attributes");
        stored.push_back(access.member(attribute));
    }
    return {capture_origin(), prepare_children(access, {}), prepare_session(access, session),
        {std::move(stored), access.member(column), is_extended, access.member(table)}};
}
std::string DescribeColumnExec::arg_string(int32_t max_fields) const {
    const auto attributes = output();
    std::string result = "[";
    for (size_t i = 0; i < attributes.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += attributes[i]->simple_string(max_fields);
    }
    if (attributes.size() > lemo::catalyst::diagnostic_field_count(max_fields)) {
        if (max_fields > 0) result += ", ";
        result += "... " + std::to_string(attributes.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields";
    }
    return result + "], " + column()->simple_string(max_fields) +
        (is_extended() ? ", true, " : ", false, ") + table()->name();
}
SparkPlan::Expressions DescribeColumnExec::expression_arguments() const {
    const auto attributes = output();
    Expressions result(attributes.begin(), attributes.end());
    result.push_back(column());
    return result;
}
SparkPlan::Ptr DescribeColumnExec::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("DescribeColumnExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<DescribeColumnExec>::make(access, session(), output(), column(), is_extended(), table());
}
SparkPlan::Ptr DescribeColumnExec::copy_with_expressions(Expressions replacement) const {
    const auto width = output().size();
    if (replacement.size() != width + 1) throw std::invalid_argument("DescribeColumnExec expression field count changed");
    auto access = catalyst::CurrentAccess::get();
    Attributes attributes;
    attributes.reserve(width);
    for (size_t i = 0; i < width; ++i) {
        auto attribute = access.cast<const catalyst::Attribute>(replacement[i]);
        if (!attribute) throw std::invalid_argument("DescribeColumnExec output must remain Attributes");
        attributes.push_back(attribute);
    }
    auto target = access.cast<const catalyst::Attribute>(replacement[width]);
    if (!target) throw std::invalid_argument("DescribeColumnExec column must remain an Attribute");
    return catalyst::NodeFactory<DescribeColumnExec>::make(access, session(), std::move(attributes), target, is_extended(), table());
}
bool DescribeColumnExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const DescribeColumnExec &>(other);
    auto access = catalyst::CurrentAccess::get();
    if (is_extended() != plan.is_extended() || !access.same_identity(table(), plan.table()) ||
        !column()->fast_equals(*plan.column())) return false;
    const auto left = output(), right = plan.output();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t DescribeColumnExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(table());
    hash = hash * 31 + column()->hash_code();
    hash = hash * 31 + size_t(is_extended());
    for (auto attribute : output()) hash = hash * 31 + attribute->hash_code();
    return hash;
}
CollectedPlanResult::Ptr DescribeColumnExec::run() const {
    throw std::logic_error("DescribeColumnExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
