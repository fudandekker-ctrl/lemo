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
// Apache Spark 4.0.1 UpdatingSessionsExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/aggregate/updating_sessions_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"

namespace lemo::execution::aggregate {
namespace {
using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
StoredAttributes store(PlanningOwnerAccess &access, const SparkPlan::Attributes &values) {
    StoredAttributes result;
    result.reserve(values.size());
    for (auto value : values) result.push_back(access.member(value));
    return result;
}
bool same_attribute(catalyst::AttributePtr a, catalyst::AttributePtr b) { return a ? b && a->fast_equals(*b) : !b; }
bool same_attributes(const SparkPlan::Attributes &a, const SparkPlan::Attributes &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!same_attribute(a[i], b[i])) return false;
    return true;
}
}
UpdatingSessionsExec::GCArgs UpdatingSessionsExec::prepare(PlanningOwnerAccess &access, bool streaming,
        std::optional<int32_t> partitions, Attributes groups, catalyst::AttributePtr window, Ptr child, bool require_all) {
    auto base = prepare_base(access, std::move(child));
    Attributes keys, attributes;
    for (auto group : groups) if (!group->semantic_equals(*window)) keys.push_back(group);
    for (auto key : keys) attributes.push_back(key->to_attribute());
    return {std::move(base),
        {streaming, partitions, store(access, groups), access.member(window), require_all},
        {store(access, keys), store(access, attributes)}};
}
std::vector<PlanningBorrow<const catalyst::Distribution>> UpdatingSessionsExec::required_child_distribution() const {
    auto access = catalyst::CurrentAccess::get();
    const auto keys = catalyst::FieldRead<StoredAttributes>::read(access, keys_.get<0>());
    if (keys.empty()) return {catalyst::NodeFactory<catalyst::AllTuples>::make(access)};
    if (is_streaming()) {
        if (!num_shuffle_partitions()) throw std::logic_error(
            "Expected to set the number of partitions before constructing required child distribution!");
        // Same explicit batch-scope boundary as BaseAggregateExec; do not
        // pretend a regular ClusteredDistribution is a state-store layout.
        throw std::logic_error("Stateful streaming session distribution is outside the batch Task backend");
    }
    return {catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access,
        Expressions(keys.begin(), keys.end()), require_all_cluster_keys())};
}
std::vector<catalyst::SortOrder::Ordering> UpdatingSessionsExec::required_child_ordering() const {
    auto access = catalyst::CurrentAccess::get();
    auto attributes = catalyst::FieldRead<StoredAttributes>::read(access, keys_.get<1>());
    attributes.push_back(session_expression());
    catalyst::SortOrder::Ordering ordering;
    for (auto attribute : attributes) ordering.push_back(catalyst::NodeFactory<catalyst::SortOrder>::make(access, attribute, catalyst::SortDirection::ascending()));
    return {ordering};
}
SparkPlan::Expressions UpdatingSessionsExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(grouping_expression(), session_expression());
}
SparkPlan::Ptr UpdatingSessionsExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("UpdatingSessionsExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<UpdatingSessionsExec>::make(access, is_streaming(), num_shuffle_partitions(),
        grouping_expression(), session_expression(), children[0], require_all_cluster_keys());
}
SparkPlan::Ptr UpdatingSessionsExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto groups = rewrite.rewrite(grouping_expression());
    auto window = rewrite.rewrite(session_expression());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<UpdatingSessionsExec>::make(access, is_streaming(), num_shuffle_partitions(),
        groups, window, child(), require_all_cluster_keys());
}
bool UpdatingSessionsExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const UpdatingSessionsExec &>(other);
    return is_streaming() == plan.is_streaming() && num_shuffle_partitions() == plan.num_shuffle_partitions() &&
        same_attributes(grouping_expression(), plan.grouping_expression()) && same_attribute(session_expression(), plan.session_expression());
}
size_t UpdatingSessionsExec::parameter_hash() const {
    size_t hash = is_streaming();
    auto append = [&](size_t value) { hash = 31 * hash + value; };
    append(num_shuffle_partitions().has_value()); append(num_shuffle_partitions() ? std::hash<int32_t>{}(*num_shuffle_partitions()) : 0);
    const auto groups = grouping_expression(); append(groups.size());
    for (auto group : groups) append(group ? group->hash_code() : 0);
    append(session_expression() ? session_expression()->hash_code() : 0);
    return hash;
}
std::string UpdatingSessionsExec::arg_string(int32_t max_fields) const {
    return "groups=" + std::to_string(grouping_expression().size()) + ", session=" +
        (session_expression() ? session_expression()->simple_string(max_fields) : "null");
}
SparkPlan::JsonFields UpdatingSessionsExec::json_fields() const {
    return {{"isStreaming", is_streaming() ? "true" : "false"},
        {"numShufflePartitions", num_shuffle_partitions() ? std::to_string(*num_shuffle_partitions()) : "null"}};
}
PlanningRDD::Ptr UpdatingSessionsExec::do_execute() const {
    throw std::logic_error("UpdatingSessionsExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::aggregate
