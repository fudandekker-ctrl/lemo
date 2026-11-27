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
// Apache Spark 4.0.1 MergingSessionsExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/aggregate/merging_sessions_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"

namespace lemo::execution::aggregate {
namespace {
template<class T> bool same_expression(PlanningBorrow<const T> a, PlanningBorrow<const T> b) {
    return a ? b && a->fast_equals(*b) : !b;
}
template<class T> bool same_sequence(const std::vector<T> &a, const std::vector<T> &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!same_expression(a[i], b[i])) return false;
    return true;
}
template<class T> size_t sequence_hash(const std::vector<T> &values) {
    size_t result = values.size();
    for (auto value : values) result = 31 * result + (value ? value->hash_code() : 0);
    return result;
}
}
MergingSessionsExec::GCArgs MergingSessionsExec::prepare(PlanningOwnerAccess &access,
        std::optional<Expressions> required, bool streaming, std::optional<int32_t> partitions,
        NamedList groups, PlanningBorrow<const catalyst::NamedExpression> window, AggregateList aggregates,
        Attributes attributes, int32_t offset, NamedList results, Ptr child,
        catalyst::AliasProjectionOptions options, bool require_all) {
    return prepare(access, std::move(required), streaming, partitions, std::move(groups), window,
        std::move(aggregates), std::move(attributes), offset, std::move(results), std::move(child), options, require_all,
        SessionCapture{QueryExecutionSession::active_session()});
}
MergingSessionsExec::GCArgs MergingSessionsExec::prepare(PlanningOwnerAccess &access,
        std::optional<Expressions> required, bool streaming, std::optional<int32_t> partitions,
        NamedList groups, PlanningBorrow<const catalyst::NamedExpression> window, AggregateList aggregates,
        Attributes attributes, int32_t offset, NamedList results, Ptr child,
        catalyst::AliasProjectionOptions options, bool require_all, SessionCapture captured) {
    // Source Seq.diff removes one structurally equal occurrence, not all
    // semantically equivalent attributes. This is an eager derived val.
    auto keys = groups;
    const auto found = std::find_if(keys.begin(), keys.end(), [&](auto key) { return same_expression(key, window); });
    if (found != keys.end()) keys.erase(found);
    std::optional<StoredExpressions> stored_required;
    if (required) stored_required = store_sequence(access, *required);
    return {prepare_base(access, options, std::move(child)),
        {std::move(stored_required), streaming, partitions, store_sequence(access, groups), access.member(window),
         store_sequence(access, aggregates), store_sequence(access, attributes), offset,
         store_sequence(access, results), require_all}, store_sequence(access, keys), access.member(captured.session)};
}
MergingSessionsExec::MergingSessionsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Base(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))),
      keys_(std::make_tuple(std::move(args.keys))), session_(args.session) {}
metric::SQLMetricMap MergingSessionsExec::metrics() const {
    auto &cached = metrics_.get<0>();
    if (cached) return cached->get().get();
    auto session = catalyst::CurrentAccess::get().local(session_);
    if (!session) throw std::logic_error("MergingSessionsExec metrics require the construction Session");
    auto context = session->spark_context();
    if (!context) throw std::logic_error("MergingSessionsExec metrics require the actual SparkContext");
    metric::SQLMetricMap result{{"numOutputRows", metric::SQLMetrics::create_metric(*context, "number of output rows")}};
    cached.emplace(catalyst::qualify_native(metric::SQLMetricMapLease::acquire(result)));
    return cached->get().get();
}
std::vector<catalyst::SortOrder::Ordering> MergingSessionsExec::required_child_ordering() const {
    auto access = catalyst::CurrentAccess::get();
    auto keys = catalyst::FieldRead<StoredNamed>::read(access, keys_.get<0>());
    keys.push_back(session_expression());
    catalyst::SortOrder::Ordering ordering;
    for (auto key : keys) ordering.push_back(catalyst::NodeFactory<catalyst::SortOrder>::make(access, key, catalyst::SortDirection::ascending()));
    return {ordering};
}
SparkPlan::Expressions MergingSessionsExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(required_child_distribution_expressions(), grouping_expressions(),
        session_expression(), aggregate_expressions(), aggregate_attributes(), result_expressions());
}
SparkPlan::Ptr MergingSessionsExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("MergingSessionsExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<MergingSessionsExec>::make(access, required_child_distribution_expressions(), is_streaming(),
        num_shuffle_partitions(), grouping_expressions(), session_expression(), aggregate_expressions(), aggregate_attributes(),
        initial_input_buffer_offset(), result_expressions(), children[0], alias_projection_options(),
        require_all_cluster_keys_for_distribution(), session_for_copy());
}
SparkPlan::Ptr MergingSessionsExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto required = rewrite.rewrite(required_child_distribution_expressions());
    auto groups = rewrite.rewrite(grouping_expressions());
    auto window = rewrite.rewrite(session_expression());
    auto aggregates = rewrite.rewrite(aggregate_expressions());
    auto attributes = rewrite.rewrite(aggregate_attributes());
    auto results = rewrite.rewrite(result_expressions());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<MergingSessionsExec>::make(access, required, is_streaming(), num_shuffle_partitions(),
        groups, window, aggregates, attributes, initial_input_buffer_offset(), results, child(), alias_projection_options(),
        require_all_cluster_keys_for_distribution(), session_for_copy());
}
bool MergingSessionsExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const MergingSessionsExec &>(other);
    const auto a = required_child_distribution_expressions(), b = plan.required_child_distribution_expressions();
    return a.has_value() == b.has_value() && (!a || same_sequence(*a, *b)) && is_streaming() == plan.is_streaming() &&
        num_shuffle_partitions() == plan.num_shuffle_partitions() && same_sequence(grouping_expressions(), plan.grouping_expressions()) &&
        same_expression(session_expression(), plan.session_expression()) && same_sequence(aggregate_expressions(), plan.aggregate_expressions()) &&
        same_sequence(aggregate_attributes(), plan.aggregate_attributes()) && initial_input_buffer_offset() == plan.initial_input_buffer_offset() &&
        same_sequence(result_expressions(), plan.result_expressions());
}
size_t MergingSessionsExec::parameter_hash() const {
    const auto required = required_child_distribution_expressions();
    size_t hash = required.has_value();
    auto append = [&](size_t value) { hash = 31 * hash + value; };
    append(required ? sequence_hash(*required) : 0); append(is_streaming());
    append(num_shuffle_partitions().has_value()); append(num_shuffle_partitions() ? std::hash<int32_t>{}(*num_shuffle_partitions()) : 0);
    append(sequence_hash(grouping_expressions())); append(session_expression() ? session_expression()->hash_code() : 0);
    append(sequence_hash(aggregate_expressions())); append(sequence_hash(aggregate_attributes()));
    append(std::hash<int32_t>{}(initial_input_buffer_offset())); append(sequence_hash(result_expressions()));
    return hash;
}
std::string MergingSessionsExec::arg_string(size_t max_fields) const {
    return "groups=" + Base::field("", as_expressions(grouping_expressions()), max_fields) + ", session=" +
        (session_expression() ? session_expression()->simple_string(max_fields) : "null");
}
SparkPlan::JsonFields MergingSessionsExec::json_fields() const {
    return {{"isStreaming", is_streaming() ? "true" : "false"},
        {"numShufflePartitions", num_shuffle_partitions() ? std::to_string(*num_shuffle_partitions()) : "null"},
        {"initialInputBufferOffset", std::to_string(initial_input_buffer_offset())}};
}
PlanningRDD::Ptr MergingSessionsExec::do_execute() const {
    throw std::logic_error("MergingSessionsExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::aggregate
