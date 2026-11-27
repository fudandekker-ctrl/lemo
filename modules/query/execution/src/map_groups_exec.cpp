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
// Spark 4.0.1 objects.scala MapGroupsExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/map_groups_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::sql::streaming {
namespace {
template<class T> GroupStateTimeout::Ptr timeout(const char *name) {
    auto access = catalyst::CurrentAccess::get();
    return access.host_service<T>(name, [](execution::PlanningOwnerAccess &owner) {
        return catalyst::NodeFactory<T>::make(owner);
    });
}
}
GroupStateTimeout::Ptr GroupStateTimeout::no_timeout() { return timeout<catalyst::NoTimeout>("group_state_timeout.none"); }
GroupStateTimeout::Ptr GroupStateTimeout::processing_time_timeout() { return timeout<catalyst::ProcessingTimeTimeout>("group_state_timeout.processing"); }
GroupStateTimeout::Ptr GroupStateTimeout::event_time_timeout() { return timeout<catalyst::EventTimeTimeout>("group_state_timeout.event"); }
} // namespace lemo::sql::streaming
namespace lemo::execution {
BatchMapGroupsFunction2::GCArgs BatchMapGroupsFunction2::prepare(PlanningOwnerAccess &access,
        StatefulMapGroupsFunction3::Ptr func, sql::streaming::GroupStateTimeout::Ptr timeout, bool watermark) {
    if (!func) throw std::invalid_argument("MapGroupsExec batch adapter requires its function");
    // Source accepts a nullable GroupStateTimeout reference; state validation
    // belongs to the later runtime creation, not to companion construction.
    return Fields(std::make_tuple(access.member(func), access.member(timeout), watermark));
}
MapGroupsFunction2::Result BatchMapGroupsFunction2::apply(const std::any &, IteratorPtr) const {
    // Source creates a fresh GroupStateImpl at each invocation. That runtime is
    // deliberately unavailable, so do not pass a null or fake successful state.
    throw std::logic_error("MapGroupsExec batch GroupState creation is not implemented (definition-only translation)");
}
MapGroupsExec::GCArgs MapGroupsExec::prepare(PlanningOwnerAccess &access, MapGroupsFunction2::Ptr func,
        catalyst::Expression::Ptr key, catalyst::Expression::Ptr value, Attributes grouping, Attributes data,
        catalyst::SortOrder::Ordering order, catalyst::AttributePtr output, Ptr child) {
    auto base = UnaryExecNode::prepare_base(access, child);
    if (!func || !key || !value || !output) throw std::invalid_argument("MapGroupsExec requires its function, deserializers and output attribute");
    const auto store = [&](const auto &values) {
        for (auto item : values) if (!item) throw std::invalid_argument("null MapGroupsExec field expression");
        return catalyst::FieldCodec<std::decay_t<decltype(values)>>::store(access, values);
    };
    return {std::move(base), {access.member(func), access.member(key), access.member(value),
        store(grouping), store(data), store(order), access.member(output)}};
}
PlanningBorrow<const MapGroupsExec> MapGroupsExec::apply(StatefulMapGroupsFunction3::Ptr func,
        catalyst::Expression::Ptr key, catalyst::Expression::Ptr value, Attributes grouping, Attributes data,
        catalyst::SortOrder::Ordering order, catalyst::AttributePtr output, sql::streaming::GroupStateTimeout::Ptr timeout, Ptr child) {
    if (!child) throw std::invalid_argument("MapGroupsExec requires its child");
    bool watermark = false;
    for (auto attribute : child->output()) if (attribute->metadata().contains("spark.watermarkDelayMs")) { watermark = true; break; }
    auto access = catalyst::CurrentAccess::get();
    auto adapted = catalyst::NodeFactory<BatchMapGroupsFunction2>::make(access, func, timeout, watermark);
    return catalyst::NodeFactory<MapGroupsExec>::make(access, adapted, key, value, grouping, data, order, output, child);
}
std::vector<PlanningBorrow<const catalyst::Distribution>> MapGroupsExec::required_child_distribution() const {
    auto access = catalyst::CurrentAccess::get();
    const auto keys = grouping_attributes();
    return {catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access, Expressions(keys.begin(), keys.end()),
        sql::internal::SQLConf::get()->require_all_cluster_keys_for_distribution())};
}
std::vector<catalyst::SortOrder::Ordering> MapGroupsExec::required_child_ordering() const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::SortOrder::Ordering order;
    for (auto key : grouping_attributes()) order.push_back(catalyst::NodeFactory<catalyst::SortOrder>::make(access, key, catalyst::SortDirection::ascending()));
    auto tail = data_order();
    order.insert(order.end(), tail.begin(), tail.end());
    return {order};
}
SparkPlan::Expressions MapGroupsExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(key_deserializer(), value_deserializer(), grouping_attributes(), data_attributes(), data_order(), output_obj_attr());
}
SparkPlan::Ptr MapGroupsExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("MapGroupsExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<MapGroupsExec>::make(access, func(), key_deserializer(), value_deserializer(), grouping_attributes(), data_attributes(), data_order(), output_obj_attr(), children[0]);
}
SparkPlan::Ptr MapGroupsExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto key = rewrite.rewrite(key_deserializer());
    auto value = rewrite.rewrite(value_deserializer());
    auto grouping = rewrite.rewrite(grouping_attributes());
    auto data = rewrite.rewrite(data_attributes());
    auto order = rewrite.rewrite(data_order());
    auto output = rewrite.rewrite(output_obj_attr());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<MapGroupsExec>::make(access, func(), key, value, grouping, data, order, output, child());
}
bool MapGroupsExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const MapGroupsExec &>(other);
    if (!catalyst::CurrentAccess::get().same_identity(func(), plan.func()) || grouping_attributes().size() != plan.grouping_attributes().size() ||
        data_attributes().size() != plan.data_attributes().size() || data_order().size() != plan.data_order().size()) return false;
    const auto ours = expression_arguments(), theirs = plan.expression_arguments();
    for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->fast_equals(*theirs[index])) return false;
    return true;
}
size_t MapGroupsExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(func());
    for (auto count : {grouping_attributes().size(), data_attributes().size(), data_order().size()}) hash = hash * 31U + count;
    for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
    return hash;
}
PlanningRDD::Ptr MapGroupsExec::do_execute() const {
    throw std::logic_error("MapGroupsExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution
