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
// Spark 4.0.1 objects.scala CoGroupExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/co_group_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::execution {
CoGroupExec::GCArgs CoGroupExec::prepare(PlanningOwnerAccess &access, CoGroupFunction3::Ptr func,
        catalyst::Expression::Ptr key, catalyst::Expression::Ptr left_deserializer, catalyst::Expression::Ptr right_deserializer,
        Attributes left_group, Attributes right_group, Attributes left_attr, Attributes right_attr,
        catalyst::SortOrder::Ordering left_order, catalyst::SortOrder::Ordering right_order, catalyst::AttributePtr output, Ptr left, Ptr right) {
    auto base = BinaryExecNode::prepare_base(access, left, right);
    if (!func || !key || !left_deserializer || !right_deserializer || !output) throw std::invalid_argument("CoGroupExec requires its function, deserializers and output attribute");
    const auto store = [&](const auto &values) {
        for (auto value : values) if (!value) throw std::invalid_argument("null CoGroupExec field expression");
        return catalyst::FieldCodec<std::decay_t<decltype(values)>>::store(access, values);
    };
    return {std::move(base), {access.member(func), access.member(key), access.member(left_deserializer), access.member(right_deserializer),
        store(left_group), store(right_group), store(left_attr), store(right_attr), store(left_order), store(right_order), access.member(output)}};
}
std::vector<PlanningBorrow<const catalyst::Distribution>> CoGroupExec::required_child_distribution() const {
    auto access = catalyst::CurrentAccess::get();
    auto make = [&](const Attributes &keys) {
        return catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access, Expressions(keys.begin(), keys.end()),
            sql::internal::SQLConf::get()->require_all_cluster_keys_for_distribution());
    };
    auto left = make(left_group());
    auto right = make(right_group());
    return {left, right};
}
std::vector<catalyst::SortOrder::Ordering> CoGroupExec::required_child_ordering() const {
    auto access = catalyst::CurrentAccess::get();
    const auto prefix = [&](const Attributes &keys, catalyst::SortOrder::Ordering order) {
        catalyst::SortOrder::Ordering result;
        for (auto key : keys) result.push_back(catalyst::NodeFactory<catalyst::SortOrder>::make(access, key, catalyst::SortDirection::ascending()));
        result.insert(result.end(), order.begin(), order.end());
        return result;
    };
    auto left = prefix(left_group(), left_order());
    auto right = prefix(right_group(), right_order());
    return {left, right};
}
SparkPlan::Expressions CoGroupExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(key_deserializer(), left_deserializer(), right_deserializer(), left_group(), right_group(),
        left_attr(), right_attr(), left_order(), right_order(), output_obj_attr());
}
SparkPlan::Ptr CoGroupExec::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("CoGroupExec requires two children");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CoGroupExec>::make(access, func(), key_deserializer(), left_deserializer(), right_deserializer(), left_group(), right_group(),
        left_attr(), right_attr(), left_order(), right_order(), output_obj_attr(), children[0], children[1]);
}
SparkPlan::Ptr CoGroupExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto key = rewrite.rewrite(key_deserializer());
    auto left_deser = rewrite.rewrite(left_deserializer());
    auto right_deser = rewrite.rewrite(right_deserializer());
    auto left_keys = rewrite.rewrite(left_group());
    auto right_keys = rewrite.rewrite(right_group());
    auto left_data = rewrite.rewrite(left_attr());
    auto right_data = rewrite.rewrite(right_attr());
    auto left_sort = rewrite.rewrite(left_order());
    auto right_sort = rewrite.rewrite(right_order());
    auto output = rewrite.rewrite(output_obj_attr());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<CoGroupExec>::make(access, func(), key, left_deser, right_deser, left_keys, right_keys,
        left_data, right_data, left_sort, right_sort, output, left(), right());
}
bool CoGroupExec::same_parameters(const SparkPlan &other) const {
    const auto &plan = static_cast<const CoGroupExec &>(other);
    if (!catalyst::CurrentAccess::get().same_identity(func(), plan.func()) || left_group().size() != plan.left_group().size() ||
        right_group().size() != plan.right_group().size() || left_attr().size() != plan.left_attr().size() || right_attr().size() != plan.right_attr().size() ||
        left_order().size() != plan.left_order().size() || right_order().size() != plan.right_order().size()) return false;
    const auto ours = expression_arguments(), theirs = plan.expression_arguments();
    for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->fast_equals(*theirs[index])) return false;
    return true;
}
size_t CoGroupExec::parameter_hash() const {
    size_t hash = catalyst::CurrentAccess::get().identity_hash(func());
    for (auto count : {left_group().size(), right_group().size(), left_attr().size(), right_attr().size(), left_order().size(), right_order().size()}) hash = hash * 31U + count;
    for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
    return hash;
}
PlanningRDD::Ptr CoGroupExec::do_execute() const {
    throw std::logic_error("CoGroupExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution
