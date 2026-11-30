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
#include "lemo/execution/reused_subquery_exec.hpp"
namespace lemo::execution {
ReusedSubqueryExec::Prepared ReusedSubqueryExec::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const BaseSubqueryExec> child) {
    if (!child) throw std::invalid_argument("ReusedSubqueryExec requires a subquery");
    return {{capture_origin(), prepare_children(access, {}), {access.member(child)}}};
}
ReusedSubqueryExec::ReusedSubqueryExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
CollectedSubqueryResult::Ptr ReusedSubqueryExec::execute_collect() const {
    return static_cast<const BaseSubqueryExec &>(*child()).execute_collect();
}
const std::string &ReusedSubqueryExec::name() const {
    return static_cast<const BaseSubqueryExec &>(*child()).name();
}
SparkPlan::Ptr ReusedSubqueryExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ReusedSubqueryExec is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ReusedSubqueryExec>::make(access, access.cast<const BaseSubqueryExec>(child()));
}
SparkPlan::Ptr ReusedSubqueryExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("ReusedSubqueryExec has no ordinary expressions");
    return copy_with_children({});
}
bool ReusedSubqueryExec::same_parameters(const SparkPlan &plan) const {
    return child()->fast_equals(*static_cast<const ReusedSubqueryExec &>(plan).child());
}
std::string ReusedSubqueryExec::verbose_string_with_operator_id(int32_t fields) const {
    const auto arguments = arg_string(fields);
    return "\n" + formatted_node_name() + "\n" + format_field("Output", output()) + "\n" +
        (arguments.empty() ? "" : "Arguments: " + arguments + "\n");
}
} // namespace lemo::execution
