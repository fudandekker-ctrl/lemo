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
#include "cspark/execution/reused_subquery_exec.hpp"
namespace cspark::execution {
ReusedSubqueryExec::ReusedSubqueryExec(std::shared_ptr<const BaseSubqueryExec> child)
    : LeafLike(Children{}), child_(std::move(child)) {
    if (!child_) throw std::invalid_argument("ReusedSubqueryExec requires a subquery");
}
const std::string &ReusedSubqueryExec::name() const {
    return static_cast<const BaseSubqueryExec &>(*child_).name();
}
SparkPlan::Ptr ReusedSubqueryExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ReusedSubqueryExec is a leaf");
    return std::make_shared<ReusedSubqueryExec>(std::static_pointer_cast<const BaseSubqueryExec>(child_));
}
SparkPlan::Ptr ReusedSubqueryExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("ReusedSubqueryExec has no ordinary expressions");
    return copy_with_children({});
}
bool ReusedSubqueryExec::same_parameters(const SparkPlan &plan) const {
    return child_->fast_equals(*static_cast<const ReusedSubqueryExec &>(plan).child_);
}
std::string ReusedSubqueryExec::verbose_string_with_operator_id(size_t fields) const {
    const auto arguments = arg_string(fields);
    return "\n" + formatted_node_name() + "\n" + format_field("Output", output()) + "\n" +
        (arguments.empty() ? "" : "Arguments: " + arguments + "\n");
}
} // namespace cspark::execution
