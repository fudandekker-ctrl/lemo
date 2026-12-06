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
// Apache Spark 4.0.1 MultiResultExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/multi_result_exec.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"

namespace lemo::execution {
MultiResultExec::GCArgs MultiResultExec::prepare(PlanningOwnerAccess &access, Children children) {
    StoredChildren stored;
    stored.reserve(children.size());
    for (auto child : children) {
        if (!child) throw std::invalid_argument("MultiResultExec requires nonnull children");
        stored.push_back(access.member(child));
    }
    return {capture_origin(), {std::move(stored)}};
}
SparkPlan::Attributes MultiResultExec::output() const {
    const auto inputs = children();
    return inputs.empty() ? Attributes{} : inputs[inputs.size() - 1]->output();
}
std::string MultiResultExec::code_arguments() const {
    std::string result = "[";
    for (size_t i = 0; i < children().size(); ++i) {
        if (i) result += ',';
        result += children()[i]->as_code();
    }
    return result + ']';
}
SparkPlan::Ptr MultiResultExec::copy_with_children(Children replacement) const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<MultiResultExec>::make(access, std::move(replacement));
}
SparkPlan::Ptr MultiResultExec::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("MultiResultExec has no ordinary expression fields");
    return copy_with_children(Children(children().begin(), children().end()));
}
PlanningRDD::Ptr MultiResultExec::do_execute() const {
    const auto inputs = children();
    if (!inputs.empty()) return inputs[inputs.size() - 1]->execute();

    auto access = catalyst::CurrentAccess::get();
    const auto backend = rdd_backend();
    const auto logical = catalyst::NodeFactory<catalyst::LocalRelation>::make(access, Attributes{});
    const auto empty = catalyst::NodeFactory<EmptyRelationExec>::make(access, logical);
    empty->bind_rdd_backend(backend);
    return empty->execute();
}
} // namespace lemo::execution
