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
// Apache Spark 4.0.1 ExplainOnlySparkPlan.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/explain_only_spark_plan.hpp"

namespace lemo::execution::datasources::v2 {
ExplainOnlySparkPlan::GCArgs ExplainOnlySparkPlan::prepare(PlanningOwnerAccess &access,
        catalyst::LogicalPlan::Ptr plan) {
    if (!plan) throw std::invalid_argument("ExplainOnlySparkPlan requires its logical plan");
    return {capture_origin(), prepare_children(access, {}), {access.member(plan)}};
}
SparkPlan::Ptr ExplainOnlySparkPlan::copy_with_children(Children replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("ExplainOnlySparkPlan is a leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ExplainOnlySparkPlan>::make(access, to_explain());
}
SparkPlan::Ptr ExplainOnlySparkPlan::copy_with_expressions(Expressions replacement) const {
    if (!replacement.empty()) throw std::invalid_argument("ExplainOnlySparkPlan has no ordinary expression fields");
    return copy_with_children({});
}
bool ExplainOnlySparkPlan::same_parameters(const SparkPlan &other) const {
    return to_explain()->fast_equals(*static_cast<const ExplainOnlySparkPlan &>(other).to_explain());
}
PlanningRDD::Ptr ExplainOnlySparkPlan::do_execute() const {
    // The source also always throws: this node describes a plan for EXPLAIN.
    throw std::logic_error("ExplainOnlySparkPlan cannot execute");
}
} // namespace lemo::execution::datasources::v2
