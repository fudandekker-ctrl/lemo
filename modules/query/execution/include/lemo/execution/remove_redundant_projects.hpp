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
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
namespace lemo::execution {
class RemoveRedundantProjects final : public catalyst::Rule<SparkPlan> {
    struct GCArgs { std::string name; std::tuple<std::optional<bool>> fields; };
    friend struct catalyst::NodeFactory<RemoveRedundantProjects>;
    static GCArgs prepare(PlanningOwnerAccess &, std::optional<bool> enabled = {}) {
        return {"org.apache.spark.sql.execution.RemoveRedundantProjects", {enabled}};
    }
public:
    RemoveRedundantProjects(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Rule<SparkPlan>::Trace(v); fields_.Trace(v); }
    Ptr apply(const Ptr &) const override;
private:
    Ptr remove_project(const Ptr &, bool require_ordering) const;
    static bool is_redundant(const ProjectExec &, const SparkPlan &, bool);
    static bool can_remove(const ProjectExec &, const SparkPlan &);
    static bool can_pass_through(const SparkPlan &);
    bool enabled() const { return fields_.get<0>().has_value() ? *fields_.get<0>() : conf()->remove_redundant_projects(); }
    catalyst::PlanningFields<std::optional<bool>> fields_;
};
} // namespace lemo::execution
