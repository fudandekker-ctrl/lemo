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
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/plans/logical/set_operation_backend.hpp"
namespace lemo::catalyst {
class ReplaceExceptWithFilter final : public Rule<LogicalPlan> {
    struct GCArgs { std::string rule_name; };
    friend struct NodeFactory<ReplaceExceptWithFilter>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.catalyst.optimizer.ReplaceExceptWithFilter"};
    }
public:
    ReplaceExceptWithFilter(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)) {}
    Ptr apply(const Ptr &) const override;
};
class ReplaceDeduplicateWithAggregate final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const SetOperationBackend>> fields; };
    friend struct NodeFactory<ReplaceDeduplicateWithAggregate>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const SetOperationBackend> backend) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.ReplaceDeduplicateWithAggregate");
        if (!backend) throw std::invalid_argument("missing native set-operation backend");
        return {std::move(rule_name), {access.member(backend)}};
    }
public:
    ReplaceDeduplicateWithAggregate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const SetOperationBackend> backend() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const SetOperationBackend>> fields_;
};
class ReplaceIntersectWithSemiJoin final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const SetOperationBackend>> fields; };
    friend struct NodeFactory<ReplaceIntersectWithSemiJoin>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const SetOperationBackend> backend) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.ReplaceIntersectWithSemiJoin");
        if (!backend) throw std::invalid_argument("missing native set-operation backend");
        return {std::move(rule_name), {access.member(backend)}};
    }
public:
    ReplaceIntersectWithSemiJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const SetOperationBackend> backend() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const SetOperationBackend>> fields_;
};
class ReplaceExceptWithAntiJoin final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const SetOperationBackend>> fields; };
    friend struct NodeFactory<ReplaceExceptWithAntiJoin>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const SetOperationBackend> backend) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.ReplaceExceptWithAntiJoin");
        if (!backend) throw std::invalid_argument("missing native set-operation backend");
        return {std::move(rule_name), {access.member(backend)}};
    }
public:
    ReplaceExceptWithAntiJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const SetOperationBackend> backend() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const SetOperationBackend>> fields_;
};
class RewriteExceptAll final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const SetOperationBackend>> fields; };
    friend struct NodeFactory<RewriteExceptAll>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const SetOperationBackend> backend) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.RewriteExceptAll");
        if (!backend) throw std::invalid_argument("missing native set-operation backend");
        return {std::move(rule_name), {access.member(backend)}};
    }
public:
    RewriteExceptAll(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const SetOperationBackend> backend() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const SetOperationBackend>> fields_;
};
class RewriteIntersectAll final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string rule_name; std::tuple<cppgc::Member<const SetOperationBackend>> fields; };
    friend struct NodeFactory<RewriteIntersectAll>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const SetOperationBackend> backend) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.RewriteIntersectAll");
        if (!backend) throw std::invalid_argument("missing native set-operation backend");
        return {std::move(rule_name), {access.member(backend)}};
    }
public:
    RewriteIntersectAll(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const SetOperationBackend> backend() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const SetOperationBackend>> fields_;
};
} // namespace lemo::catalyst
