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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"

namespace lemo::catalyst {
// Command.scala logical command families; execution remains a separate owner.
class Command : public LogicalPlan {
public:
    Attributes output() const override { return {}; }
    AttributeSet produced_attributes() const override { return output_set(); }
    Statistics stats(const StatisticsOptions &) const override { return Statistics::dummy(); }
protected:
    Command(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : LogicalPlan(access, std::move(origin)) {}
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::COMMAND}; }
};
class AnalysisContext;
// The context is an analysis-owned protocol input, forward-declared to avoid a
// plans -> analysis implementation dependency. Concrete commands own captured
// metadata and immutable state transitions.
class AnalysisOnlyCommand : public Command {
public:
    virtual bool is_analyzed() const = 0;
    virtual PlanningChildrenView<const LogicalPlan> children_to_analyze() const = 0;
    PlanningChildrenView<const LogicalPlan> children() const final {
        return is_analyzed() ? this->member_view(empty_children_.get<0>()) : children_to_analyze();
    }
    std::vector<AnyPtr> inner_children() const override {
        if (!is_analyzed()) return {};
        const auto saved = children_to_analyze();
        return {saved.begin(), saved.end()};
    }
    void Trace(cppgc::Visitor *visitor) const override { Command::Trace(visitor); empty_children_.Trace(visitor); }
    virtual Ptr mark_as_analyzed(const AnalysisContext &) const = 0;
protected:
    AnalysisOnlyCommand(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : Command(access, std::move(origin)), empty_children_(std::tuple<std::vector<cppgc::Member<const LogicalPlan>>>{}) {}
private:
    PlanningFields<std::vector<cppgc::Member<const LogicalPlan>>> empty_children_;
};
class LeafCommand : public LeafLike<Command> {
protected:
    LeafCommand(PlanningOwnerAccess &access, PreparedOrigin &&origin, LeafLike<Command>::PreparedChildren &&children) noexcept
        : LeafLike(access, std::move(origin), std::move(children)) {}
};
// Source LeafCommand role. The transformer is synchronous and is not retained.
class SupervisingCommandRole {
public:
    virtual ~SupervisingCommandRole() = default;
    virtual LogicalPlan::Ptr with_transformed_supervised_plan(
        const std::function<LogicalPlan::Ptr(const LogicalPlan::Ptr &)> &) const = 0;
};
class SupervisingCommand : public LeafCommand, public SupervisingCommandRole {
protected:
    using LeafCommand::LeafCommand;
public:
    virtual Ptr with_transformed_supervised_plan(const std::function<Ptr(const Ptr &)> &transformer) const = 0;
};
class UnaryCommand : public UnaryLike<Command> {
protected:
    UnaryCommand(PlanningOwnerAccess &access, PreparedOrigin &&origin, UnaryLike<Command>::PreparedChildren &&children) noexcept
        : UnaryLike(access, std::move(origin), std::move(children)) {}
};
class BinaryCommand : public BinaryLike<Command> {
protected:
    BinaryCommand(PlanningOwnerAccess &access, PreparedOrigin &&origin, BinaryLike<Command>::PreparedChildren &&children) noexcept
        : BinaryLike(access, std::move(origin), std::move(children)) {}
};
} // namespace lemo::catalyst
