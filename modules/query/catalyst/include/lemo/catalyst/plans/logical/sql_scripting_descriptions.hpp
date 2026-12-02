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
// Source self-type role. CompoundBody also belongs to Command; a plain
// interface avoids two LogicalPlan/GC roots in that source composition.
class CompoundPlanStatement {
public:
    virtual ~CompoundPlanStatement() = default;
};
class CompoundPlanNode : public LogicalPlan, public CompoundPlanStatement {
protected:
    using LogicalPlan::LogicalPlan;
};
class SingleStatement final : public CompoundPlanNode {
private:
    struct GCArgs { PreparedOrigin origin; std::tuple<cppgc::Member<const LogicalPlan>> fields; };
    friend struct NodeFactory<SingleStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr parsed_plan) {
        if (!parsed_plan) throw std::invalid_argument("SingleStatement requires its parsed plan");
        return {capture_origin(), {access.member(parsed_plan)}};
    }
public:
    SingleStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CompoundPlanNode(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Ptr parsed_plan() const { return CurrentAccess::get().local(fields_.get<0>()); }
    PlanningChildrenView<const LogicalPlan> children() const override { return parsed_plan()->children(); }
    Attributes output() const override { return parsed_plan()->output(); }
    std::u16string get_text() const {
        const auto &source = origin();
        if (!source.sql_text || !source.start_index || !source.stop_index)
            throw std::logic_error("SingleStatement.getText requires SQL text and start/stop indices");
        const auto start = *source.start_index, stop = *source.stop_index;
        // Source substring(start, stop + 1) accepts an empty interval. Check
        // bounds before incrementing the inclusive end, preserving UTF-16 units.
        if (start < 0 || stop < -1 || uint64_t(start) > source.sql_text->size() ||
                (stop >= 0 && uint64_t(stop) >= source.sql_text->size()) || start > stop + 1)
            throw std::out_of_range("SingleStatement SQL text indices out of range");
        return source.sql_text->substr(size_t(start), size_t(stop + 1 - start));
    }
    Ptr clone() const override {
        // Spark clone only clones product fields recognized by containsChild;
        // parsedPlan is not one of its own exposed children, so it stays shared.
        return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
            auto access = CurrentAccess::get();
            auto result = NodeFactory<SingleStatement>::make(access, parsed_plan());
            result->copy_tags_from(*this);
            return result;
        });
    }
    void Trace(cppgc::Visitor *visitor) const override { CompoundPlanNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SingleStatement"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return parsed_plan()->as_code(); }
    JsonFields json_fields() const override { return {{"parsedPlan", parsed_plan()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SingleStatement>::make(access, parsed_plan()->with_new_children(std::move(children)));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("SingleStatement has no direct expressions");
        auto access = CurrentAccess::get();
        return NodeFactory<SingleStatement>::make(access, parsed_plan());
    }
    bool same_parameters(const LogicalPlan &plan) const override { return parsed_plan()->fast_equals(*static_cast<const SingleStatement &>(plan).parsed_plan()); }
    size_t parameter_hash() const override { return parsed_plan()->hash_code(); }
private:
    PlanningFields<cppgc::Member<const LogicalPlan>> fields_;
};
class LeaveStatement final : public LeafLike<CompoundPlanNode> {
private:
    using Base = LeafLike<CompoundPlanNode>;
    struct GCArgs { PreparedOrigin origin; Base::PreparedChildren children; std::tuple<std::string> fields; };
    friend struct NodeFactory<LeaveStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string label) {
        return {capture_origin(), Base::prepare_children(access, {}), {std::move(label)}};
    }
public:
    LeaveStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &label() const { return fields_.get<0>(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "LeaveStatement"; }
    std::string arg_string(int32_t) const override { return quote_json(label()); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"label", quote_json(label())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("LeaveStatement has no children");
        auto access = CurrentAccess::get();
        return NodeFactory<LeaveStatement>::make(access, label());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("LeaveStatement has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const LeaveStatement &>(plan);
        return label() == other.label();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(label()); }
private:
    PlanningFields<std::string> fields_;
};
class IterateStatement final : public LeafLike<CompoundPlanNode> {
private:
    using Base = LeafLike<CompoundPlanNode>;
    struct GCArgs { PreparedOrigin origin; Base::PreparedChildren children; std::tuple<std::string> fields; };
    friend struct NodeFactory<IterateStatement>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string label) {
        return {capture_origin(), Base::prepare_children(access, {}), {std::move(label)}};
    }
public:
    IterateStatement(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &label() const { return fields_.get<0>(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "IterateStatement"; }
    std::string arg_string(int32_t) const override { return quote_json(label()); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"label", quote_json(label())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("IterateStatement has no children");
        auto access = CurrentAccess::get();
        return NodeFactory<IterateStatement>::make(access, label());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("IterateStatement has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const IterateStatement &>(plan);
        return label() == other.label();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(label()); }
private:
    PlanningFields<std::string> fields_;
};
class ErrorCondition final : public LeafLike<CompoundPlanNode> {
private:
    using Base = LeafLike<CompoundPlanNode>;
    struct GCArgs { PreparedOrigin origin; Base::PreparedChildren children; std::tuple<std::string, std::string> fields; };
    friend struct NodeFactory<ErrorCondition>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string condition_name, std::string sql_state) {
        return {capture_origin(), Base::prepare_children(access, {}), {std::move(condition_name), std::move(sql_state)}};
    }
public:
    ErrorCondition(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &condition_name() const { return fields_.get<0>(); }
    const std::string &sql_state() const { return fields_.get<1>(); }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ErrorCondition"; }
    std::string arg_string(int32_t) const override { return quote_json(condition_name()) + ',' + quote_json(sql_state()); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"conditionName", quote_json(condition_name())}, {"sqlState", quote_json(sql_state())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ErrorCondition has no children");
        auto access = CurrentAccess::get();
        return NodeFactory<ErrorCondition>::make(access, condition_name(), sql_state());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ErrorCondition has no expressions");
        return copy_with_children({});
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ErrorCondition &>(plan);
        return condition_name() == other.condition_name() && sql_state() == other.sql_state();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(condition_name()) * 31U + std::hash<std::string>{}(sql_state()); }
private:
    PlanningFields<std::string, std::string> fields_;
};
} // namespace lemo::catalyst
