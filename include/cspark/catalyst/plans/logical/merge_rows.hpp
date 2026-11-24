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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"
namespace cspark::catalyst {
class MergeRows final : public UnaryNode {
public:
    class Instruction;
    class Keep;
    class Discard;
    class Split;
    using Instructions = std::vector<PlanningBorrow<const Instruction>>;
    struct Options { bool case_sensitive = false; };
private:
    using StoredInstructions = std::vector<cppgc::Member<const Instruction>>;
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    using StoredFields = std::tuple<cppgc::Member<const Expression>, cppgc::Member<const Expression>,
        StoredInstructions, StoredInstructions, StoredInstructions, bool, StoredOutput, bool>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        StoredFields fields;
    };
    friend struct NodeFactory<MergeRows>;
    static GCArgs prepare(PlanningOwnerAccess &, Expression::Ptr, Expression::Ptr, Instructions,
        Instructions, Instructions, bool, Attributes, Ptr, Options);
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr source, Expression::Ptr target,
        Instructions matched, Instructions not_matched, Instructions by_source, bool cardinality, Attributes output, Ptr child) {
        return prepare(access, std::move(source), std::move(target), std::move(matched), std::move(not_matched),
            std::move(by_source), cardinality, std::move(output), std::move(child), Options{});
    }
public:
    MergeRows(PlanningOwnerAccess &, GCArgs &&) noexcept;
    inline static constexpr const char *row_id = "__row_id";
    Expression::Ptr is_source_row_present() const;
    Expression::Ptr is_target_row_present() const;
    Instructions matched_instructions() const;
    Instructions not_matched_instructions() const;
    Instructions not_matched_by_source_instructions() const;
    bool check_cardinality() const { return fields_.get<5>(); }
    Options options() const { return {fields_.get<7>()}; }
    Instructions instructions() const;
    std::vector<Expressions> outputs() const;
    Attributes output() const override;
    AttributeSet produced_attributes() const override;
    AttributeSet references() const override;
    void Trace(cppgc::Visitor *) const override;
    std::string node_name() const override { return "MergeRows"; }
    std::string simple_string(size_t max_fields = 25) const override;
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const Expression>, cppgc::Member<const Expression>, StoredInstructions,
        StoredInstructions, StoredInstructions, bool, StoredOutput, bool> fields_;
    mutable PlanningFields<std::optional<AttributeSetStored>, std::optional<AttributeSetStored>> cache_;
};
class MergeRows::Instruction : public Unevaluable {
public:
    virtual Ptr condition() const = 0;
    virtual std::vector<Children> outputs() const = 0;
    bool nullable() const final { return false; }
    duckdb::LogicalType data_type() const final { return duckdb::LogicalType::SQLNULL; }
protected:
    Instruction(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : Unevaluable(access, std::move(origin)) {}
};
class MergeRows::Keep final : public Instruction {
private:
    using StoredChildren = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<StoredChildren> fields; };
    friend struct NodeFactory<Keep>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Children);
public:
    Keep(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningChildrenView<const Expression> children() const final { return this->member_view(fields_.get<0>()); }
    Ptr condition() const final { return children()[0]; }
    Children output() const;
    std::vector<Children> outputs() const final { return {output()}; }
    void Trace(cppgc::Visitor *visitor) const override { Instruction::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "Keep"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    PlanningFields<StoredChildren> fields_;
};
class MergeRows::Discard final : public UnaryLike<Instruction> {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<Instruction>::PreparedChildren children; };
    friend struct NodeFactory<Discard>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr condition) {
        Children raw_children{std::move(condition)};
        auto origin = capture_origin();
        return {std::move(origin), UnaryLike<Instruction>::prepare_children(access, std::move(raw_children))};
    }
public:
    Discard(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryLike<Instruction>(access, std::move(args.origin), std::move(args.children)) {}
    Ptr condition() const final { return child(); }
    std::vector<Children> outputs() const final { return {}; }
    std::string node_name() const override { return "Discard"; }
    std::string arg_string(size_t max_fields) const override { return child()->simple_string(max_fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<Discard>::make(access, children.at(0));
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class MergeRows::Split final : public Instruction {
private:
    using StoredChildren = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<size_t, StoredChildren> fields; };
    friend struct NodeFactory<Split>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Children, Children);
public:
    Split(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningChildrenView<const Expression> children() const final { return this->member_view(fields_.get<1>()); }
    Ptr condition() const final { return children()[0]; }
    Children output() const;
    Children other_output() const;
    std::vector<Children> outputs() const final { return {output(), other_output()}; }
    void Trace(cppgc::Visitor *visitor) const override { Instruction::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "Split"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return fields_.get<0>(); }
private:
    PlanningFields<size_t, StoredChildren> fields_;
};
} // namespace cspark::catalyst
