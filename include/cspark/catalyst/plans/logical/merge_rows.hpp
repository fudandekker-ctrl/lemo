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
    using Instructions = std::vector<std::shared_ptr<const Instruction>>;
    struct Options { bool case_sensitive = false; };
    MergeRows(Expression::Ptr source_present, Expression::Ptr target_present, Instructions matched,
        Instructions not_matched, Instructions not_matched_by_source, bool check_cardinality, Attributes output, Ptr child);
    MergeRows(Expression::Ptr source_present, Expression::Ptr target_present, Instructions matched,
        Instructions not_matched, Instructions not_matched_by_source, bool check_cardinality, Attributes output, Ptr child, Options);
    inline static constexpr const char *row_id = "__row_id";
    const Expression::Ptr &is_source_row_present() const { return source_present_; }
    const Expression::Ptr &is_target_row_present() const { return target_present_; }
    const Instructions &matched_instructions() const { return matched_; }
    const Instructions &not_matched_instructions() const { return not_matched_; }
    const Instructions &not_matched_by_source_instructions() const { return not_matched_by_source_; }
    bool check_cardinality() const { return cardinality_; }
    const Options &options() const { return options_; }
    Instructions instructions() const;
    std::vector<Expressions> outputs() const;
    Attributes output() const override { return output_; }
    AttributeSet produced_attributes() const override;
    AttributeSet references() const override;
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
    const Expression::Ptr source_present_, target_present_;
    const Instructions matched_, not_matched_, not_matched_by_source_;
    const bool cardinality_; const Attributes output_; const Options options_;
    mutable std::once_flag produced_once_, references_once_; mutable AttributeSet produced_, references_;
};
class MergeRows::Instruction : public Unevaluable {
public:
    virtual const Ptr &condition() const = 0;
    virtual std::vector<Children> outputs() const = 0;
    bool nullable() const final { return false; }
    duckdb::LogicalType data_type() const final { return duckdb::LogicalType::SQLNULL; }
protected:
    Instruction() = default;
};
class MergeRows::Keep final : public Instruction {
public:
    Keep(Ptr condition, Children output);
    const Children &children() const final { return children_; }
    const Ptr &condition() const final { return children_[0]; }
    Children output() const { return {children_.begin() + 1, children_.end()}; }
    std::vector<Children> outputs() const final { return {output()}; }
    std::string node_name() const override { return "Keep"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private: const Children children_;
};
class MergeRows::Discard final : public UnaryLike<Instruction> {
public:
    explicit Discard(Ptr condition) : UnaryLike<Instruction>(Children{std::move(condition)}) {}
    const Ptr &condition() const final { return child(); }
    std::vector<Children> outputs() const final { return {}; }
    std::string node_name() const override { return "Discard"; }
    std::string arg_string(size_t max_fields) const override { return child()->simple_string(max_fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Discard>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class MergeRows::Split final : public Instruction {
public:
    Split(Ptr condition, Children output, Children other_output);
    const Children &children() const final { return children_; }
    const Ptr &condition() const final { return children_[0]; }
    Children output() const;
    Children other_output() const;
    std::vector<Children> outputs() const final { return {output(), other_output()}; }
    std::string node_name() const override { return "Split"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return output_count_; }
private: const size_t output_count_; const Children children_;
};
} // namespace cspark::catalyst
