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
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include <unordered_map>
namespace cspark::catalyst {
struct CommonExpressionId {
    using CanonicalizationMap = std::unordered_map<int64_t, int64_t>;
    static int64_t new_id();
    explicit CommonExpressionId(int64_t value = new_id(), bool is_canonicalized = false)
        : id(value), canonicalized(is_canonicalized) {}
    CommonExpressionId canonicalize(const CanonicalizationMap &) const;
    bool operator==(const CommonExpressionId &other) const { return id == other.id && canonicalized == other.canonicalized; }
    bool operator!=(const CommonExpressionId &other) const { return !(*this == other); }
    size_t hash_code() const { return std::hash<int64_t>{}(id) ^ (std::hash<bool>{}(canonicalized) << 1); }
    int64_t id;
    bool canonicalized;
};
struct CommonExpressionIdHash {
    size_t operator()(const CommonExpressionId &id) const { return id.hash_code(); }
};
class CommonExpressionDef final : public UnevaluableExpression<UnaryExpression> {
public:
    explicit CommonExpressionDef(Ptr child, CommonExpressionId id = CommonExpressionId{})
        : UnevaluableExpression(std::move(child)), id_(id) {}
    const CommonExpressionId &id() const { return id_; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    std::string node_name() const override { return "CommonExpressionDef"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &other) const override { return id_ == static_cast<const CommonExpressionDef &>(other).id_; }
    size_t parameter_hash() const override { return id_.hash_code(); }
    Ptr copy_with_children(Children children) const override { return std::make_shared<CommonExpressionDef>(children.at(0), id_); }
private:
    const CommonExpressionId id_;
};
class CommonExpressionRef final : public UnevaluableExpression<LeafExpression> {
public:
    CommonExpressionRef(CommonExpressionId, duckdb::LogicalType, bool nullable, TypeAnnotationsPtr = {});
    explicit CommonExpressionRef(const CommonExpressionDef &);
    const CommonExpressionId &id() const { return id_; }
    duckdb::LogicalType data_type() const override { return type_; }
    TypeAnnotationsPtr type_annotations() const override { return annotations_; }
    bool nullable() const override { return nullable_; }
    std::string node_name() const override { return "CommonExpressionRef"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::COMMON_EXPR_REF}; }
private:
    const CommonExpressionId id_;
    const duckdb::LogicalType type_;
    const bool nullable_;
    const TypeAnnotationsPtr annotations_;
};
class With final : public Unevaluable {
public:
    using Definitions = std::vector<std::shared_ptr<const CommonExpressionDef>>;
    using Replaced = std::function<Ptr(const Children &)>;
    With(Ptr child, Definitions defs);
    const Ptr &child() const { return child_; }
    const Definitions &defs() const { return defs_; }
    const Children &children() const override { return children_; }
    duckdb::LogicalType data_type() const override { return child_->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child_->type_annotations(); }
    bool nullable() const override { return child_->nullable(); }
    static std::shared_ptr<const With> make(Children common_expressions, const Replaced &);
    static bool child_contains_unsupported_agg_expr(const With &);
    std::string node_name() const override { return "With"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::WITH_EXPRESSION}; }
private:
    const CommonExpressionId::CanonicalizationMap &canonicalization_id_map() const;
    const Ptr child_;
    const Definitions defs_;
    const Children children_;
    mutable std::once_flag canonical_ids_once_;
    mutable CommonExpressionId::CanonicalizationMap canonical_ids_;
};
} // namespace cspark::catalyst
