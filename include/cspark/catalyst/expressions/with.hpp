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
#include "cspark/catalyst/expressions/planning_native_values.hpp"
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
private:
    using Fields = PlanningFields<int64_t, bool>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<CommonExpressionDef>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, CommonExpressionId id = CommonExpressionId{}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(id.id, id.canonicalized))}};
    }
public:
    CommonExpressionDef(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    CommonExpressionId id() const { return CommonExpressionId(fields_.get<0>(), fields_.get<1>()); }
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); fields_.Trace(v); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    std::string node_name() const override { return "CommonExpressionDef"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &other) const override { return id() == static_cast<const CommonExpressionDef &>(other).id(); }
    size_t parameter_hash() const override { return id().hash_code(); }
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<CommonExpressionDef>::make(access, children.at(0), id()); }
private:
    const Fields fields_;
};
class CommonExpressionRef final : public UnevaluableExpression<LeafExpression> {
private:
    using Fields = PlanningFields<int64_t, bool, QualifiedNative<duckdb::LogicalType>, bool, QualifiedNative<TypeAnnotationsPtr>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<CommonExpressionRef>;
    static Prepared prepare(PlanningOwnerAccess &, CommonExpressionId, duckdb::LogicalType, bool, TypeAnnotationsPtr = {});
    static Prepared prepare(PlanningOwnerAccess &, const CommonExpressionDef &);
public:
    CommonExpressionRef(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    CommonExpressionId id() const { return CommonExpressionId(fields_.get<0>(), fields_.get<1>()); }
    duckdb::LogicalType data_type() const override { return fields_.get<2>().get(); }
    TypeAnnotationsPtr type_annotations() const override { return fields_.get<4>().get(); }
    bool nullable() const override { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); fields_.Trace(v); }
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
    const Fields fields_;
};
class With final : public Unevaluable {
public:
    using Definitions = std::vector<PlanningBorrow<const CommonExpressionDef>>;
    using Replaced = std::function<Ptr(const Children &)>;
private:
    using Fields = PlanningFields<cppgc::Member<const Expression>, std::vector<cppgc::Member<const CommonExpressionDef>>,
        std::vector<cppgc::Member<const Expression>>, CommonExpressionId::CanonicalizationMap>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<With>;
    static Prepared prepare(PlanningOwnerAccess &, Ptr, Definitions);
public:
    With(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Unevaluable(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Ptr child() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningChildrenView<const CommonExpressionDef> defs() const { return member_view(fields_.get<1>()); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<2>()); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    void Trace(cppgc::Visitor *v) const override { Unevaluable::Trace(v); fields_.Trace(v); }
    static PlanningBorrow<const With> make(Children common_expressions, const Replaced &);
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
    mutable Fields fields_;
    mutable std::once_flag canonical_ids_once_;
};
} // namespace cspark::catalyst
