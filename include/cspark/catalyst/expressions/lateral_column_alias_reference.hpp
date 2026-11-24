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
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
namespace cspark::catalyst {
// namedExpressions.scala:462-479. The three parameters are opaque to child traversal.
class LateralColumnAliasReference final : public LeafLike<NamedExpression>, public LeafExpressionMarker, public detail::UnevaluableMarker {
private:
    struct GCArgs;
public:
    LateralColumnAliasReference(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
        : LeafLike(access, std::move(prepared.origin), std::move(prepared.children)), fields_(std::move(prepared.fields)) {
        static_assert(std::is_nothrow_move_constructible_v<Fields>);
    }
    NamedExpressionPtr ne() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    const auto &name_parts() const { return fields_.get<1>(); }
    AttributePtr a() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<2>()); }
    const std::string &name() const override { return ne()->name(); }
    ExprId expr_id() const override { return ne()->expr_id(); }
    const std::vector<std::string> &qualifier() const override { return ne()->qualifier(); }
    AttributePtr to_attribute() const override { return ne()->to_attribute(); }
    bool resolved() const override { return ne()->resolved(); }
    bool nullable() const override { return ne()->nullable(); }
    duckdb::LogicalType data_type() const override { return ne()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return ne()->type_annotations(); }
    NamedExpressionPtr new_instance() const override {
        auto access = execution::CurrentAccess::get();
        return access.cast<const NamedExpression>(NodeFactory<LateralColumnAliasReference>::make(access, ne()->new_instance(), name_parts(), a()));
    }
    std::string node_name() const override { return "LateralColumnAliasReference"; }
    std::string pretty_name() const override { return "lateralAliasReference"; }
    std::string sql() const override { return pretty_name()+"("+name()+")"; }
    std::string arg_string(size_t) const override { return sql(); }
    std::string code_arguments() const override { return ne()->as_code(); }
    JsonFields json_fields() const override {
        std::string parts="[";for(size_t i=0;i<name_parts().size();++i){if(i)parts+=',';parts+=quote_json(name_parts()[i]);}
        return {{"ne",ne()->to_json()},{"nameParts",parts+"]"},{"a",a()->to_json()}};
    }
protected:
    bool same_parameters(const Expression &e) const override {
        const auto &other=static_cast<const LateralColumnAliasReference &>(e);
        return ne()->fast_equals(*other.ne()) && name_parts()==other.name_parts() && a()->fast_equals(*other.a());
    }
    size_t parameter_hash() const override {
        size_t hash=ne()->hash_code();
        for(const auto &part:name_parts())hash^=std::hash<std::string>{}(part)+(hash<<6)+(hash>>2);
        return hash^(a()->hash_code()+(hash<<6)+(hash>>2));
    }
    Ptr copy_with_children(Children children) const override {
        if(!children.empty())throw std::invalid_argument("LCA leaf arity");
        auto access = execution::CurrentAccess::get();
        return access.cast<const Expression>(NodeFactory<LateralColumnAliasReference>::make(access, ne(), name_parts(), a()));
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE}; }
private:
    using Fields = PlanningFields<cppgc::Member<const NamedExpression>, std::vector<std::string>, cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<NamedExpression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend class NodeFactory<LateralColumnAliasReference>;
    static Prepared prepare(PlanningOwnerAccess &access, NamedExpressionPtr ne, std::vector<std::string> name_parts, AttributePtr a) {
        auto origin = capture_origin();
        auto children = LeafLike<NamedExpression>::prepare_children(access, Children{});
        if (!ne || !a || (!ne->resolved() && !access.cast<const UnresolvedAttribute>(ne)))
            throw std::invalid_argument("LCA requires a resolved NamedExpression or UnresolvedAttribute");
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(access.member(ne), std::move(name_parts), access.member(a)))}};
    }
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *visitor) const override { LeafLike<NamedExpression>::Trace(visitor); fields_.Trace(visitor); }

};
} // namespace cspark::catalyst
