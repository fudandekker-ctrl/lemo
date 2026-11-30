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
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/unevaluable.hpp"
namespace lemo::catalyst {
class LogicalPlan;
class Star : public NamedExpression {
protected:
    Star(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : NamedExpression(access, std::move(origin)) {}
public:
    using Resolver = std::function<bool(const std::string &, const std::string &)>;
    const std::string &name() const override { throw std::logic_error("unresolved Star.name"); }
    ExprId expr_id() const override { throw std::logic_error("unresolved Star.exprId"); }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved Star.dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved Star.nullable"); }
    const std::vector<std::string> &qualifier() const override { throw std::logic_error("unresolved Star.qualifier"); }
    AttributePtr to_attribute() const override { throw std::logic_error("unresolved Star.toAttribute"); }
    NamedExpressionPtr new_instance() const override { throw std::logic_error("unresolved Star.newInstance"); }
    bool resolved() const override { return false; }
    virtual std::vector<NamedExpressionPtr> expand(const LogicalPlan &, const Resolver &) const = 0;
};
class ResolvedStar final : public LeafLike<Star>, public LeafExpressionMarker, public detail::UnevaluableMarker {
public:
    using Expressions = std::vector<NamedExpressionPtr>;
private:
    using Fields = PlanningFields<std::vector<cppgc::Member<const NamedExpression>>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Star>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<ResolvedStar>;
    static Prepared prepare(PlanningOwnerAccess &access, Expressions expressions) {
        auto origin = capture_origin();
        auto children = LeafLike<Star>::prepare_children(access, Children{});
        std::vector<cppgc::Member<const NamedExpression>> stored;
        stored.reserve(expressions.size());
        for (const auto &e : expressions) { if (!e) throw std::invalid_argument("null ResolvedStar expression"); stored.push_back(access.member(e)); }
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(std::move(stored)))}};
    }
public:
    ResolvedStar(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const NamedExpression> expressions() const { return member_view(fields_.get<0>()); }
    Expressions expand(const LogicalPlan &, const Resolver &) const override { return Expressions(expressions().begin(), expressions().end()); }
    void Trace(cppgc::Visitor *v) const override { LeafLike<Star>::Trace(v); fields_.Trace(v); }
    std::string node_name() const override { return "ResolvedStar"; }
    std::string arg_string(int32_t limit) const override {
        std::string result;
        for (size_t i = 0; i < expressions().size() && i < lemo::catalyst::diagnostic_field_count(limit); ++i) {
            if (i) result += ", ";
            result += expressions()[i]->simple_string(limit);
        }
        return result;
    }
    std::string code_arguments() const override { return arg_string(INT32_MAX); }
    JsonFields json_fields() const override {
        std::string result = "[";
        for (const auto &e : expressions()) { if (result.size() > 1) result += ','; result += e->to_json(); }
        return {{"expressions", result + ']'}};
    }
protected:
    bool same_parameters(const Expression &e) const override {
        const auto &other = static_cast<const ResolvedStar &>(e);
        if (expressions().size() != other.expressions().size()) return false;
        for (size_t i = 0; i < expressions().size(); ++i) if (!expressions()[i]->fast_equals(*other.expressions()[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &e : expressions()) hash ^= e->hash_code() + (hash << 6) + (hash >> 2);
        return hash;
    }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ResolvedStar is a leaf");
        auto access = execution::CurrentAccess::get(); return NodeFactory<ResolvedStar>::make(access, Expressions(expressions().begin(), expressions().end()));
    }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
