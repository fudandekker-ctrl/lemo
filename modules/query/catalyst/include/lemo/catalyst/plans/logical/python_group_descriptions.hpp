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
// Batch Python group descriptions only. No Python/Arrow runner is created.
class FlatMapGroupsInArrow final : public UnaryNode {
    using StoredAttributes = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<StoredAttributes, cppgc::Member<const Expression>, StoredAttributes> fields;
    };
    friend struct NodeFactory<FlatMapGroupsInArrow>;
    static GCArgs prepare(PlanningOwnerAccess &access, Attributes grouping, Expression::Ptr function,
            Attributes output, Ptr child) {
        if (!function) throw std::invalid_argument("FlatMapGroupsInArrow requires function expression");
        StoredAttributes group_fields, output_fields;
        for (const auto &attribute : grouping) {
            if (!attribute) throw std::invalid_argument("missing Arrow grouping attribute");
            group_fields.push_back(access.member(attribute));
        }
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("missing Arrow output attribute");
            output_fields.push_back(access.member(attribute));
        }
        return {capture_origin(), UnaryLike<LogicalPlan>::prepare_children(access, {child}),
            {std::move(group_fields), access.member(function), std::move(output_fields)}};
    }
public:
    FlatMapGroupsInArrow(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Attributes grouping_attributes() const {
        auto access = CurrentAccess::get(); return FieldRead<StoredAttributes>::read(access, fields_.get<0>());
    }
    Expression::Ptr function_expr() const { return CurrentAccess::get().local(fields_.get<1>()); }
    Attributes output() const override {
        auto access = CurrentAccess::get(); return FieldRead<StoredAttributes>::read(access, fields_.get<2>());
    }
    AttributeSet produced_attributes() const override {
        const auto attributes = output(); return AttributeSet::from_expressions({attributes.begin(), attributes.end()});
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "FlatMapGroupsInArrow"; }
    std::string arg_string(int32_t limit) const override { return function_expr()->simple_string(limit); }
    std::string code_arguments() const override {
        const auto attributes_code = [](const Attributes &attributes) {
            std::string text = "[";
            for (const auto &attribute : attributes) { if (text.size() > 1) text += ','; text += attribute->as_code(); }
            return text + ']';
        };
        return attributes_code(grouping_attributes()) + ',' + function_expr()->as_code() + ',' + attributes_code(output()) + ',' + child()->as_code();
    }
    JsonFields json_fields() const override {
        const auto attributes_json = [](const Attributes &attrs) {
            std::string text = "[";
            for (const auto &attr : attrs) { if (text.size() > 1) text += ','; text += attr->to_json(); }
            return text + ']';
        };
        return {{"groupingAttributes", attributes_json(grouping_attributes())}, {"functionExpr", function_expr()->to_json()},
            {"output", attributes_json(output())}, {"child", child()->to_json()}};
    }
protected:
    Expressions expression_arguments() const override {
        const auto grouping = grouping_attributes(), result = output();
        Expressions expressions(grouping.begin(), grouping.end());
        expressions.push_back(function_expr());
        expressions.insert(expressions.end(), result.begin(), result.end());
        return expressions;
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        const auto count = grouping_attributes().size();
        if (expressions.size() != count + 1 + output().size())
            throw std::invalid_argument("FlatMapGroupsInArrow expression arity");
        auto access = CurrentAccess::get();
        Attributes grouping, result;
        for (size_t i = 0; i < expressions.size(); ++i) {
            if (i == count) continue;
            const auto attribute = access.cast<const Attribute>(expressions[i]);
            if (!attribute) throw std::invalid_argument("FlatMapGroupsInArrow requires Attribute fields");
            (i < count ? grouping : result).push_back(attribute);
        }
        return NodeFactory<FlatMapGroupsInArrow>::make(access, std::move(grouping), expressions[count], std::move(result), child());
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<FlatMapGroupsInArrow>::make(access, grouping_attributes(), function_expr(), output(), children.at(0));
    }
    bool same_parameters(const LogicalPlan &other) const override {
        const auto &pandas = static_cast<const FlatMapGroupsInArrow &>(other);
        if (grouping_attributes().size() != pandas.grouping_attributes().size() ||
                output().size() != pandas.output().size()) return false;
        const auto fields = expression_arguments(), other_fields = pandas.expression_arguments();
        for (size_t i = 0; i < fields.size(); ++i)
            if (!fields[i]->fast_equals(*other_fields[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = grouping_attributes().size() ^ (output().size() << 1);
        for (const auto &field : expression_arguments())
            hash ^= field->hash_code() + 0x9e3779b9 + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    PlanningFields<StoredAttributes, cppgc::Member<const Expression>, StoredAttributes> fields_;
};
class FlatMapCoGroupsInPandas final : public BinaryNode {
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        BinaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<int32_t, int32_t, cppgc::Member<const Expression>, StoredOutput> fields;
    };
    friend struct NodeFactory<FlatMapCoGroupsInPandas>;
    static GCArgs prepare(PlanningOwnerAccess &access, int32_t left_grouping_len, int32_t right_grouping_len,
            Expression::Ptr function_expr, Attributes output, Ptr left, Ptr right) {
        auto origin = capture_origin();
        auto children = BinaryLike<LogicalPlan>::prepare_children(access, {std::move(left), std::move(right)});
        if (!function_expr) throw std::invalid_argument("FlatMapCoGroupsInPandas requires function expression");
        StoredOutput stored;
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("FlatMapCoGroupsInPandas requires output Attributes");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {left_grouping_len, right_grouping_len, access.member(function_expr), std::move(stored)}};
    }
public:
    FlatMapCoGroupsInPandas(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    int32_t left_grouping_len() const { return fields_.get<0>(); }
    int32_t right_grouping_len() const { return fields_.get<1>(); }
    Expression::Ptr function_expr() const { return CurrentAccess::get().local(fields_.get<2>()); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        return FieldRead<StoredOutput>::read(access, fields_.get<3>());
    }
    Attributes left_attributes() const { return take(left()->output(), left_grouping_len()); }
    Attributes right_attributes() const { return take(right()->output(), right_grouping_len()); }
    AttributeSet produced_attributes() const override { return output_set(); }
    AttributeSet references() const override {
        auto attrs = left_attributes();
        const auto right_attrs = right_attributes();
        attrs.insert(attrs.end(), right_attrs.begin(), right_attrs.end());
        const auto grouping = AttributeSet::from_expressions({attrs.begin(), attrs.end()});
        return grouping.united(function_expr()->references()).difference(produced_attributes());
    }
    void Trace(cppgc::Visitor *visitor) const override { BinaryNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "FlatMapCoGroupsInPandas"; }
    std::string arg_string(int32_t limit) const override {
        return std::to_string(left_grouping_len()) + ',' + std::to_string(right_grouping_len()) + ',' + function_expr()->simple_string(limit);
    }
    std::string code_arguments() const override {
        return std::to_string(left_grouping_len()) + ',' + std::to_string(right_grouping_len()) + ',' + function_expr()->as_code() + ',' +
            output_json() + ',' + left()->as_code() + ',' + right()->as_code();
    }
    JsonFields json_fields() const override {
        return {{"leftGroupingLen", std::to_string(left_grouping_len())}, {"rightGroupingLen", std::to_string(right_grouping_len())},
            {"functionExpr", function_expr()->to_json()}, {"output", output_json()}, {"left", left()->to_json()}, {"right", right()->to_json()}};
    }
protected:
    Expressions expression_arguments() const override {
        Expressions result{function_expr()};
        const auto attrs = output();
        result.insert(result.end(), attrs.begin(), attrs.end());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<FlatMapCoGroupsInPandas>::make(access, left_grouping_len(), right_grouping_len(), function_expr(), output(), children.at(0), children.at(1));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != output().size() + 1) throw std::invalid_argument("FlatMapCoGroupsInPandas expression arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (size_t i = 1; i < expressions.size(); ++i) {
            const auto attribute = access.cast<const Attribute>(expressions[i]);
            if (!attribute) throw std::invalid_argument("FlatMapCoGroupsInPandas requires output Attributes");
            attrs.push_back(attribute);
        }
        return NodeFactory<FlatMapCoGroupsInPandas>::make(access, left_grouping_len(), right_grouping_len(), expressions[0], std::move(attrs), left(), right());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const FlatMapCoGroupsInPandas &>(plan);
        if (left_grouping_len() != other.left_grouping_len() || right_grouping_len() != other.right_grouping_len()) return false;
        const auto own = expression_arguments(), theirs = other.expression_arguments();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<int32_t>{}(left_grouping_len());
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<int32_t>{}(right_grouping_len()));
        for (const auto &expr : expression_arguments()) add(expr->hash_code());
        return hash;
    }
private:
    static Attributes take(Attributes attrs, int32_t count) {
        if (count <= 0) return {};
        if (size_t(count) < attrs.size()) attrs.resize(size_t(count));
        return attrs;
    }
    std::string output_json() const {
        std::string result = "[";
        for (const auto &attr : output()) { if (result.size() > 1) result += ','; result += attr->to_json(); }
        return result + ']';
    }
    PlanningFields<int32_t, int32_t, cppgc::Member<const Expression>, StoredOutput> fields_;
};
class FlatMapCoGroupsInArrow final : public BinaryNode {
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        BinaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<int32_t, int32_t, cppgc::Member<const Expression>, StoredOutput> fields;
    };
    friend struct NodeFactory<FlatMapCoGroupsInArrow>;
    static GCArgs prepare(PlanningOwnerAccess &access, int32_t left_grouping_len, int32_t right_grouping_len,
            Expression::Ptr function_expr, Attributes output, Ptr left, Ptr right) {
        auto origin = capture_origin();
        auto children = BinaryLike<LogicalPlan>::prepare_children(access, {std::move(left), std::move(right)});
        if (!function_expr) throw std::invalid_argument("FlatMapCoGroupsInArrow requires function expression");
        StoredOutput stored;
        for (const auto &attribute : output) {
            if (!attribute) throw std::invalid_argument("FlatMapCoGroupsInArrow requires output Attributes");
            stored.push_back(access.member(attribute));
        }
        return {std::move(origin), std::move(children), {left_grouping_len, right_grouping_len, access.member(function_expr), std::move(stored)}};
    }
public:
    FlatMapCoGroupsInArrow(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    int32_t left_grouping_len() const { return fields_.get<0>(); }
    int32_t right_grouping_len() const { return fields_.get<1>(); }
    Expression::Ptr function_expr() const { return CurrentAccess::get().local(fields_.get<2>()); }
    Attributes output() const override {
        auto access = CurrentAccess::get();
        return FieldRead<StoredOutput>::read(access, fields_.get<3>());
    }
    Attributes left_attributes() const { return take(left()->output(), left_grouping_len()); }
    Attributes right_attributes() const { return take(right()->output(), right_grouping_len()); }
    AttributeSet produced_attributes() const override { return output_set(); }
    AttributeSet references() const override {
        auto attrs = left_attributes();
        const auto right_attrs = right_attributes();
        attrs.insert(attrs.end(), right_attrs.begin(), right_attrs.end());
        const auto grouping = AttributeSet::from_expressions({attrs.begin(), attrs.end()});
        return grouping.united(function_expr()->references()).difference(produced_attributes());
    }
    void Trace(cppgc::Visitor *visitor) const override { BinaryNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "FlatMapCoGroupsInArrow"; }
    std::string arg_string(int32_t limit) const override {
        return std::to_string(left_grouping_len()) + ',' + std::to_string(right_grouping_len()) + ',' + function_expr()->simple_string(limit);
    }
    std::string code_arguments() const override {
        return std::to_string(left_grouping_len()) + ',' + std::to_string(right_grouping_len()) + ',' + function_expr()->as_code() + ',' +
            output_json() + ',' + left()->as_code() + ',' + right()->as_code();
    }
    JsonFields json_fields() const override {
        return {{"leftGroupingLen", std::to_string(left_grouping_len())}, {"rightGroupingLen", std::to_string(right_grouping_len())},
            {"functionExpr", function_expr()->to_json()}, {"output", output_json()}, {"left", left()->to_json()}, {"right", right()->to_json()}};
    }
protected:
    Expressions expression_arguments() const override {
        Expressions result{function_expr()};
        const auto attrs = output();
        result.insert(result.end(), attrs.begin(), attrs.end());
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<FlatMapCoGroupsInArrow>::make(access, left_grouping_len(), right_grouping_len(), function_expr(), output(), children.at(0), children.at(1));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != output().size() + 1) throw std::invalid_argument("FlatMapCoGroupsInArrow expression arity");
        auto access = CurrentAccess::get();
        Attributes attrs;
        for (size_t i = 1; i < expressions.size(); ++i) {
            const auto attribute = access.cast<const Attribute>(expressions[i]);
            if (!attribute) throw std::invalid_argument("FlatMapCoGroupsInArrow requires output Attributes");
            attrs.push_back(attribute);
        }
        return NodeFactory<FlatMapCoGroupsInArrow>::make(access, left_grouping_len(), right_grouping_len(), expressions[0], std::move(attrs), left(), right());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const FlatMapCoGroupsInArrow &>(plan);
        if (left_grouping_len() != other.left_grouping_len() || right_grouping_len() != other.right_grouping_len()) return false;
        const auto own = expression_arguments(), theirs = other.expression_arguments();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<int32_t>{}(left_grouping_len());
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(std::hash<int32_t>{}(right_grouping_len()));
        for (const auto &expr : expression_arguments()) add(expr->hash_code());
        return hash;
    }
private:
    static Attributes take(Attributes attrs, int32_t count) {
        if (count <= 0) return {};
        if (size_t(count) < attrs.size()) attrs.resize(size_t(count));
        return attrs;
    }
    std::string output_json() const {
        std::string result = "[";
        for (const auto &attr : output()) { if (result.size() > 1) result += ','; result += attr->to_json(); }
        return result + ']';
    }
    PlanningFields<int32_t, int32_t, cppgc::Member<const Expression>, StoredOutput> fields_;
};
} // namespace lemo::catalyst
