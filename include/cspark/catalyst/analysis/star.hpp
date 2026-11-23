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
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"
namespace cspark::catalyst {
class LogicalPlan;
class Star : public NamedExpression {
public:
    using Resolver = std::function<bool(const std::string &, const std::string &)>;
    const std::string &name() const override { throw std::logic_error("unresolved Star.name"); }
    ExprId expr_id() const override { throw std::logic_error("unresolved Star.exprId"); }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved Star.dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved Star.nullable"); }
    const std::vector<std::string> &qualifier() const override { throw std::logic_error("unresolved Star.qualifier"); }
    AttributePtr to_attribute() const override { throw std::logic_error("unresolved Star.toAttribute"); }
    std::shared_ptr<const NamedExpression> new_instance() const override { throw std::logic_error("unresolved Star.newInstance"); }
    bool resolved() const override { return false; }
    virtual std::vector<std::shared_ptr<const NamedExpression>> expand(const LogicalPlan &, const Resolver &) const = 0;
};
class ResolvedStar final : public LeafLike<Star>, public LeafExpressionMarker, public detail::UnevaluableMarker {
public:
    using Expressions = std::vector<std::shared_ptr<const NamedExpression>>;
    explicit ResolvedStar(Expressions expressions) : LeafLike(Children{}), expressions_(std::move(expressions)) {
        for (const auto &e : expressions_) if (!e) throw std::invalid_argument("null ResolvedStar expression");
    }
    const Expressions &expressions() const { return expressions_; }
    Expressions expand(const LogicalPlan &, const Resolver &) const override { return expressions_; }
    std::string node_name() const override { return "ResolvedStar"; }
    std::string arg_string(size_t limit) const override {
        std::string result;
        for (size_t i = 0; i < expressions_.size() && i < limit; ++i) {
            if (i) result += ", ";
            result += expressions_[i]->simple_string(limit);
        }
        return result;
    }
    std::string code_arguments() const override { return arg_string(expressions_.size()); }
    JsonFields json_fields() const override {
        std::string result = "[";
        for (const auto &e : expressions_) { if (result.size() > 1) result += ','; result += e->to_json(); }
        return {{"expressions", result + ']'}};
    }
protected:
    bool same_parameters(const Expression &e) const override {
        const auto &other = static_cast<const ResolvedStar &>(e);
        if (expressions_.size() != other.expressions_.size()) return false;
        for (size_t i = 0; i < expressions_.size(); ++i) if (!expressions_[i]->fast_equals(*other.expressions_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &e : expressions_) hash ^= e->hash_code() + (hash << 6) + (hash >> 2);
        return hash;
    }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ResolvedStar is a leaf");
        return std::make_shared<ResolvedStar>(expressions_);
    }
private:
    const Expressions expressions_;
};
} // namespace cspark::catalyst
