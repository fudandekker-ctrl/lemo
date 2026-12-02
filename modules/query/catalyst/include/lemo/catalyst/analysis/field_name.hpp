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
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::catalyst {
namespace field_name_detail {
inline std::string names_json(const std::vector<std::string> &names) {
    std::string text = "[";
    for (const auto &name : names) { if (text.size() > 1) text += ','; text += AnyTreeNode::quote_json(name); }
    return text + ']';
}
inline size_t names_hash(const std::vector<std::string> &names) {
    size_t hash = 1; for (const auto &name : names) hash = hash * 31 + std::hash<std::string>{}(name); return hash;
}
}
class FieldName : public UnevaluableExpression<LeafExpression> {
protected:
    using UnevaluableExpression<LeafExpression>::UnevaluableExpression;
public:
    virtual std::vector<std::string> name() const = 0;
    duckdb::LogicalType data_type() const override { throw CatalystInternalError("FieldName.dataType should not be called.", origin()); }
    bool nullable() const override { throw CatalystInternalError("FieldName.nullable should not be called.", origin()); }
};
class UnresolvedFieldName final : public FieldName {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>> fields; };
    friend struct NodeFactory<UnresolvedFieldName>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> name) {
        return {capture_origin(), LeafLike<Expression>::prepare_children(access, {}), {std::move(name)}};
    }
public:
    UnresolvedFieldName(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : FieldName(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    std::vector<std::string> name() const override { return fields_.get<0>(); }
    bool resolved() const override { return false; }
    void Trace(cppgc::Visitor *visitor) const override { FieldName::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedFieldName"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return field_name_detail::names_json(name()); }
    JsonFields json_fields() const override { return {{"name", code_arguments()}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedFieldName is a leaf");
        auto access = CurrentAccess::get(); return NodeFactory<UnresolvedFieldName>::make(access, name());
    }
    bool same_parameters(const Expression &expr) const override { return name() == static_cast<const UnresolvedFieldName &>(expr).name(); }
    size_t parameter_hash() const override { return field_name_detail::names_hash(name()); }
private:
    PlanningFields<std::vector<std::string>> fields_;
};
class ResolvedFieldName final : public FieldName {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::vector<std::string>, QualifiedNative<StructField>> fields; };
    friend struct NodeFactory<ResolvedFieldName>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> path, StructField field) {
        return {capture_origin(), LeafLike<Expression>::prepare_children(access, {}), {std::move(path), qualify_native(std::move(field))}};
    }
public:
    ResolvedFieldName(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : FieldName(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &path() const { return fields_.get<0>(); }
    const StructField &field() const { return fields_.get<1>().get(); }
    std::vector<std::string> name() const override { auto result = path(); result.push_back(field().name); return result; }
    bool resolved() const override { return true; }
    void Trace(cppgc::Visitor *visitor) const override { FieldName::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ResolvedFieldName"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return field_name_detail::names_json(path()) + ',' + field_json(); }
    JsonFields json_fields() const override { return {{"path", field_name_detail::names_json(path())}, {"field", field_json()}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ResolvedFieldName is a leaf");
        auto access = CurrentAccess::get(); return NodeFactory<ResolvedFieldName>::make(access, path(), field());
    }
    bool same_parameters(const Expression &expr) const override {
        const auto &other = static_cast<const ResolvedFieldName &>(expr); return path() == other.path() && field() == other.field();
    }
    size_t parameter_hash() const override { return field_name_detail::names_hash(path()) * 31 + field().hash_code(); }
private:
    std::string field_json() const {
        return "{\"name\":" + quote_json(field().name) + ",\"dataType\":" + quote_json(field().data_type.ToString()) +
            ",\"nullable\":" + (field().nullable ? "true" : "false") + ",\"metadata\":{}}";
    }
    PlanningFields<std::vector<std::string>, QualifiedNative<StructField>> fields_;
};
} // namespace lemo::catalyst
