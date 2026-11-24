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
#include "cspark/catalyst/expressions/attribute_set.hpp"
namespace cspark::catalyst {
// unresolved.scala:1118-1135. A real unary child, but no missing-input reference.
class TempResolvedColumn final : public UnevaluableExpression<UnaryExpression> {
public:
private:
    using Fields = PlanningFields<std::vector<std::string>, bool>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<TempResolvedColumn>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, std::vector<std::string> names, bool tried = false) { auto origin = capture_origin(); auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)}); return {{std::move(origin), std::move(children), Fields(std::make_tuple(std::move(names), tried))}}; }
public:
    TempResolvedColumn(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); fields_.Trace(v); }
    const auto &name_parts() const { return fields_.get<0>(); }
    bool has_tried() const { return fields_.get<1>(); }
    bool resolved() const override { return child()->resolved() && !has_tried(); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    AttributeSet references() const override { return {}; }
    std::string node_name() const override { return "TempResolvedColumn"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields)+", hasTried="+(has_tried()?"true":"false"); }
    std::string code_arguments() const override { return child()->as_code()+","+(has_tried()?"true":"false"); }
    JsonFields json_fields() const override {
        std::string parts="[";for(size_t i=0;i<name_parts().size();++i){if(i)parts+=',';parts+=quote_json(name_parts()[i]);}
        return {{"child",child()->to_json()},{"nameParts",parts+']'},{"hasTried",has_tried()?"true":"false"}};
    }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if(children.size()!=1)throw std::invalid_argument("TempResolvedColumn arity");
        return NodeFactory<TempResolvedColumn>::make(access, children[0],name_parts(),has_tried());
    }
    Ptr compute_canonicalized() const override { return child()->canonicalized(); }
    bool same_parameters(const Expression &e) const override {
        const auto &other=static_cast<const TempResolvedColumn &>(e);
        return name_parts()==other.name_parts() && has_tried()==other.has_tried();
    }
    size_t parameter_hash() const override {
        size_t hash=has_tried();for(const auto &part:name_parts())hash^=std::hash<std::string>{}(part)+(hash<<6)+(hash>>2);return hash;
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::TEMP_RESOLVED_COLUMN}; }
private:
    const Fields fields_;
};
} // namespace cspark::catalyst
