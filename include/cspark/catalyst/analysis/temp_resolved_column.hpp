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
    TempResolvedColumn(Ptr child, std::vector<std::string> name_parts, bool has_tried=false)
        : UnevaluableExpression(std::move(child)),name_parts_(std::move(name_parts)),has_tried_(has_tried) {}
    const auto &name_parts() const { return name_parts_; }
    bool has_tried() const { return has_tried_; }
    bool resolved() const override { return child()->resolved() && !has_tried_; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    AttributeSet references() const override { return {}; }
    std::string node_name() const override { return "TempResolvedColumn"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields)+", hasTried="+(has_tried_?"true":"false"); }
    std::string code_arguments() const override { return child()->as_code()+","+(has_tried_?"true":"false"); }
    JsonFields json_fields() const override {
        std::string parts="[";for(size_t i=0;i<name_parts_.size();++i){if(i)parts+=',';parts+=quote_json(name_parts_[i]);}
        return {{"child",child()->to_json()},{"nameParts",parts+']'},{"hasTried",has_tried_?"true":"false"}};
    }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=1)throw std::invalid_argument("TempResolvedColumn arity");
        return std::make_shared<TempResolvedColumn>(children[0],name_parts_,has_tried_);
    }
    Ptr compute_canonicalized() const override { return child()->canonicalized(); }
    bool same_parameters(const Expression &e) const override {
        const auto &other=static_cast<const TempResolvedColumn &>(e);
        return name_parts_==other.name_parts_ && has_tried_==other.has_tried_;
    }
    size_t parameter_hash() const override {
        size_t hash=has_tried_;for(const auto &part:name_parts_)hash^=std::hash<std::string>{}(part)+(hash<<6)+(hash>>2);return hash;
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::TEMP_RESOLVED_COLUMN}; }
private:
    const std::vector<std::string> name_parts_;
    const bool has_tried_;
};
} // namespace cspark::catalyst
