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
public:
    LateralColumnAliasReference(std::shared_ptr<const NamedExpression> ne, std::vector<std::string> name_parts, AttributePtr a)
        : LeafLike(Children{}), ne_(std::move(ne)), name_parts_(std::move(name_parts)), a_(std::move(a)) {
        if (!ne_ || !a_ || (!ne_->resolved() && !dynamic_cast<const UnresolvedAttribute *>(ne_.get())))
            throw std::invalid_argument("LCA requires a resolved NamedExpression or UnresolvedAttribute");
    }
    const auto &ne() const { return ne_; }
    const auto &name_parts() const { return name_parts_; }
    const auto &a() const { return a_; }
    const std::string &name() const override { return ne_->name(); }
    ExprId expr_id() const override { return ne_->expr_id(); }
    const std::vector<std::string> &qualifier() const override { return ne_->qualifier(); }
    AttributePtr to_attribute() const override { return ne_->to_attribute(); }
    bool resolved() const override { return ne_->resolved(); }
    bool nullable() const override { return ne_->nullable(); }
    duckdb::LogicalType data_type() const override { return ne_->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return ne_->type_annotations(); }
    std::shared_ptr<const NamedExpression> new_instance() const override {
        return std::make_shared<LateralColumnAliasReference>(ne_->new_instance(),name_parts_,a_);
    }
    std::string node_name() const override { return "LateralColumnAliasReference"; }
    std::string pretty_name() const override { return "lateralAliasReference"; }
    std::string sql() const override { return pretty_name()+"("+name()+")"; }
    std::string arg_string(size_t) const override { return sql(); }
    std::string code_arguments() const override { return ne_->as_code(); }
    JsonFields json_fields() const override {
        std::string parts="[";for(size_t i=0;i<name_parts_.size();++i){if(i)parts+=',';parts+=quote_json(name_parts_[i]);}
        return {{"ne",ne_->to_json()},{"nameParts",parts+"]"},{"a",a_->to_json()}};
    }
protected:
    bool same_parameters(const Expression &e) const override {
        const auto &other=static_cast<const LateralColumnAliasReference &>(e);
        return ne_->fast_equals(*other.ne_) && name_parts_==other.name_parts_ && a_->fast_equals(*other.a_);
    }
    size_t parameter_hash() const override {
        size_t hash=ne_->hash_code();
        for(const auto &part:name_parts_)hash^=std::hash<std::string>{}(part)+(hash<<6)+(hash>>2);
        return hash^(a_->hash_code()+(hash<<6)+(hash>>2));
    }
    Ptr copy_with_children(Children children) const override {
        if(!children.empty())throw std::invalid_argument("LCA leaf arity");
        return std::make_shared<LateralColumnAliasReference>(ne_,name_parts_,a_);
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE}; }
private:
    const std::shared_ptr<const NamedExpression> ne_;
    const std::vector<std::string> name_parts_;
    const AttributePtr a_;
};
} // namespace cspark::catalyst
