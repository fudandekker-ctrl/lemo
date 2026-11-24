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
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/util/attribute_name_parser.hpp"

namespace cspark::catalyst {
class UnresolvedAttribute final : public Attribute, public AttributeNameParser, public detail::UnevaluableMarker {
private:
    struct GCArgs;
public:
    UnresolvedAttribute(PlanningOwnerAccess &, GCArgs &&) noexcept;
    static execution::PlanningBorrow<const UnresolvedAttribute> quoted(std::string name) {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<UnresolvedAttribute>::make(access, std::vector<std::string>{std::move(name)});
    }
    static execution::PlanningBorrow<const UnresolvedAttribute> quoted_string(const std::string &name) {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<UnresolvedAttribute>::make(access, parse_attribute_name(name));
    }
    const auto &name_parts() const { return fields_.get<0>(); }
    const std::string &name() const override { return fields_.get<1>(); }
    bool resolved() const override { return false; }
    ExprId expr_id() const override;
    duckdb::LogicalType data_type() const override;
    bool nullable() const override;
    const std::vector<std::string> &qualifier() const override;
    NamedExpressionPtr new_instance() const override;
    AttributePtr with_nullability(bool) const override { return to_attribute(); }
    AttributePtr with_name(std::string) const override;
    AttributePtr with_qualifier(std::vector<std::string>) const override { return to_attribute(); }
    AttributePtr with_metadata(Metadata) const override { return to_attribute(); }
    AttributePtr with_expr_id(ExprId) const override { return to_attribute(); }
    AttributePtr with_data_type(duckdb::LogicalType) const override { return to_attribute(); }
    std::string node_name() const override { return "UnresolvedAttribute"; }
    std::string arg_string(size_t) const override { return fields_.get<1>(); }
    std::string code_arguments() const override { return quote_json(name()); }
    JsonFields json_fields() const override;
    std::string sql() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::UNRESOLVED_ATTRIBUTE}; }
private:
    using Fields = PlanningFields<std::vector<std::string>, std::string>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend class NodeFactory<UnresolvedAttribute>;
    static Prepared prepare(PlanningOwnerAccess &, std::vector<std::string>);
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *visitor) const override { Attribute::Trace(visitor); fields_.Trace(visitor); }

};
} // namespace cspark::catalyst
