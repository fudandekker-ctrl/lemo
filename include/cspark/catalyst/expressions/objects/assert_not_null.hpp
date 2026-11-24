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
#include "cspark/catalyst/expressions/non_sql_expression.hpp"
namespace cspark::catalyst {
class AssertNotNull final : public NonSQLExpression<UnaryExpression> {
    using Fields = PlanningFields<std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<AssertNotNull>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, std::vector<std::string> path = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(std::move(path)))}};
    }
public:
    AssertNotNull(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NonSQLExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &walked_type_path() const { return fields_.get<0>(); }
    std::string error_message() const;
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool foldable() const override { return false; }
    bool nullable() const override { return false; }
    // Native optimizations must not erase a potentially failing assertion.
    bool throwable() const override { return child()->nullable() || child()->throwable(); }
    std::string node_name() const override { return "AssertNotNull"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::NULL_CHECK}; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { NonSQLExpression::Trace(v); fields_.Trace(v); }
};
} // namespace cspark::catalyst
