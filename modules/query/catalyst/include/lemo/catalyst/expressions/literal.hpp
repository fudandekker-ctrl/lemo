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
#include "lemo/catalyst/expressions/expression.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include <duckdb/common/types/value.hpp>

namespace lemo::catalyst {
class Literal final : public LeafExpression {
private:
    struct GCArgs;
public:
    Literal(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const duckdb::Value &value() const { return stored_value(); }
    TypeAnnotationsPtr type_annotations() const override { return stored_annotations(); }
    duckdb::LogicalType data_type() const override { return stored_value().type(); }
    bool foldable() const override { return true; }
    bool nullable() const override { return stored_value().IsNull(); }
    std::string node_name() const override { return "Literal"; }
    std::string simple_string(int32_t = 25) const override { return stored_value().ToString(); }
    std::string arg_string(int32_t) const override { return stored_value().ToString(); }
    std::string sql() const override { return stored_value().ToSQLString(); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    static execution::PlanningBorrow<const Literal> null_for(const Expression &);
    static execution::PlanningBorrow<const Literal> true_literal();
    static execution::PlanningBorrow<const Literal> false_literal();
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override;
private:
    using Fields = PlanningFields<QualifiedNative<duckdb::Value>, QualifiedNative<TypeAnnotationsPtr>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend class NodeFactory<Literal>;
    static Prepared prepare(PlanningOwnerAccess &, duckdb::Value);
    static Prepared prepare(PlanningOwnerAccess &, duckdb::Value, TypeAnnotationsPtr);
    const Fields fields_;
    const duckdb::Value &stored_value() const { return fields_.get<0>().get(); }
    const TypeAnnotationsPtr &stored_annotations() const { return fields_.get<1>().get(); }
public:
    void Trace(cppgc::Visitor *visitor) const override { LeafExpression::Trace(visitor); fields_.Trace(visitor); }

};
// Exact source extractor, not a numeric cast or foldable-expression evaluator.
struct IntegerLiteral {
    static std::optional<int32_t> unapply(const Expression &);
};
} // namespace lemo::catalyst
