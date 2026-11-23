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
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/literal.hpp"

namespace cspark::catalyst {
enum class AggregateMode { Partial, PartialMerge, Final, Complete };
class AggregateExpression;
// State/schema identities only. Native implementations supply metadata for
// DuckDB-owned state; no row buffers or update/merge/eval routines live here.
class AggregateFunction : public Expression {
public:
    using BufferAttributes=std::vector<std::shared_ptr<const AttributeReference>>;
    bool foldable() const final { return false; }
    virtual duckdb::LogicalType agg_buffer_schema() const = 0;
    virtual BufferAttributes agg_buffer_attributes() const = 0;
    virtual BufferAttributes input_agg_buffer_attributes() const = 0;
    virtual std::shared_ptr<const Literal> default_result() const { return {}; }
    // Native semantic evidence; unknown functions retain DISTINCT.
    virtual bool duplicate_agnostic() const { return false; }
    // Qualified EliminateSorts fact; unknown aggregate families retain ordering.
    virtual bool sort_order_irrelevant() const { return false; }
    std::shared_ptr<const AggregateExpression> to_aggregate_expression(bool is_distinct=false,std::optional<Ptr> filter={}) const;
    using Expression::sql;
    virtual std::string sql(bool is_distinct) const;
    virtual std::string to_agg_string(bool is_distinct) const;
};
class AggregateExpression final : public Expression, public detail::UnevaluableMarker {
public:
    AggregateExpression(std::shared_ptr<const AggregateFunction> function,AggregateMode mode,bool is_distinct,
        std::optional<Ptr> filter={},ExprId result_id=ExprId::new_expr_id());
    const std::shared_ptr<const AggregateFunction> &aggregate_function() const { return function_; }
    AggregateMode mode() const { return mode_; }
    bool is_distinct() const { return distinct_; }
    const std::optional<Ptr> &filter() const { return filter_; }
    ExprId result_id() const { return result_id_; }
    AttributePtr result_attribute() const;
    AttributeSet filter_attributes() const;
    AttributeSet references() const override;
    const Children &children() const override { return children_; }
    duckdb::LogicalType data_type() const override { return function_->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return function_->type_annotations(); }
    bool nullable() const override { return function_->nullable(); }
    static bool contains_aggregate(const Expression &);
    std::string node_name() const override { return "AggregateExpression"; }
    std::string sql() const override;
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::AGGREGATE_EXPRESSION}; }
private:
    const std::shared_ptr<const AggregateFunction> function_;
    const AggregateMode mode_;
    const bool distinct_;
    const std::optional<Ptr> filter_;
    const ExprId result_id_;
    const Children children_;
    mutable std::once_flag result_once_,references_once_;
    mutable AttributePtr result_attribute_;
    mutable AttributeSet references_;
};
} // namespace cspark::catalyst
