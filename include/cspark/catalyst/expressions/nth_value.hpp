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
// Fixed Spark 4.0.1 windowExpressions.scala:738–817; state and calculation stay native.
#pragma once
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
namespace cspark::catalyst {
class NativeNthValueDefinition {
public:
    virtual ~NativeNthValueDefinition() = default;
    virtual const duckdb::LogicalType &input_type() const = 0;
    virtual int32_t offset() const = 0;
    virtual bool ignore_nulls() const = 0;
    virtual bool deterministic() const = 0;
    virtual bool equals(const NativeNthValueDefinition &) const = 0;
    virtual size_t hash_code() const = 0;
};
class NthValue final : public BinaryLike<AggregateFunction>, public AggregateWindowFunction,
    public OffsetWindowFunction, public ImplicitCastInputTypes {
public:
    using Definition = std::shared_ptr<const NativeNthValueDefinition>;
    NthValue(Ptr input, Ptr offset, bool ignore_nulls = false, Definition = {});
    const Ptr &input() const override { return left(); }
    const Ptr &offset() const override { return right(); }
    const Ptr &default_value() const override;
    bool ignore_nulls() const override { return ignore_nulls_; }
    const Definition &definition() const { return definition_; }
    bool binding_matches_input() const;
    bool resolved() const override { return children_resolved() && check_input_data_types().is_success() && binding_matches_input(); }
    duckdb::LogicalType data_type() const override { return input()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return input()->type_annotations(); }
    bool nullable() const override { return true; }
    bool deterministic() const override { return binding_matches_input() && definition_->deterministic() && Expression::deterministic(); }
    bool throwable() const override { return true; }
    InputTypes input_types() const override { return {NativeInputType::any(),NativeInputType::exact(duckdb::LogicalType::INTEGER)}; }
    TypeCheckResult check_input_data_types() const override;
    std::shared_ptr<const WindowFrame> frame() const override { return std::make_shared<UnspecifiedFrame>(); }
    duckdb::LogicalType agg_buffer_schema() const override;
    BufferAttributes agg_buffer_attributes() const override;
    BufferAttributes input_agg_buffer_attributes() const override;
    std::string node_name() const override { return "NthValue"; }
    std::string pretty_name() const override { return "nth_value"; }
    using AggregateFunction::sql;
    std::string sql() const override;
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const bool ignore_nulls_;
    const Definition definition_;
    mutable std::once_flag default_once_;
    mutable Ptr default_;
};
} // namespace cspark::catalyst
