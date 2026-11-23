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
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/expressions/eval_mode.hpp"
#include <typeindex>

namespace cspark::catalyst {
struct CommutativeOptions { int32_t multi_commutative_op_threshold = 3; };
class CommutativeExpression {
public:
    virtual ~CommutativeExpression() = default;
    using Collector = std::function<std::optional<Expression::Children>(const Expression &)>;
    using Builder = std::function<Expression::Ptr(Expression::Ptr,Expression::Ptr)>;
    static Expression::Children gather_commutative(const Expression::Ptr &,const Collector &);
protected:
    static Expression::Children order_commutative(const Expression &, const Collector &);
    static Expression::Ptr build_canonicalized_plan(const Expression &,const Collector &,const Builder &,
        CommutativeOptions,std::optional<EvalMode> = {});
};
class MultiCommutativeOp final : public Expression, public detail::UnevaluableMarker {
public:
    MultiCommutativeOp(Children operands,std::type_index op_class,std::optional<EvalMode> eval_mode,Ptr original_root);
    const Children &children() const override { return operands_; }
    std::type_index op_class() const { return op_class_; }
    const std::optional<EvalMode> &eval_mode() const { return eval_mode_; }
    const Ptr &original_root() const { return original_root_; }
    bool nullable() const override;
    duckdb::LogicalType data_type() const override;
    std::string node_name() const override { return "MultiCommutativeOp"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const Children operands_;
    const std::type_index op_class_;
    const std::optional<EvalMode> eval_mode_;
    const Ptr original_root_;
};
} // namespace cspark::catalyst
