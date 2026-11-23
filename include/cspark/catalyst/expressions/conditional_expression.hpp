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
#include "cspark/catalyst/expressions/expression.hpp"

namespace cspark::catalyst {
class ConditionalExpression : public Expression {
public:
    bool foldable() const final {
        return std::all_of(children().begin(), children().end(), [](const auto &child) { return child->foldable(); });
    }
    virtual Children always_evaluated_inputs() const = 0;
    virtual Ptr with_new_always_evaluated_inputs(Children) const = 0;
    virtual std::vector<Children> branch_groups() const = 0;
};
// Scala trait composition with a single Expression subobject. Children must
// already have the same DuckDB type; coercion belongs to native binding, not
// to an independent C++ common-type table.
template<class ExpressionBase = Expression> class ComplexTypeMergingExpression : public ExpressionBase {
public:
    virtual std::vector<duckdb::LogicalType> input_types_for_merging() const {
        std::call_once(input_types_once_, [&] {
            input_types_ = compute_input_types_for_merging();
        });
        return input_types_;
    }
    void data_type_check() const {
        const auto types = input_types_for_merging();
        if (types.empty()) throw std::logic_error("COMPLEX_EXPRESSION_UNSUPPORTED_INPUT.NO_INPUTS");
        for (const auto &type : types) if (!type.EqualsIncludingCollation(types[0]))
            throw std::logic_error("COMPLEX_EXPRESSION_UNSUPPORTED_INPUT.MISMATCHED_TYPES");
    }
    duckdb::LogicalType data_type() const override {
        std::call_once(type_once_, [&] {
            data_type_check();
            type_ = std::make_unique<duckdb::LogicalType>(input_types_for_merging()[0]);
        });
        return *type_;
    }
    TypeAnnotationsPtr type_annotations() const override {
        return merge_common_type_annotations(data_type(), compute_inputs_for_type_annotations());
    }
protected:
    virtual std::vector<AnnotatedType> compute_inputs_for_type_annotations() const {
        std::vector<AnnotatedType> types;
        for (const auto &child : this->children()) types.emplace_back(child->data_type(), child->type_annotations());
        return types;
    }
    virtual std::vector<duckdb::LogicalType> compute_input_types_for_merging() const {
        std::vector<duckdb::LogicalType> types;
        for (const auto &child : this->children()) types.push_back(child->data_type());
        return types;
    }
private:
    mutable std::once_flag input_types_once_, type_once_;
    mutable std::vector<duckdb::LogicalType> input_types_;
    mutable std::unique_ptr<duckdb::LogicalType> type_;
};
} // namespace cspark::catalyst
