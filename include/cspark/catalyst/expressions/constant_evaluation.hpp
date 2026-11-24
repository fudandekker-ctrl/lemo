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
#include <duckdb/common/types/value.hpp>
#include <exception>
#include <stdexcept>
#include <variant>
#include "cspark/catalyst/trees/planning_callable.hpp"
#include <memory>

namespace cspark::catalyst {
class Expression;
// Native evaluation outcome, with no evaluator/binding context retained in LP.
// Only recoverable execution errors belong in failed(); configuration, binding,
// cancellation and engine/internal failures must escape the evaluator directly.
class ConstantEvaluation final {
public:
    static ConstantEvaluation not_foldable() { return ConstantEvaluation(std::monostate{}); }
    static ConstantEvaluation evaluated(duckdb::Value value) { return ConstantEvaluation(std::move(value)); }
    static ConstantEvaluation failed(std::exception_ptr error) {
        if (!error) throw std::invalid_argument("missing constant evaluation exception");
        return ConstantEvaluation(std::move(error));
    }
    const duckdb::Value *value() const { return std::get_if<duckdb::Value>(&result_); }
    std::exception_ptr error() const {
        const auto *error = std::get_if<std::exception_ptr>(&result_);
        return error ? *error : std::exception_ptr{};
    }
private:
    using Result = std::variant<std::monostate, duckdb::Value, std::exception_ptr>;
    explicit ConstantEvaluation(Result result) : result_(std::move(result)) {}
    const Result result_;
};
using ConstantEvaluator = PlanningClosure<ConstantEvaluation(const PlanningBorrow<const Expression> &)>;
} // namespace cspark::catalyst
