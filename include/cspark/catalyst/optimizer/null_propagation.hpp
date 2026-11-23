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
#include "cspark/catalyst/analysis/cast_support.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::catalyst {
class NullPropagation final : public Rule<LogicalPlan>, public CastSupport {
public:
    struct Bindings {
        std::function<bool(const AggregateFunction &)> is_count;
        std::function<std::shared_ptr<const AggregateFunction>(Expression::Ptr)> count;
    };
    struct Options {
        bool ansi_enabled = true;
        std::optional<bool> legacy_null_in_empty_behavior;
        bool legacy() const { return legacy_null_in_empty_behavior.value_or(!ansi_enabled); }
    };
    explicit NullPropagation(CastFactory casts = {}, Bindings bindings = {})
        : NullPropagation(std::move(casts), std::move(bindings), Options{}) {}
    NullPropagation(CastFactory casts, Bindings bindings, Options options)
        : Rule("org.apache.spark.sql.catalyst.optimizer.NullPropagation"), CastSupport(std::move(casts)), bindings_(std::move(bindings)), options_(options) {}
    Ptr apply(const Ptr &) const override;
private:
    std::optional<Expression::Ptr> propagate(const Expression::Ptr &) const;
    Expression::Ptr zero(const Expression::Ptr &) const;
    const Bindings bindings_;
    const Options options_;
};
} // namespace cspark::catalyst
