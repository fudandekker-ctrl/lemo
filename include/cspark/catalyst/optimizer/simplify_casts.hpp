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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
namespace cspark::catalyst {
class SimplifyCasts final : public Rule<LogicalPlan> {
public:
    using CastBinder = std::function<std::shared_ptr<const Cast>(const std::shared_ptr<const Cast> &)>;
    struct Bindings {
        std::function<bool(const duckdb::LogicalType &, const duckdb::LogicalType &)> is_safe_numeric_widening;
        CastBinder bind_cast;
    };
    explicit SimplifyCasts(Bindings bindings = {}) : Rule("org.apache.spark.sql.catalyst.optimizer.SimplifyCasts"), bindings_(std::move(bindings)) {}
    Ptr apply(const Ptr &) const override;
private:
    const Bindings bindings_;
};
} // namespace cspark::catalyst
