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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"

namespace cspark::catalyst {
struct LimitPushDownOptions {
    using AddBinder = std::function<std::shared_ptr<const Add>(const std::shared_ptr<const Add> &)>;
    AddBinder bind_add;
    EvalMode arithmetic_mode = EvalMode::Ansi;
    AliasProjectionOptions projection;
};
class LimitPushDown final : public Rule<LogicalPlan> {
public:
    explicit LimitPushDown(LimitPushDownOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.LimitPushDown"), options_(std::move(options)) {}
    Ptr apply(const Ptr &plan) const override;
private:
    Ptr maybe_push_local_limit(const Expression::Ptr &, const Ptr &) const;
    Ptr push_local_limit_through_join(const Expression::Ptr &, const std::shared_ptr<const Join> &) const;
    Ptr group_only_limit_one(const Expression::Ptr &, const std::shared_ptr<const Aggregate> &) const;
    AliasProjectionOptions projection_options() const;
    const LimitPushDownOptions options_;
};
} // namespace cspark::catalyst
