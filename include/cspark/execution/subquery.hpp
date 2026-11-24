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
#include "cspark/execution/spark_plan.hpp"
#include "cspark/catalyst/expressions/plan_expression.hpp"
namespace cspark::execution {
class ExecSubqueryExpression : public catalyst::PlanExpression<BaseSubqueryExec> {
protected:
    ExecSubqueryExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : PlanExpression(access, std::move(origin)) {}
public:
    virtual void update_result() const = 0;
    static bool has_subquery(const catalyst::Expression::Ptr &expression) {
        return expression && expression->exists([](const catalyst::Expression::Ptr &e) {
            return bool(catalyst::CurrentAccess::get().cast<const ExecSubqueryExpression>(e));
        });
    }
};
} // namespace cspark::execution
