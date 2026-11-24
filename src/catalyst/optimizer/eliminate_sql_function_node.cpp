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
#include "cspark/catalyst/optimizer/eliminate_sql_function_node.hpp"
#include "cspark/catalyst/analysis/sql_function_node.hpp"
#include "cspark/catalyst/analysis/sql_function_expression.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr EliminateSQLFunctionNode::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null SQL function cleanup plan");
    return plan->transform_with_subqueries([](const Ptr &p)->std::optional<Ptr> {
        if(const auto f=CurrentAccess::get().cast<const SQLFunctionNode>(p))return f->child();
        if(CurrentAccess::get().cast<const SQLTableFunction>(p))
            throw CatalystInternalError("SQL table function plan should be rewritten during analysis: "+p->simple_string(),p->origin());
        return p->transform_expressions([](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
            if(const auto f=CurrentAccess::get().cast<const SQLScalarFunction>(e))return f->child();
            if(CurrentAccess::get().cast<const SQLFunctionExpression>(e))
                throw CatalystInternalError("SQL function expression should be rewritten during analysis: "+e->simple_string(),e->origin());
            return {};
        });
    });
}
} // namespace cspark::catalyst
