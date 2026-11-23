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
#include "cspark/catalyst/expressions/with.hpp"
#include <unordered_set>
namespace cspark::catalyst {
struct RewriteWithExpressionOptions {
    bool use_common_expr_id_for_alias = true;
    bool testing = false;
};
class RewriteWithExpression final : public Rule<LogicalPlan> {
public:
    explicit RewriteWithExpression(RewriteWithExpressionOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.RewriteWithExpression"), options_(options) {}
    Ptr apply(const Ptr &) const override;
private:
    struct IdHash {
        size_t operator()(const CommonExpressionId &id) const {
            return std::hash<int64_t>{}(id.id) ^ (static_cast<size_t>(id.canonicalized) << 1);
        }
    };
    using IdSet = std::unordered_set<CommonExpressionId, IdHash>;
    using CommonExpressions = std::vector<std::vector<std::pair<std::shared_ptr<const Alias>, int64_t>>>;
    Ptr apply_internal(const Ptr &) const;
    Expression::Ptr rewrite(const Expression::Ptr &, const LogicalPlan::Children &, CommonExpressions &, const IdSet &, bool nested = false) const;
    const RewriteWithExpressionOptions options_;
};
} // namespace cspark::catalyst
