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
#include "cspark/catalyst/expressions/attribute_map.hpp"

namespace cspark::catalyst {
class RemoveRedundantAliases final : public Rule<LogicalPlan> {
public:
    explicit RemoveRedundantAliases(bool exclude_subquery_refs = true)
        : Rule("org.apache.spark.sql.catalyst.optimizer.RemoveRedundantAliases"),
          exclude_subquery_refs_(exclude_subquery_refs) {}
    Ptr apply(const Ptr &) const override;
private:
    using Mapping = AttributeMap<AttributePtr>;
    static Mapping::Entries create_attribute_mapping(const Ptr &, const Ptr &);
    static Expression::Ptr remove_redundant_alias(const Expression::Ptr &, const AttributeSet &);
    Ptr remove_redundant_aliases(const Ptr &, const AttributeSet &) const;
    const bool exclude_subquery_refs_;
};
} // namespace cspark::catalyst
