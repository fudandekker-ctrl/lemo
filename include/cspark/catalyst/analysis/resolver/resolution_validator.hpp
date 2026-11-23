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
#include "cspark/catalyst/analysis/resolver/attribute_scope_stack.hpp"
#include "cspark/catalyst/analysis/resolver/expression_resolution_validator.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include <unordered_set>
namespace cspark::catalyst {
class ResolutionValidator {
public:
    ResolutionValidator() : expression_validator_(*this) {}
    ResolutionValidator(const ResolutionValidator &)=delete;
    ResolutionValidator &operator=(const ResolutionValidator &)=delete;
    void validate_plan(const LogicalPlan::Ptr &);
private:
    friend class ExpressionResolutionValidator;
    void validate(const LogicalPlan::Ptr &);
    void validate_with(const WithCTE &);
    void validate_cte_relation_def(const CTERelationDef &);
    void validate_cte_relation_ref(const CTERelationRef &);
    void validate_aggregate(const Aggregate &);
    void validate_project(const Project &);
    void validate_filter(const Filter &);
    void validate_subquery_alias(const SubqueryAlias &);
    void validate_global_limit(const GlobalLimit &);
    void validate_local_limit(const LocalLimit &);
    void validate_distinct(const Distinct &);
    void validate_relation(const LogicalPlan &);
    void validate_union(const Union &);
    void handle_operator_output(const LogicalPlan &);
    ExpressionResolutionValidator expression_validator_;
    AttributeScopeStack attribute_scope_stack_;
    std::unordered_set<int64_t> cte_relation_def_ids_;
};
} // namespace cspark::catalyst
