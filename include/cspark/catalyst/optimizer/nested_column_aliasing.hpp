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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/attribute_map.hpp"
#include <unordered_map>
namespace cspark::catalyst {
struct NestedColumnAliasingOptions {
    bool nested_schema_pruning_enabled = true;
    bool nested_pruning_on_expressions = true;
    bool case_sensitive = false;
    AliasProjectionOptions projection;
};
class NestedColumnAliasing {
public:
    using Ptr = LogicalPlan::Ptr;
    using Expressions = Expression::Children;
    using AttributeToExtractValues = std::unordered_map<AttributePtr, Expressions, ExpressionHash, StructuralExpressionEquals>;
    using AliasPtr = std::shared_ptr<const Alias>;
    using NestedFieldToAlias = std::unordered_map<Expression::Ptr, AliasPtr, ExpressionHash, StructuralExpressionEquals>;
    using Aliases = std::vector<AliasPtr>;
    using Extractor = std::function<Expressions(const Expression::Ptr &)>;
    explicit NestedColumnAliasing(NestedColumnAliasingOptions options = {}) : options_(std::move(options)) {}
    std::optional<Ptr> unapply(const Ptr &) const;
    std::optional<Ptr> rewrite_plan_if_subset_fields_used(const Ptr &, const Expressions &, const LogicalPlan::Attributes &) const;
    Ptr rewrite_plan_with_aliases(const Ptr &, const AttributeToExtractValues &) const;
    static Project::ProjectList get_new_project_list(const Project::ProjectList &, const NestedFieldToAlias &);
    Ptr replace_with_aliases(const Ptr &, const NestedFieldToAlias &, const AttributeMap<Aliases> &) const;
    static AttributeToExtractValues get_attribute_to_extract_values(const Expressions &, const LogicalPlan::Attributes &, Extractor = {});
private:
    static bool can_prune_on(const LogicalPlan &);
    static bool can_project_push_through(const LogicalPlan &);
    static Expressions collect_root_reference_and_extract_value(const Expression::Ptr &);
    static int32_t total_field_num(const duckdb::LogicalType &);
    const NestedColumnAliasingOptions options_;
};
class GeneratorNestedColumnAliasing {
public:
    using Ptr = LogicalPlan::Ptr;
    explicit GeneratorNestedColumnAliasing(NestedColumnAliasingOptions options = {}) : options_(std::move(options)) {}
    std::optional<Ptr> unapply(const Ptr &) const;
    static bool can_prune_generator(const Generator &);
private:
    Expression::Ptr replace_generator(const Expression::Ptr &input, const Expression::Ptr &) const;
    static Expression::Children collect_nested_get_struct_fields(const Expression::Ptr &);
    const NestedColumnAliasingOptions options_;
};
} // namespace cspark::catalyst
