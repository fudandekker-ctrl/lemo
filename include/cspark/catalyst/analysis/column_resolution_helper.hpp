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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
namespace cspark::catalyst {
class VariableReference;
struct ColumnResolutionSettings {
    AttributeSeq::Resolver name_comparator;
    bool lateral_column_alias_implicit_enabled = true;
};
// ColumnResolutionHelper.scala's shared fixed-point analyzer trait.
class ColumnResolutionHelper {
public:
    ColumnResolutionHelper(std::shared_ptr<CatalogManager>, ColumnResolutionSettings);
    virtual ~ColumnResolutionHelper() = default;
    Expression::Ptr resolve_expression_by_plan_output(const Expression::Ptr &, const LogicalPlan::Ptr &,
        bool throws = false, bool include_last_resort = false) const;
    Expression::Ptr resolve_expression_by_plan_children(const Expression::Ptr &, const LogicalPlan::Ptr &,
        bool include_last_resort = false) const;
    std::optional<Expression::Ptr> try_resolve_column_by_plan_children(
        const std::shared_ptr<const UnresolvedAttribute> &, const LogicalPlan::Ptr &, bool include_last_resort = false) const;
    Expression::Ptr resolve_expr_in_assignment(const Expression::Ptr &, const LogicalPlan::Ptr &) const;
    std::optional<std::shared_ptr<const VariableReference>> lookup_variable(const std::vector<std::string> &) const;
protected:
    using Exprs = std::vector<Expression::Ptr>;
    std::pair<Exprs, LogicalPlan::Ptr> resolve_exprs_and_add_missing_attrs(const Exprs &, const LogicalPlan::Ptr &) const;
    Expression::Ptr resolve_outer_ref(const Expression::Ptr &) const;
    Expression::Ptr resolve_variables(const Expression::Ptr &) const;
    Expression::Ptr resolve_col_with_agg(const Expression::Ptr &, const LogicalPlan::Ptr &) const;
    Exprs resolve_lateral_column_alias(const Exprs &) const;
    Expression::Ptr resolve_cols_last_resort(const Expression::Ptr &) const;
    CatalogManager &catalog_manager() const { return *catalog_manager_; }
    const ColumnResolutionSettings &column_resolution_settings() const { return settings_; }
private:
    using ByName = std::function<std::optional<Expression::Ptr>(const std::vector<std::string> &)>;
    Expression::Ptr resolve_expression(const Expression::Ptr &, const ByName &,
        const std::function<LogicalPlan::Attributes()> &, bool throws, bool include_last_resort) const;
    Expression::Ptr try_resolve_data_frame_columns(const Expression::Ptr &, const std::vector<LogicalPlan::Ptr> &) const;
    std::optional<Expression::Ptr> resolve_literal_function(const std::vector<std::string> &) const;
    const std::shared_ptr<CatalogManager> catalog_manager_;
    const ColumnResolutionSettings settings_;
};
} // namespace cspark::catalyst
