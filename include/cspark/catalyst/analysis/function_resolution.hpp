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
#include "cspark/catalyst/analysis/relation_resolution.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/analysis/function_registry.hpp"
namespace cspark::catalyst {
// Source name routing and expression validation; builders own native binding.
class FunctionResolution : public LookupCatalog {
public:
    FunctionResolution(std::shared_ptr<CatalogManager>, std::shared_ptr<RelationResolution>,
        std::shared_ptr<const FunctionRegistry> internal_registry = {}, LookupCatalogSettings settings = {});
    virtual Expression::Ptr resolve_function(const std::shared_ptr<const UnresolvedFunction> &) const;
    virtual Expression::Ptr resolve_builtin_or_temp_function(const std::vector<std::string> &, const Expression::Children &,
        const std::shared_ptr<const UnresolvedFunction> &) const;
    virtual LogicalPlan::Ptr resolve_builtin_or_temp_table_function(const std::vector<std::string> &, const Expression::Children &) const;
    static bool has_lambda_and_resolved_arguments(const Expression::Children &);
    virtual FunctionRegistry::Info lookup_builtin_or_temp_function(const std::vector<std::string> &,
        std::shared_ptr<const UnresolvedFunction> unresolved = {}) const;
    virtual FunctionRegistry::Info lookup_builtin_or_temp_table_function(const std::vector<std::string> &) const;
protected:
    CatalogManager &catalog_manager() const override { return *catalog_manager_; }
private:
    Expression::Ptr validate_function(Expression::Ptr, size_t num_args, const UnresolvedFunction &) const;
    Expression::Ptr resolve_v1_function(const Identifier &, const Expression::Children &, const UnresolvedFunction &) const;
    Expression::Ptr resolve_v2_function(const std::shared_ptr<CatalogPlugin> &, const Identifier &,
        const Expression::Children &, const UnresolvedFunction &) const;
    const std::shared_ptr<CatalogManager> catalog_manager_;
    const std::shared_ptr<RelationResolution> relation_resolution_;
    const std::shared_ptr<SessionCatalog> v1_session_catalog_;
    const std::shared_ptr<const FunctionRegistry> internal_registry_;
};
} // namespace cspark::catalyst
