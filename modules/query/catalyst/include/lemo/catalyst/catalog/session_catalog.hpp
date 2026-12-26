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
#include "lemo/catalyst/expressions/expression.hpp"
#include "lemo/catalyst/analysis/function_registry.hpp"
#include "lemo/catalyst/analysis/table_function_registry.hpp"
#include "lemo/catalyst/function_identifier.hpp"
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include <functional>
#include <memory>
#include <optional>
#include <utility>
#include <string>
#include <vector>
namespace lemo::catalyst {
class LogicalPlan;
class FunctionRegistry;
class ExpressionInfo;
class TemporaryViewRelation;
// Namespace and scalar/table builtin/temp metadata/building contracts. Builders
// perform native binding; persistent loading and other APIs remain unported.
class SessionCatalog : public execution::PlanningHeapObject {
protected:
    struct BaseGCArgs { std::tuple<cppgc::Member<const FunctionRegistry>,cppgc::Member<const FunctionRegistry>,
        cppgc::Member<const TableFunctionRegistry>,cppgc::Member<const TableFunctionRegistry>> fields; };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &access,PlanningBorrow<const FunctionRegistry> registry={},PlanningBorrow<const FunctionRegistry> builtins={},
            PlanningBorrow<const TableFunctionRegistry> tables={},PlanningBorrow<const TableFunctionRegistry> builtin_tables={}) {
        return {{access.member(registry),access.member(builtins),access.member(tables),access.member(builtin_tables)}};
    }
    SessionCatalog(PlanningOwnerAccess &access,BaseGCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)) {}
public:
    PlanningBorrow<const FunctionRegistry> function_registry() const { auto access=CurrentAccess::get();return access.local(fields_.get<0>()); }
    PlanningBorrow<const TableFunctionRegistry> table_function_registry() const { auto access=CurrentAccess::get();return access.local(fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); }
    virtual Expression::Ptr resolve_builtin_or_temp_function(const std::string &,const Expression::Children &) const;
    virtual Expression::Ptr resolve_persistent_function(const FunctionIdentifier &,const Expression::Children &) const;
    virtual Expression::Ptr lookup_function(const FunctionIdentifier &,const Expression::Children &) const;
    virtual PlanningBorrow<const LogicalPlan> resolve_persistent_table_function(const FunctionIdentifier &,const Expression::Children &) const;
    virtual PlanningBorrow<const LogicalPlan> resolve_builtin_or_temp_table_function(const std::string &,const Expression::Children &) const;
    virtual PlanningBorrow<const ExpressionInfo> lookup_builtin_or_temp_function(const std::string &) const;
    PlanningBorrow<const ExpressionInfo> lookup_registered_function_description(const std::string &) const;
    std::vector<FunctionIdentifier> list_builtin_functions() const;
    std::vector<FunctionIdentifier> list_temporary_functions() const;
    void drop_temporary_function(const std::string &name, bool ignore_if_missing) const;
    virtual PlanningBorrow<const ExpressionInfo> lookup_builtin_or_temp_table_function(const std::string &) const;
    virtual std::optional<PlanningBorrow<const TemporaryViewRelation>> get_raw_local_or_global_temp_view(const std::vector<std::string> &) const;
    virtual bool is_temp_view(const std::vector<std::string> &) const;
    // Persistent view definitions belong to the session catalog's metadata
    // provider. A missing definition allows the ordinary table lookup.
    virtual std::optional<CatalogTable> lookup_persistent_view(const TableIdentifier &) const { return {}; }
    virtual std::vector<CatalogTablePartition> list_partitions(const TableIdentifier &,
        const std::optional<std::map<std::string, std::string>> &partial_spec = {}) const;
    virtual std::vector<CatalogTablePartition> list_partitions_by_filter(const TableIdentifier &,
        const Expression::Children &) const;
    virtual ~SessionCatalog()=default;
    virtual std::string get_current_database() const=0;
    virtual void set_current_database(const std::string &) const=0;
    virtual void set_current_database_with_name_check(const std::string &,const std::function<void(const std::string &)> &) const=0;
private:
    PlanningBorrow<const FunctionRegistry> builtin_registry() const { auto access=CurrentAccess::get();return access.local(fields_.get<1>()); }
    PlanningBorrow<const TableFunctionRegistry> builtin_table_registry() const { auto access=CurrentAccess::get();return access.local(fields_.get<3>()); }
    PlanningFields<cppgc::Member<const FunctionRegistry>,cppgc::Member<const FunctionRegistry>,
        cppgc::Member<const TableFunctionRegistry>,cppgc::Member<const TableFunctionRegistry>> fields_;
};
} // namespace lemo::catalyst
