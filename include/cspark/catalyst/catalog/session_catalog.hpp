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
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/function_identifier.hpp"
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <string>
#include <vector>
namespace cspark::catalyst {
class LogicalPlan;
class FunctionRegistry;
class ExpressionInfo;
class TemporaryViewRelation;
// Namespace and scalar builtin/temp metadata/building contracts. Expression
// builders perform native binding; persistent loading and other APIs remain unported.
class SessionCatalog {
public:
    // Registries are source-owned dependencies. Missing configuration rejects
    // ordinary function lookup; namespace-only users retain the default seam.
    explicit SessionCatalog(std::shared_ptr<FunctionRegistry> registry = {}, std::shared_ptr<const FunctionRegistry> builtins = {})
        : function_registry(std::move(registry)), builtin_registry_(std::move(builtins)) {}
    const std::shared_ptr<FunctionRegistry> function_registry;
    virtual Expression::Ptr resolve_builtin_or_temp_function(const std::string &, const Expression::Children &) const;
    virtual Expression::Ptr resolve_persistent_function(const FunctionIdentifier &, const Expression::Children &) const;
    virtual std::shared_ptr<const LogicalPlan> resolve_builtin_or_temp_table_function(const std::string &, const Expression::Children &) const;
    virtual std::shared_ptr<const ExpressionInfo> lookup_builtin_or_temp_function(const std::string &) const;
    virtual std::shared_ptr<const ExpressionInfo> lookup_builtin_or_temp_table_function(const std::string &) const;
    virtual std::optional<std::shared_ptr<const TemporaryViewRelation>> get_raw_local_or_global_temp_view(
        const std::vector<std::string> &) const;
    virtual bool is_temp_view(const std::vector<std::string> &) const;
    virtual ~SessionCatalog() = default;
    virtual std::string get_current_database() const = 0;
    virtual void set_current_database(const std::string &) = 0;
    virtual void set_current_database_with_name_check(
        const std::string &, const std::function<void(const std::string &)> &) = 0;
private:
    const std::shared_ptr<const FunctionRegistry> builtin_registry_;
    mutable std::recursive_mutex function_mutex_;
};
} // namespace cspark::catalyst
