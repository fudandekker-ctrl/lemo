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
#include "cspark/catalyst/catalog/variable_manager.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "cspark/catalyst/catalog/catalog_errors.hpp"
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
namespace cspark::catalyst {
namespace {
const std::string &last_name(const std::vector<std::string> &parts) {
    if (parts.empty()) throw std::invalid_argument("variable nameParts cannot be empty");
    return parts.back();
}
} // namespace
void TempVariableManager::create(const std::vector<std::string> &parts, VariableDefinition definition,
                                 bool override_if_exists) const {
    auto access = execution::CurrentAccess::get();
    auto &variables = fields_.get<0>();
    const auto &name = last_name(parts);
    if (!override_if_exists && variables.find(name) != variables.end()) {
        const auto quoted = quote_resolution_name({"system", "session", name});
        throw AnalysisException("VARIABLE_ALREADY_EXISTS", "42723", {{"variableName", quoted}},
                                Origin{}, "Cannot create the variable " + quoted + " because it already exists.");
    }
    auto stored = FieldCodec<VariableDefinition>::store(access, definition);
    variables.insert_or_assign(name, std::move(stored));
}
void TempVariableManager::set(const std::vector<std::string> &parts, VariableDefinition definition) const {
    auto access = execution::CurrentAccess::get();
    auto &variables = fields_.get<0>();
    const auto &name = last_name(parts);
    if (variables.find(name) == variables.end()) {
        const auto quoted = quote_resolution_name(parts);
        const auto path = quote_resolution_name({"SYSTEM", "SESSION"});
        throw AnalysisException("UNRESOLVED_VARIABLE", "42883", {{"variableName", quoted}, {"searchPath", path}},
                                Origin{}, "Cannot resolve variable " + quoted + " on search path " + path + ".");
    }
    auto stored = FieldCodec<VariableDefinition>::store(access, definition);
    variables.insert_or_assign(name, std::move(stored));
}
std::optional<VariableDefinition> TempVariableManager::get(const std::vector<std::string> &parts) const {
    auto access = execution::CurrentAccess::get();
    auto &variables = fields_.get<0>();
    const auto it = variables.find(last_name(parts));
    if (it == variables.end()) return {};
    return FieldRead<VariableDefinitionStored>::read(access, it->second);
}
bool TempVariableManager::remove(const std::vector<std::string> &parts) const {
    auto &variables = fields_.get<0>();
    return variables.erase(last_name(parts)) != 0;
}
PlanningBorrow<const ResolvedIdentifier> TempVariableManager::qualify(const std::string &name) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<ResolvedIdentifier>::make(access, FakeSystemCatalog::instance(), Identifier::of({CatalogManager::SESSION_NAMESPACE}, name));
}
void TempVariableManager::clear() const {
    auto &variables = fields_.get<0>();
    variables.clear();
}
bool TempVariableManager::is_empty() const {
    auto &variables = fields_.get<0>();
    return variables.empty();
}
} // namespace cspark::catalyst
