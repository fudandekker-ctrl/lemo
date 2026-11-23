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
                                 bool override_if_exists) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto &name = last_name(parts);
    if (!override_if_exists && variables_.find(name) != variables_.end()) {
        const auto quoted = quote_resolution_name({"system", "session", name});
        throw AnalysisException("VARIABLE_ALREADY_EXISTS", "42723", {{"variableName", quoted}},
                                Origin{}, "Cannot create the variable " + quoted + " because it already exists.");
    }
    variables_.insert_or_assign(name, std::move(definition));
}
void TempVariableManager::set(const std::vector<std::string> &parts, VariableDefinition definition) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto &name = last_name(parts);
    if (variables_.find(name) == variables_.end()) {
        const auto quoted = quote_resolution_name(parts);
        const auto path = quote_resolution_name({"SYSTEM", "SESSION"});
        throw AnalysisException("UNRESOLVED_VARIABLE", "42883", {{"variableName", quoted}, {"searchPath", path}},
                                Origin{}, "Cannot resolve variable " + quoted + " on search path " + path + ".");
    }
    variables_.insert_or_assign(name, std::move(definition));
}
std::optional<VariableDefinition> TempVariableManager::get(const std::vector<std::string> &parts) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = variables_.find(last_name(parts));
    if (it == variables_.end()) return {};
    return it->second;
}
bool TempVariableManager::remove(const std::vector<std::string> &parts) {
    std::lock_guard<std::mutex> lock(mutex_);
    return variables_.erase(last_name(parts)) != 0;
}
std::shared_ptr<const ResolvedIdentifier> TempVariableManager::qualify(const std::string &name) const {
    return std::make_shared<ResolvedIdentifier>(FakeSystemCatalog::instance(), Identifier::of({CatalogManager::SESSION_NAMESPACE}, name));
}
void TempVariableManager::clear() {
    std::lock_guard<std::mutex> lock(mutex_);
    variables_.clear();
}
bool TempVariableManager::is_empty() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return variables_.empty();
}
} // namespace cspark::catalyst
