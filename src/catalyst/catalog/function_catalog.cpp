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
#include "cspark/catalyst/catalog/function_catalog.hpp"
#include "cspark/catalyst/catalog/catalog_errors.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include <array>
#include <random>
namespace cspark::catalyst {
std::string BoundFunction::canonical_name() const {
    // Source default UUID is fresh for every call, including the same object.
    std::random_device random;
    std::array<unsigned char, 16> bytes;
    for (auto &byte : bytes) byte = static_cast<unsigned char>(random());
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    const char *digits = "0123456789abcdef";
    std::string result;
    for (size_t i = 0; i < bytes.size(); ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) result += '-';
        result += digits[bytes[i] >> 4]; result += digits[bytes[i] & 0xf];
    }
    return result;
}
NoSuchFunctionException::NoSuchFunctionException(const Identifier &id)
    : AnalysisException("ROUTINE_NOT_FOUND", "42883", [&] {
        auto parts = id.name_space(); parts.push_back(id.name());
        return std::map<std::string, std::string>{{"routineName", quote_resolution_name(parts)}};
    }(), Origin{}, "Routine not found: " + id.to_string()) {}
bool FunctionCatalog::function_exists(const Identifier &id) const {
    try { load_function(id); return true; }
    catch (const NoSuchFunctionException &) { return false; }
}
PlanningBorrow<const FunctionCatalog> as_function_catalog(const PlanningBorrow<const CatalogPlugin> &plugin) {
    if (!plugin) throw std::invalid_argument("null function catalog plugin");
    auto access = execution::CurrentAccess::get();
    const auto catalog = access.cast<const FunctionCatalog>(plugin);
    if (!catalog) throw QueryCompilationErrors::missing_catalog_ability_error(plugin->name(), "functions");
    return catalog;
}
} // namespace cspark::catalyst
