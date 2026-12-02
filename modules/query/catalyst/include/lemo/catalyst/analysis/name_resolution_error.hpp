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
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/trees/origin.hpp"
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

namespace lemo::catalyst {
class NameResolutionError : public std::runtime_error, public PlanningNativeError<NameResolutionError> {
public:
    NameResolutionError(std::string condition, std::string sql_state, std::map<std::string, std::string> parameters, Origin source_origin = {})
        : std::runtime_error(condition), condition(std::move(condition)), sql_state(std::move(sql_state)), parameters(std::move(parameters)), origin(prepare_origin(source_origin)) {}
    const std::string condition, sql_state;
    const std::map<std::string, std::string> parameters;
    const Origin origin;
};
template<> struct NativeQualification<NameResolutionError> {
    static NameResolutionError prepare(NameResolutionError value) { return value; }
    // This exact error owns diagnostic strings/maps and sealed Origin metadata.
    // The constructor deep-copies Origin SQL/stack attachments, retaining no external deleter.
    static void validate(const NameResolutionError &) {}
};

// Diagnostic identifier quoting, never executable SQL binding.
inline std::string quote_resolution_name(const std::vector<std::string> &parts) {
    std::string result;
    for (const auto &part : parts) {
        if (!result.empty()) result += '.';
        result += '`';
        for (char c : part) { result += c; if (c == '`') result += c; }
        result += '`';
    }
    return result;
}
} // namespace lemo::catalyst
