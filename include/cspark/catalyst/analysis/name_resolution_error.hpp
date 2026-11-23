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
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

namespace cspark::catalyst {
class NameResolutionError : public std::runtime_error {
public:
    NameResolutionError(std::string condition, std::string sql_state, std::map<std::string, std::string> parameters)
        : std::runtime_error(condition), condition(std::move(condition)), sql_state(std::move(sql_state)), parameters(std::move(parameters)) {}
    const std::string condition, sql_state;
    const std::map<std::string, std::string> parameters;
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
} // namespace cspark::catalyst
