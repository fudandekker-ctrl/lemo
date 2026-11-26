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
// Spark 4.0.1 ExplainMode.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include <algorithm>
#include <stdexcept>
#include <string>
namespace lemo::execution {
enum class ExplainMode { Simple, Extended, Codegen, Cost, Formatted };
inline const char *explain_mode_name(ExplainMode mode) {
    switch (mode) {
    case ExplainMode::Simple: return "simple";
    case ExplainMode::Extended: return "extended";
    case ExplainMode::Codegen: return "codegen";
    case ExplainMode::Cost: return "cost";
    case ExplainMode::Formatted: return "formatted";
    }
    throw std::invalid_argument("invalid explain mode");
}
inline ExplainMode explain_mode_from_string(std::string mode) {
    const auto original = mode;
    for (auto &ch : mode) if (ch >= 'A' && ch <= 'Z') ch = char(ch - 'A' + 'a');
    for (auto candidate : {ExplainMode::Simple, ExplainMode::Extended, ExplainMode::Codegen, ExplainMode::Cost, ExplainMode::Formatted})
        if (mode == explain_mode_name(candidate)) return candidate;
    throw std::invalid_argument("Unknown explain mode: " + original + ". Accepted explain modes are 'simple', 'extended', 'codegen', 'cost', 'formatted'.");
}
} // namespace lemo::execution
