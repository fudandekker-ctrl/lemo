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
#include "cspark/catalyst/plans/logical/with_window_definition.hpp"
namespace cspark::catalyst {
LogicalPlan::Expressions WithWindowDefinition::expression_arguments() const { return {}; }
LogicalPlan::Ptr WithWindowDefinition::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("WithWindowDefinition map is not an expression field");
    return std::make_shared<WithWindowDefinition>(definitions_, child(), for_pipe_sql_);
}
bool WithWindowDefinition::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const WithWindowDefinition &>(p);
    if (for_pipe_sql_ != other.for_pipe_sql_ || definitions_.size() != other.definitions_.size()) return false;
    auto right = other.definitions_.begin();
    for (const auto &entry : definitions_) {
        if (entry.first != right->first || !entry.second->fast_equals(*right->second)) return false;
        ++right;
    }
    return true;
}
size_t WithWindowDefinition::parameter_hash() const {
    size_t result = std::hash<bool>{}(for_pipe_sql_);
    for (const auto &entry : definitions_) result ^= std::hash<std::string>{}(entry.first) + entry.second->hash_code() + (result << 6) + (result >> 2);
    return result;
}
WithWindowDefinition::JsonFields WithWindowDefinition::json_fields() const {
    std::string definitions = "{";
    for (const auto &entry : definitions_) {
        if (definitions.size() != 1) definitions += ',';
        definitions += quote_json(entry.first) + ':' + entry.second->to_json();
    }
    return {{"windowDefinitions", definitions + '}'}, {"forPipeSQL", for_pipe_sql_ ? "true" : "false"}};
}
} // namespace cspark::catalyst
