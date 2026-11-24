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
WithWindowDefinition::GCArgs WithWindowDefinition::prepare(PlanningOwnerAccess &access, Definitions definitions, Ptr child, bool for_pipe_sql) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    for (const auto &entry : definitions) if (!entry.second) throw std::invalid_argument("null window definition");
    StoredDefinitions stored;
    stored.reserve(definitions.size());
    for (const auto &entry : definitions) stored.emplace_back(entry.first, access.member(entry.second));
    return {std::move(origin), std::move(children), {std::move(stored), for_pipe_sql}};
}
WithWindowDefinition::WithWindowDefinition(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
WithWindowDefinition::Definitions WithWindowDefinition::window_definitions() const {
    auto access = CurrentAccess::get();
    Definitions definitions;
    for (const auto &entry : fields_.get<0>()) definitions.emplace(entry.first, access.local(entry.second));
    return definitions;
}
LogicalPlan::Expressions WithWindowDefinition::expression_arguments() const { return {}; }
LogicalPlan::Ptr WithWindowDefinition::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("WithWindowDefinition map is not an expression field");
    auto access = CurrentAccess::get();
    return NodeFactory<WithWindowDefinition>::make(access, window_definitions(), child(), for_pipe_sql());
}
bool WithWindowDefinition::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const WithWindowDefinition &>(p);
    if (for_pipe_sql() != other.for_pipe_sql() || fields_.get<0>().size() != other.fields_.get<0>().size()) return false;
    const auto definitions = window_definitions(), other_definitions = other.window_definitions();
    auto right = other_definitions.begin();
    for (const auto &entry : definitions) {
        if (entry.first != right->first || !entry.second->fast_equals(*right->second)) return false;
        ++right;
    }
    return true;
}
size_t WithWindowDefinition::parameter_hash() const {
    size_t result = std::hash<bool>{}(for_pipe_sql());
    for (const auto &entry : window_definitions()) result ^= std::hash<std::string>{}(entry.first) + entry.second->hash_code() + (result << 6) + (result >> 2);
    return result;
}
WithWindowDefinition::JsonFields WithWindowDefinition::json_fields() const {
    std::string definitions = "{";
    for (const auto &entry : window_definitions()) {
        if (definitions.size() != 1) definitions += ',';
        definitions += quote_json(entry.first) + ':' + entry.second->to_json();
    }
    return {{"windowDefinitions", definitions + '}'}, {"forPipeSQL", for_pipe_sql() ? "true" : "false"}};
}
} // namespace cspark::catalyst
