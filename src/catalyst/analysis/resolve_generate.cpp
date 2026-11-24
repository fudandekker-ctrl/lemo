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
#include "cspark/catalyst/analysis/resolve_generate.hpp"
#include "cspark/catalyst/analysis/extract_generator.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
LogicalPlan::Attributes ResolveGenerate::make_generator_output(const PlanningBorrow<const Generator> &generator,
                                                              const std::vector<std::string> &names) {
    if (!generator) throw std::invalid_argument("null generator output input");
    const auto schema = generator->element_schema_annotations();
    if (!schema || !duckdb::StructType::IsStruct(schema->data_type())) throw std::logic_error("generator requires annotated STRUCT schema");
    LogicalPlan::Attributes attributes;
    for (const auto &field : schema->fields()) {
        attributes.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(access, field.name, field.data_type, field.nullable, field.metadata,
            ExprId::new_expr_id(), std::vector<std::string>{}, field.type_annotations); }());
    }
    if (names.size() == attributes.size()) {
        for (size_t i = 0; i < names.size(); ++i) attributes[i] = attributes[i]->with_name(names[i]);
    } else if (!names.empty()) {
        std::string joined;
        for (size_t i = 0; i < names.size(); ++i) { if (i) joined += ','; joined += names[i]; }
        throw QueryCompilationErrors::aliases_number_not_match_udtf_output_error(attributes.size(), joined);
    }
    return attributes;
}
LogicalPlan::Ptr ResolveGenerate::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null generator resolution plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::GENERATE); },
        rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
            const auto generate = CurrentAccess::get().cast<const Generate>(node);
            if (!generate || !generate->child()->resolved() || !generate->generator()->resolved() || generate->resolved()) return {};
            return CurrentOrigin::with_origin(generate->origin(), [&]() -> Ptr {
                for (const auto &child : generate->generator()->children()) {
                    if (ExtractGenerator::has_generator(child)) throw QueryCompilationErrors::nested_generator_error(*generate->generator());
                }
                std::vector<std::string> names;
                for (const auto &attribute : generate->generator_output()) names.push_back(attribute->name());
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<Generate>::make(access, generate->generator(), generate->unrequired_child_index(), generate->outer(),
                    generate->qualifier(), make_generator_output(generate->generator(), names), generate->child()); }();
            });
        });
}
} // namespace cspark::catalyst
