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
#include "cspark/catalyst/analysis/extract_generator.hpp"
#include "cspark/catalyst/analysis/resolve_generate.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/analysis/star.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
namespace {
Expression::Ptr trim_alias(const LogicalPlan::Named &expression) {
    if (const auto alias = std::dynamic_pointer_cast<const UnresolvedAlias>(expression)) return alias->child();
    if (const auto alias = std::dynamic_pointer_cast<const Alias>(expression)) return alias->child();
    if (const auto alias = std::dynamic_pointer_cast<const MultiAlias>(expression)) return alias->child();
    return expression;
}
struct AliasedGenerator {
    std::shared_ptr<const Generator> generator;
    std::vector<std::string> names;
    bool outer;
};
std::optional<AliasedGenerator> aliased_generator(const Expression::Ptr &expression) {
    Expression::Ptr child;
    std::vector<std::string> names;
    if (const auto alias = std::dynamic_pointer_cast<const Alias>(expression)) { child = alias->child(); names = {alias->name()}; }
    else if (const auto alias = std::dynamic_pointer_cast<const MultiAlias>(expression)) { child = alias->child(); names = alias->names(); }
    else return {};
    auto generator = std::dynamic_pointer_cast<const Generator>(child);
    if (!generator) return {};
    bool outer = false;
    if (const auto wrapper = std::dynamic_pointer_cast<const GeneratorOuter>(generator)) { generator = wrapper->generator(); outer = true; }
    if (!generator->resolved()) return {};
    return AliasedGenerator{generator, std::move(names), outer};
}
bool has_agg_function_in_generator(const Project::ProjectList &expressions) {
    return std::any_of(expressions.begin(), expressions.end(), [](const auto &expression) {
        return expression->exists([](const Expression::Ptr &node) {
            const auto generator = std::dynamic_pointer_cast<const Generator>(node);
            if (!generator) return false;
            return std::any_of(generator->children().begin(), generator->children().end(), [](const auto &child) {
                return child->exists([](const auto &e) { return bool(std::dynamic_pointer_cast<const AggregateFunction>(e)); });
            });
        });
    });
}
}
bool ExtractGenerator::has_generator(const Expression::Ptr &expression) {
    return expression->exists([](const Expression::Ptr &node) { return bool(std::dynamic_pointer_cast<const Generator>(node)); });
}
bool ExtractGenerator::has_nested_generator(const LogicalPlan::Named &expression) {
    const auto trimmed = std::dynamic_pointer_cast<const NamedExpression>(trim_non_top_level_aliases(expression));
    if (!trimmed) throw std::logic_error("generator alias trimming lost named expression");
    auto child = trim_alias(trimmed);
    // Only Alias, MultiAlias and UnresolvedAlias may directly wrap a generator.
    if (child == trimmed) return has_generator(trimmed);
    auto generator = std::dynamic_pointer_cast<const Generator>(child);
    if (!generator) return has_generator(trimmed);
    while (const auto wrapper = std::dynamic_pointer_cast<const GeneratorOuter>(generator)) generator = wrapper->generator();
    return std::any_of(generator->children().begin(), generator->children().end(), has_generator);
}
LogicalPlan::Ptr ExtractGenerator::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null generator extraction plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::GENERATOR); },
        rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
            const auto project = std::dynamic_pointer_cast<const Project>(node);
            const auto aggregate = std::dynamic_pointer_cast<const Aggregate>(node);
            if (project || aggregate) {
                const auto &list = project ? project->project_list() : aggregate->aggregate_expressions();
                for (const auto &expression : list) {
                    if (has_nested_generator(expression)) throw QueryCompilationErrors::nested_generator_error(*trim_alias(expression));
                }
            }
            if (aggregate) {
                const auto &list = aggregate->aggregate_expressions();
                Expression::Children generators;
                for (const auto &expression : list) if (has_generator(expression)) generators.push_back(trim_alias(expression));
                if (generators.size() > 1) throw QueryCompilationErrors::more_than_one_generator_error(generators);
                if (generators.empty() || !std::all_of(list.begin(), list.end(), [](const auto &expression) {
                    return aliased_generator(expression).has_value() || expression->resolved();
                })) return {};
                bool visited = false;
                Aggregate::AggregateList new_aggregates;
                Project::ProjectList projected;
                for (const auto &expression : list) {
                    const auto other = std::dynamic_pointer_cast<const NamedExpression>(trim_non_top_level_aliases(expression));
                    if (const auto match = aliased_generator(other)) {
                        if (visited) throw std::logic_error("More than one generator found in aggregate");
                        visited = true;
                        Expression::Children new_children;
                        const auto &children = match->generator->children();
                        for (size_t i = 0; i < children.size(); ++i) {
                            if (children[i]->foldable()) new_children.push_back(children[i]);
                            else {
                                auto alias = std::make_shared<Alias>(children[i], "_gen_input_" + std::to_string(i));
                                new_aggregates.push_back(alias); new_children.push_back(alias->to_attribute());
                            }
                        }
                        auto rewritten = std::dynamic_pointer_cast<const Generator>(match->generator->with_new_children(new_children));
                        if (match->outer) rewritten = std::make_shared<GeneratorOuter>(rewritten);
                        if (match->names.size() == 1) projected.push_back(std::make_shared<Alias>(rewritten, match->names[0]));
                        else projected.push_back(std::make_shared<MultiAlias>(rewritten, match->names));
                    } else {
                        projected.push_back(other->to_attribute()); new_aggregates.push_back(other);
                    }
                }
                return std::make_shared<Project>(projected,
                    std::make_shared<Aggregate>(aggregate->grouping_expressions(), new_aggregates, aggregate->child()));
            }
            if (project) {
                if (has_agg_function_in_generator(project->project_list())) return {};
                for (const auto &expression : project->project_list()) {
                    if (expression->exists([](const auto &e) { return bool(std::dynamic_pointer_cast<const Star>(e)); })) return {};
                }
                std::shared_ptr<const Generate> generated;
                Project::ProjectList projected;
                for (const auto &expression : project->project_list()) {
                    const auto other = std::dynamic_pointer_cast<const NamedExpression>(trim_non_top_level_aliases(expression));
                    const auto match = aliased_generator(other);
                    if (match && !generated && match->generator->children_resolved()) {
                        generated = std::make_shared<Generate>(match->generator, std::vector<int32_t>{}, match->outer, std::nullopt,
                            ResolveGenerate::make_generator_output(match->generator, match->names), project->child());
                        const auto output = generated->nullable_output(); projected.insert(projected.end(), output.begin(), output.end());
                    } else projected.push_back(other);
                }
                if (generated) return std::make_shared<Project>(projected, generated);
                return {};
            }
            if (const auto generate = std::dynamic_pointer_cast<const Generate>(node)) {
                if (const auto outer = std::dynamic_pointer_cast<const GeneratorOuter>(generate->generator())) {
                    return std::make_shared<Generate>(outer->generator(), generate->unrequired_child_index(), true,
                        generate->qualifier(), generate->generator_output(), generate->child());
                }
                return {};
            }
            for (const auto &expression : node->expressions()) {
                if (has_generator(expression)) throw QueryCompilationErrors::generator_outside_select_error(*node, max_to_string_fields_value());
            }
            return {};
        });
}
} // namespace cspark::catalyst
