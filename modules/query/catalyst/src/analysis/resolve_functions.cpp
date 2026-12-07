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
#include "lemo/catalyst/analysis/resolve_functions.hpp"
#include "lemo/catalyst/analysis/unresolved_table_valued_function.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/unresolved_polymorphic_python_udtf.hpp"
#include "lemo/catalyst/expressions/python_udtf_analyze_result.hpp"
#include "lemo/catalyst/expressions/named_argument_expression.hpp"
#include "lemo/catalyst/analysis/unresolved_star.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_generator.hpp"
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/catalyst/plans/logical/resolved_function_plans.hpp"
#include "lemo/catalyst/catalog/functions/v1_function.hpp"
#include "lemo/catalyst/plans/logical/v2_function_commands.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include <limits>
namespace lemo::catalyst {
namespace {
std::string sql_function_name(const std::vector<std::string> &parts) {
    std::string result;
    for (const auto &part : parts) {
        if (!result.empty()) result += '.';
        result += '`';
        for (char c : part) { result += c; if (c == '`') result += c; }
        result += '`';
    }
    return result;
}
}
LogicalPlan::Ptr ResolveFunctions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveFunctions plan");
    auto owner = CurrentAccess::get();
    PlanningBorrow<const UnresolvedFunctionName> described_name;
    if (const auto describe = owner.cast<const DescribeFunction>(plan);
            describe && function_resolution()->has_describe_lookup()) {
        const auto name = owner.cast<const UnresolvedFunctionName>(describe->child());
        if (name && !name->require_persistent() && name->multipart_identifier().size() == 1) {
            const auto &simple_name = name->multipart_identifier().front();
            const auto info = function_resolution()->describe_builtin_or_temp(simple_name);
            if (!info && !function_resolution()->has_current_function_catalog())
                throw QueryCompilationErrors::unresolved_routine_error(name->multipart_identifier(),
                    {"system.builtin", "system.session"}, name->origin());
            if (info) return CurrentOrigin::with_origin(describe->origin(), [&]() -> Ptr {
                const auto function = NodeFactory<V1Function>::make(owner, info);
                const auto target = NodeFactory<ResolvedNonPersistentFunc>::make(owner, simple_name, function);
                const auto resolved = NodeFactory<DescribeFunction>::make(owner, target, describe->is_extended());
                resolved->copy_tags_from(*describe);
                return resolved;
            });
            described_name = name;
        }
    }
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::UNRESOLVED_FUNC,TreePattern::UNRESOLVED_FUNCTION,TreePattern::GENERATOR,
            TreePattern::UNRESOLVED_TABLE_VALUED_FUNCTION,TreePattern::UNRESOLVED_TVF_ALIASES});
    },rule_id(),[&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto command = CurrentAccess::get().cast<const UnresolvedFunctionName>(node)) {
            auto access = CurrentAccess::get();
            const auto functions = function_resolution();
            FunctionRegistry::Info info;
            if (command != described_name) {
                info = functions->lookup_builtin_or_temp_function(command->multipart_identifier());
                if (!info) info = functions->lookup_builtin_or_temp_table_function(command->multipart_identifier());
            }
            if (info) {
                if (command->require_persistent())
                    throw AnalysisException("_LEGACY_ERROR_TEMP_1017", "",
                        {{"name", command->multipart_identifier().at(0)}, {"cmd", command->command_name()},
                         {"hintStr", command->func_type_mismatch_hint() ? " " + *command->func_type_mismatch_hint() : ""}},
                        command->origin(), "command requires a persistent function");
                return NodeFactory<ResolvedNonPersistentFunc>::make(access, command->multipart_identifier().at(0),
                    NodeFactory<V1Function>::make(access, info));
            }
            const auto location = functions->catalog_and_identifier(
                functions->relation_resolution()->expand_identifier(command->multipart_identifier()));
            if (!location) throw std::logic_error("command function identifier did not resolve to a catalog");
            const auto &[catalog, identifier] = *location;
            if (const auto function = CatalogV2Util::load_function(catalog, *identifier))
                return NodeFactory<ResolvedPersistentFunc>::make(access, as_function_catalog(catalog), identifier, function);
            std::vector<std::string> full_name{catalog->name()};
            const auto &names = identifier->name_space();
            full_name.insert(full_name.end(), names.begin(), names.end());
            full_name.push_back(identifier->name());
            return NodeFactory<UnresolvedFunctionName>::make(access, command->multipart_identifier(), command->command_name(),
                command->require_persistent(), command->func_type_mismatch_hint(),
                std::optional<std::vector<std::string>>(std::move(full_name)));
        }
        if (const auto tvf = CurrentAccess::get().cast<const UnresolvedTableValuedFunction>(node);
                tvf && std::all_of(tvf->function_args().begin(), tvf->function_args().end(),
                    [](const auto &argument) { return argument->resolved(); })) {
            return CurrentOrigin::with_origin(tvf->origin(), [&]() -> Ptr {
                try {
                    const auto functions = function_resolution();
                    const auto arguments = tvf->function_args().to_vector();
                    auto resolved = functions->resolve_builtin_or_temp_table_function(tvf->name(), arguments);
                    if (!resolved) {
                        const auto relations = functions->relation_resolution();
                        const auto location = functions->catalog_and_identifier(relations->expand_identifier(tvf->name()));
                        if (!location) throw std::logic_error("TVF identifier did not resolve to a catalog");
                        const auto &[catalog, identifier] = *location;
                        if (!CatalogV2Util::is_session_catalog(catalog))
                            throw AnalysisException("_LEGACY_ERROR_TEMP_1184", "",
                                {{"plugin", catalog->name()}, {"ability", "table-valued functions"}}, tvf->origin(),
                                "catalog does not support table-valued functions");
                        const auto &names = identifier->name_space();
                        if (names.size() > 1) {
                            auto original = names;
                            original.push_back(identifier->name());
                            std::string name;
                            for (const auto &part : original) { if (!name.empty()) name += '.'; name += part; }
                            throw AnalysisException("IDENTIFIER_TOO_MANY_NAME_PARTS", "",
                                {{"identifier", sql_function_name({name})}}, tvf->origin(), "function identifier has nested namespace");
                        }
                        const FunctionIdentifier name(identifier->name(), names.empty() ? std::optional<std::string>{} : names.front());
                        resolved = relations->v1_session_catalog()->resolve_persistent_table_function(name, arguments);
                    }
                    if (!resolved) throw std::logic_error("TVF builder returned null plan");
                    auto access = CurrentAccess::get();
                    const auto generate = access.cast<const Generate>(resolved);
                    const bool supports_partitioning = generate &&
                        (access.cast<const PythonUDTF>(generate->generator()) ||
                         access.cast<const UnresolvedPolymorphicPythonUDTF>(generate->generator()));
                    return resolved->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
                        return bits.contains_pattern(TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION);
                    }, unknown_rule_id, [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                        if (const auto table = access.cast<const FunctionTableSubqueryArgumentExpression>(expression);
                                table && table->has_repartitioning() && !supports_partitioning)
                            throw std::logic_error("TABLE PARTITION BY is only supported by user-defined table functions");
                        return {};
                    });
                } catch (const NoSuchFunctionException &) {
                    throw AnalysisException("UNRESOLVABLE_TABLE_VALUED_FUNCTION", "",
                        {{"name", sql_function_name(tvf->name())}}, tvf->origin(), "unresolvable table-valued function");
                }
            });
        }
        if (const auto aliases = CurrentAccess::get().cast<const UnresolvedTVFAliases>(node);
                aliases && aliases->child()->resolved()) {
            return CurrentOrigin::with_origin(aliases->origin(), [&]() -> Ptr {
                const auto output = aliases->child()->output();
                if (aliases->output_names().size() != output.size()) {
                    std::string name;
                    for (const auto &part : aliases->name()) {
                        if (!name.empty()) name += '.';
                        name += '`';
                        for (char c : part) { name += c; if (c == '`') name += c; }
                        name += '`';
                    }
                    throw AnalysisException("NUM_TABLE_VALUE_ALIASES_MISMATCH", "",
                        {{"funcName", name}, {"aliasesNum", std::to_string(aliases->output_names().size())},
                         {"outColsNum", std::to_string(output.size())}}, aliases->origin(), "TVF output alias count mismatch");
                }
                auto access = CurrentAccess::get();
                Project::ProjectList projected;
                for (size_t i = 0; i < output.size(); ++i)
                    projected.push_back(NodeFactory<Alias>::make(access, output[i], aliases->output_names()[i]));
                return NodeFactory<Project>::make(access, std::move(projected), aliases->child());
            });
        }
        if (node->resolved() && node->tree_pattern_bits().contains_pattern(
                TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION)) {
            return CurrentOrigin::with_origin(node->origin(), [&]() -> Ptr {
                auto access = CurrentAccess::get();
                using TableArgument = PlanningBorrow<const FunctionTableSubqueryArgumentExpression>;
                std::vector<std::pair<TableArgument, Ptr>> table_args;
                auto tvf = node->transform_expressions_with_pruning([](const TreePatternBits &bits) {
                    return bits.contains_pattern(TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION);
                }, unknown_rule_id, [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
                    const auto table = access.cast<const FunctionTableSubqueryArgumentExpression>(expression);
                    if (!table) return {};
                    const auto alias = SubqueryAlias::generate_subquery_name("_" + std::to_string(table_args.size()));
                    table_args.emplace_back(table, NodeFactory<SubqueryAlias>::make(access, alias,
                        table->evaluable(bind_struct(), PartitionExpressionOptions{conf()->num_shuffle_partitions()})));
                    return NodeFactory<UnresolvedAttribute>::make(access, std::vector<std::string>{alias, "c"});
                });
                if (table_args.empty()) throw std::logic_error("TABLE pattern has no TABLE argument");
                if (!conf()->tvf_allow_multiple_table_arguments() && table_args.size() > 1)
                    throw AnalysisException("TABLE_VALUED_FUNCTION_TOO_MANY_TABLE_ARGUMENTS", "",
                        {{"num", std::to_string(table_args.size())}}, node->origin(), "too many TABLE arguments");
                const auto alias = SubqueryAlias::generate_subquery_name("_" + std::to_string(table_args.size()));
                const auto first = table_args.front().first;
                if (const auto generate = access.cast<const Generate>(tvf)) {
                    if (const auto python = access.cast<const PythonUDTF>(generate->generator());
                            python && !first->extra_projected_partitioning_expressions().empty()) {
                        std::vector<int32_t> indexes;
                        const auto selected = first->selected_input_expressions();
                        if (selected.empty()) indexes = first->partitioning_expression_indexes();
                        else {
                            const auto extra = first->extra_projected_partitioning_expressions().size();
                            if (selected.size() > size_t(std::numeric_limits<int32_t>::max()) ||
                                    extra > size_t(std::numeric_limits<int32_t>::max()) - selected.size())
                                throw std::overflow_error("UDTF partition column indexes exceed Int32");
                            for (size_t i = 0; i < extra; ++i) indexes.push_back(int32_t(selected.size() + i));
                        }
                        const auto rewritten = NodeFactory<PythonUDTF>::make(access, python->name(), python->table_function(),
                            python->schema(), python->pickled_analyze_result(), python->children().to_vector(), python->eval_type(),
                            python->udf_deterministic(), python->result_id(), PythonUDTF::PartitionColumnIndexes(std::move(indexes)));
                        tvf = NodeFactory<Generate>::make(access, rewritten, generate->unrequired_child_index(), generate->outer(),
                            generate->qualifier(), generate->generator_output(), generate->child());
                    }
                }
                const auto inner = NodeFactory<Inner>::make(access);
                auto left = table_args.front().second;
                for (size_t i = 1; i < table_args.size(); ++i)
                    left = NodeFactory<Join>::make(access, left, table_args[i].second, inner, std::optional<Expression::Ptr>{}, JoinHint::NONE);
                const auto right = NodeFactory<LateralSubquery>::make(access, NodeFactory<SubqueryAlias>::make(access, alias, tvf));
                const auto lateral = NodeFactory<LateralJoin>::make(access, left, right, inner, std::optional<Expression::Ptr>{});
                const auto star = NodeFactory<UnresolvedStar>::make(access, UnresolvedStarBase::Target(std::vector<std::string>{alias}));
                return NodeFactory<Project>::make(access, Project::ProjectList{star}, lateral);
            });
        }
        return node->transform_expressions_up_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_any_pattern({TreePattern::UNRESOLVED_FUNCTION,TreePattern::GENERATOR});
        },rule_id(),[&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto u = CurrentAccess::get().cast<const UnresolvedFunction>(expression);
            if (u && FunctionResolution::has_lambda_and_resolved_arguments(u->arguments().to_vector())) {
                return CurrentOrigin::with_origin(u->origin(),[&]() -> Expression::Ptr {
                    const auto resolved = function_resolution()->resolve_builtin_or_temp_function(u->name_parts(),u->arguments().to_vector(),u);
                    if (!resolved) throw QueryCompilationErrors::unresolved_routine_error(u->name_parts(),{"system.builtin","system.session"},u->origin());
                    if (!dynamic_cast<const HigherOrderFunction *>(&*resolved))
                        throw AnalysisException("INVALID_LAMBDA_FUNCTION_CALL.NON_HIGHER_ORDER_FUNCTION","42K0D",{{"class",resolved->node_name()}},
                            u->origin(),"function does not accept lambda arguments");
                    return resolved;
                });
            }
            if (!expression->children_resolved()) return expression;
            if (const auto generator = CurrentAccess::get().cast<const UnresolvedGenerator>(expression)) {
                return CurrentOrigin::with_origin(generator->origin(), [&]() -> Expression::Ptr {
                    const auto resolved = function_resolution()->relation_resolution()->v1_session_catalog()->lookup_function(
                        generator->name(), generator->children().to_vector());
                    if (!resolved) throw std::logic_error("generator function builder returned null expression");
                    if (!CurrentAccess::get().cast<const Generator>(resolved))
                        throw AnalysisException("UNSUPPORTED_GENERATOR.NOT_GENERATOR", "",
                            {{"functionName", sql_function_name({generator->name().to_string()})},
                             {"classCanonicalName", resolved->node_name()}}, generator->origin(), "function is not a generator");
                    return resolved;
                });
            }
            if (u) return function_resolution()->resolve_function(u);
            if (const auto polymorphic = CurrentAccess::get().cast<const UnresolvedPolymorphicPythonUDTF>(expression)) {
                return CurrentOrigin::with_origin(polymorphic->origin(), [&]() -> Expression::Ptr {
                    auto access = CurrentAccess::get();
                    const auto arguments = polymorphic->children().to_vector();
                    const auto analyze = polymorphic->resolve_element_metadata()(polymorphic->table_function(), arguments);
                    if (!analyze) throw std::logic_error("polymorphic UDTF metadata resolver returned null");
                    Expression::Children rewritten;
                    for (auto argument : arguments) {
                        if (const auto named = access.cast<const NamedArgumentExpression>(argument)) {
                            if (const auto table = access.cast<const FunctionTableSubqueryArgumentExpression>(named->value())) {
                                rewritten.push_back(NodeFactory<NamedArgumentExpression>::make(access, named->key(),
                                    analyze->apply_to_table_argument(polymorphic->name(), table)));
                                continue;
                            }
                        }
                        if (const auto table = access.cast<const FunctionTableSubqueryArgumentExpression>(argument))
                            rewritten.push_back(analyze->apply_to_table_argument(polymorphic->name(), table));
                        else rewritten.push_back(argument);
                    }
                    return NodeFactory<PythonUDTF>::make(access, polymorphic->name(), polymorphic->table_function(),
                        analyze->schema(), PythonUDTF::AnalyzeResult(analyze->pickled_analyze_result()),
                        std::move(rewritten), polymorphic->eval_type(), polymorphic->udf_deterministic(), polymorphic->result_id());
                });
            }
            return {};
        });
    });
}
} // namespace lemo::catalyst
