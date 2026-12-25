#include "catalyst_read_checks.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "../catalyst_binding/native_read_validation_trace.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include <limits>
#include "lemo/catalyst/analysis/plan_with_unresolved_identifier.hpp"
#include "lemo/catalyst/plans/logical/logical_query_stage.hpp"
#include "catalyst_cte_read.hpp"
#include "catalyst_integer_series.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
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
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_analyzer_read.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include <typeinfo>
#include "lemo/catalyst/plans/logical/view.hpp"
#include <unordered_set>
namespace lemo {
namespace {
namespace c = catalyst;
using LP = c::LogicalPlan::Ptr;
using Attributes = c::LogicalPlan::Attributes;
template<class T, class Node> bool exact(const Node &node) { return typeid(node) == typeid(T); }
[[noreturn]] void unsupported(const std::string &feature, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    lemo::diagnose_compilation("capability.refused",file,line,[&] { return feature; },[&] { throw c::UnsupportedAnalysisPath(feature); });
}
void require(bool value, const char *message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw std::invalid_argument(message); });
}
using native_read_detail::contains_planning_subquery;
using native_read_detail::SubqueryReadScope;
constexpr native_read_detail::ReadChecks checks(native_read_detail::ReadChecks::Stage::Analysis);

void check_window(const c::Window &node, duckdb::Connection &connection) {
    // WindowExecBase accepts the real child; distribution and ordering are
    // prepared later. Each child/consumer is independently admitted by visit.
    if (node.is_streaming() || node.window_expressions().empty())
        unsupported("native read Window requires bound ranking or basic aggregate expressions");
    const auto candidate = checks.check_window_candidate(node, connection);
    const auto input=node.child()->output();
    std::unordered_set<c::ExprId,c::ExprIdHash> identities;
    for(const auto &attribute:input)
        if(!attribute || !exact<c::AttributeReference>(*attribute) || !identities.insert(attribute->expr_id()).second)
            unsupported("native read Window requires unique actual input/result ExprIds");
    for(const auto &named:node.window_expressions())
        if(!named || !identities.insert(named->expr_id()).second)
            unsupported("native read Window requires unique actual input/result ExprIds");
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input));
    checks.check_window_keys(node, input, compiler, connection);
    bool matching_candidate=!candidate;
    for(const auto &named:node.window_expressions()) {
        const auto expression = checks.check_window_spec(node, named);
        const auto &orders = expression->window_spec()->order_spec();
        if(const auto navigation=c::CurrentAccess::get().cast<const c::LeadLag>(expression->window_function())) {
            require(navigation->binding_matches_input() && !orders.empty() && !candidate,
                "native Lead/Lag requires its bound controls, complete input and actual ORDER");
            const auto current=bind_native_lead_lag(connection,navigation);
            require(current->definition()->equals(*navigation->definition()),"native Lead/Lag binding environment changed");
            for(const auto &argument:navigation->children())checks.check_expression(argument,input,compiler,connection);
            const auto frame=expression->window_spec()->frame_specification();
            const auto specified=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(frame);
            require(c::CurrentAccess::get().cast<const c::UnspecifiedFrame>(frame) || (specified && navigation->accepts_frame(*specified)),
                "native Lead/Lag requires its default or exact fake offset frame");
            require(named->data_type().EqualsIncludingCollation(navigation->data_type()) && named->nullable()==navigation->nullable(),
                "native Lead/Lag output differs from its input/default contract");
            continue;
        }
        if(const auto runtime=c::CurrentAccess::get().cast<const c::BoundValueWindow>(expression->window_function())) {
            require(!candidate && runtime->function_name()!="ntile" && runtime->check_input_data_types().is_success(),
                "native value Window requires its complete input and typed runtime arguments");
            for(const auto &argument:runtime->children())checks.check_expression(argument,input,compiler,connection);
            const auto frame=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
            require(frame && native_basic_window_frame_supported(*frame,!orders.empty()) &&
                named->data_type().EqualsIncludingCollation(runtime->data_type()) && named->nullable(),
                "native runtime value Window frame or output differs from its actual input");
            continue;
        }
        if(const auto nth=c::CurrentAccess::get().cast<const c::NthValue>(expression->window_function())) {
            require(nth->binding_matches_input() && !orders.empty(),
                "native Window NthValue requires its bound offset, input and actual ORDER");
            (void)restore_native_nth_value(connection,*nth);
            for(const auto &argument:nth->children())checks.check_expression(argument,input,compiler,connection);
            const auto frame=expression->window_spec()->frame_specification();
            const bool unspecified=bool(c::CurrentAccess::get().cast<const c::UnspecifiedFrame>(frame));
            const auto specified=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(frame);
            require(unspecified || (specified && native_basic_window_frame_supported(*specified,!orders.empty())),
                "native Window NthValue requires its default or supported analyzed frame");
            if(candidate)require(specified && specified->exclusion()==c::WindowFrameExclusion::NoOthers && specified->frame_type()==c::RowFrame &&
                c::CurrentAccess::get().cast<const c::UnboundedPreceding>(specified->lower()) &&
                c::CurrentAccess::get().cast<const c::CurrentRow>(specified->upper()),
                "WindowGroupLimit can feed only expanding ROWS-prefix functions");
            require(named->data_type().EqualsIncludingCollation(nth->data_type()) && named->nullable(),
                "native Window NthValue output differs from its bound input");
            continue;
        }
        if(const auto aggregate=c::CurrentAccess::get().cast<const c::AggregateExpression>(expression->window_function())) {
            const auto native=qualify_native_basic_window_aggregate(*aggregate);
            for(const auto &argument:native->children())checks.check_expression(argument,input,compiler,connection);
            if (const auto filter = aggregate->filter()) checks.check_expression(*filter, input, compiler, connection);
            // Authenticate the real private aggregate owner/environment without
            // evaluating arguments or inventing a frame in this read callback.
            const auto restored=restore_native_aggregate_function(connection,*native);
            const auto last_policy=native_last_ignore_nulls(connection,*native);
            require(native->definition()->name()!="last" || last_policy.has_value(),
                "native Window Last requires its fixed builtin definition and NULL policy");
            require((!restored->GetFilter() || last_policy.has_value() || native_tuple_count(*native)) && !restored->IsDistinct() && !restored->GetOrderBys(),
                "native Window aggregate has an unsupported intrinsic modifier");
            const auto frame=expression->window_spec()->frame_specification();
            const bool unspecified=bool(c::CurrentAccess::get().cast<const c::UnspecifiedFrame>(frame));
            const auto specified=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(frame);
            require(unspecified || (specified && native_basic_window_frame_supported(*specified,!orders.empty())),
                "native Window aggregate requires its default or supported analyzed frame");
            if(candidate)require(specified && specified->exclusion()==c::WindowFrameExclusion::NoOthers && specified->frame_type()==c::RowFrame &&
                c::CurrentAccess::get().cast<const c::UnboundedPreceding>(specified->lower()) &&
                c::CurrentAccess::get().cast<const c::CurrentRow>(specified->upper()) && !orders.empty(),
                "WindowGroupLimit can feed only expanding ROWS-prefix functions");
            require(restored->GetReturnType().EqualsIncludingCollation(named->data_type()) &&
                named->nullable()==native->nullable(),"native Window aggregate output differs from its actual native definition");
            continue;
        }
        const auto function=c::CurrentAccess::get().cast<const c::RankingWindowFunction>(expression->window_function());
        if(!function || !function->binding_matches_input() || orders.empty())
            unsupported("native read Window requires an actual bound native ranking definition");
        if(candidate)require(!c::CurrentAccess::get().cast<const c::SizeBasedWindowFunction>(function),
            "WindowGroupLimit cannot truncate a partition-size ranking function");
        if(candidate)matching_candidate |= function->kind()==c::CurrentAccess::get().cast<const c::RankingWindowFunction>(candidate->rank_like_function())->kind() &&
            function->definition()->equals(*c::CurrentAccess::get().cast<const c::RankingWindowFunction>(candidate->rank_like_function())->definition());
        for(const auto &argument:function->children()) checks.check_expression(argument,input,compiler,connection);
        // The same verifier runs before and after the original Analyzer.
        // Rebinding this zero-SQL-argument function authenticates its private
        // native provider/snapshot without altering the real LP or running rules.
        const auto rebound=bind_native_ranking_window(connection,function);
        require(rebound->definition()->equals(*function->definition()),
            "native Window ranking definition differs from its actual binding environment");
        const auto frame=expression->window_spec()->frame_specification();
        const bool unspecified=bool(c::CurrentAccess::get().cast<const c::UnspecifiedFrame>(frame));
        const auto specified=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(frame);
        if(!unspecified && (!specified || !function->accepts_frame(*specified)))
            throw std::invalid_argument("native Window ranking requires its default or actual required prefix frame, or a bound native RANK ROWS frame");
        if (specified && specified->native_rows_allow_empty()) {
            for (const auto &control : specified->value_boundary())
                checks.check_expression(control,input,compiler,connection);
        }
        if(c::CurrentAccess::get().cast<const c::RankLike>(function) && !function->children().empty()) {
            require(function->children().size()==orders.size(),"native Window internal rank ORDER width differs");
            for(size_t i=0;i<orders.size();++i)
                require(function->children()[i]->fast_equals(*orders[i]->child()),
                    "native Window internal rank ORDER differs from its actual spec");
        }
        // ResolveWindowFrame/Order and CheckAnalysis retain authority over the
        // actual default frame/internal order. Optimizer/PP require the complete
        // actual analyzed expression and use the native full-spec compiler.
        require(rebound->data_type().EqualsIncludingCollation(named->data_type()) && named->nullable()==rebound->nullable(),
            "native Window output differs from its actual native definition");
    }
    require(matching_candidate,"native WindowGroupLimit has no matching ranking result in its Window");
}
} // namespace
void validate_native_analyzer_read_plan(duckdb::Connection &connection, const LP &plan) {
    native_read_detail::ValidationTrace trace("analyzer");
    require(bool(plan), "null native read analysis input");
    SubqueryReadScope subqueries;
    native_read_detail::CTEReadScope ctes;
    native_read_detail::ReadChecks::JoinOutput previous_join;
    std::function<void(const LP &)> visit;
    visit = [&](const LP &node) {
    return lemo::diagnose_compilation("lp.analysis.validate",__FILE__,__LINE__,[&] { return lemo::compilation_node_summary(node); },[&]() -> void {
        require(bool(node), "null native read analysis node");
        if (ctes.visit(node, true, visit, [](bool valid, const char *message) { require(valid, message); })) return;
        if (const auto identifier = c::CurrentAccess::get().cast<const c::PlanWithUnresolvedIdentifier>(node)) {
            const auto expression = identifier->identifier_expr();
            require(identifier->children_resolved() && expression->resolved() && expression->foldable() &&
                expression->deterministic() && expression->references().empty() &&
                expression->data_type().id() == duckdb::LogicalTypeId::VARCHAR &&
                !contains_planning_subquery(expression),
                "native IDENTIFIER requires resolved children and a constant string without references or subqueries");
            for (const auto &child : identifier->children()) visit(child);
            const Attributes visible;
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
            checks.check_expression(expression, visible, compiler, connection);
            (void)compiler.compile(expression);
            return;
        }
        checks.check_composition_consumer(node);
        if (c::CurrentAccess::get().cast<const c::LogicalQueryStage>(node))
            unsupported("native read LogicalQueryStage requires its qualified AQE replanning and physical-plan lifecycle scope");
        if(const auto lateral=c::CurrentAccess::get().cast<const c::LateralJoin>(node)) {
            checks.check_lateral(*lateral, connection, subqueries);
            return;
        }
        if (const auto generate = c::CurrentAccess::get().cast<const c::Generate>(node)) {
            const auto generator = generate->generator();
            auto access = c::CurrentAccess::get();
            const auto stack = access.cast<const c::Stack>(generator);
            const bool collection = access.cast<const c::Explode>(generator) ||
                access.cast<const c::PosExplode>(generator) || access.cast<const c::Inline>(generator);
            if (stack || collection) {
                visit(generate->child());
                const auto visible = generate->child()->output();
                CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
                require(generator->children_resolved() && generator->deterministic(),
                    "native read built-in Generate requires resolved deterministic arguments");
                if (collection)
                    require(generator->resolved(), "native read collection Generate requires its actual collection input type");
                for (const auto &argument : generator->children()) {
                    checks.check_expression(argument, visible, compiler, connection, false, false, false, &subqueries);
                    require(!contains_planning_subquery(argument), "native read built-in Generate subquery arguments are not qualified");
                    (void)compiler.compile(argument);
                }
                // For Stack, the input proof admits an unbound descriptor.
                // Fixed-point StackCoercion and CheckAnalysis own its binding,
                // NULL types and diagnostics; this verifier never rewrites it.
                // A stored fact, however, must agree with this query backend.
                if (stack && stack->binding_matches_input()) {
                    const auto value = compiler.evaluate_constant(stack->children()[0]);
                    require(value.type() == duckdb::LogicalType::INTEGER &&
                        (value.IsNull() ? 0 : value.GetValue<int32_t>()) == stack->num_rows(),
                        "native read Stack row-count binding differs from its actual backend");
                }
                if (generate->resolved()) {
                    const auto fields = generator->element_schema_annotations()->fields();
                    const auto output = generate->generator_output();
                    std::unordered_set<c::ExprId, c::ExprIdHash> ids;
                    for (const auto &attribute : visible) ids.insert(attribute->expr_id());
                    for (size_t i = 0; i < fields.size(); ++i) {
                        require(output[i]->data_type().EqualsIncludingCollation(fields[i].data_type) &&
                            c::same_type_annotations(output[i]->type_annotations(), fields[i].type_annotations) &&
                            output[i]->nullable() == fields[i].nullable,
                            "native read built-in Generate output differs from its actual schema");
                        require(ids.insert(output[i]->expr_id()).second,
                            "native read built-in Generate requires fresh unique generated ExprIds");
                    }
                }
                return;
            }
        }
        if (const auto generate=c::CurrentAccess::get().cast<const c::Generate>(node);
                generate && catalyst_ingress_detail::is_integer_series_generator(*generate->generator())) {
            catalyst_ingress_detail::qualify_integer_series_generate(connection,*generate);
            visit(generate->child());
            const auto visible=generate->child()->output();
            CatalystExpressionCompiler compiler(connection,c::AttributeSeq(visible));
            for(const auto &argument:generate->generator()->children()) {
                checks.check_expression(argument,visible,compiler,connection,false,false,false,&subqueries);
                if(!contains_planning_subquery(argument))(void)compiler.compile(argument);
            }
            return; // Generator output is produced here, never an input reference.
        }
        if (const auto expand = c::CurrentAccess::get().cast<const c::Expand>(node)) {
            if (expand->projections().empty())
                unsupported("native read Expand requires at least one projection");
            // The real child is independently admitted. Expand consumes its
            // complete per-partition output; source family and whole-query
            // ancestry are not evidence of that input domain.
            visit(expand->child());
            checks.check_expand_projections(*expand, connection);
            return; // Declared output attributes are not references to seed columns.
        }
        if (const auto candidate=c::CurrentAccess::get().cast<const c::WindowGroupLimit>(node)) {
            checks.check_window_group_limit(*candidate,connection);
            visit(candidate->child());return;
        }
        if (const auto window=c::CurrentAccess::get().cast<const c::Window>(node)) {
            check_window(*window,connection);
            visit(window->child());
            return; // Window owns its native window verifier, never scalar/aggregate buffers.
        }
        if (const auto distinct=c::CurrentAccess::get().cast<const c::Distinct>(node)) {
            visit(distinct->child());
            if (!native_distinct_grouping_key_attributes(connection, distinct->child()->output()))
                unsupported("native read DISTINCT requires its qualified direct scalar grouping tuple or a prepared dialect key");
            return; // Structural analysis only; the source optimizer owns lowering.
        }
        const auto intersect=c::CurrentAccess::get().cast<const c::Intersect>(node);
        const auto except=c::CurrentAccess::get().cast<const c::Except>(node);
        if (intersect || except) {
            for (const auto &child:node->children()) visit(child);
            require(node->resolved() && !node->is_streaming(),
                "native read set operation requires aligned, separate bound input occurrences");
            for (const auto &child : node->children()) {
                const auto keys = child->output();
                if (!native_direct_grouping_key_attributes(connection, keys))
                    unsupported("native read set operation requires qualified actual result keys");
            }
            return; // Replace Operators owns NULL-safe joins or ALL count/replication lowering.
        }
        if (exact<c::Union>(*node)) {
            const auto union_node=c::CurrentAccess::get().cast<const c::Union>(node);
            checks.check_union(*union_node);
            for(const auto &child:node->children())visit(child);
            return; // Union declares positional outputs, not merged input references.
        }
        if (exact<c::DataSourceRelation>(*node)) {
            checks.check_source(c::CurrentAccess::get().cast<const c::DataSourceRelation>(node));
            // Leaf expressions declare output slots. They are not references to
            // an empty input scope and must not be compiled as executable input.
            return;
        }
        if (checks.check_local_leaf(node)) return;
        checks.reject_non_read_nodes(node);
        if (const auto view = c::CurrentAccess::get().cast<const c::View>(node)) {
            if (view->is_temp_view() || view->desc().table_type != c::CatalogTableType::VIEW || !view->resolved())
                unsupported("native read requires a resolved persistent View");
            visit(view->child());
            return;
        }
        if (const auto sample = c::CurrentAccess::get().cast<const c::Sample>(node)) {
            checks.check_sample(*sample);
            visit(sample->child()); return;
        }
        checks.check_operator(node);
        for (const auto &child : node->children()) visit(child);
        const auto visible = checks.visible_inputs(node, previous_join);
        if (const auto join = c::CurrentAccess::get().cast<const c::Join>(node)) {
            require(bool(join->join_type()), "null native read Join type");
            const auto &kind = *join->join_type();
            // Semi/anti joins already have their source output, selection and
            // native Hash/SMJ/Broadcast consumers. ON still reads both child
            // scopes; only the Join's public output is restricted to the left.
            if (!(exact<c::Inner>(kind) || exact<c::Cross>(kind) || exact<c::LeftOuter>(kind) || exact<c::RightOuter>(kind) || exact<c::FullOuter>(kind) ||
                    exact<c::LeftSemi>(kind) || exact<c::LeftAnti>(kind)))
                unsupported("native read analysis Join kind is not yet supported; source admission requires ordinary Inner/Cross/LeftOuter/RightOuter/FullOuter/LeftSemi/LeftAnti, with Natural/Using lowered by analysis");
        }
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
        const auto aggregate=c::CurrentAccess::get().cast<const c::Aggregate>(node);
        if (aggregate) checks.check_aggregate(*aggregate, visible, compiler, connection);
        if (const auto filter = c::CurrentAccess::get().cast<const c::Filter>(node);
                filter && filter->condition()->data_type() != duckdb::LogicalType::BOOLEAN)
            c::CheckAnalysis::fail_non_boolean_filter(*filter);
        for (const auto &expression : node->expressions()) {
            checks.check_operator_expression(node, expression, visible, compiler, connection, subqueries);
        }
        // Join NULL extension is owned by the original Join and CheckAnalysis;
        // visible above deliberately uses pre-Join children for ON conditions.

    });
};
    subqueries.visit=visit;
    visit(plan);
}
} // namespace lemo
