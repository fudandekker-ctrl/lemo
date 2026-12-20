#include "catalyst_read_checks.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "../catalyst_binding/native_read_validation_trace.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include <cmath>
#include <limits>
#include "lemo/catalyst/analysis/plan_with_unresolved_identifier.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/logical_query_stage.hpp"
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "catalyst_cte_read.hpp"
#include "catalyst_integer_series.hpp"
#include "catalyst_lateral_read.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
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
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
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
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
#include <unordered_set>
namespace lemo {
namespace {
namespace c = catalyst;
using LP = c::LogicalPlan::Ptr;
using Expr = c::Expression::Ptr;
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

void check_window_group_limit(const c::WindowGroupLimit &node, duckdb::Connection &connection) {
    auto access=c::CurrentAccess::get();
    const auto function=access.cast<const c::RankingWindowFunction>(node.rank_like_function());
    require(!node.is_streaming() && node.limit()>0 && !node.order_spec().empty() && function &&
        function->binding_matches_input() && function->data_type()==duckdb::LogicalType::BIGINT && !function->nullable(),
        "native WindowGroupLimit requires positive ordered bound ranking");
    const auto rebound=bind_native_ranking_window(connection,function);
    require(rebound->definition()->equals(*function->definition()),"native WindowGroupLimit native function identity differs");
    const auto input=node.child()->output();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input));
    for(const auto &key:node.partition_spec()) {
        require(bool(access.cast<const c::AttributeReference>(key)),"native WindowGroupLimit requires direct partition keys");
        checks.check_expression(key,input,compiler,connection);
    }
    for(const auto &order:node.order_spec()) {
        require(order && access.cast<const c::AttributeReference>(order->child()),"native WindowGroupLimit requires direct order keys");
        checks.check_expression(order,input,compiler,connection);
    }
}
void check_window(const c::Window &node, const LP &, duckdb::Connection &connection) {
    // WindowExecBase accepts the real child; distribution and ordering are
    // prepared later. Each child/consumer is independently admitted by visit.
    if (node.is_streaming() || node.window_expressions().empty())
        unsupported("native read Window requires bound ranking or basic aggregate expressions");
    const auto partition_input=[](const Expr &key) -> Expr {
        auto access=c::CurrentAccess::get();
        const auto known=access.cast<const c::KnownFloatingPointNormalized>(key);
        const auto normalized=known?access.cast<const c::NormalizeNaNAndZero>(known->child()):nullptr;
        if(normalized && normalized->binding_matches_input() &&
            access.cast<const c::AttributeReference>(normalized->child())) return normalized->child();
        return key;
    };
    const auto candidate=c::CurrentAccess::get().cast<const c::WindowGroupLimit>(node.child());
    if(candidate) {
        check_window_group_limit(*candidate,connection);
        require(node.partition_spec().size()==candidate->partition_spec().size() &&
            candidate->order_spec().size()==node.order_spec().size(),"native WindowGroupLimit differs from its Window specification");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(candidate->partition_spec()[i]->fast_equals(*partition_input(node.partition_spec()[i])),"native WindowGroupLimit PARTITION differs from Window");
        for(size_t i=0;i<node.order_spec().size();++i)
            require(candidate->order_spec()[i]->fast_equals(*node.order_spec()[i]),"native WindowGroupLimit ORDER differs from Window");
    }
    const auto input=node.child()->output();
    std::unordered_set<c::ExprId,c::ExprIdHash> identities;
    for(const auto &attribute:input)
        if(!attribute || !exact<c::AttributeReference>(*attribute) || !identities.insert(attribute->expr_id()).second)
            unsupported("native read Window requires unique actual input/result ExprIds");
    for(const auto &named:node.window_expressions())
        if(!named || !identities.insert(named->expr_id()).second)
            unsupported("native read Window requires unique actual input/result ExprIds");
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input));
    for(const auto &partition:node.partition_spec()) {
        if(!c::CurrentAccess::get().cast<const c::AttributeReference>(partition_input(partition)) ||
                !partition->resolved() || !partition->deterministic() || partition->throwable())
            unsupported("native Window requires direct or qualified normalized partition slots");
        checks.check_expression(partition,input,compiler,connection);
    }
    for(const auto &order:node.order_spec()) checks.check_expression(order,input,compiler,connection);
    bool matching_candidate=!candidate;
    for(const auto &named:node.window_expressions()) {
        const auto alias=c::CurrentAccess::get().cast<const c::Alias>(named);
        const auto expression=alias?c::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):execution::PlanningBorrow<const c::WindowExpression>{};
        if(!expression || expression->window_spec()->partition_spec().size()!=node.partition_spec().size())
            unsupported("native read Window requires named native expressions with the actual partition tuple");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(expression->window_spec()->partition_spec()[i]->fast_equals(*node.partition_spec()[i]) ||
                    expression->window_spec()->partition_spec()[i]->fast_equals(*partition_input(node.partition_spec()[i])),
                "native Window expression partition tuple differs from its actual node");
        const auto &orders=expression->window_spec()->order_spec();
        require(orders.size()==node.order_spec().size(),"native Window expression ORDER differs from its actual node");
        for(size_t i=0;i<orders.size();++i)
            require(orders[i]->fast_equals(*node.order_spec()[i]),"native Window expression ORDER differs from its actual node");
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
void check_source(const execution::PlanningBorrow<const c::DataSourceRelation> &relation) {
    const auto source = c::CurrentAccess::get().cast<const NativeQueryTable>(relation->table());
    if (!source) unsupported("native read analysis requires an owned PG fixed-source table");
    const auto schema = source->schema(); const auto output = relation->output();
    require(schema.fields.size() == output.size(), "native source declaration width differs from fixed Schema");
    for (size_t i = 0; i < output.size(); ++i) {
        require(output[i] && exact<c::AttributeReference>(*output[i]), "native source output is not an AttributeReference");
        const auto &field = schema.fields[i];
        require(output[i]->data_type().EqualsIncludingCollation(field.data_type) &&
            c::same_type_annotations(output[i]->type_annotations(), field.type_annotations) &&
            output[i]->metadata() == field.metadata && (!field.nullable || output[i]->nullable()),
            "native source declaration differs from fixed Schema type/metadata");
    }
}
} // namespace
void validate_native_analyzer_read_plan(duckdb::Connection &connection, const LP &plan) {
    native_read_detail::ValidationTrace trace("analyzer");
    require(bool(plan), "null native read analysis input");
    SubqueryReadScope subqueries;
    native_read_detail::CTEReadScope ctes;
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
            require(lateral->resolved() && lateral->duplicate_resolved() && lateral->right()->join_cond().empty(),
                "native LateralJoin requires resolved independent outputs and no pending right join conditions");
            visit(lateral->left());
            const auto saved=subqueries.outer;
            const auto left=lateral->left()->output();
            subqueries.outer.insert(subqueries.outer.end(),left.begin(),left.end());
            const auto expected=native_read_detail::lateral_captures(lateral->right()->plan(),subqueries.outer,left);
            require(c::ExpressionSet(expected)==c::ExpressionSet(lateral->right()->outer_attrs()),
                "native LateralJoin capture metadata differs from its actual external references");
            try { visit(lateral->right()->plan()); }
            catch(...) {subqueries.outer=saved;throw;}
            subqueries.outer=saved;
            if(lateral->condition()) {
                auto visible=left;const auto right=lateral->right()->plan()->output();visible.insert(visible.end(),right.begin(),right.end());
                CatalystExpressionCompiler compiler(connection,c::AttributeSeq(visible));
                require((*lateral->condition())->data_type()==duckdb::LogicalType::BOOLEAN,"native LateralJoin requires a BOOLEAN condition");
                checks.check_expression(*lateral->condition(),visible,compiler,connection,false,false,false,&subqueries);
                if(!contains_planning_subquery(*lateral->condition()))(void)compiler.compile(*lateral->condition());
            }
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
            const auto visible = expand->child()->output();
            const auto output = expand->output();
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
            for (const auto &projection : expand->projections()) {
                require(projection.size() == output.size(), "Expand projection/output width differs");
                for (size_t i = 0; i < projection.size(); ++i) {
                    const auto &expression = projection[i];
                    require(expression && expression->deterministic() &&
                        expression->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
                        c::same_type_annotations(expression->type_annotations(), output[i]->type_annotations()) &&
                        (output[i]->nullable() || !expression->nullable()), "Expand projection type/nullability differs");
                    checks.check_expression(expression, visible, compiler, connection);
                    const auto native = compiler.compile(expression);
                    require(!native->CanThrow() && !native->IsVolatile() && native->IsConsistent(),
                        "Expand projection requires a nonthrowing deterministic native definition");
                }
            }
            return; // Declared output attributes are not references to seed columns.
        }
        if (const auto candidate=c::CurrentAccess::get().cast<const c::WindowGroupLimit>(node)) {
            check_window_group_limit(*candidate,connection);
            visit(candidate->child());return;
        }
        if (const auto window=c::CurrentAccess::get().cast<const c::Window>(node)) {
            check_window(*window,plan,connection);
            visit(window->child());
            return; // Window owns its native window verifier, never scalar/aggregate buffers.
        }
        if (const auto distinct=c::CurrentAccess::get().cast<const c::Distinct>(node)) {
            visit(distinct->child());
            if (!native_direct_grouping_key_attributes(connection, distinct->child()->output()))
                unsupported("native read DISTINCT requires its qualified direct scalar grouping tuple");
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
            check_source(c::CurrentAccess::get().cast<const c::DataSourceRelation>(node));
            // Leaf expressions declare output slots. They are not references to
            // an empty input scope and must not be compiled as executable input.
            return;
        }
        if (exact<c::LocalRelation>(*node)) {
            const auto local=c::CurrentAccess::get().cast<const c::LocalRelation>(node);
            require(!local->is_streaming() && !local->get_stream(),"native read LocalRelation has a streaming source");
            const auto output=local->output();
            for(const auto &attribute:output)
                require(attribute && exact<c::AttributeReference>(*attribute),"LocalRelation output is not an AttributeReference");
            if(local->data()) {
                // The semantic owner recognizes its actual native buffers.
                // Qualification reads descriptions, never decodes/evaluates rows.
                const auto data=native_local_relation_data(*local->data());
                require(data->types().size()==output.size() && data->row_count()==local->data()->row_count(),
                    "native LocalRelation data layout/count mismatch");
                for(size_t i=0;i<output.size();++i)
                    require(data->types()[i].EqualsIncludingCollation(output[i]->data_type()),
                        "native LocalRelation data type differs from output declaration");
            }
            return; // These expressions declare leaf slots, not input references.
        }
        if (exact<c::Range>(*node)) {
            const auto range=c::CurrentAccess::get().cast<const c::Range>(node);
            require(!range->is_streaming(),"native read Range requires a batch leaf");
            const auto output=range->output();
            require(node->children().empty() && output.size()==1 && output[0] && exact<c::AttributeReference>(*output[0]) &&
                output[0]->resolved() && output[0]->data_type()==duckdb::LogicalType::BIGINT,
                "native read Range requires one resolved BIGINT AttributeReference");
            const auto annotations=output[0]->type_annotations();
            require(!annotations || (annotations->data_type()==duckdb::LogicalType::BIGINT && annotations->fields().empty() &&
                annotations->children().empty() && !annotations->contains_null()),"native read Range output annotations are not qualified");
            return; // Real leaf fields are not input-scope expression references.
        }
        if (exact<c::OneRowRelation>(*node)) {
            require(node->children().empty() && node->output().empty(), "OneRowRelation must have its original empty layout");
            return;
        }
        if (exact<c::MergeIntoTable>(*node))
            unsupported("native read MergeIntoTable requires qualified action resolution, row-level rewrite and a physical consumer");
        if (exact<c::UpdateTable>(*node))
            unsupported("native read UpdateTable requires qualified assignment resolution, row-level rewrite and a physical consumer");
        if (exact<c::DeleteFromTableWithFilters>(*node))
            unsupported("native read DeleteFromTableWithFilters requires a qualified metadata-delete physical consumer");
        if (exact<c::DeleteFromTable>(*node))
            unsupported("native read DeleteFromTable requires qualified delete-command lowering and a physical consumer");
        if (c::CurrentAccess::get().cast<const c::V2WriteCommand>(node))
            unsupported("native read V2WriteCommand requires a qualified write physical consumer");
        if (exact<c::TypedFilter>(*node))
            unsupported("native read TypedFilter requires qualified object-filter lowering and a physical consumer");
        if (exact<c::SerializeFromObject>(*node))
            unsupported("native read SerializeFromObject requires a qualified native object serializer physical consumer");
        if (exact<c::DeserializeToObject>(*node))
            unsupported("native read DeserializeToObject requires a qualified native expression/RDD physical consumer");
        if (exact<c::HiveTableRelation>(*node))
            unsupported("native read HiveTableRelation requires a qualified Hive scan physical consumer");
        if (const auto view = c::CurrentAccess::get().cast<const c::View>(node)) {
            if (view->is_temp_view() || view->desc().table_type != c::CatalogTableType::VIEW || !view->resolved())
                unsupported("native read requires a resolved persistent View");
            visit(view->child());
            return;
        }
        if (const auto sample = c::CurrentAccess::get().cast<const c::Sample>(node)) {
            require(!sample->with_replacement() && sample->lower_bound() == 0 &&
                std::isfinite(sample->upper_bound()) && sample->upper_bound() >= 0 && sample->upper_bound() <= 1 &&
                sample->seed() >= 0, "native read Sample requires its qualified Bernoulli parameters");
            auto input = sample->child();
            while (exact<c::Project>(*input) || exact<c::Filter>(*input) || exact<c::SubqueryAlias>(*input)) {
                for (const auto &expression : input->expressions())
                    require(expression && expression->deterministic(), "Sample input requires deterministic P/F");
                input = input->children()[0];
            }
            require(exact<c::DataSourceRelation>(*input) || exact<c::DataSourceScanRelation>(*input),
                "Sample currently requires fixed scan/PF input");
            visit(sample->child()); return;
        }
        // Execution-owned command traits cannot be imported into ingress.
        // Their existing Catalyst Command base supplies the conservative gate.
        if (c::CurrentAccess::get().cast<const c::Command>(node))
            unsupported("native read logical node family Command requires a qualified command physical consumer");
        if (!(exact<c::Project>(*node) || exact<c::Filter>(*node) || exact<c::SubqueryAlias>(*node) || exact<c::Sort>(*node) || exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node) || exact<c::Aggregate>(*node) || exact<c::CollectMetrics>(*node) || exact<c::Repartition>(*node) || exact<c::RepartitionByExpression>(*node) || exact<c::RebalancePartitions>(*node) || exact<c::Join>(*node)))
            unsupported("native read analysis logical node family is not yet supported: " + node->node_name());
        if (const auto repartition = c::CurrentAccess::get().cast<const c::Repartition>(node)) {
            if (!repartition->shuffle()) checks.check_coalesce(*repartition);
            else if (repartition->num_partitions() != 1)
                unsupported("native read Shuffle only supports Repartition(1, shuffle=true)");
        }
        if (const auto rebalance = c::CurrentAccess::get().cast<const c::RebalancePartitions>(node)) {
            if (rebalance->num_partitions() < 2 || rebalance->num_partitions() > 4096)
                unsupported("native Rebalance needs a multi-bucket layout");
            for (const auto &key : rebalance->partition_expressions())
                if (!key || exact<c::SortOrder>(*key) || !key->resolved() || !key->deterministic())
                    unsupported("native Rebalance requires resolved deterministic value keys");
        }
        if (const auto hash = c::CurrentAccess::get().cast<const c::RepartitionByExpression>(node)) {
            const bool explicit_count = hash->opt_num_partitions().has_value();
            const bool keyed = !hash->partition_expressions().empty();
            // Native lowering seals the actual routing and its input schema.
            if ((!keyed && explicit_count) || hash->num_partitions() < 2 || hash->num_partitions() > 4096 ||
                hash->opt_advisory_partition_size())
                unsupported("native read requires keyed Hash or default-count unkeyed RoundRobin");
            for (const auto &key : hash->partition_expressions())
                if (!key || exact<c::SortOrder>(*key) || !key->resolved() || !key->deterministic())
                    unsupported("native read Hash requires resolved deterministic value keys");
        }
        for (const auto &child : node->children()) visit(child);
        if (const auto repartition = c::CurrentAccess::get().cast<const c::RepartitionOperation>(node)) {
            const auto output = repartition->output(), input = repartition->child()->output();
            require(output.size() == input.size(), "native read Repartition changed its child output width");
            for (size_t i = 0; i < output.size(); ++i)
                require(output[i] && input[i] && output[i]->fast_equals(*input[i]),
                    "native read Repartition changed its child output attributes");
        }
        Attributes visible;
        for (const auto &child : node->children()) {
            const auto fields = child->output();
            visible.insert(visible.end(), fields.begin(), fields.end());
        }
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
        const bool aggregate_scope = bool(aggregate) || exact<c::CollectMetrics>(*node);

        if (aggregate) {
            require(!aggregate->hint(), "native AggregateHint requires a qualified physical consumer");
            for (const auto &key : aggregate->grouping_expressions()) {
                require(key && key->deterministic(), "native Aggregate requires deterministic grouping expressions");
                checks.check_expression(key,visible,compiler,connection);
                (void)compiler.compile(key);
            }
            // A grouping-only inner Aggregate is the deduplication stage of
            // RewriteDistinctAggregates. Native key and distribution proofs
            // are issued against its real physical producer, not a COUNT shape.
            bool functions = false, independent = true;
            for (const auto &result : aggregate->aggregate_expressions()) {
                functions |= c::AggregateExpression::contains_aggregate(*result);
                independent &= result->references().empty();
            }
            require(!aggregate->grouping_expressions().empty() || functions || independent,
                "native global Aggregate result escapes its aggregate scope");
        }
        if (const auto filter = c::CurrentAccess::get().cast<const c::Filter>(node);
                filter && filter->condition()->data_type() != duckdb::LogicalType::BOOLEAN)
            c::CheckAnalysis::fail_non_boolean_filter(*filter);
        for (const auto &expression : node->expressions()) {
            const bool slice=exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node);
            if(slice && expression->data_type()==duckdb::LogicalType::BIGINT) {
                require(!expression->type_annotations() && expression->references().empty() && !expression->exists([](const Expr &part) {
                    auto access=c::CurrentAccess::get();
                    if(access.cast<const c::OuterReference>(part) || access.cast<const c::AggregateExpression>(part) || access.cast<const c::WindowExpression>(part))return true;
                    const auto subquery=access.cast<const c::SubqueryExpression<c::LogicalPlan>>(part);
                    return subquery && !subquery->outer_attrs().empty();
                }),"native slice count cannot capture an input or outer field");
            }
            const auto alias=c::CurrentAccess::get().cast<const c::Alias>(expression);
            const bool projected_offset=exact<c::Project>(*node) && alias && c::is_bound_bigint_column_offset(*alias->child());
            checks.check_expression(expression, visible, compiler,connection,aggregate_scope,
                exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node),
                projected_offset || exact<c::Filter>(*node),&subqueries);
            if (contains_planning_subquery(expression)) continue;
            if (aggregate_scope && c::AggregateExpression::contains_aggregate(*expression)) continue;
            // Expression binding only. The native compiler checks exact column
            // identities/positions and original native facts; no rows are read.
            if (const auto order=c::CurrentAccess::get().cast<const c::SortOrder>(expression))
                (void)compiler.compile_order(*order);
            else (void)compiler.compile(expression);
        }
        // Join NULL extension is owned by the original Join and CheckAnalysis;
        // visible above deliberately uses pre-Join children for ON conditions.

    });
};
    subqueries.visit=visit;
    visit(plan);
}
} // namespace lemo
