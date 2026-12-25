#include "catalyst_read_checks.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "../catalyst_binding/native_read_validation_trace.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include "lemo/catalyst/plans/logical/logical_query_stage.hpp"
#include "catalyst_cte_read.hpp"
#include "catalyst_integer_series.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/catalyst/expressions/replicate_rows.hpp"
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
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/optimizer/recursive_cte_scope.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/connector/read/supports_runtime_v2_filtering.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <typeinfo>
#include "lemo/catalyst/plans/logical/view.hpp"
#include <unordered_set>
namespace lemo {
namespace {
namespace c = catalyst;
using LP = c::LogicalPlan::Ptr;
template<class T, class Node> bool exact(const Node &node) { return typeid(node) == typeid(T); }
[[noreturn]] void unsupported(const char *feature, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    lemo::diagnose_compilation("capability.refused",file,line,[&] { return std::string(feature); },[&] { throw c::UnsupportedOptimizerPath(feature); });
}
void require(bool value, const char *message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw std::invalid_argument(message); });
}
using native_read_detail::contains_planning_subquery;
using native_read_detail::SubqueryReadScope;
void check_window(const c::Window &node, duckdb::Connection &connection,
        const native_read_detail::ReadChecks &checks) {
    // WindowExecBase accepts the real child; distribution and ordering are
    // prepared later. Each child/consumer is independently admitted by visit.
    if (node.is_streaming() || node.window_expressions().empty())
        unsupported("native read Window requires its bound-ranking domain");
    // LP Window may contain several valid frames. The mandatory physical
    // preparation splits them after requirements, preserving one frame per EP
    // computation; each actual function/spec is authenticated below.
    const auto candidate = checks.check_window_candidate(node, connection);
    const auto input=node.child()->output();
    std::unordered_set<c::ExprId,c::ExprIdHash> identities;
    for(const auto &attribute:input) {
        if(!attribute || !exact<c::AttributeReference>(*attribute))
            unsupported("native read Window requires actual input AttributeReferences");
        if(!identities.insert(attribute->expr_id()).second)
            unsupported(("native read Window repeats input ExprId #" +
                std::to_string(attribute->expr_id().id) + " from " + node.child()->node_name()).c_str());
    }
    for(const auto &named:node.window_expressions()) {
        if(!named) unsupported("native read Window requires an actual result expression");
        if(!identities.insert(named->expr_id()).second)
            unsupported(("native read Window repeats result ExprId #" + std::to_string(named->expr_id().id)).c_str());
    }
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input));
    checks.check_window_keys(node, input, compiler, connection);
    bool matching_candidate=!candidate;
    for(const auto &named:node.window_expressions()) {
        const auto expression = checks.check_window_spec(node, named);
        const auto function=c::CurrentAccess::get().cast<const c::RankingWindowFunction>(expression->window_function());
        const auto navigation=c::CurrentAccess::get().cast<const c::LeadLag>(expression->window_function());
        const auto nth=c::CurrentAccess::get().cast<const c::NthValue>(expression->window_function());
        const auto runtime=c::CurrentAccess::get().cast<const c::BoundValueWindow>(expression->window_function());
        const auto aggregate=c::CurrentAccess::get().cast<const c::AggregateExpression>(expression->window_function());
        const auto native=aggregate?c::CurrentAccess::get().cast<const c::NativeAggregateFunction>(aggregate->aggregate_function()):c::PlanningBorrow<const c::NativeAggregateFunction>{};
        if((!function || !function->binding_matches_input()) && (!native || !native->binding_matches_input()) &&
                (!nth || !nth->binding_matches_input()) && (!navigation || !navigation->binding_matches_input()) &&
                (!runtime || runtime->function_name()=="ntile" || !runtime->check_input_data_types().is_success()))
            unsupported("native read Window requires an actual bound native function definition");
        if(candidate && function)matching_candidate |= function->kind()==c::CurrentAccess::get().cast<const c::RankingWindowFunction>(candidate->rank_like_function())->kind() &&
            function->definition()->equals(*c::CurrentAccess::get().cast<const c::RankingWindowFunction>(candidate->rank_like_function())->definition());
        if(function)for(auto argument:function->children())checks.check_expression(argument,input,compiler,connection);
        if(native)for(auto argument:native->children())checks.check_expression(argument,input,compiler,connection);
        if(nth)for(auto argument:nth->children())checks.check_expression(argument,input,compiler,connection);
        if(navigation)for(auto argument:navigation->children())checks.check_expression(argument,input,compiler,connection);
        if(runtime) {
            require(!candidate,"WindowGroupLimit cannot truncate a runtime value Window");
            for(auto argument:runtime->children())checks.check_expression(argument,input,compiler,connection);
        }
        if(candidate) {
            require(!function || !c::CurrentAccess::get().cast<const c::SizeBasedWindowFunction>(function),
                "WindowGroupLimit cannot truncate a partition-size ranking function");
            const auto frame=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
            require(frame && frame->exclusion()==c::WindowFrameExclusion::NoOthers && frame->frame_type()==c::RowFrame &&
                c::CurrentAccess::get().cast<const c::UnboundedPreceding>(frame->lower()) &&
                c::CurrentAccess::get().cast<const c::CurrentRow>(frame->upper()),
                "WindowGroupLimit can feed only expanding ROWS-prefix functions");
        }
        // The original native owner validates the private builtin definition,
        // environment, required frame, internal rank ORDER and every slot.
        auto checked=expression;
        auto visible=input;
        if(contains_planning_subquery(expression)) {
            auto access=c::CurrentAccess::get();
            // Read proves the original argument plans above. Validate the same
            // private function/frame with typed slots until PlanSubqueries and
            // SparkPlan::wait_for_subqueries supply their completed values.
            c::Expression::Ptr value_function=nth?c::Expression::Ptr(nth):navigation?c::Expression::Ptr(navigation):c::Expression::Ptr(native);
            if (function && function->definition()->uses_runtime_buckets()) value_function = function;
            if (runtime) value_function = runtime;
            require(bool(value_function),"native Window subquery operand requires its bound function owner");
            const auto original=value_function->children();
            c::Expression::Children arguments(original.begin(),original.end());
            const auto count=nth?size_t(1):arguments.size();
            for(size_t i=0;i<count;++i) {
                if(navigation && i==1)continue; // Keep its frozen offset control.
                const auto &argument=arguments[i];
                auto probe=c::NodeFactory<c::AttributeReference>::make(access,
                    "__native_window_argument",argument->data_type(),argument->nullable())->with_type_annotations(argument->type_annotations());
                visible.push_back(probe);arguments[i]=probe;
            }
            auto function=value_function->with_new_children(std::move(arguments));
            if(aggregate)function=aggregate->with_new_children({function});
            checked=c::NodeFactory<c::WindowExpression>::make(access,function,expression->window_spec());
        }
        const auto bound=compile_native_basic_window_expression(connection,*checked,c::AttributeSeq(visible));
        require(bound->GetReturnType().EqualsIncludingCollation(named->data_type()) && named->resolved() &&
            named->nullable()==expression->window_function()->nullable(),"native Window output differs from its actual native definition");
        if (native) checks.describe_statistic(*native);
    }
    require(matching_candidate,"native WindowGroupLimit has no matching ranking result in its Window");
}
} // namespace
void validate_native_optimizer_read_plan(duckdb::Connection &connection, const LP &plan, c::OptimizerReadPhase phase,
        const NativeReadCacheLeaf &cache_leaf, std::string *binding_summary) {
    const native_read_detail::ReadChecks checks(native_read_detail::ReadChecks::Stage::Optimization, binding_summary);
    native_read_detail::ValidationTrace trace(phase == c::OptimizerReadPhase::Before ? "optimizer.before" : "optimizer.after");
    require(bool(plan), "null native read optimizer input");
    if (const auto invalid = c::LogicalPlanIntegrity::validate_expr_id_uniqueness(plan))
        throw std::invalid_argument(*invalid);
    const bool recursive_subquery = bool(c::CurrentAccess::get().cast<const c::Subquery>(plan));
    SubqueryReadScope subqueries{{}, {}, phase == c::OptimizerReadPhase::After};
    native_read_detail::CTEReadScope ctes;
    native_read_detail::ReadChecks::JoinOutput previous_join;
    if (recursive_subquery) {
        if (const auto visible = plan->get_tag_value(c::recursive_cte_scope)) ctes.inherit(*visible);
    }
    struct ValidationStep {
        LP node;
        std::function<void()> after_children;
    };
    using Pending = std::vector<ValidationStep>;
    const auto enqueue_children = [](Pending &pending, const LP &node,
                                     std::function<void()> after_children = {}) {
        if (after_children) pending.push_back({node,std::move(after_children)});
        const auto children = node->children();
        for (size_t i = children.size(); i > 0; --i) pending.push_back({children[i - 1],{}});
    };

    std::function<void(const LP &)> visit;
    const auto validate_node = [&](const LP &node, Pending &pending) {
        require(bool(node), "null native read optimizer node");
        if (ctes.visit(node, phase == c::OptimizerReadPhase::Before, visit, [](bool valid, const char *message) { require(valid, message); })) return;
        checks.check_composition_consumer(node);
        if (c::CurrentAccess::get().cast<const c::LogicalQueryStage>(node))
            unsupported("native read LogicalQueryStage requires its qualified AQE replanning and physical-plan lifecycle scope");
        if(const auto lateral=c::CurrentAccess::get().cast<const c::LateralJoin>(node)) {
            require(phase==c::OptimizerReadPhase::Before,"native read optimizer left an unlowered LateralJoin");
            checks.check_lateral(*lateral, connection, subqueries);
            return;
        }
        require(!node->is_streaming(), "native read optimizer does not accept streaming plans");
        if (cache_leaf && node->children().empty() && cache_leaf(node)) return;
        if (const auto boundary=c::CurrentAccess::get().cast<const c::Subquery>(node)) {
            // OptimizeSubqueries recursively executes the same optimizer on
            // this root boundary, then consumes its child. It is not a
            // physical operator and grants no new outer-reference scope.
            require(node==plan,"native read Subquery boundary must be the optimizer root");
            enqueue_children(pending,node);
            return;
        }
        if (const auto domain=c::CurrentAccess::get().cast<const c::DomainJoin>(node)) {
            // Spark keeps this placeholder through OptimizeSubqueries. Only
            // the enclosing correlated-subquery rewrite has the outer plan
            // needed to turn its synthetic domain into an ordinary Join.
            if (!recursive_subquery)
                unsupported("native read DomainJoin requires a recursive Subquery optimizer boundary");
            enqueue_children(pending,node,[&,domain] {
                const auto attributes=domain->domain_attrs();
                auto visible=domain->child()->output();
                for (const auto &attribute:attributes) {
                    require(attribute && exact<c::AttributeReference>(*attribute) && attribute->resolved(),
                        "native read DomainJoin requires resolved domain attributes");
                    for (const auto &existing:visible)
                        require(existing->expr_id()!=attribute->expr_id(),
                            "native read DomainJoin domain identity overlaps its input or another domain");
                    visible.push_back(attribute);
                }
                CatalystExpressionCompiler compiler(connection,c::AttributeSeq(visible));
                for (const auto &attribute:attributes)
                    checks.check_expression(attribute,visible,compiler,connection);
                const bool inner=bool(c::CurrentAccess::get().cast<const c::Inner>(domain->join_type()));
                require(inner || bool(c::CurrentAccess::get().cast<const c::LeftOuter>(domain->join_type())),
                    "native read DomainJoin has an unsupported join type");
                if (inner) {
                    require(!domain->condition(),"native read Inner DomainJoin cannot carry a condition");
                    require(!domain->child()->exists([](const LP &child) {
                        return bool(c::CurrentAccess::get().cast<const c::DomainJoin>(child));
                    }),"native read Inner DomainJoin cannot contain another DomainJoin");
                } else {
                    require(domain->condition() && (*domain->condition())->data_type()==duckdb::LogicalType::BOOLEAN,
                        "native read LeftOuter DomainJoin requires a BOOLEAN condition");
                    checks.check_expression(*domain->condition(),visible,compiler,connection,false,false,false,&subqueries);
                }
            });
            return; // Domain attributes are produced here, not child references.
        }
        if (const auto expand = c::CurrentAccess::get().cast<const c::Expand>(node)) {
            if (expand->projections().empty())
                unsupported("native read Expand requires at least one projection");
            // The real child is independently admitted. Expand consumes its
            // complete per-partition output; source family and whole-query
            // ancestry are not evidence of that input domain.
            enqueue_children(pending,node,[&,expand] {
                checks.check_expand_projections(*expand, connection);
            });
            return; // Declared output attributes are not references to seed columns.
        }
        if (const auto generate=c::CurrentAccess::get().cast<const c::Generate>(node);
                generate && catalyst_ingress_detail::is_integer_series_generator(*generate->generator())) {
            const auto series = c::CurrentAccess::get().cast<const c::NativeIntegerSeriesGenerator>(generate->generator());
            require(phase==c::OptimizerReadPhase::Before || series->fixed_zero_step() || series->project_set() || series->lateral_ordinal(),
                "native read optimizer left an unlowered integer series Generate");
            if (phase==c::OptimizerReadPhase::After && series->fixed_zero_step()) {
                require(generate->required_child_output().empty(),"native fixed series cannot expose its seed");
                require(generate->child()->max_rows() == 1,"native fixed series requires a one-row seed");
            }
            catalyst_ingress_detail::qualify_integer_series_generate(connection,*generate);
            enqueue_children(pending,node,[&,generate] {
                const auto visible=generate->child()->output();
                CatalystExpressionCompiler compiler(connection,c::AttributeSeq(visible));
                for(const auto &argument:generate->generator()->children()) {
                    checks.check_expression(argument,visible,compiler,connection,false,false,false,&subqueries);
                    if(!contains_planning_subquery(argument))(void)compiler.compile(argument);
                }
            });
            return;
        }
        if (const auto generate = c::CurrentAccess::get().cast<const c::Generate>(node)) {
            const auto replicate = c::CurrentAccess::get().cast<const c::ReplicateRows>(generate->generator());
            require(phase == c::OptimizerReadPhase::After && replicate && !generate->outer() && !generate->qualifier() &&
                !generate->generator_output().empty(), "native read qualifies only set ReplicateRows Generate");
            enqueue_children(pending,node,[&,generate,replicate] {
                const auto visible = generate->child()->output();
                CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
                for (const auto &argument : replicate->children()) {
                    require(bool(c::CurrentAccess::get().cast<const c::AttributeReference>(argument)),
                        "set ReplicateRows requires captured bound columns");
                    checks.check_expression(argument, visible, compiler, connection);
                }
                const auto type = replicate->children()[0]->data_type();
                require(type == duckdb::LogicalType::BIGINT || type == duckdb::LogicalType::HUGEINT,
                    "set ReplicateRows requires a BIGINT count or native SUM");
                require(generate->resolved(), "set ReplicateRows must retain its resolved payload layout");
            });
            return;
        }
        if (const auto candidate=c::CurrentAccess::get().cast<const c::WindowGroupLimit>(node)) {
            checks.check_window_group_limit(*candidate,connection);
            enqueue_children(pending,node);return;
        }
        if (const auto window=c::CurrentAccess::get().cast<const c::Window>(node)) {
            check_window(*window, connection, checks);
            enqueue_children(pending,node);
            return; // Window owns its native window verifier, never scalar/aggregate buffers.
        }
        if (const auto distinct=c::CurrentAccess::get().cast<const c::Distinct>(node)) {
            if (phase!=c::OptimizerReadPhase::Before)
                unsupported("native read DISTINCT must be lowered by the original Replace Operators batch");
            enqueue_children(pending,node,[&,distinct] {
                if (!native_distinct_grouping_key_attributes(connection, distinct->child()->output()))
                    unsupported("native read DISTINCT requires its qualified direct scalar grouping tuple or a prepared dialect key");
            });
            return; // Structural analysis only; the source optimizer owns lowering.
        }
        const auto intersect=c::CurrentAccess::get().cast<const c::Intersect>(node);
        const auto except=c::CurrentAccess::get().cast<const c::Except>(node);
        if (intersect || except) {
            if (phase == c::OptimizerReadPhase::After)
                unsupported("native read set operation must be lowered by the original Replace Operators batch");
            enqueue_children(pending,node,[&,node] {
                require(node->resolved() && !node->is_streaming(),
                    "native read set operation requires aligned, separate bound input occurrences");
                for (const auto &child : node->children()) {
                    const auto keys = child->output();
                    if (!native_direct_grouping_key_attributes(connection, keys))
                        unsupported("native read set operation requires qualified actual result keys");
                }
            });
            return;
        }
        if (exact<c::Union>(*node)) {
            const auto union_node=c::CurrentAccess::get().cast<const c::Union>(node);
            checks.check_union(*union_node);
            enqueue_children(pending,node);
            return; // Union declares positional outputs, not merged input references.
        }
        if (exact<c::DataSourceRelation>(*node)) {
            if (phase == c::OptimizerReadPhase::After)
                unsupported("native read optimizer left an unprepared DataSourceRelation");
            const auto raw = c::CurrentAccess::get().cast<const c::DataSourceRelation>(node);
            checks.check_source(raw);
            require(raw->table()->capabilities().count(c::TableCapability::BATCH_READ),
                "native read optimizer requires an actual fixed read builder");
            return;
        }
        if (exact<c::DataSourceScanRelation>(*node)) {
            const auto scan = c::CurrentAccess::get().cast<const c::DataSourceScanRelation>(node);
            const auto table = checks.check_source(scan->relation());
            validate_native_fixed_scan(*scan->scan(), table->relation());
            c::validate_scan_output(*scan->scan(), scan->output());
            require((!scan->key_grouped_partitioning() || scan->key_grouped_partitioning()->empty()) &&
                (!scan->ordering() || scan->ordering()->empty()), "native read optimizer scan reporting is unsupported");
            const auto original = scan->relation()->output(), output = scan->output();
            require(output.size() == original.size(), "native conservative scan changed source output width");
            for (size_t i = 0; i < output.size(); ++i)
                require(output[i]->expr_id() == original[i]->expr_id(), "native conservative scan changed source output identity");
            return;
        }
        if (checks.check_local_leaf(node)) return;
        if (exact<c::SubqueryAlias>(*node) && phase == c::OptimizerReadPhase::After)
            unsupported("native read optimizer left a SubqueryAlias after FinishAnalysis");
        checks.reject_non_read_nodes(node);
        if (const auto view = c::CurrentAccess::get().cast<const c::View>(node)) {
            if (phase == c::OptimizerReadPhase::After)
                unsupported("native read optimizer left a View after EliminateView lowering");
            if (view->is_temp_view() || view->desc().table_type != c::CatalogTableType::VIEW || !view->resolved())
                unsupported("native read requires a resolved persistent View");
            enqueue_children(pending,node);
            return;
        }
        if (const auto sample = c::CurrentAccess::get().cast<const c::Sample>(node)) {
            checks.check_sample(*sample);
            enqueue_children(pending, node);
            return;
        }
        checks.check_operator(node);
        if (const auto join = c::CurrentAccess::get().cast<const c::Join>(node)) {
            if (!join->join_type() || !(exact<c::Inner>(*join->join_type()) || exact<c::Cross>(*join->join_type()) || exact<c::LeftOuter>(*join->join_type()) || exact<c::RightOuter>(*join->join_type()) || exact<c::FullOuter>(*join->join_type()) || exact<c::LeftSemi>(*join->join_type()) || exact<c::LeftAnti>(*join->join_type()) || exact<c::ExistenceJoin>(*join->join_type()) || exact<c::NullableMarkJoin>(*join->join_type()) || exact<c::LeftSingle>(*join->join_type())))
                unsupported("native read optimizer currently qualifies Inner/Cross/LeftOuter/RightOuter/FullOuter/LeftSemi/LeftAnti/ExistenceJoin/NullableMarkJoin/LeftSingle only; Natural/Using must be lowered by analysis");
            require(join->duplicate_resolved(), "native read Join children have overlapping output identities");
        }
        enqueue_children(pending,node,[&,node] {
            const auto visible = checks.visible_inputs(node, previous_join);
            CatalystExpressionCompiler compiler(connection, c::AttributeSeq(visible));
            const auto aggregate=c::CurrentAccess::get().cast<const c::Aggregate>(node);
            if (aggregate) checks.check_aggregate(*aggregate, visible, compiler, connection);
            const auto source_expressions = node->expressions();
            c::Expression::Children expressions(source_expressions.begin(), source_expressions.end());
            auto access = c::CurrentAccess::get();
            if (const auto filter = access.cast<const c::Filter>(node)) {
                require(filter->condition()->data_type() == duckdb::LogicalType::BOOLEAN,
                    "native read Filter requires a BOOLEAN condition");
                const auto scan = access.cast<const c::DataSourceScanRelation>(filter->child());
                const auto runtime_scan = scan ? access.cast<const c::SupportsRuntimeV2Filtering>(scan->scan()) :
                    execution::PlanningBorrow<const c::SupportsRuntimeV2Filtering>{};
                if (phase == c::OptimizerReadPhase::After && runtime_scan) {
                    const auto conjuncts = c::PredicateHelper::split_conjunctive_predicates(filter->condition());
                    if (std::any_of(conjuncts.begin(), conjuncts.end(), [&](const auto &predicate) {
                            return bool(access.cast<const c::DynamicPruningSubquery>(predicate));
                        })) {
                        expressions.clear();
                        for (const auto &predicate : conjuncts) {
                            const auto pruning = access.cast<const c::DynamicPruningSubquery>(predicate);
                            if (!pruning) {
                                expressions.push_back(predicate);
                                continue;
                            }
                            const auto key = access.cast<const c::AttributeReference>(pruning->pruning_key());
                            const auto keys = pruning->build_keys();
                            const auto &indices = pruning->broadcast_key_indices();
                            require(pruning->resolved() && !pruning->only_in_broadcast() && key &&
                                (key->data_type() == duckdb::LogicalType::INTEGER ||
                                    key->data_type() == duckdb::LogicalType::BIGINT) && keys.size() == 1 &&
                                indices.size() == 1 && indices.front() == 0 &&
                                keys.front()->data_type() == key->data_type() &&
                                keys.front()->deterministic() && !c::SubExprUtils::has_outer_references(*pruning->build_plan()),
                                "native independent DPP requires matching single uncorrelated INTEGER or BIGINT keys");
                            checks.check_attribute(*key, visible);
                            const auto actual_key = std::find_if(visible.begin(), visible.end(), [&](const auto &attribute) {
                                return attribute->expr_id() == key->expr_id();
                            });
                            require(actual_key != visible.end() && (*actual_key)->name() == key->name(),
                                "native DPP key name does not match its scan output identity");
                            const auto schema = scan->scan()->read_schema();
                            const auto slot = static_cast<size_t>(actual_key - visible.begin());
                            require(slot < schema.fields.size() && schema.fields[slot].name == key->name(),
                                "native DPP key name does not match its connector field");
                            const auto fields = runtime_scan->filter_attributes();
                            require(std::any_of(fields.begin(), fields.end(), [&](const auto &field) {
                                const auto &names = field->field_names();
                                return names.size() == 1 && names.front() == key->name();
                            }), "native DPP key is not a declared runtime partition field");
                            const auto build_output = pruning->build_plan()->output();
                            CatalystExpressionCompiler build_compiler(connection, c::AttributeSeq(build_output));
                            checks.check_expression(keys.front(), build_output, build_compiler, connection);
                            subqueries.visit(pruning->build_plan());
                        }
                    }
                }
            }
            for (const auto &expression : expressions) {
                checks.check_operator_expression(node, expression, visible, compiler, connection, subqueries);
            }
        });
    };
    visit = [&](const LP &root) {
        // CTE and correlated subquery callbacks enter their own traversal
        // synchronously so their lexical scope stays active until completion.
        Pending pending{{root,{}}};
        while (!pending.empty()) {
            auto step = std::move(pending.back());
            pending.pop_back();
            lemo::diagnose_compilation("lp.optimizer.validate",__FILE__,__LINE__,[&] {
                return lemo::compilation_node_summary(step.node) + " phase=" +
                    (phase == c::OptimizerReadPhase::Before ? "before" : "after");
            },[&] {
                if (step.after_children) step.after_children();
                else validate_node(step.node,pending);
            });
        }
    };
    subqueries.visit=visit;
    visit(plan);
}
} // namespace lemo
