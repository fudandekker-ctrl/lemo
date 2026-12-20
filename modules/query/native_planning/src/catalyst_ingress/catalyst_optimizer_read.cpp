#include "catalyst_read_checks.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "../catalyst_binding/native_read_validation_trace.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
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
#include <cmath>
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/optimizer/recursive_cte_scope.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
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
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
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
[[noreturn]] void unsupported(const char *feature, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    lemo::diagnose_compilation("capability.refused",file,line,[&] { return std::string(feature); },[&] { throw c::UnsupportedOptimizerPath(feature); });
}
void require(bool value, const char *message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw std::invalid_argument(message); });
}
using native_read_detail::contains_planning_subquery;
using native_read_detail::SubqueryReadScope;
constexpr native_read_detail::ReadChecks checks(native_read_detail::ReadChecks::Stage::Optimization);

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
    // Reject a candidate before installation when a native ordering expands
    // to a computed comparison key (e.g. collation). The complete Window can
    // retain that existing capability; the candidate proof owns direct slots.
    const auto frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::RowFrame,
        c::NodeFactory<c::UnboundedPreceding>::make(access),c::NodeFactory<c::CurrentRow>::make(access));
    const auto spec=c::NodeFactory<c::WindowSpecDefinition>::make(access,node.partition_spec(),node.order_spec(),frame);
    const auto expression=c::NodeFactory<c::WindowExpression>::make(access,function,spec);
    const auto native=compile_native_ranking_window_expression(connection,*expression,c::AttributeSeq(input));
    for(const auto &key:native->Partitions())
        if(!dynamic_cast<const duckdb::BoundReferenceExpression *>(key.get()))
            unsupported("native WindowGroupLimit requires prepared native partition slots");
    for(const auto &order:native->OrderBy())
        if(!dynamic_cast<const duckdb::BoundReferenceExpression *>(order.expression.get()))
            unsupported("native WindowGroupLimit requires prepared native ordering slots");
}
void check_window(const c::Window &node, const LP &, duckdb::Connection &connection, c::OptimizerReadPhase) {
    // WindowExecBase accepts the real child; distribution and ordering are
    // prepared later. Each child/consumer is independently admitted by visit.
    if (node.is_streaming() || node.window_expressions().empty())
        unsupported("native read Window requires its bound-ranking domain");
    // LP Window may contain several valid frames. The mandatory physical
    // preparation splits them after requirements, preserving one frame per EP
    // computation; each actual function/spec is authenticated below.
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
            unsupported("native read Window requires named native ranking expressions with the actual partition tuple");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(expression->window_spec()->partition_spec()[i]->fast_equals(*node.partition_spec()[i]) ||
                    expression->window_spec()->partition_spec()[i]->fast_equals(*partition_input(node.partition_spec()[i])),
                "native Window expression partition tuple differs from its actual node");
        const auto &orders=expression->window_spec()->order_spec();
        require(orders.size()==node.order_spec().size(),"native Window expression ORDER differs from its actual node");
        for(size_t i=0;i<orders.size();++i)
            require(orders[i]->fast_equals(*node.order_spec()[i]),"native Window expression ORDER differs from its actual node");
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
    }
    require(matching_candidate,"native WindowGroupLimit has no matching ranking result in its Window");
}
execution::PlanningBorrow<const NativeQueryTable> check_source(
        const execution::PlanningBorrow<const c::DataSourceRelation> &relation) {
    const auto source = native_scan_source(relation->table());
    if (!source) unsupported("native read optimizer requires an owned PG fixed-source table");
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
    return source;
}
} // namespace
void validate_native_optimizer_read_plan(duckdb::Connection &connection, const LP &plan, c::OptimizerReadPhase phase,
        const NativeReadCacheLeaf &cache_leaf) {
    native_read_detail::ValidationTrace trace(phase == c::OptimizerReadPhase::Before ? "optimizer.before" : "optimizer.after");
    require(bool(plan), "null native read optimizer input");
    if (const auto invalid = c::LogicalPlanIntegrity::validate_expr_id_uniqueness(plan))
        throw std::invalid_argument(*invalid);
    const bool recursive_subquery = bool(c::CurrentAccess::get().cast<const c::Subquery>(plan));
    SubqueryReadScope subqueries{{}, {}, phase == c::OptimizerReadPhase::After};
    native_read_detail::CTEReadScope ctes;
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
            check_window_group_limit(*candidate,connection);
            enqueue_children(pending,node);return;
        }
        if (const auto window=c::CurrentAccess::get().cast<const c::Window>(node)) {
            check_window(*window,plan,connection,phase);
            enqueue_children(pending,node);
            return; // Window owns its native window verifier, never scalar/aggregate buffers.
        }
        if (const auto distinct=c::CurrentAccess::get().cast<const c::Distinct>(node)) {
            if (phase!=c::OptimizerReadPhase::Before)
                unsupported("native read DISTINCT must be lowered by the original Replace Operators batch");
            enqueue_children(pending,node,[&,distinct] {
                if (!native_direct_grouping_key_attributes(connection, distinct->child()->output()))
                    unsupported("native read DISTINCT requires its qualified direct scalar grouping tuple");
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
            check_source(raw);
            require(raw->table()->capabilities().count(c::TableCapability::BATCH_READ),
                "native read optimizer requires an actual fixed read builder");
            return;
        }
        if (exact<c::DataSourceScanRelation>(*node)) {
            const auto scan = c::CurrentAccess::get().cast<const c::DataSourceScanRelation>(node);
            const auto table = check_source(scan->relation());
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
        if (exact<c::LocalRelation>(*node)) {
            const auto local = c::CurrentAccess::get().cast<const c::LocalRelation>(node);
            require(!local->get_stream(), "native read LocalRelation has a streaming source");
            for (const auto &attribute : local->output())
                require(attribute && exact<c::AttributeReference>(*attribute), "LocalRelation output is not an AttributeReference");
            if (local->data()) {
                // Recognize only existing native owned buffers. No decoding,
                // source scan or evaluator is needed to validate this leaf.
                const auto data = native_local_relation_data(*local->data());
                const auto output = local->output();
                require(data->types().size() == output.size() && data->row_count() == local->data()->row_count(),
                    "native LocalRelation data layout/count mismatch");
                for (size_t i = 0; i < output.size(); ++i)
                    require(data->types()[i].EqualsIncludingCollation(output[i]->data_type()),
                        "native LocalRelation data type differs from output declaration");
            }
            return; // Output declares slots; it is not an empty-input reference.
        }
        if (exact<c::OneRowRelation>(*node)) {
            require(node->children().empty() && node->output().empty(), "OneRowRelation must have its original empty layout");
            return;
        }
        if (exact<c::SubqueryAlias>(*node) && phase == c::OptimizerReadPhase::After)
            unsupported("native read optimizer left a SubqueryAlias after FinishAnalysis");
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
            if (phase == c::OptimizerReadPhase::After)
                unsupported("native read optimizer left a View after EliminateView lowering");
            if (view->is_temp_view() || view->desc().table_type != c::CatalogTableType::VIEW || !view->resolved())
                unsupported("native read requires a resolved persistent View");
            enqueue_children(pending,node);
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
            enqueue_children(pending, node);
            return;
        }
        // Execution-owned command traits cannot be imported into ingress.
        // Their existing Catalyst Command base supplies the conservative gate.
        if (c::CurrentAccess::get().cast<const c::Command>(node))
            unsupported("native read logical node family Command requires a qualified command physical consumer");
        if (!(exact<c::Project>(*node) || exact<c::Filter>(*node) || exact<c::SubqueryAlias>(*node) || exact<c::Sort>(*node) || exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node) || exact<c::Aggregate>(*node) || exact<c::CollectMetrics>(*node) || exact<c::Repartition>(*node) || exact<c::RepartitionByExpression>(*node) || exact<c::RebalancePartitions>(*node) || exact<c::Join>(*node)))
            unsupported("native read optimizer logical node family is not supported");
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
        if (const auto join = c::CurrentAccess::get().cast<const c::Join>(node)) {
            if (!join->join_type() || !(exact<c::Inner>(*join->join_type()) || exact<c::Cross>(*join->join_type()) || exact<c::LeftOuter>(*join->join_type()) || exact<c::RightOuter>(*join->join_type()) || exact<c::FullOuter>(*join->join_type()) || exact<c::LeftSemi>(*join->join_type()) || exact<c::LeftAnti>(*join->join_type()) || exact<c::ExistenceJoin>(*join->join_type()) || exact<c::NullableMarkJoin>(*join->join_type()) || exact<c::LeftSingle>(*join->join_type())))
                unsupported("native read optimizer currently qualifies Inner/Cross/LeftOuter/RightOuter/FullOuter/LeftSemi/LeftAnti/ExistenceJoin/NullableMarkJoin/LeftSingle only; Natural/Using must be lowered by analysis");
            require(join->duplicate_resolved(), "native read Join children have overlapping output identities");
        }
        enqueue_children(pending,node,[&,node] {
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
                const bool slice=exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node);
                if(slice && expression->data_type()==duckdb::LogicalType::BIGINT) {
                    require(!expression->type_annotations() && expression->references().empty() && !expression->exists([](const Expr &part) {
                        auto access=c::CurrentAccess::get();
                        if(access.cast<const c::OuterReference>(part) || access.cast<const c::AggregateExpression>(part) || access.cast<const c::WindowExpression>(part))return true;
                        const auto subquery=access.cast<const c::SubqueryExpression<c::LogicalPlan>>(part);
                        return subquery && !subquery->outer_attrs().empty();
                    }),"native slice count cannot capture an input or outer field");
                    if(phase==c::OptimizerReadPhase::After && !exact<c::Literal>(*expression))
                        unsupported("native read optimizer left an unprepared slice expression");
                    if(phase==c::OptimizerReadPhase::After && c::CurrentAccess::get().cast<const c::Literal>(expression)->value().IsNull())
                        unsupported("native read optimizer left an unprepared NULL slice count");
                }
                const auto alias=c::CurrentAccess::get().cast<const c::Alias>(expression);
                const bool projected_offset=exact<c::Project>(*node) && alias && c::is_bound_bigint_column_offset(*alias->child());
                checks.check_expression(expression, visible, compiler,connection,aggregate_scope,
                    exact<c::LocalLimit>(*node) || exact<c::GlobalLimit>(*node) || exact<c::Offset>(*node),
                    projected_offset || exact<c::Filter>(*node),&subqueries);
                if (contains_planning_subquery(expression)) continue; // Separately qualified above; unevaluable until lowering/preparation.
                if (aggregate_scope && c::AggregateExpression::contains_aggregate(*expression)) continue;
                if (const auto order=c::CurrentAccess::get().cast<const c::SortOrder>(expression))
                    (void)compiler.compile_order(*order);
                else (void)compiler.compile(expression);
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
