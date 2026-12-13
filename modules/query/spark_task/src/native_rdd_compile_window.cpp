#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include "lemo/spark_task/completed_subquery.hpp"
#include "lemo/catalyst/expressions/nth_value.hpp"
#include "native_rdd_compile_internal.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include <unordered_set>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include <limits>
#include <numeric>
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
using namespace native_rdd_compile_detail;
namespace native_rdd_compile_detail {
void direct_orders(const c::SortOrder::Ordering &orders, const e::SparkPlan::Attributes &input,
        bool allow_equivalent_attributes) {
    const c::AttributeSeq attributes(input);
    for (const auto &order : orders) {
        require(bool(order) && (allow_equivalent_attributes || order->same_order_expressions().empty()),
            "native Window requires ordinary direct ordering keys");
        c::Expression::Children keys{order->child()};
        const auto equivalents = order->same_order_expressions();
        keys.insert(keys.end(), equivalents.begin(), equivalents.end());
        for (const auto &key : keys) {
            const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(key);
            const auto ordinal=reference?attributes.index_of(reference->expr_id()):-1;
            // FinishAnalysis removes SubqueryAlias without rewriting bound key qualifiers.
            // Spark BindReferences resolves the actual ordinal by ExprId, not qualifier.
            require(reference && ordinal>=0 && reference->data_type().EqualsIncludingCollation(input[size_t(ordinal)]->data_type()) &&
                reference->metadata()==input[size_t(ordinal)]->metadata() &&
                c::same_type_annotations(reference->type_annotations(),input[size_t(ordinal)]->type_annotations()) &&
                (reference->nullable() || !input[size_t(ordinal)]->nullable()),
                "native Window ordering lost its actual input attribute occurrence");
            require(reference->data_type().EqualsIncludingCollation(order->child()->data_type()) &&
                c::same_type_annotations(reference->type_annotations(), order->child()->type_annotations()),
                "native Window equivalent order attribute changed its comparison type");
        }
    }
}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
void metadata(const e::window::WindowExec &node) {
    require(!node.window_expressions().empty(),"native Window requires actual window expressions");
    validate_native_basic_window_frames(node.window_expressions());
    require(node.child() && node.child()->output_partitioning()->num_partitions()>0 &&
        e::exchange::ValidateRequirements::validate_node(node),
        node.partition_spec().empty()?"native Window requires its actual complete Single input and ordering":
            "native Window requires its actual complete Hash input and ordering");
    const auto input=node.child()->output();
    std::vector<c::ExprId> ids;
    for (const auto &attribute : input) {
        require(attribute && std::find(ids.begin(),ids.end(),attribute->expr_id())==ids.end(),
            "native Window first profile requires distinct actual input identities");
        ids.push_back(attribute->expr_id());
    }
    const c::AttributeSeq attributes(input);
    for(const auto &key:node.partition_spec()) {
        const auto attribute=e::CurrentAccess::get().cast<const c::AttributeReference>(key);
        const auto ordinal=attribute?attributes.index_of(attribute->expr_id()):-1;
        // FinishAnalysis may remove the source qualifier while retaining the
        // bound partition reference. Match the actual ExprId ordinal, preserving
        // name/type/metadata/annotations and conservative input nullability.
        require(attribute && ordinal>=0 && (attribute->nullable() || !input[size_t(ordinal)]->nullable()) &&
            attribute->with_qualifier({})->with_nullability(input[size_t(ordinal)]->nullable())->fast_equals(
                *input[size_t(ordinal)]->with_qualifier({})),
            "native Window partition requires its exact direct input attribute");
    }
    direct_orders(node.order_spec(),input);
    // WindowExecBase carries the child's full ordering. A source SMJ can
    // attach equivalent input attributes; the native Order evaluates only
    // its primary key, without publishing a new EP ordering certificate.
    direct_orders(node.output_ordering(),input,true);
    for (const auto &named : node.window_expressions()) {
        const auto alias=e::CurrentAccess::get().cast<const c::Alias>(named);
        const auto expression=alias?e::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):e::PlanningBorrow<const c::WindowExpression>{};
        require(alias && expression && expression->resolved(),"native Window requires an actual resolved Window Alias");
        require(expression->window_spec()->partition_spec().size()==node.partition_spec().size() &&
            expression->window_spec()->order_spec().size()==node.order_spec().size(),
            "native Window expression specification differs from its actual operator");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(expression->window_spec()->partition_spec()[i]->fast_equals(*node.partition_spec()[i]),
                "native Window expression PARTITION differs from its actual operator");
        for (size_t i=0;i<node.order_spec().size();++i)
            require(expression->window_spec()->order_spec()[i]->fast_equals(*node.order_spec()[i]),
                "native Window expression ORDER differs from its actual operator");
        const auto frame=e::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
        const auto rank=e::CurrentAccess::get().cast<const c::RankingWindowFunction>(expression->window_function());
        const auto navigation=e::CurrentAccess::get().cast<const c::LeadLag>(expression->window_function());
        const auto nth=e::CurrentAccess::get().cast<const c::NthValue>(expression->window_function());
        const auto runtime=e::CurrentAccess::get().cast<const c::BoundValueWindow>(expression->window_function());
        const auto aggregate=e::CurrentAccess::get().cast<const c::AggregateExpression>(expression->window_function());
        const auto native=aggregate?e::CurrentAccess::get().cast<const c::NativeAggregateFunction>(aggregate->aggregate_function()):e::PlanningBorrow<const c::NativeAggregateFunction>{};
        require(frame && native_basic_window_frame_supported(*frame,!node.order_spec().empty()) &&
            ((rank && rank->binding_matches_input() && !node.order_spec().empty() && rank->accepts_frame(*frame)) ||
             (nth && nth->binding_matches_input() && !node.order_spec().empty()) ||
             (runtime && runtime->function_name()!="ntile" && runtime->check_input_data_types().is_success()) ||
             (navigation && navigation->binding_matches_input() && !node.order_spec().empty() && navigation->accepts_frame(*frame)) ||
             (aggregate && native && native->binding_matches_input() && aggregate->mode()==c::AggregateMode::Complete &&
                !aggregate->is_distinct())),
            "native Window requires a bound function and its complete actual frame");
        require(std::find(ids.begin(),ids.end(),alias->expr_id())==ids.end(),
            "native Window result identity shadows an actual input/result");
        ids.push_back(alias->expr_id());
    }
}
} // namespace native_rdd_compile_detail

d::unique_ptr<d::LogicalOperator> compile_native_window(d::Connection &connection,
        const e::window::WindowExec &node, d::unique_ptr<d::LogicalOperator> child, d::TableIndex index,
        std::optional<d::TableIndex> zero_input_projection,std::optional<d::TableIndex> value_input_projection) {
    require(!node.uses_global_ntile_phases(),"Global NTILE must compile through its complete GlobalRank phase graph");
    metadata(node);
    require(bool(child),"native Window requires its actual native child");
    child->ResolveOperatorTypes();
    const auto input=node.child()->output();
    require(child->types.size()==input.size(),"native Window child width differs");
    for (size_t i=0;i<input.size();++i)
        require(child->types[i].EqualsIncludingCollation(input[i]->data_type()),"native Window child type differs");
    const c::AttributeSeq attributes(input);
    const auto source_bindings=child->GetColumnBindings();
    const auto rebase=[&](d::unique_ptr<d::Expression> &bound,const d::vector<d::ColumnBinding> &bindings) {
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(bound,[&](auto &reference,auto &value) {
            require(reference.Index()<input.size() && reference.Index()<bindings.size(),"native Window operand escaped its actual input");
            value=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),bindings[reference.Index()]);
        });
    };
    std::vector<e::PlanningBorrow<const c::WindowExpression>> ready;
    d::vector<d::unique_ptr<d::Expression>> values;
    std::vector<std::optional<size_t>> value_slots;
    std::vector<std::vector<size_t>> aggregate_slots;
    for(size_t i=0;i<input.size();++i)values.push_back(d::make_uniq<d::BoundColumnRefExpression>(input[i]->data_type(),source_bindings[i]));
    CatalystExpressionCompiler input_compiler(connection,attributes);
    for(const auto &named:node.window_expressions()) {
        const auto alias=e::CurrentAccess::get().cast<const c::Alias>(named);
        const auto expression=e::CurrentAccess::get().cast<const c::WindowExpression>(completed_native_subqueries(alias->child()));
        ready.push_back(expression);
        const auto function=e::CurrentAccess::get().cast<const c::LeadLag>(expression->window_function());
        aggregate_slots.emplace_back();
        if(function) {
            value_slots.push_back(values.size());
            auto value=input_compiler.compile(function->input());rebase(value,source_bindings);values.push_back(std::move(value));
        } else {
            value_slots.push_back({});
            const auto aggregate=e::CurrentAccess::get().cast<const c::AggregateExpression>(expression->window_function());
            if(!aggregate || !native_tuple_count(*aggregate->aggregate_function()))continue;
            // Filtered tuple arguments stay in the window's guarded predicate.
            if (aggregate->filter()) continue;
            // Source Window input projection evaluates every argument
            // occurrence. The COUNTSTAR filter then reads these slots rather
            // than short-circuiting or repeating observable user expressions.
            for(const auto &argument:aggregate->aggregate_function()->children()) {
                aggregate_slots.back().push_back(values.size());
                auto value=input_compiler.compile(argument);rebase(value,source_bindings);values.push_back(std::move(value));
            }
        }
    }
    const bool private_values=values.size()!=input.size();
    if(private_values) {
        require(value_input_projection && zero_input_projection && *value_input_projection!=index &&
            *zero_input_projection!=index && *value_input_projection!=*zero_input_projection,"Window values require distinct owned native projection indexes");
        auto projected=d::make_uniq<d::LogicalProjection>(*value_input_projection,std::move(values));
        projected->children.push_back(std::move(child));projected->ResolveOperatorTypes();child=std::move(projected);
    }
    const auto child_bindings=child->GetColumnBindings();
    const auto child_width=child->types.size();
    auto window=d::make_uniq<d::LogicalWindow>(index);
    std::vector<size_t> results;
    std::vector<std::optional<size_t>> markers;
    for(size_t i=0;i<ready.size();++i) {
        const auto &expression=ready[i];
        const auto function=e::CurrentAccess::get().cast<const c::LeadLag>(expression->window_function());
        std::vector<d::unique_ptr<d::Expression>> prepared;
        for(const auto slot:aggregate_slots[i])
            prepared.push_back(d::make_uniq<d::BoundColumnRefExpression>(child->types.at(slot),child_bindings.at(slot)));
        d::unique_ptr<d::Expression> bound=compile_native_basic_window_expression(connection,*expression,attributes,
            prepared.empty()?nullptr:&prepared);
        if(function) {
            auto &kernel=bound->Cast<d::BoundWindowExpression>();
            kernel.GetChildrenMutable()[0]=d::make_uniq<d::BoundColumnRefExpression>(function->data_type(),child_bindings[*value_slots[i]]);
        }
        rebase(bound,child_bindings);results.push_back(window->expressions.size());window->expressions.push_back(std::move(bound));
        if(!function){markers.push_back({});continue;}
        auto marker=compile_native_lead_lag_kernel(connection,*expression,attributes,true);
        d::unique_ptr<d::Expression> present=d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true));
        if(function->ignore_nulls() && function->definition()->offset()!=0) {
            auto missing=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);
            missing->GetChildrenMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(function->data_type(),child_bindings[*value_slots[i]]));
            present=d::make_uniq<d::BoundCaseExpression>(std::move(missing),d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::BOOLEAN)),std::move(present));
        }
        marker->GetChildrenMutable()[0]=std::move(present);
        d::unique_ptr<d::Expression> root=std::move(marker);rebase(root,child_bindings);
        markers.push_back(window->expressions.size());window->expressions.push_back(std::move(root));
    }
    window->children.push_back(std::move(child));window->ResolveOperatorTypes();
    d::unique_ptr<d::LogicalOperator> body=std::move(window);
    if(private_values) {
        const auto bindings=body->GetColumnBindings();d::vector<d::unique_ptr<d::Expression>> output;
        for(size_t i=0;i<input.size();++i)output.push_back(d::make_uniq<d::BoundColumnRefExpression>(input[i]->data_type(),bindings[i]));
        for(size_t i=0;i<ready.size();++i) {
            d::unique_ptr<d::Expression> value=d::make_uniq<d::BoundColumnRefExpression>(ready[i]->data_type(),bindings[child_width+results[i]]);
            if(markers[i]) {
                const auto function=e::CurrentAccess::get().cast<const c::LeadLag>(ready[i]->window_function());
                auto present=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NOT_NULL,d::LogicalType::BOOLEAN);
                present->GetChildrenMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BOOLEAN,bindings[child_width+*markers[i]]));
                auto fallback=input_compiler.compile(function->default_value());rebase(fallback,bindings);
                value=d::make_uniq<d::BoundCaseExpression>(std::move(present),std::move(value),std::move(fallback));
            }
            output.push_back(std::move(value));
        }
        // The presence kernel distinguishes a NULL value in an existing row
        // from a missing row. Keep defaults behind CASE, outside Window's eager
        // argument evaluator. Input occurrences are each computed once above.
        // This also hides private tuple-Count argument columns.
        auto projected=d::make_uniq<d::LogicalProjection>(*zero_input_projection,std::move(output));
        projected->children.push_back(std::move(body));projected->ResolveOperatorTypes();body=std::move(projected);
    }
    if (input.empty() && !private_values) {
        require(zero_input_projection && *zero_input_projection!=index,
            "zero-column Window requires its owning public projection index");
        // Row-domain retention will add a private witness to the zero-field
        // child. Freeze the original public Window result slots beforehand:
        // LogicalWindow appends child columns, while this projection exposes
        // exactly its functions, preserving cardinality on empty input too.
        const auto result_bindings=body->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> expressions;
        for (size_t i=0;i<result_bindings.size();++i)
            expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(body->types.at(i),result_bindings[i]));
        auto projected=d::make_uniq<d::LogicalProjection>(*zero_input_projection,std::move(expressions));
        projected->children.push_back(std::move(body));
        projected->ResolveOperatorTypes();
        return projected;
    }
    // DuckDB's partitioned Window has NO_ORDER; global FIXED_ORDER is not an
    // independent proof of every stronger trailing child-order key Spark
    // WindowExecBase promises. Restore the complete declared order natively.
    const auto bindings=body->GetColumnBindings();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(node.output()));
    d::vector<d::BoundOrderByNode> orders;
    for (const auto &key : node.output_ordering()) {
        auto order=compiler.compile_order(*compiler.bind_order(key));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(order.expression,[&](auto &reference, auto &value) {
            require(reference.Index()<bindings.size(),"native Window output ordering slot is outside its actual layout");
            value=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),bindings[reference.Index()]);
        });
        orders.push_back(std::move(order));
    }
    if(orders.empty())return body; // A global complete window needs no artificial order.
    auto restored=d::make_uniq<d::LogicalOrder>(std::move(orders));
    restored->children.push_back(std::move(body));
    restored->ResolveOperatorTypes();
    return restored;
}

duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_window_group_limit(duckdb::Connection &connection,
        const execution::window::WindowGroupLimitExec &node, duckdb::unique_ptr<duckdb::LogicalOperator> child,
        duckdb::TableIndex window_index, duckdb::TableIndex projection_index) {
    namespace d = duckdb;
    namespace c = catalyst;
    auto access = execution::CurrentAccess::get();
    const auto function = access.cast<const c::RankingWindowFunction>(node.rank_like_function());
    require(function && function->binding_matches_input() &&
        (function->kind()==c::RankingWindowKind::RowNumber || function->kind()==c::RankingWindowKind::Rank ||
         function->kind()==c::RankingWindowKind::DenseRank) && node.limit()>0 && !node.order_spec().empty(),
        "WindowGroupLimit requires its bound ranking, positive limit and ordering");
    require(bool(child) && window_index != projection_index, "WindowGroupLimit requires distinct native indexes and input");
    const auto input = node.child()->output();
    child->ResolveOperatorTypes();
    require(child->types.size() == input.size(), "WindowGroupLimit native input width differs");
    for (size_t i = 0; i < input.size(); ++i)
        require(child->types[i].EqualsIncludingCollation(input[i]->data_type()), "WindowGroupLimit native input type differs");
    for(const auto &key:node.partition_spec())
        require(bool(access.cast<const c::AttributeReference>(key)),"WindowGroupLimit requires direct partition keys");
    for (const auto &order : node.order_spec())
        require(bool(access.cast<const c::AttributeReference>(order->child())), "WindowGroupLimit first domain requires direct order keys");
    auto frame = c::NodeFactory<c::SpecifiedWindowFrame>::make(access, c::RowFrame,
        c::NodeFactory<c::UnboundedPreceding>::make(access), c::NodeFactory<c::CurrentRow>::make(access));
    auto spec = c::NodeFactory<c::WindowSpecDefinition>::make(access, node.partition_spec(), node.order_spec(), frame);
    auto expression = c::NodeFactory<c::WindowExpression>::make(access, bind_native_ranking_window(connection, function), spec);
    d::unique_ptr<d::Expression> rank = compile_native_ranking_window_expression(connection, *expression, c::AttributeSeq(input));
    const auto bindings = child->GetColumnBindings();
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(rank, [&](auto &reference, auto &value) {
        require(reference.Index() < bindings.size(), "WindowGroupLimit rank escaped its input slots");
        value = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), bindings[reference.Index()]);
    });
    auto window = d::make_uniq<d::LogicalWindow>(window_index);
    window->expressions.push_back(std::move(rank));window->children.push_back(std::move(child));window->ResolveOperatorTypes();
    const auto outputs = window->GetColumnBindings();
    auto predicate = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHANOREQUALTO,
        d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, outputs.at(input.size())),
        d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(node.limit())));
    auto filter = d::make_uniq<d::LogicalFilter>(std::move(predicate));filter->children.push_back(std::move(window));
    d::vector<d::unique_ptr<d::Expression>> columns;
    for (size_t i = 0; i < input.size(); ++i)
        columns.push_back(d::make_uniq<d::BoundColumnRefExpression>(input[i]->data_type(), outputs[i]));
    auto projection = d::make_uniq<d::LogicalProjection>(projection_index, std::move(columns));
    projection->children.push_back(std::move(filter));projection->ResolveOperatorTypes();
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(input));
    const auto projected = projection->GetColumnBindings();
    d::vector<d::BoundOrderByNode> orders;
    // Publish the exact grouping/rank prefix, then retain any stronger child
    // suffix (including equivalent SMJ keys) in its original order.
    auto output_ordering=node.required_child_ordering().at(0);
    const auto inherited=node.output_ordering();
    output_ordering.insert(output_ordering.end(),inherited.begin(),inherited.end());
    for (const auto &key : output_ordering) {
        require(bool(access.cast<const c::AttributeReference>(key->child())),
            "WindowGroupLimit ordered candidate requires direct output order keys");
        auto order = compiler.compile_order(*compiler.bind_order(key));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(order.expression, [&](auto &reference, auto &value) {
            require(reference.Index() < projected.size(), "WindowGroupLimit ordering escaped its output slots");
            value = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), projected[reference.Index()]);
        });
        orders.push_back(std::move(order));
    }
    require(!orders.empty(), "WindowGroupLimit requires its declared input ordering");
    auto ordered = d::make_uniq<d::LogicalOrder>(std::move(orders));ordered->children.push_back(std::move(projection));
    ordered->ResolveOperatorTypes();return std::move(ordered);
}

} // namespace lemo
