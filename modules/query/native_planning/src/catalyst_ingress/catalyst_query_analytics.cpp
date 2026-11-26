#include "catalyst_query_builder.hpp"
#include <duckdb/main/connection.hpp>
#include <unordered_set>
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/common/integer_series.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/analysis/resolve_references_in_sort.hpp"
#include <map>
#include <limits>
#include <set>

namespace lemo::catalyst_ingress_detail {

c::LogicalPlan::Ptr Builder::window(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
    auto access = execution::CurrentAccess::get();
    const auto input=child->output();
    CatalystExpressionCompiler compiler(connection_,c::AttributeSeq(input));
    c::Expression::Children common_partitions;
    c::SortOrder::Ordering common_order;
    c::Window::WindowExpressions outputs;
    for (const auto &call:block.windows) {
        require(call.arguments.empty() && !call.filter && !call.order.empty(),
            "Catalyst ingress Window requires zero-argument ranking with ORDER");
        require((call.frame_unit==NativeWindowFrameUnit::Rows || call.frame_unit==NativeWindowFrameUnit::Range) &&
            call.start==NativeWindowBoundary::UnboundedPreceding && call.end==NativeWindowBoundary::CurrentRow &&
            call.exclusion==NativeWindowExclusion::NoOthers && !call.start_offset && !call.end_offset &&
            !call.start_expression && !call.end_expression && !call.start_calendar && !call.end_calendar,
            "Catalyst ingress Window requires canonical unbounded-preceding/current-row frame without offsets or exclusion");
        // Owned PG references resolve by source occurrence/column ID to
        // the actual immediate child attributes. Preserve complete tuple
        // order and repetitions; display labels never select a key.
        c::Expression::Children partitions;
        for (const auto &key:call.partitions) {
            require(key && key->kind==ExpressionKind::Column && key->children.empty(),
                "Catalyst ingress Window PARTITION BY requires an actual direct input attribute");
            auto attribute=access.cast<const c::AttributeReference>(scalar(key,input));
            require(bool(attribute),"Catalyst ingress Window PARTITION BY has no actual input attribute");
            partitions.push_back(std::move(attribute));
        }
        if(outputs.empty())common_partitions=partitions;
        require(common_partitions.size()==partitions.size(),
            "Catalyst ingress Window requires one common PARTITION BY specification");
        for(size_t i=0;i<partitions.size();++i)
            require(common_partitions[i]->fast_equals(*partitions[i]),
                "Catalyst ingress Window requires one common PARTITION BY specification");
        c::SortOrder::Ordering orders;
        c::Expression::Children internal_order;
        for (const auto &key:call.order) {
            require(key.expression && key.expression->kind==ExpressionKind::Column && key.expression->children.empty(),
                "Catalyst ingress Window ORDER requires an actual direct input attribute");
            auto attribute=access.cast<const c::AttributeReference>(scalar(key.expression,input));
            require(bool(attribute),"Catalyst ingress Window ORDER has no actual input attribute");
            orders.push_back(compiler.bind_order(c::NodeFactory<c::SortOrder>::make(access, attribute,
                key.descending?c::SortDirection::descending():c::SortDirection::ascending(),
                key.nulls_first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last())));
            internal_order.push_back(attribute);
        }
        if (outputs.empty()) common_order=orders;
        require(common_order.size()==orders.size(),"Catalyst ingress Window requires one common ORDER specification");
        for (size_t i=0;i<orders.size();++i)
            require(common_order[i]->fast_equals(*orders[i]),"Catalyst ingress Window requires one common ORDER specification");
        execution::PlanningBorrow<const c::RankingWindowFunction> raw;
        if (call.function=="row_number") raw=c::NodeFactory<c::RowNumber>::make(access);
        else if (call.function=="rank") raw=c::NodeFactory<c::Rank>::make(access, internal_order);
        else if (call.function=="dense_rank") raw=c::NodeFactory<c::DenseRank>::make(access, internal_order);
        else throw std::invalid_argument("Catalyst ingress Window requires a canonical native ranking instruction");
        auto function=bind_native_ranking_window(connection_,raw);
        require(function->data_type()==d::LogicalType::BIGINT &&
            function->data_type().EqualsIncludingCollation(decode_duckdb_type(call.type)),
            "Catalyst ingress Window result type disagrees with PG descriptor");
        // PG 17.4 ranking prosupport functions normalize this equivalent
        // ROWS/RANGE subset to ROWS UP/CURRENT ROW. Construct the complete
        // native-bound expression before the application's Before proof;
        // the ordinary Analyzer still owns analysis of the returned LP.
        auto frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access, c::RowFrame,
            c::NodeFactory<c::UnboundedPreceding>::make(access),c::NodeFactory<c::CurrentRow>::make(access));
        auto spec=c::NodeFactory<c::WindowSpecDefinition>::make(access, partitions,orders,frame);
        auto expression=c::NodeFactory<c::WindowExpression>::make(access, function,spec);
        auto alias=c::NodeFactory<c::Alias>::make(access, expression,"__native_window_"+std::to_string(window_slots_.size()+1));
        window_slots_.push_back(alias->to_attribute());outputs.push_back(std::move(alias));
    }
    // Keep the complete actual child (including hidden ORDER columns).
    // Only the final public Project may drop or rename these positions.
    return c::NodeFactory<c::Window>::make(access, std::move(outputs),std::move(common_partitions),std::move(common_order),child);
}

c::LogicalPlan::Ptr Builder::aggregate(const NativeQueryBlock &block,const c::LogicalPlan::Ptr &child) {
    auto access = execution::CurrentAccess::get();
    const auto input=child->output();
    c::LogicalPlan::Expressions groups;
    c::Aggregate::AggregateList outputs;
    for (const auto &group:block.groups) {
        auto expression=scalar(group,input);
        require(expression->deterministic(),"Catalyst ingress grouping expression must be deterministic");
        groups.push_back(expression);
        auto named=access.cast<const c::NamedExpression>(expression);
        if (!named) {
            const auto previous=std::find_if(group_outputs_.begin(),group_outputs_.end(),[&](const auto &entry) {
                return same_group_descriptor(group,entry.first);
            });
            if (previous!=group_outputs_.end()) continue;
            named=c::NodeFactory<c::Alias>::make(access,expression,
                "__native_group_"+std::to_string(group_outputs_.size()+1));
            group_outputs_.emplace_back(group,named->to_attribute());
        }
        // Keep the actual grouping expressions for the source rule to pull
        // out below Aggregate. Public consumers reference only its outputs;
        // raw fields inside a compound grouping key remain out of scope.
        if (std::none_of(outputs.begin(),outputs.end(),[&](const auto &output) {
                return output->expr_id()==named->expr_id();
            })) outputs.push_back(named);
    }
    // PG owns OID/namespace admission. This adapter accepts its canonical
    // aggregate instructions and keeps the full bound argument tuple and
    // FILTER until the Spark rewrite/strategy lowers them.
    static const std::set<std::string> functions{
        "count", "count_star", "sum", "min", "max", "avg", "stddev_samp", "stddev_pop",
        "var_samp", "var_pop", "bool_and", "bool_or", "covar_pop", "covar_samp", "corr",
        "regr_count", "regr_slope", "regr_intercept", "regr_r2", "regr_avgx", "regr_avgy",
        "regr_sxx", "regr_syy", "regr_sxy"};
    for (const auto &call : block.aggregates) {
        require(functions.count(call.function), "Catalyst ingress requires a canonical native aggregate instruction");
        c::Expression::Children arguments;
        for (const auto &argument : call.arguments) arguments.push_back(scalar(argument,input));
        const auto function = bind_native_catalyst_aggregate(connection_,call.function,std::move(arguments));
        // PG supplies the admitted call and its arguments. DuckDB owns
        // the bound result type used by our Aggregate and every slot
        // consumer; the provisional PG return descriptor is not a cast.
        std::optional<c::Expression::Ptr> filter;
        if (call.filter) {
            filter = scalar(call.filter,input);
            require((*filter)->data_type() == d::LogicalType::BOOLEAN,
                "Catalyst ingress aggregate FILTER must be BOOLEAN");
        }
        auto expression = c::NodeFactory<c::AggregateExpression>::make(access,function,c::AggregateMode::Complete,
            call.distinct,std::move(filter));
        auto alias = c::NodeFactory<c::Alias>::make(access,expression,
            "__native_aggregate_"+std::to_string(aggregate_slots_.size()+1));
        aggregate_slots_.push_back(alias->to_attribute());
        outputs.push_back(std::move(alias));
    }
    for (const auto &projection : block.projections) {
        const auto &marker = projection.expression;
        if (!marker || marker->kind != ExpressionKind::Scalar || marker->name != "__cspark_native_grouping") continue;
        require(block.grouping_sets == std::vector<std::vector<uint32_t>>{{0},{}} && groups.size() == 1 &&
            marker->children.size() == 1 && marker->children[0] && marker->children[0]->kind == ExpressionKind::Column &&
            !marker->nullable && !marker->relation_id && !marker->column_id && marker->qualifier.empty() && !marker->integer &&
            marker->type == DataType{TypeKind::Integer},
            "Catalyst ingress GROUPING requires a single grouping column and PG INTEGER output");
        const auto argument = scalar(marker->children[0],input);
        require(argument->semantic_equals(*groups[0]), "Catalyst ingress GROUPING argument is not its grouping key");
        if (!grouping_slot_) {
            const auto flag = c::NodeFactory<c::Alias>::make(access,c::NodeFactory<c::Grouping>::make(access,groups[0]),"__native_grouping_flag");
            grouping_slot_ = flag->to_attribute();outputs.push_back(flag);
        }
    }
    if (!block.grouping_sets.empty()) {
        const auto grouping = c::NodeFactory<c::GroupingSets>::make(access,c::BaseGroupingSets::Groups{{groups[0]}, {}});
        groups = {grouping};
    }
    return c::NodeFactory<c::Aggregate>::make(access, std::move(groups),std::move(outputs),child);
}

bool Builder::same_group_descriptor(const Expression &left,const Expression &right) {
    consume_entries(1);
    if (!left || !right) return left==right;
    if (left->kind!=right->kind || !(left->type==right->type) || left->nullable!=right->nullable ||
            left->relation_id!=right->relation_id || left->column_id!=right->column_id ||
            left->qualifier!=right->qualifier || left->name!=right->name || left->integer!=right->integer ||
            left->children.size()!=right->children.size()) return false;
    for (size_t i=0;i<left->children.size();++i)
        if (!same_group_descriptor(left->children[i],right->children[i])) return false;
    return true;
}

} // namespace lemo::catalyst_ingress_detail
