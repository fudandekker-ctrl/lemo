#include "lemo/spark_task/completed_subquery.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/common/native_engine_identity.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <functional>
namespace lemo {
namespace {
namespace c = catalyst; namespace d = duckdb;
void require(bool condition,const char *message) { if (!condition) throw std::invalid_argument(message); }
bool merging(c::AggregateMode mode) { return mode==c::AggregateMode::Final || mode==c::AggregateMode::PartialMerge; }
bool intermediate(c::AggregateMode mode) { return mode==c::AggregateMode::Partial || mode==c::AggregateMode::PartialMerge; }
bool prepared_group_key(d::Connection &connection,c::Expression::Ptr expression,const execution::SparkPlan::Ptr &child) {
    while(auto alias=c::CurrentAccess::get().cast<const c::Alias>(expression))expression=alias->child();
    if(const auto apply=c::CurrentAccess::get().cast<const c::ApplyFunctionExpression>(expression)) {
        if (!is_native_grouping_callable(*apply->function())) return false;
        (void)restore_native_scalar_function(connection,*apply->function());
        return true;
    }
    const auto attribute=c::CurrentAccess::get().cast<const c::Attribute>(expression);
    if(!attribute || !child)return false;
    const auto output=child->output();
    if (std::none_of(output.begin(),output.end(),[&](const auto &column) {
            return column->fast_equals(*attribute);
        })) return false;
    const auto from_groups=[&](const auto &aggregate){
        for(const auto &group:aggregate.grouping_expressions())
            if(group->to_attribute()->fast_equals(*attribute))return prepared_group_key(connection,group,aggregate.child());
        return false;
    };
    if(const auto hash=c::CurrentAccess::get().cast<const execution::aggregate::HashAggregateExec>(child))return from_groups(*hash);
    if(const auto sort=c::CurrentAccess::get().cast<const execution::aggregate::SortAggregateExec>(child))return from_groups(*sort);
    if(const auto project=::lemo::native_project_view(child)){
        for(const auto &result:project->project_list())
            if(result->to_attribute()->fast_equals(*attribute))return prepared_group_key(connection,result,project->child());
        return false;
    }
    if(const auto expand=c::CurrentAccess::get().cast<const execution::ExpandExec>(child)){
        const auto output=expand->output();
        for(size_t i=0;i<output.size();++i)if(output[i]->expr_id()==attribute->expr_id()){
            if(expand->projections().empty())return false;
            for(const auto &projection:expand->projections()){
                const auto literal=c::CurrentAccess::get().cast<const c::Literal>(projection[i]);
                if(literal && literal->value().IsNull())continue;
                if(!prepared_group_key(connection,projection[i],expand->child()))return false;
            }
            return true;
        }
        return false;
    }
    // Identity-preserving unary transport (Filter, Sort, Exchange) can carry
    // a prepared key. Names and equal physical types alone are insufficient.
    if((c::CurrentAccess::get().cast<const execution::FilterExec>(child) || c::CurrentAccess::get().cast<const execution::SortExec>(child) ||
        c::CurrentAccess::get().cast<const execution::exchange::Exchange>(child)) && child->children().size()==1){
        for(const auto &input:child->children()[0]->output())
            if(input->expr_id()==attribute->expr_id())return prepared_group_key(connection,expression,child->children()[0]);
    }
    return false;
}
d::unique_ptr<d::Expression> rebase(d::unique_ptr<d::Expression> expression,const d::vector<d::ColumnBinding> &bindings) {
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &reference,auto &node) {
        require(reference.Index()<bindings.size(),"Native aggregate expression slot is outside its input layout");
        node=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),bindings[reference.Index()]);
    });
    return expression;
}
}
bool native_prepared_group_key(d::Connection &connection,c::Expression::Ptr expression,
        const execution::SparkPlan::Ptr &child) {
    return prepared_group_key(connection,std::move(expression),child);
}
std::optional<uint32_t> native_grouping_representative_key(d::Connection &connection,
        const execution::aggregate::AggregateExecRequest &request,size_t index) {
    auto access=c::CurrentAccess::get();
    if (index>=request.aggregate_expressions.size() || request.grouping_expressions.empty()) return {};
    const auto call=request.aggregate_expressions[index];
    if (!call || call->mode()!=c::AggregateMode::Partial || call->is_distinct() || call->filter() ||
        native_first_ignore_nulls(connection,*call->aggregate_function())!=std::optional<bool>(false) ||
        call->aggregate_function()->children().size()!=1) return {};
    const auto argument=call->aggregate_function()->children()[0];
    // Follow only real identity/projection occurrences. An unrelated First,
    // equal physical type, display name or gid singleton is not a certificate.
    std::function<c::Expression::Ptr(c::Expression::Ptr,execution::SparkPlan::Ptr)> source;
    source=[&](c::Expression::Ptr expression,execution::SparkPlan::Ptr child)->c::Expression::Ptr {
        while (const auto alias=access.cast<const c::Alias>(expression)) expression=alias->child();
        if (const auto key = access.cast<const c::CollationKey>(expression)) {
            if (!native_dialect_transforms_key(*connection.context, key->child()->data_type(), ComparisonKeyUse::Hash)) return {};
            (void)restore_native_collation_key(connection, *key);
            return key->child();
        }
        if (const auto apply=access.cast<const c::ApplyFunctionExpression>(expression)) {
            if (!is_native_grouping_callable(*apply->function()) || apply->children().size()!=1) return {};
            (void)restore_native_scalar_function(connection,*apply->function());
            return apply->children()[0];
        }
        const auto attribute=access.cast<const c::Attribute>(expression);
        if (!attribute || !child) return {};
        if (const auto project=native_project_view(child)) {
            for (const auto &result:project->project_list())
                if (result->to_attribute()->fast_equals(*attribute)) return source(result,project->child());
        }
        return {};
    };
    for (size_t i=0;i<request.grouping_expressions.size();++i) {
        const auto original=source(request.grouping_expressions[i],request.child);
        if (original && original->semantic_equals(*argument)) return uint32_t(i);
    }
    return {};
}
bool native_grouping_representative_first(d::Connection &connection,
        const execution::aggregate::AggregateExecRequest &request,size_t index) {
    return native_grouping_representative_key(connection,request,index).has_value();
}
bool native_mixed_multi_count_distinct_phase(d::Connection &connection,
        const execution::aggregate::AggregateExecRequest &request) {
    auto access = c::CurrentAccess::get();
    using Hash = execution::aggregate::HashAggregateExec;
    const auto unwrap = [&](execution::SparkPlan::Ptr child) {
        if (const auto exchange = access.cast<const execution::exchange::Exchange>(child)) return exchange->children()[0];
        return child;
    };
    const auto groups = request.grouping_expressions.size();
    if (request.aggregate_expressions.size() < 3 || !request.aggregate_expressions[0] || !request.child) return false;
    const auto mode = request.aggregate_expressions[0]->mode();
    if (mode == c::AggregateMode::Final) {
        const auto partial = access.cast<const Hash>(unwrap(request.child));
        if (!partial || !native_mixed_multi_count_distinct_phase(connection,
                {partial->required_child_distribution_expressions(),partial->is_streaming(),partial->num_shuffle_partitions(),
                 partial->grouping_expressions(),partial->aggregate_expressions(),partial->aggregate_attributes(),
                 partial->initial_input_buffer_offset(),partial->result_expressions(),partial->child()})) return false;
        if (partial->grouping_expressions().size() != groups || partial->aggregate_expressions().size() != request.aggregate_expressions.size()) return false;
        for (size_t i = 0; i < groups; ++i)
            if (!request.grouping_expressions[i]->fast_equals(*partial->grouping_expressions()[i])) return false;
        for (size_t i = 0; i < request.aggregate_expressions.size(); ++i)
            if (!request.aggregate_expressions[i] || request.aggregate_expressions[i]->mode() != mode ||
                    request.aggregate_expressions[i]->is_distinct() || request.aggregate_expressions[i]->filter() ||
                    !request.aggregate_expressions[i]->aggregate_function()->fast_equals(*partial->aggregate_expressions()[i]->aggregate_function())) return false;
        return true;
    }
    const auto distincts = std::count_if(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),[](const auto &call) {
        return call && native_count_role(*call->aggregate_function()) == NativeCountRole::Arguments;
    });
    const size_t key_width = groups + size_t(distincts) + 1;
    if (mode != c::AggregateMode::Partial ||
            !native_mixed_multi_count_distinct_filters(connection,request.aggregate_expressions,request.child->output(),groups)) return false;
    if (request.child->output().size() <= key_width) return false;
    for (size_t i = 0; i < groups; ++i)
        if (!request.grouping_expressions[i]->fast_equals(*request.child->output()[i])) return false;
    if (const auto later = access.cast<const execution::PlanLater>(request.child)) {
        const auto inner = access.cast<const c::Aggregate>(later->plan());
        return inner && inner->grouping_expressions().size() == key_width && native_mixed_multi_count_distinct_inner(*inner);
    }
    const auto global = access.cast<const Hash>(request.child);
    const auto local = global ? access.cast<const Hash>(unwrap(global->child())) : execution::PlanningBorrow<const Hash>{};
    const auto expand = local ? access.cast<const execution::ExpandExec>(local->child()) : execution::PlanningBorrow<const execution::ExpandExec>{};
    const auto keys = expand ? native_mixed_multi_count_distinct_keys(expand->projections(),expand->output(),expand->child()->output()) : std::optional<size_t>{};
    if (!keys || *keys != key_width) return false;
    for (const auto &phase : {local,global}) {
        if (phase->grouping_expressions().size() != key_width || phase->aggregate_expressions().empty() ||
                phase->output().size() != key_width + phase->aggregate_expressions().size()) return false;
        for (size_t i = 0; i < key_width; ++i)
            if (!phase->grouping_expressions()[i]->fast_equals(*expand->output()[i]) ||
                    !phase->output()[i]->fast_equals(*expand->output()[i])) return false;
        for (const auto &call : phase->aggregate_expressions())
            if (!call || call->mode() != (phase == local ? c::AggregateMode::Partial : c::AggregateMode::Final) ||
                    !native_mixed_multi_count_distinct_regular(*call,expand->projections(),expand->output(),expand->child()->output())) return false;
    }
    if (local->aggregate_expressions().size() != global->aggregate_expressions().size()) return false;
    for (size_t i = 0; i < local->aggregate_expressions().size(); ++i)
        if (!local->aggregate_expressions()[i]->aggregate_function()->fast_equals(*global->aggregate_expressions()[i]->aggregate_function())) return false;
    return global->required_child_distribution_expressions() && global->required_child_distribution_expressions()->size() == key_width;
}
execution::aggregate::HashAggregateSupport qualify_native_hash_aggregate(d::Connection &connection,
    const execution::aggregate::AggregateExecRequest &request) {
    execution::aggregate::HashAggregateSupport support;
    require(!request.is_streaming,"Native hash aggregate qualification supports batch plans only");
    for(const auto &group:request.grouping_expressions){
        require(group && group->resolved(),"Native hash aggregate requires resolved grouping expressions");
        require(native_grouping_type_supported(connection,group->data_type()),"Native hash aggregate grouping type is unsupported");
        require(native_direct_hash_key(connection, group->data_type()) || prepared_group_key(connection, group, request.child),
            "Native hash aggregate collation requires prepared grouping keys and representative outputs");
        support.grouping_types.emplace_back(group->data_type(),group->type_annotations());
    }
    for(const auto &aggregate:request.aggregate_expressions){
        require(bool(aggregate),"Native hash aggregate requires aggregate expressions");
        const auto function=c::CurrentAccess::get().cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
        require(bool(function),"Native hash aggregate requires a frozen native function definition");
        auto bound=restore_native_aggregate_function(connection,*function);
        require(native_aggregate_properties(*bound).has_combine,"Native hash aggregate requires combinable native state");
        for(const auto &buffer:function->agg_buffer_attributes()){
            require(buffer->data_type().IsAggregateState(),"Native hash aggregate requires opaque native buffer state");
            support.buffer_types.emplace_back(buffer->data_type(),buffer->type_annotations());
        }
    }
    support.binding_environment = capture_native_binding_environment(connection);
    support.engine_build=native_engine_build_id;support.dialect=native_expression_dialect(connection);support.supported=true;return support;
}
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_aggregate_phase(d::Connection &connection,
    const execution::aggregate::AggregateExecRequest &request,d::unique_ptr<d::LogicalOperator> input,
    NativeAggregateIndexes indexes,NativeAggregateDistinctInput distinct_input) {
    require(bool(input) && bool(request.child),"Native aggregate phase requires an input subtree and planned child");
    require(!request.is_streaming,"Native aggregate phase supports batch plans only");
    require(request.initial_input_buffer_offset>=0,"Native aggregate input buffer offset is negative");
    require(indexes.groups!=indexes.aggregates && indexes.groups!=indexes.evaluated && indexes.groups!=indexes.results &&
        indexes.aggregates!=indexes.evaluated && indexes.aggregates!=indexes.results && indexes.evaluated!=indexes.results,
        "Native aggregate table indexes must be distinct");
    bool partial=false,final=false;
    c::LogicalPlan::Attributes merge_inputs;
    for (const auto &aggregate:request.aggregate_expressions) {
        require(bool(aggregate),"Native aggregate phase has a null aggregate");
        partial |= intermediate(aggregate->mode()); final |= !intermediate(aggregate->mode());
        require(!aggregate->is_distinct() || distinct_input==NativeAggregateDistinctInput::PreparedByPlanner,
            "Native aggregate DISTINCT requires planner-prepared input domains");
        if (merging(aggregate->mode())) {
            require(!aggregate->filter(),"Native merge phase must remove the original aggregate FILTER");
            const auto fields=aggregate->aggregate_function()->input_agg_buffer_attributes();
            merge_inputs.insert(merge_inputs.end(),fields.begin(),fields.end());
        }
    }
    require(!(partial && final),"Native aggregate phase cannot mix Partial/PartialMerge with Final/Complete");
    auto attributes=request.child->output();
    input->ResolveOperatorTypes();
    require(input->types.size()==attributes.size(),"Native aggregate input width differs from planned child");
    for (size_t i=0;i<attributes.size();++i)
        require(input->types[i].EqualsIncludingCollation(attributes[i]->data_type()),"Native aggregate input type differs from planned child");
    require(merge_inputs.size()<=attributes.size(),"Native aggregate input buffer schema exceeds child width");
    attributes.resize(attributes.size()-merge_inputs.size());
    attributes.insert(attributes.end(),merge_inputs.begin(),merge_inputs.end());
    const auto bindings=input->GetColumnBindings();
    require(bindings.size()==attributes.size(),"Native aggregate input bindings differ from planned child width");
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attributes));
    d::vector<d::unique_ptr<d::Expression>> calls;
    // Only the private NDV maintenance projection requests DuckDB's exported sketch.
    const auto exports_registers = [](const auto &function) {
        return function->definition()->name() == "approx_count_distinct" &&
               function->data_type() == d::LogicalType::VARCHAR;
    };
    size_t state_offset=static_cast<size_t>(request.initial_input_buffer_offset);
    for (const auto &aggregate:request.aggregate_expressions) {
        auto function=c::CurrentAccess::get().cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
        require(bool(function),"Native aggregate phase requires a bound native function definition");
        auto restored=restore_native_aggregate_function(connection,*function,
            (intermediate(aggregate->mode()) || exports_registers(function)) && !merging(aggregate->mode()));
        if (merging(aggregate->mode())) {
            require(state_offset<input->types.size() && input->types[state_offset].EqualsIncludingCollation(function->definition()->state_type()),
                "Native aggregate input state identity or buffer offset differs from its definition");
            d::vector<d::unique_ptr<d::Expression>> states;
            states.push_back(d::make_uniq<d::BoundColumnRefExpression>(input->types[state_offset],bindings[state_offset]));
            auto combine=bind_native_aggregate(connection,"main","combine_aggr",std::move(states));
            require(combine->GetReturnType().EqualsIncludingCollation(function->definition()->state_type()),
                "Native combine changed aggregate state identity");
            calls.push_back(std::move(combine)); ++state_offset;
        } else {
            d::unique_ptr<d::Expression> call=std::move(restored);
            std::vector<d::unique_ptr<d::Expression>> arguments;
            for (const auto &child:function->children()) arguments.push_back(compiler.compile(completed_native_subqueries(child)));
            d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(call,[&](auto &reference,auto &node) {
                require(reference.Index()<arguments.size() && reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()),
                    "Native aggregate function slot/type differs from compiled argument");
                node=arguments[reference.Index()]->Copy();
            });
            if (aggregate->filter()) {
                auto condition = compiler.compile(completed_native_subqueries(*aggregate->filter()));
                auto &intrinsic = call->Cast<d::BoundAggregateExpression>().GetFilterMutable();
                if (intrinsic) intrinsic = d::make_uniq<d::BoundConjunctionExpression>(
                    d::ExpressionType::CONJUNCTION_AND,std::move(condition),std::move(intrinsic));
                else intrinsic = std::move(condition);
            }
            calls.push_back(rebase(std::move(call),bindings));
        }
    }
    auto grouped=d::make_uniq<d::LogicalAggregate>(indexes.groups,indexes.aggregates,std::move(calls));
    c::LogicalPlan::Attributes grouping;
    for (const auto &group:request.grouping_expressions) {
        grouped->groups.push_back(rebase(compiler.compile(group),bindings)); grouping.push_back(group->to_attribute());
    }
    grouped->children.push_back(std::move(input));
    d::unique_ptr<d::LogicalOperator> root=std::move(grouped);
    root->ResolveOperatorTypes();
    if (!partial) {
        require(request.aggregate_attributes.size()==request.aggregate_expressions.size(),"Native final aggregate attribute count differs from function count");
        const auto output_bindings=root->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> values;
        for (size_t i=0;i<grouping.size();++i)
            values.push_back(d::make_uniq<d::BoundColumnRefExpression>(root->types[i],output_bindings[i]));
        for (size_t i=0;i<request.aggregate_expressions.size();++i) {
            const auto position=grouping.size()+i;
            d::unique_ptr<d::Expression> value=d::make_uniq<d::BoundColumnRefExpression>(root->types[position],output_bindings[position]);
            auto function=c::CurrentAccess::get().cast<const c::NativeAggregateFunction>(
                request.aggregate_expressions[i]->aggregate_function());
            if (exports_registers(function)) {
                const auto sketch = d::LogicalType::STRUCT({
                    {"precision", d::LogicalType::UTINYINT},
                    {"registers", d::LogicalType::LIST(d::LogicalType::UTINYINT)}});
                value=d::BoundCastExpression::AddCastToType(*connection.context, std::move(value), sketch);
                // Only the final maintenance result needs a supported scalar carrier.
                value=d::BoundCastExpression::AddCastToType(*connection.context, std::move(value), d::LogicalType::VARCHAR);
            } else if (request.aggregate_expressions[i]->mode()==c::AggregateMode::Final) {
                d::vector<d::unique_ptr<d::Expression>> state; state.push_back(std::move(value));
                value=bind_native_scalar(connection,"main","finalize",std::move(state));
            }
            require(value->GetReturnType().EqualsIncludingCollation(request.aggregate_attributes[i]->data_type()),"Native aggregate result type differs from planned aggregate attribute");
            values.push_back(std::move(value));
        }
        auto evaluated=d::make_uniq<d::LogicalProjection>(indexes.evaluated,std::move(values));
        evaluated->children.push_back(std::move(root)); root=std::move(evaluated);
        auto result_attributes=grouping;
        result_attributes.insert(result_attributes.end(),request.aggregate_attributes.begin(),request.aggregate_attributes.end());
        CatalystExpressionCompiler result_compiler(connection,c::AttributeSeq(result_attributes));
        d::vector<d::unique_ptr<d::Expression>> expressions;
        const auto result_bindings=root->GetColumnBindings();
        for (const auto &result:request.result_expressions)
            expressions.push_back(rebase(result_compiler.compile(completed_native_subqueries(result)),result_bindings));
        auto results=d::make_uniq<d::LogicalProjection>(indexes.results,std::move(expressions));
        results->children.push_back(std::move(root)); root=std::move(results);
    }
    root->ResolveOperatorTypes();
    require(root->types.size()==request.result_expressions.size(),"Native aggregate phase output width differs from planned results");
    for (size_t i=0;i<root->types.size();++i)
        require(root->types[i].EqualsIncludingCollation(request.result_expressions[i]->data_type()),"Native aggregate phase output type differs from planned results");
    return root;
}
} // namespace lemo
