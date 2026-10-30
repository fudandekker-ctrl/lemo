#include "partial.hpp"
#include "cspark/native_planning/state.hpp"
#include "cspark/native_planning/task.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/scalar/generic_common.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
namespace d=duckdb;
bool eligible(const d::LogicalAggregate &aggregate) {
    if(aggregate.expressions.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size()>1)return false;
    if(!aggregate.grouping_sets.empty() && aggregate.grouping_sets[0].size()!=aggregate.groups.size())return false;
    for(const auto &expression:aggregate.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_AGGREGATE)return false;
        const auto &call=expression->Cast<d::BoundAggregateExpression>();
        const auto &function=call.Function();const auto name=function.GetName().GetIdentifierName();
        if(name!="count" && name!="count_star" && name!="sum" && name!="min" && name!="max" && name!="avg")return false;
        if(call.IsDistinct() || call.GetFilter() || call.GetOrderBys() || call.StateExportMode()!=d::AggregateStateExportMode::NONE ||
            !function.HasGetStateTypeCallback() || !function.HasStateCombineCallback())return false;
        if(name=="sum" || name=="avg") {
            if(call.GetChildren().size()!=1 || !call.GetChildren()[0]->GetReturnType().IsNumeric())return false;
        }
        if(name=="min" || name=="max") {
            const auto &type=call.GetReturnType();const auto id=type.id();
            const bool fixed=type.IsNumeric() || id==d::LogicalTypeId::BOOLEAN || id==d::LogicalTypeId::DATE ||
                id==d::LogicalTypeId::TIME || id==d::LogicalTypeId::TIMESTAMP || id==d::LogicalTypeId::TIMESTAMP_TZ || id==d::LogicalTypeId::UUID;
            if(!fixed)return false;
        }
    }
    return true;
}
d::unique_ptr<d::ParsedExpression> column(const std::string &name) {return d::make_uniq<d::ColumnRefExpression>(d::Identifier(name));}
d::unique_ptr<d::ParsedExpression> function(const char *name,d::vector<d::unique_ptr<d::ParsedExpression>> args) {
    return d::make_uniq<d::FunctionExpression>(d::Identifier(name),std::move(args));
}
}
std::optional<ExecutionPlan> try_native_partial_aggregate(d::Connection &owner,const NativeLogicalPlan &plan,
    const std::vector<NativeSourceFiles> &sources,Schema output,uint32_t buckets,JoinStrategy strategy,const NativeJoinSelector &join_selector) {
    d::Connection connection(d::DatabaseInstance::GetDatabase(*owner.context));
    for(const auto &source:native_fragment_sources(*plan.root))register_native_fragment_source(connection,source);
    register_native_state_functions(connection);
    NativeLogicalPlan consumer;consumer.names=plan.names;consumer.types=plan.types;
    d::shared_ptr<d::Binder> binder;
    connection.context->RunFunctionInTransaction([&] {
        binder=d::Binder::CreateBinder(*connection.context);
        d::LogicalPlanStatement statement(plan.root->Copy(*connection.context));
        consumer.root=std::move(binder->Bind(static_cast<d::SQLStatement &>(statement)).plan);consumer.root->ResolveOperatorTypes();
    });
    auto *slot=&consumer.root;
    while(((*slot)->type==d::LogicalOperatorType::LOGICAL_PROJECTION || (*slot)->type==d::LogicalOperatorType::LOGICAL_FILTER) && (*slot)->children.size()==1)
        slot=&(*slot)->children[0];
    if((*slot)->type!=d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)return {};
    auto &aggregate=(*slot)->Cast<d::LogicalAggregate>();
    if(!eligible(aggregate))return {};
    const auto old_bindings=aggregate.GetColumnBindings();const auto old_types=aggregate.types;
    const size_t groups=aggregate.groups.size();
    NativeLogicalPlan partial;d::vector<d::LogicalType> state_types;
    connection.context->RunFunctionInTransaction([&] {
        partial.root=aggregate.Copy(*connection.context);
        auto &local=partial.root->Cast<d::LogicalAggregate>();
        for(auto &expression:local.expressions) {
            auto call=d::unique_ptr_cast<d::Expression,d::BoundAggregateExpression>(std::move(expression));
            expression=d::ExportAggregateFunction::Bind(std::move(call));state_types.push_back(expression->GetReturnType());
        }
        partial.root->ResolveOperatorTypes();
        d::vector<d::unique_ptr<d::Expression>> projection;
        const auto bindings=partial.root->GetColumnBindings();d::FunctionBinder functions(*connection.context);
        auto &pack=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,d::QualifiedName("system","main",d::Identifier(native_state_pack)));
        for(size_t i=0;i<bindings.size();++i) {
            d::unique_ptr<d::Expression> expression=d::make_uniq<d::BoundColumnRefExpression>(partial.root->types[i],bindings[i]);
            if(i>=groups) {
                d::vector<d::unique_ptr<d::Expression>> args;args.push_back(std::move(expression));d::ErrorData error;
                expression=functions.BindScalarFunction(pack,std::move(args),error,false,binder.get());
                if(!expression)error.Throw();
            }
            partial.types.push_back(expression->GetReturnType());projection.push_back(std::move(expression));
        }
        auto project=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(projection));
        project->children.push_back(std::move(partial.root));project->ResolveOperatorTypes();partial.root=std::move(project);
    });
    const auto schema=native_intermediate_schema(partial.types);
    for(const auto &field:schema)partial.names.emplace_back(field.name);
    auto result=lower_native_query(connection,partial,sources,schema,buckets,strategy,join_selector);
    uint32_t port=1;std::set<uint32_t> occupied;
    for(const auto &source:sources)occupied.insert(source.source.port);
    while(port<=128 && occupied.count(port))++port;
    if(port>128)throw std::invalid_argument("no free partial aggregate source port");
    NativeTaskSource exchange{port,"native-aggregate-states-v1",schema};
    register_native_fragment_source(connection,native_source_definition(exchange));
    auto final=d::make_uniq<d::SelectNode>();final->from_table=connection.TableFunction(native_source_function(port))->GetTableRef();
    for(size_t i=0;i<groups;++i) {final->select_list.push_back(column(schema[i].name));final->groups.group_expressions.push_back(column(schema[i].name));}
    for(size_t i=0;i<state_types.size();++i) {
        d::vector<d::unique_ptr<d::ParsedExpression>> decode;
        decode.push_back(column(schema[groups+i].name));decode.push_back(d::ConstantExpression::FromValue(d::Value::TYPE(state_types[i])));
        d::vector<d::unique_ptr<d::ParsedExpression>> combine;combine.push_back(function(native_state_unpack,std::move(decode)));
        d::vector<d::unique_ptr<d::ParsedExpression>> finalize;finalize.push_back(function("combine_aggr",std::move(combine)));
        final->select_list.push_back(function("finalize",std::move(finalize)));
    }
    connection.context->RunFunctionInTransaction([&] {
        auto child_binder=d::Binder::CreateBinder(*connection.context,binder.get());
        auto bound=child_binder->Bind(*final);bound.plan->ResolveOperatorTypes();
        if(bound.types!=old_types)throw std::invalid_argument("partial aggregate changed result signature");
        d::ColumnBindingReplacer replacer;replacer.AddReplacements(old_bindings,bound.plan->GetColumnBindings());
        *slot=std::move(bound.plan);replacer.VisitOperator(*consumer.root);consumer.root->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection.context,consumer.root);
    });
    PlanStage final_stage;final_stage.id=result.stages.back().id+1;
    final_stage.native_fragment=native_task_fragment(serialize_native_fragment(connection,consumer),{exchange},std::move(output));
    const bool hash=final_stage.native_fragment->partitioning.scope==NativePartitionScope::HashAggregate;
    const auto key=hash?final_stage.native_fragment->partitioning.keys[0].field:0;
    uint32_t exchange_id=1;
    for(const auto &stage:result.stages)for(const auto &edge:stage.exchanges)exchange_id=std::max(exchange_id,edge.id+1);
    auto &parent=result.stages.back();const auto parent_id=parent.id;
    parent.exchanges.push_back({exchange_id,0,hash?ExchangeKind::Hash:ExchangeKind::Gather,hash?buckets:1,key});
    if(hash)for(auto &task:parent.tasks)task.output_ports={{0,OutputLayout::Hash,buckets,0,key}};
    for(uint32_t bucket=0;bucket<(hash?buckets:1);++bucket) {
        PlanTask task;task.id=bucket;PlanInputPort input;input.port=port;input.kind=hash?PartitionReadKind::Shuffle:PartitionReadKind::Gather;input.exchange=exchange_id;
        for(const auto &producer:parent.tasks) {input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));PlanInput block;block.producer=ProducerPartition{parent_id,producer.id,bucket,0};task.inputs.push_back(block);}
        task.input_ports.push_back(std::move(input));task.output_ports={{0,OutputLayout::Single,1,0,0}};final_stage.tasks.push_back(std::move(task));
    }
    result.result_stage=final_stage.id;result.stages.push_back(std::move(final_stage));
    result.strategy_reason=hash?"native partial aggregate / Hash Exchange / final state merge":"native partial aggregate / Gather / final state merge";
    validate_plan(result);return result;
}
}
