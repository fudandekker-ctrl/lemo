#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/stage.hpp"
#include <duckdb/main/relation.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/result_modifier.hpp>
#include <duckdb/parser/tableref/joinref.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/comparison_expression.hpp>
#include <duckdb/parser/expression/conjunction_expression.hpp>
#include <duckdb/parser/expression/operator_expression.hpp>
#include <duckdb/parser/expression/cast_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/case_expression.hpp>
#include <algorithm>
#include <functional>
#include <stdexcept>

namespace cspark {
namespace {
namespace d=duckdb;
void require(bool ok,const char *message) {if(!ok)throw std::invalid_argument(message);}
d::LogicalType value_type(DataType type) {return native_source_definition({1,"value",{{1,"v",type,true}}}).types[0];}
d::unique_ptr<d::ParsedExpression> expression(const Expression &value) {
    require(bool(value),"missing native Query expression");
    using E=ExpressionKind;
    if(value->kind==E::Column) return d::make_uniq<d::ColumnRefExpression>(
        d::vector<d::Identifier>{d::Identifier("s"+std::to_string(value->relation_id)),d::Identifier(value->name)});
    if(value->kind==E::Integer)return d::ConstantExpression::FromValue(d::Value::BIGINT(value->integer).DefaultCastAs(value_type(value->type)));
    if(value->kind==E::DecimalLiteral || value->kind==E::DoubleLiteral)
        return d::ConstantExpression::FromValue(d::Value(value->name).DefaultCastAs(value_type(value->type)));
    if(value->kind==E::BooleanLiteral)return d::ConstantExpression::FromValue(d::Value::BOOLEAN(value->integer));
    if(value->kind==E::TextLiteral)return d::ConstantExpression::FromValue(d::Value(value->name));
    if(value->kind==E::Null) {
        const auto type=native_source_definition({1,"literal",{{1,"v",value->type,true}}}).types[0];
        return d::ConstantExpression::FromValue(d::Value(type));
    }
    d::vector<d::unique_ptr<d::ParsedExpression>> args;
    for(const auto &child:value->children)args.push_back(expression(child));
    if(value->kind==E::Add || value->kind==E::Subtract)
        return d::make_uniq<d::FunctionExpression>(d::Identifier(value->kind==E::Add?"+":"-"),std::move(args),nullptr,nullptr,false,true);
    if(value->kind==E::Coalesce)
        return d::make_uniq<d::OperatorExpression>(d::ExpressionType::OPERATOR_COALESCE,std::move(args));
    if(value->kind==E::Case) {
        auto result=d::make_uniq<d::CaseExpression>();
        for(size_t i=0;i+1<args.size();i+=2)result->CaseChecksMutable().push_back({std::move(args[i]),std::move(args[i+1])});
        result->ElseMutable()=std::move(args.back());return result;
    }
    if(value->kind==E::Scalar) {
        if(value->name=="not")return d::make_uniq<d::OperatorExpression>(d::ExpressionType::OPERATOR_NOT,std::move(args));
        require(value->name=="abs" || value->name=="count_star" || value->name=="count" || value->name=="sum" || value->name=="min" || value->name=="max" || value->name=="avg","unsupported native function");
        return d::make_uniq<d::FunctionExpression>(d::Identifier(value->name),std::move(args));
    }
    if(value->kind==E::Cast) {
        require(args.size()==1,"native cast arity");
        const auto type=native_source_definition({1,"cast",{{1,"v",value->type,true}}}).types[0];
        return d::make_uniq<d::CastExpression>(type,std::move(args[0]));
    }
    if(value->kind==E::And || value->kind==E::Or)
        return d::make_uniq<d::ConjunctionExpression>(value->kind==E::And?d::ExpressionType::CONJUNCTION_AND:d::ExpressionType::CONJUNCTION_OR,std::move(args));
    if(value->kind==E::IsNull || value->kind==E::IsNotNull) {
        require(args.size()==1,"native null-test arity");
        return d::make_uniq<d::OperatorExpression>(value->kind==E::IsNull?d::ExpressionType::OPERATOR_IS_NULL:d::ExpressionType::OPERATOR_IS_NOT_NULL,std::move(args));
    }
    if(value->kind==E::Compare) {
        require(args.size()==2,"native comparison arity");d::ExpressionType type;
        if(value->name=="=")type=d::ExpressionType::COMPARE_EQUAL;
        else if(value->name=="<>" || value->name=="!=")type=d::ExpressionType::COMPARE_NOTEQUAL;
        else if(value->name=="<")type=d::ExpressionType::COMPARE_LESSTHAN;
        else if(value->name==">")type=d::ExpressionType::COMPARE_GREATERTHAN;
        else if(value->name=="<=")type=d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
        else if(value->name==">=")type=d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
        else throw std::invalid_argument("unsupported native comparison");
        return d::make_uniq<d::ComparisonExpression>(type,std::move(args[0]),std::move(args[1]));
    }
    throw std::invalid_argument("unsupported native Query expression kind="+std::to_string(unsigned(value->kind))+" name="+value->name);
}
}
NativeQueryPlanningError::NativeQueryPlanningError(std::string phase_value, std::string code_value, const std::string &reason_value)
    : std::invalid_argument("native planning [" + phase_value + "/" + code_value + "]: " + reason_value),
      phase(std::move(phase_value)), code(std::move(code_value)), reason(reason_value) {}
ExecutionPlan compile_native_query(const BoundPlan &query,const TableCatalog &fixed,uint32_t buckets) {
    const char *phase="query_validation", *code="invalid_native_query";
    try {
        require(query.native_query,"missing native Query marker");validate_bound_plan(query);
        if(!buckets || buckets>4096)throw NativeQueryPlanningError(phase,"invalid_buckets","native bucket count must be 1..4096");
        const auto &select=*query.relational;
        phase="native_binding";code="native_initialization_failed";
        d::DuckDB database(nullptr);d::Connection connection(database);
        phase="source_binding";code="invalid_source_contract";
        std::vector<NativeSourceFiles> sources;
        d::vector<d::unique_ptr<d::TableRef>> inputs(select.relations.size());
        for(size_t i=0;i<select.relations.size();++i) {
            const auto &relation=select.relations[i];const auto found=fixed.find(relation.table);
            if(found==fixed.end())throw NativeQueryPlanningError(phase,"unresolved_source","unresolved native source: "+relation.table);
            const auto &actual=found->second;
            if(actual.schema!=relation.definition.schema || bool(actual.snapshot)!=bool(relation.definition.snapshot))
                throw NativeQueryPlanningError(phase,"stale_source_signature","stale native source signature: "+relation.table);
            if(actual.snapshot) {
                const auto &a=*actual.snapshot,&b=*relation.definition.snapshot;
                if(a.table_id!=b.table_id || a.catalog_revision!=b.catalog_revision || a.snapshot_id!=b.snapshot_id || a.metadata_uri!=b.metadata_uri)
                    throw NativeQueryPlanningError(phase,"stale_source_snapshot","stale native source snapshot: "+relation.table);
            }
            if(!actual.object_uris.empty() || (actual.empty_source?!actual.files.empty():actual.files.empty()))
                throw NativeQueryPlanningError(phase,"unsupported_source","native Query requires fixed local files/typed empty: "+relation.table);
            NativeTaskSource source{relation.id,relation.table,actual.schema};
            register_native_fragment_source(connection,native_source_definition(source));
            inputs[i]=connection.TableFunction(native_source_function(relation.id))->Alias("s"+std::to_string(relation.id))->GetTableRef();
            sources.push_back({std::move(source),actual.files});
        }
        phase="expression_adapter";code="unsupported_expression";
        auto node=d::make_uniq<d::SelectNode>();
        if(query.native_query_version==8) {
            std::function<d::unique_ptr<d::TableRef>(uint32_t)> build = [&](uint32_t id) -> d::unique_ptr<d::TableRef> {
                const auto &entry=query.native_joins.at(id-1);
                if(entry.source) {
                    const auto found=std::find_if(select.relations.begin(),select.relations.end(),[&](const auto &relation) {
                        return relation.id==entry.source;
                    });
                    require(found!=select.relations.end(),"native Join source relation missing");
                    return std::move(inputs.at(static_cast<size_t>(found-select.relations.begin())));
                }
                auto join=d::make_uniq<d::JoinRef>();
                join->type=entry.kind==NativeJoinKind::Left?d::JoinType::LEFT:
                    entry.kind==NativeJoinKind::Right?d::JoinType::RIGHT:
                    entry.kind==NativeJoinKind::Full?d::JoinType::OUTER:d::JoinType::INNER;
                join->left=build(entry.left);join->right=build(entry.right);join->condition=expression(entry.condition);
                return std::move(join);
            };
            node->from_table=build(query.native_join_root);
        } else if(select.relations.size()==1)node->from_table=std::move(inputs[0]);
        else {
            auto join=d::make_uniq<d::JoinRef>();
            join->type=query.native_join_kind==NativeJoinKind::Left?d::JoinType::LEFT:
                query.native_join_kind==NativeJoinKind::Right?d::JoinType::RIGHT:
                query.native_join_kind==NativeJoinKind::Full?d::JoinType::OUTER:d::JoinType::INNER;
            join->left=std::move(inputs[0]);join->right=std::move(inputs[1]);join->condition=expression(select.join_condition);
            node->from_table=std::move(join);
        }
        if(select.filter)node->where_clause=expression(select.filter);
        for(const auto &group:query.native_groups)node->groups.group_expressions.push_back(expression(group));
        if(query.native_having)node->having=expression(query.native_having);
        for(size_t i=0;i<select.projections.size();++i) {
            auto value=expression(select.projections[i].expression);value->SetAlias(d::Identifier(select.output_schema[i].name));
            node->select_list.push_back(std::move(value));
        }
        if(!query.native_order.empty()) {
            auto order=d::make_uniq<d::OrderModifier>();
            for(const auto &key:query.native_order) {
                auto value=expression(key.expression);
                // PG already resolved ordinals. A parameter bound to 1 is a
                // constant sort key, not a new DuckDB SELECT-list position.
                if(value->GetExpressionClass()==d::ExpressionClass::CONSTANT)
                    value=d::make_uniq<d::CastExpression>(value_type(key.expression->type),std::move(value));
                order->orders.emplace_back(
                    key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                    key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,std::move(value));
            }
            node->modifiers.push_back(std::move(order));
        }
        if(query.native_has_slice) {
            auto limit=d::make_uniq<d::LimitModifier>();
            if(query.native_limit)limit->limit=d::ConstantExpression::FromValue(d::Value::UBIGINT(*query.native_limit));
            limit->offset=d::ConstantExpression::FromValue(d::Value::UBIGINT(query.native_offset));
            node->modifiers.push_back(std::move(limit));
        }
        auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(node);
        phase="native_binding";code="invalid_native_plan";
        auto plan=plan_native_query(connection,std::move(statement));
        phase="distributed_planning";code="unsupported_distributed_plan";
        ExecutionPlan result;
        const auto used_sources=native_fragment_sources(*plan.root);
        // Binding and permission checks above cover every declared source. Only
        // surviving proxies participate in distributed input coverage after optimization.
        std::vector<NativeSourceFiles> active_sources;
        for(const auto &source:sources) if(std::any_of(used_sources.begin(),used_sources.end(),[&](const auto &used) {
            return used.port==source.source.port;
        })) active_sources.push_back(source);
        const bool has_outer=query.native_join_kind!=NativeJoinKind::Inner ||
            std::any_of(query.native_joins.begin(),query.native_joins.end(),[](const auto &join) {
                return !join.source && join.kind!=NativeJoinKind::Inner;
            });
        if(used_sources.empty()) {
            // Source-free plans include empty results and scalar aggregates over an empty input.
            require(native_fragment_sources(*plan.root).empty(),"empty native graph retains sources");
            PlanStage stage;stage.id=1;stage.native_fragment=native_task_fragment(serialize_native_fragment(connection,plan),{},select.output_schema);
            PlanTask task;task.id=0;task.output_ports={{0,OutputLayout::Single,1,0,0}};stage.tasks={task};
            result.partition_count=buckets;result.partition_rule=PartitionRule::DuckDBHash;result.result_stage=1;result.stages={stage};
            result.strategy_reason="native source-free plan / complete result";
        } else if(has_outer && used_sources.size()==1) {
            // DuckDB can eliminate an impossible RHS into NULL extension. Keep
            // the complete native graph, including global operators, in one
            // Task rather than treating that shape as a per-file pipeline.
            const auto input=std::find_if(sources.begin(),sources.end(),[&](const auto &source) {
                return source.source.port==used_sources[0].port;
            });
            require(input!=sources.end(),"optimized outer Join source missing");
            PlanStage stage;stage.id=1;
            stage.native_fragment=native_task_fragment(serialize_native_fragment(connection,plan),{input->source},select.output_schema);
            PlanTask task;task.id=0;PlanInputPort port;port.port=input->source.port;port.kind=PartitionReadKind::Source;
            const auto count=std::max<size_t>(1,input->files.size());
            require(count<=10000,"optimized outer Join source input limit");
            for(size_t i=0;i<count;++i) {
                PlanInput block;if(input->files.empty())block.empty=true;else block.file=input->files[i];
                port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));task.inputs.push_back(std::move(block));
            }
            task.input_ports.push_back(std::move(port));task.output_ports={{0,OutputLayout::Single,1,0,0}};
            stage.tasks.push_back(std::move(task));result.partition_count=buckets;result.partition_rule=PartitionRule::DuckDBHash;
            result.result_stage=1;result.stages.push_back(std::move(stage));
            const char *kind=query.native_query_version==8?"outer tree":query.native_join_kind==NativeJoinKind::Left?"LEFT":query.native_join_kind==NativeJoinKind::Right?"RIGHT":"FULL";
            result.strategy_reason=std::string("native ")+kind+" Join eliminated input / complete-source single Task fallback";
        } else if(!query.native_order.empty() || query.native_has_slice)
            result=lower_native_order(connection,plan,active_sources,select.output_schema,buckets,query.native_aggregation);
        else if(query.native_aggregation)result=lower_native_aggregate(connection,plan,active_sources,select.output_schema,buckets);
        else result=lower_native_query(connection,plan,active_sources,select.output_schema,buckets);
        for(const auto &relation:select.relations)if(relation.definition.snapshot)result.snapshots.push_back(*relation.definition.snapshot);
        validate_plan(result);return result;
    } catch(const NativeQueryPlanningError &) {throw;}
    catch(const std::invalid_argument &error) {throw NativeQueryPlanningError(phase,code,error.what());}
}
} // namespace cspark
