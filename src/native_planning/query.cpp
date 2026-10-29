#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/stage.hpp"
#include <duckdb/main/relation.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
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
ExecutionPlan compile_native_query(const BoundPlan &query,const TableCatalog &fixed,uint32_t buckets) {
    validate_bound_plan(query);require(query.native_query,"missing native Query marker");
    const auto &select=*query.relational;
    d::DuckDB database(nullptr);d::Connection connection(database);
    std::vector<NativeSourceFiles> sources;
    d::unique_ptr<d::TableRef> inputs[2];
    for(size_t i=0;i<2;++i) {
        const auto &relation=select.relations[i];const auto found=fixed.find(relation.table);
        require(found!=fixed.end(),"unresolved native source");const auto &actual=found->second;
        require(actual.schema==relation.definition.schema && bool(actual.snapshot)==bool(relation.definition.snapshot),"stale native source signature");
        if(actual.snapshot) {
            const auto &a=*actual.snapshot,&b=*relation.definition.snapshot;
            require(a.table_id==b.table_id && a.catalog_revision==b.catalog_revision && a.snapshot_id==b.snapshot_id && a.metadata_uri==b.metadata_uri,
                "stale native source snapshot");
        }
        require(actual.object_uris.empty() && (actual.empty_source?actual.files.empty():!actual.files.empty()),"native Query requires fixed local files/typed empty");
        NativeTaskSource source{relation.id,relation.table,actual.schema};
        register_native_fragment_source(connection,native_source_definition(source));
        inputs[i]=connection.TableFunction(native_source_function(relation.id))->Alias("s"+std::to_string(relation.id))->GetTableRef();
        sources.push_back({std::move(source),actual.files});
    }
    auto node=d::make_uniq<d::SelectNode>();auto join=d::make_uniq<d::JoinRef>();
    join->left=std::move(inputs[0]);join->right=std::move(inputs[1]);join->condition=expression(select.join_condition);
    node->from_table=std::move(join);
    if(select.filter)node->where_clause=expression(select.filter);
    for(const auto &group:query.native_groups)node->groups.group_expressions.push_back(expression(group));
    if(query.native_having)node->having=expression(query.native_having);
    for(size_t i=0;i<select.projections.size();++i) {
        auto value=expression(select.projections[i].expression);value->SetAlias(d::Identifier(select.output_schema[i].name));
        node->select_list.push_back(std::move(value));
    }
    auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(node);
    auto plan=plan_native_query(connection,std::move(statement));
    ExecutionPlan result;
    if(native_fragment_sources(*plan.root).empty()) {
        // Source-free plans include empty results and scalar aggregates over an empty input.
        require(native_fragment_sources(*plan.root).empty(),"empty native graph retains sources");
        PlanStage stage;stage.id=1;stage.native_fragment=native_task_fragment(serialize_native_fragment(connection,plan),{},select.output_schema);
        PlanTask task;task.id=0;task.output_ports={{0,OutputLayout::Single,1,0,0}};stage.tasks={task};
        result.partition_count=buckets;result.partition_rule=PartitionRule::DuckDBHash;result.result_stage=1;result.stages={stage};
    } else if(query.native_aggregation)result=lower_native_aggregate(connection,plan,sources,select.output_schema,buckets);
    else result=lower_native_query(connection,plan,sources,select.output_schema,buckets);
    for(const auto &relation:select.relations)if(relation.definition.snapshot)result.snapshots.push_back(*relation.definition.snapshot);
    validate_plan(result);return result;
}
} // namespace cspark
