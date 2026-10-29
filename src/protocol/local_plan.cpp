#include "cspark/protocol/local_plan.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <cstdlib>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("local plan: ") + message);
}
bool numeric(DataType type) {
    return type.kind == TypeKind::Float || type.kind == TypeKind::SmallInt || type.kind == TypeKind::Double || type.kind == TypeKind::Integer || type.kind == TypeKind::BigInt || type.kind == TypeKind::Decimal;
}
void expression(const Expression &e, const std::vector<const Schema *> &inputs, unsigned depth = 0,uint32_t version=70) {
    require(e && depth < 64, "missing/deep expression");
    require(e->type.kind!=TypeKind::SmallInt || version>=21,"SMALLINT expression requires v21");
    require(e->type.kind!=TypeKind::Float || version>=22,"FLOAT expression requires v22");
    require(e->type.kind!=TypeKind::Uuid || version>=40,"UUID expression requires v40");
    require(e->type.kind!=TypeKind::Blob || version>=41,"BLOB expression requires v41");
    require(e->type.kind!=TypeKind::Timestamp || version>=42,"TIMESTAMP expression requires v42");
    require(e->type.kind!=TypeKind::Time || version>=43,"TIME expression requires v43");
    require(e->type.kind!=TypeKind::TinyInt || version>=44,"TINYINT expression requires v44");
    require(e->type.kind!=TypeKind::UTinyInt || version>=44,"UTINYINT expression requires v44");
    require(e->type.kind!=TypeKind::USmallInt || version>=44,"USMALLINT expression requires v44");
    require(e->type.kind!=TypeKind::UInteger || version>=44,"UINTEGER expression requires v44");
    require(e->type.kind!=TypeKind::UBigInt || version>=44,"UBIGINT expression requires v44");
    require(e->type.kind!=TypeKind::TimestampTz || version>=43,"TIMESTAMP WITH TIME ZONE expression requires v43");
    type_sql(e->type);
    require(e->qualifier.empty(), "SQL qualifier in local expression");
    for (const auto &child : e->children) expression(child, inputs, depth + 1,version);
    const auto arity = [&](size_t n) { require(e->children.size() == n, "expression arity"); };
    const auto boolean = [&] { require(e->type == DataType{TypeKind::Boolean}, "expected boolean result"); };
    if (e->kind == ExpressionKind::Column) {
        arity(0);
        require(e->relation_id < inputs.size(), "unknown child ordinal");
        const auto &schema = *inputs[e->relation_id];
        auto found = std::find_if(schema.begin(), schema.end(), [&](const auto &f) { return f.id == e->column_id; });
        require(found != schema.end(), "unknown stable field ID");
        require(found->type == e->type && found->nullable == e->nullable && found->name == e->name,
            "stale column schema");
        return;
    }
    require(!e->relation_id && !e->column_id, "field identity on non-column");
    switch (e->kind) {
    case ExpressionKind::DoubleLiteral: {
        arity(0);require((e->type==DataType{TypeKind::Double} || e->type==DataType{TypeKind::Float}) && !e->nullable && !e->name.empty(),"double literal type");
        char *end=nullptr;std::strtod(e->name.c_str(),&end);require(end==e->name.c_str()+e->name.size(),"double literal syntax");break;
    }
    case ExpressionKind::Scalar: {
        require(version>=scalar_contract(e->name).min_version,"scalar function requires newer LocalPlan version");
        if(e->name=="__cspark_deferred_error" && e->children.size()==2 &&
            e->children[1]->kind==ExpressionKind::Integer && e->children[1]->integer==4)
            require(version>=70,"series zero-step state requires LocalPlan v70");
        auto inferred=scalar_expression(e->name,e->children);
        require(inferred->type==e->type && inferred->nullable==e->nullable,"scalar result contract");
        for(size_t i=0;i<e->children.size();++i)require(inferred->children[i]->type==e->children[i]->type,"scalar requires explicit argument types");
        break;
    }
    case ExpressionKind::Case: {
        require(e->children.size()>=3 && e->children.size()%2==1,"CASE arity");bool nullable=e->children.back()->nullable;
        require(e->children.back()->type==e->type,"CASE else type");
        for(size_t i=0;i+1<e->children.size();i+=2){require(e->children[i]->type==DataType{TypeKind::Boolean} && e->children[i+1]->type==e->type,"CASE branch type");nullable|=e->children[i+1]->nullable;}
        require(e->nullable==nullable,"CASE nullability");break;
    }
    case ExpressionKind::Integer:
        arity(0); require((e->type.kind == TypeKind::SmallInt || e->type.kind == TypeKind::Integer || e->type.kind == TypeKind::BigInt) && !e->nullable,
            "invalid integer literal");
        require(e->type.kind != TypeKind::SmallInt || (e->integer >= INT16_MIN && e->integer <= INT16_MAX), "smallint overflow");
        require(e->type.kind != TypeKind::Integer || (e->integer >= INT32_MIN && e->integer <= INT32_MAX), "integer overflow");
        break;
    case ExpressionKind::Null: arity(0); require(e->nullable, "non-null NULL literal"); break;
    case ExpressionKind::BooleanLiteral:
        arity(0); boolean(); require(!e->nullable && (e->integer==0 || e->integer==1) && e->name.empty(), "invalid boolean literal"); break;
    case ExpressionKind::TextLiteral:
        arity(0); require(e->type==DataType{TypeKind::Varchar} && !e->nullable && e->name.size()<=16384 && e->name.find('\0')==std::string::npos, "invalid text literal"); break;
    case ExpressionKind::DateLiteral:
        arity(0); require(date_expression(e->name)->type == e->type && !e->nullable, "date literal type"); break;
    case ExpressionKind::DecimalLiteral: {
        arity(0); require(e->type.kind == TypeKind::Decimal && !e->nullable && !e->name.empty() && e->name.size() <= 80, "decimal literal type");
        const auto start = e->name.front() == '-' ? 1u : 0u;
        auto dot = e->name.find('.'); const auto end = dot == std::string::npos ? e->name.size() : dot;
        require(end > start && (dot == std::string::npos || dot + 1 < e->name.size()), "decimal literal syntax");
        for (size_t i = start; i < e->name.size(); ++i)
            require(i == dot || (e->name[i] >= '0' && e->name[i] <= '9'), "decimal literal digits");
        auto first = start; while (first < end && e->name[first] == '0') ++first;
        require(end - first <= e->type.precision - e->type.scale &&
            (dot == std::string::npos || e->name.size() - dot - 1 <= e->type.scale), "decimal literal range");
        break;
    }
    case ExpressionKind::Compare:
        arity(2); boolean();
        require(e->children[0]->type == e->children[1]->type &&
            (e->name == "=" || e->name == "<>" || e->name == "<" || e->name == ">" || e->name == "<=" || e->name == ">="),
            "invalid comparison");
        require(e->nullable == (e->children[0]->nullable || e->children[1]->nullable), "comparison nullability");
        break;
    case ExpressionKind::And: case ExpressionKind::Or: {
        boolean(); require(e->children.size() >= 2, "boolean arity"); bool nullable = false;
        for (const auto &child : e->children) {
            require(child->type == DataType{TypeKind::Boolean}, "non-boolean child"); nullable |= child->nullable;
        }
        require(e->nullable == nullable, "boolean nullability"); break;
    }
    case ExpressionKind::IsNull: case ExpressionKind::IsNotNull:
        arity(1); boolean(); require(!e->nullable, "nullable null test"); break;
    case ExpressionKind::Coalesce: {
        require(e->children.size() >= 2, "coalesce arity"); bool nullable = true;
        for (const auto &child : e->children) {
            require(child->type == e->type, "coalesce requires explicit common type"); nullable &= child->nullable;
        }
        require(e->nullable == nullable, "coalesce nullability"); break;
    }
    case ExpressionKind::Cast:
        arity(1); require((e->type==e->children[0]->type ||
            (version>=53 && ((e->type.kind==TypeKind::Timestamp && e->children[0]->type.kind==TypeKind::Date) || (e->type.kind==TypeKind::Date && e->children[0]->type.kind==TypeKind::Timestamp))) ||
            (version>=44 && widened_integer_type(e->children[0]->type)!=e->children[0]->type && e->type==widened_integer_type(e->children[0]->type)) ||
            (version>=44 && widened_integer_type(e->type)!=e->type && e->children[0]->type==DataType{TypeKind::Varchar}) || (numeric(e->type) && numeric(e->children[0]->type)) ||
            (version>=40 && e->type==DataType{TypeKind::Uuid} && e->children[0]->type==DataType{TypeKind::Varchar}) ||
            (version>=41 && e->type==DataType{TypeKind::Blob} && e->children[0]->type==DataType{TypeKind::Varchar}) ||
            (version>=42 && e->type==DataType{TypeKind::Timestamp} && e->children[0]->type==DataType{TypeKind::Varchar}) ||
            (version>=43 && (e->type==DataType{TypeKind::Time} || e->type==DataType{TypeKind::TimestampTz}) && e->children[0]->type==DataType{TypeKind::Varchar})) && e->nullable == e->children[0]->nullable,
            "unsupported cast"); break;
    case ExpressionKind::Divide: case ExpressionKind::Add: case ExpressionKind::Subtract: case ExpressionKind::Multiply: {
        arity(2);const bool calendar=e->children[0]->type.kind==TypeKind::Date || e->children[1]->type.kind==TypeKind::Date;
        if(calendar)require(version>=5 && arithmetic_expression(e->kind,e->children[0],e->children[1])->type==e->type,"DATE arithmetic requires v5 and date/integer operands");
        else require(numeric(e->type) && numeric(e->children[0]->type) && numeric(e->children[1]->type) &&
            (e->kind == ExpressionKind::Multiply || (e->children[0]->type == e->type && e->children[1]->type == e->type) ||
             arithmetic_expression(e->kind,e->children[0],e->children[1])->type==e->type),"arithmetic requires explicit calculation types");
        require(e->nullable == (e->children[0]->nullable || e->children[1]->nullable), "arithmetic nullability"); break;
    }
    default: require(false, "unknown expression");
    }
}
void aggregate_result(const ColumnField &field,const LocalAggregate &a,const std::vector<const Schema *> &inputs,uint32_t version) {
    const bool pair_statistical=is_pair_statistical_aggregate(a.kind);
    require((a.kind!=LocalAggregateKind::RegressionAvgX && a.kind!=LocalAggregateKind::RegressionAvgY) || version>=37,"regression means require v37");
    require(a.kind!=LocalAggregateKind::Correlation || version>=34,"CORR requires v34");
    require(!pair_statistical || (version>=33 && !a.argument && a.arguments.size()==2),"pair_statistical arity/version");
    require(a.arguments.empty() || (!a.argument && ((version>=31 && a.kind==LocalAggregateKind::Count && a.arguments.size()>=2 && a.arguments.size()<=10000) || pair_statistical)),"multi-argument aggregate contract/version");
    require(bool(a.argument) == (a.kind != LocalAggregateKind::CountStar && a.arguments.empty()), "aggregate argument arity");
    require(a.kind!=LocalAggregateKind::Average || version>=4,"AVG requires v4");
    require(!is_statistical_aggregate(a.kind) || a.kind==LocalAggregateKind::StddevSamp || version>=23,"statistical aggregate requires v23");
    require((!a.distinct && a.kind!=LocalAggregateKind::StddevSamp) || version>=3,"aggregate requires v3");
    require(!a.distinct || ((a.argument || !a.arguments.empty()) && (!is_statistical_aggregate(a.kind) || version>=23) && (a.kind==LocalAggregateKind::Count || version>=17)),"DISTINCT aggregate requires a supported argument and version");
    if (a.argument) expression(*a.argument, inputs,0,version);
    for(const auto &argument:a.arguments)expression(argument,inputs,0,version);
    if (a.kind == LocalAggregateKind::Count || a.kind == LocalAggregateKind::CountStar)
        require(field.type == DataType{} && !field.nullable, "COUNT result schema");
    else if(pair_statistical){
        require(field.type==DataType{TypeKind::Double} && field.nullable,"pair_statistical result schema");
        for(const auto &argument:a.arguments)require(argument->type==DataType{TypeKind::Double},"pair_statistical requires DOUBLE arguments");
    }
    else if (is_statistical_aggregate(a.kind) || a.kind == LocalAggregateKind::Average)
        require(numeric((*a.argument)->type) && field.type==DataType{TypeKind::Double} && field.nullable,"statistical/AVG result schema");
    else if (a.kind == LocalAggregateKind::Sum)
        require(field.type == sum_type((*a.argument)->type) && field.nullable, "SUM result schema");
    else {
        require(a.kind == LocalAggregateKind::Min || a.kind == LocalAggregateKind::Max, "unknown aggregate");
        require(field.type == (*a.argument)->type && field.nullable, "MIN/MAX result schema");
    }
}
void output_expression(const ColumnField &field, const Expression &e) {
    require(field.type == e->type && (field.nullable || !e->nullable), "output expression schema mismatch");
}
}
void validate_local_expression(const Expression &e, const std::vector<const Schema *> &inputs) {
    expression(e, inputs);
}
OperatorContract operator_contract(LocalNodeKind kind) {
    switch(kind) {
    case LocalNodeKind::WindowRows:case LocalNodeKind::WindowRange:return {"cumulative_window",1,1,OperatorScope::Keyed};
    case LocalNodeKind::WindowPercentRank:case LocalNodeKind::WindowCumeDist:
    case LocalNodeKind::WindowDenseRank:case LocalNodeKind::WindowRowNumber:return {"ranking_window",1,1,OperatorScope::Keyed};
    case LocalNodeKind::WindowRank:return {"window_rank",1,1,OperatorScope::Keyed};
    case LocalNodeKind::WindowAggregate:return {"window_aggregate",1,1,OperatorScope::Keyed};
    case LocalNodeKind::IntegerSeries:return {"integer_series",0,0,OperatorScope::Global};
    case LocalNodeKind::Values:return {"values",0,1,OperatorScope::Global};
    case LocalNodeKind::Empty:return {"empty_relation",0,0,OperatorScope::Global};
    case LocalNodeKind::Input:return {"input",0,0,OperatorScope::Source};
    case LocalNodeKind::Intersect:case LocalNodeKind::IntersectAll:case LocalNodeKind::Except:case LocalNodeKind::ExceptAll:return {"set_operation",2,2,OperatorScope::Keyed};
    case LocalNodeKind::Filter:return {"filter",1,1,OperatorScope::Partition};
    case LocalNodeKind::Project:return {"project",1,1,OperatorScope::Partition};
    case LocalNodeKind::ScalarSubquery:return {"scalar_subquery",1,1,OperatorScope::Global};
    case LocalNodeKind::GroupingSets:return {"grouping_sets",1,1,OperatorScope::Keyed};
    case LocalNodeKind::Aggregate:return {"aggregate",1,1,OperatorScope::Keyed};
    case LocalNodeKind::LeftMarkJoin:return {"left_mark_join",2,2,OperatorScope::Keyed};
    case LocalNodeKind::LeftSemiJoin:return {"left_semi_join",2,2,OperatorScope::Keyed};
    case LocalNodeKind::LeftAntiJoin:return {"left_anti_join",2,2,OperatorScope::Keyed};
    case LocalNodeKind::RightAntiJoin:return {"right_anti_join",2,2,OperatorScope::Keyed};
    case LocalNodeKind::LeftJoin:return {"left_join",2,2,OperatorScope::Keyed};
    case LocalNodeKind::RightJoin:return {"right_join",2,2,OperatorScope::Keyed};
    case LocalNodeKind::FullJoin:return {"full_join",2,2,OperatorScope::Keyed};
    case LocalNodeKind::NestedLoopJoin:return {"nested_loop_join",2,2,OperatorScope::Keyed};
    case LocalNodeKind::InnerJoin:return {"inner_join",2,2,OperatorScope::Keyed};
    case LocalNodeKind::UnionAll:return {"union_all",2,10000,OperatorScope::Partition};
    case LocalNodeKind::PartitionSort:return {"partition_sort",1,1,OperatorScope::Partition};
    case LocalNodeKind::LocalTopK:return {"local_top_k",1,1,OperatorScope::Partition};
    case LocalNodeKind::Sort:return {"sort",1,1,OperatorScope::Global};
    case LocalNodeKind::Limit:return {"limit",1,1,OperatorScope::Global};
    }
    throw std::invalid_argument("unknown operator kind");
}
std::optional<std::pair<Expression,Expression>> equi_join_keys(const Expression &e) {
    if(!e)return {};
    auto comparison=e;
    const bool null_safe=e->kind==ExpressionKind::Scalar && e->name=="not" && e->children.size()==1 &&
        e->children[0]->kind==ExpressionKind::Scalar && e->children[0]->name=="distinct_from";
    if(null_safe)comparison=e->children[0];
    // Hash exchange retains NULL and hashes equal typed NULLs identically.
    // Keep the full predicate: local matching still distinguishes NULL from 0.
    if(((comparison->kind==ExpressionKind::Compare && comparison->name=="=") || null_safe) && comparison->children.size()==2 &&
       comparison->children[0]->kind==ExpressionKind::Column && comparison->children[1]->kind==ExpressionKind::Column &&
       comparison->children[0]->relation_id!=comparison->children[1]->relation_id) {
        auto left=comparison->children[0],right=comparison->children[1];if(left->relation_id==1)std::swap(left,right);
        if(left->relation_id==0 && right->relation_id==1 && left->type==right->type)return std::make_pair(left,right);
    }
    if(e->kind==ExpressionKind::And)for(const auto &child:e->children)if(auto keys=equi_join_keys(child))return keys;
    return {};
}
std::vector<Expression> matching_partition_keys(const LocalPlanNode &node,
    const std::vector<const Schema *> &inputs) {
    if (is_window_node(node.kind)) {
        for (const auto &key : node.expressions)
            if (key->kind == ExpressionKind::Column) return {key};
    } else if (node.kind == LocalNodeKind::GroupingSets) {
        for (size_t reverse=node.expressions.size();reverse>0;--reverse) {
            const auto i=reverse-1;
            if(std::all_of(node.grouping_sets.begin(),node.grouping_sets.end(),[&](const auto &set){
                return std::find(set.begin(),set.end(),i)!=set.end();
            }))return {node.expressions[i]};
        }
    } else if (node.kind == LocalNodeKind::Intersect || node.kind == LocalNodeKind::IntersectAll ||
               node.kind == LocalNodeKind::Except || node.kind == LocalNodeKind::ExceptAll) {
        std::vector<Expression> keys;
        for (uint32_t side = 0; side < 2; ++side) {
            const auto &f = inputs.at(side)->back();
            keys.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}}));
        }
        return keys;
    } else if (node.kind == LocalNodeKind::LeftJoin || node.kind == LocalNodeKind::RightJoin ||
               node.kind == LocalNodeKind::FullJoin || node.kind == LocalNodeKind::LeftSemiJoin ||
               node.kind == LocalNodeKind::LeftAntiJoin || node.kind == LocalNodeKind::RightAntiJoin) {
        if (node.predicate) if (auto keys = equi_join_keys(*node.predicate))
            return {keys->first,keys->second};
    }
    return {};
}
std::optional<uint64_t> integer_series_cardinality(const LocalPlanNode &node) {
    require(node.kind==LocalNodeKind::IntegerSeries && node.expressions.size()==3,"integer series argument dimensions");
    for(const auto &value:node.expressions){
        require(value && (value->kind==ExpressionKind::Integer || value->kind==ExpressionKind::Null),"integer series requires bound literal arguments");
    }
    for(const auto &value:node.expressions)if(value->kind==ExpressionKind::Null)return uint64_t(0);
    const auto start=node.expressions[0]->integer,end=node.expressions[1]->integer,step=node.expressions[2]->integer;
    if(!step)return {};
    if((step>0 && start>end) || (step<0 && start<end))return uint64_t(0);
    const uint64_t distance=step>0?uint64_t(end)-uint64_t(start):uint64_t(start)-uint64_t(end);
    const uint64_t stride=step>0?uint64_t(step):uint64_t(0)-uint64_t(step);
    const auto last=distance/stride;
    // Fixed DuckDB 1.4.3 casts its generated-row index through signed int64.
    // Reject an unrepresentable complete domain instead of silently truncating.
    require(last<uint64_t(INT64_MAX),"integer series exceeds native signed row-index contract");
    return last+1;
}
std::vector<uint32_t> validate_local_plan(const LocalPlan &plan) {
    require(plan.version >= 1 && plan.version <= 70, "unsupported version");
    require((plan.version>=35 || !plan.inputs.empty()) && plan.inputs.size() <= 10000 && !plan.nodes.empty() && plan.nodes.size() <= 10000 &&
        !plan.outputs.empty() && plan.outputs.size() <= 10000, "invalid graph size");
    std::map<uint32_t, const Schema *> ports;
    for (const auto &port : plan.inputs) {
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::SmallInt || plan.version>=21,"SMALLINT input requires v21");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::Float || plan.version>=22,"FLOAT input requires v22");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::Uuid || plan.version>=40,"UUID input requires v40");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::Blob || plan.version>=41,"BLOB input requires v41");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::Timestamp || plan.version>=42,"TIMESTAMP input requires v42");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::Time || plan.version>=43,"TIME input requires v43");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::TinyInt || plan.version>=44,"TINYINT input requires v44");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::UTinyInt || plan.version>=44,"UTINYINT input requires v44");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::USmallInt || plan.version>=44,"USMALLINT input requires v44");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::UInteger || plan.version>=44,"UINTEGER input requires v44");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::UBigInt || plan.version>=44,"UBIGINT input requires v44");
        for(const auto &field:port.schema)require(field.type.kind!=TypeKind::TimestampTz || plan.version>=43,"TIMESTAMP WITH TIME ZONE input requires v43");
        validate_schema(port.schema); require(ports.emplace(port.id, &port.schema).second, "duplicate input port");
    }
    std::map<uint32_t, const LocalPlanNode *> nodes;
    for (const auto &node : plan.nodes) {
        require(node.kind==LocalNodeKind::GroupingSets || (node.grouping_sets.empty() && node.grouping_functions.empty()),"grouping metadata on other operator");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::SmallInt || plan.version>=21,"SMALLINT output requires v21");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::Float || plan.version>=22,"FLOAT output requires v22");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::Uuid || plan.version>=40,"UUID output requires v40");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::Blob || plan.version>=41,"BLOB output requires v41");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::Timestamp || plan.version>=42,"TIMESTAMP output requires v42");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::Time || plan.version>=43,"TIME output requires v43");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::TinyInt || plan.version>=44,"TINYINT output requires v44");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::UTinyInt || plan.version>=44,"UTINYINT output requires v44");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::USmallInt || plan.version>=44,"USMALLINT output requires v44");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::UInteger || plan.version>=44,"UINTEGER output requires v44");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::UBigInt || plan.version>=44,"UBIGINT output requires v44");
        for(const auto &field:node.schema)require(field.type.kind!=TypeKind::TimestampTz || plan.version>=43,"TIMESTAMP WITH TIME ZONE output requires v43");
        validate_schema(node.schema); require(nodes.emplace(node.id, &node).second, "duplicate node");
    }
    std::map<uint32_t, unsigned> state;
    std::set<uint32_t> used_ports;
    std::vector<uint32_t> order;
    std::function<void(uint32_t, unsigned)> visit = [&](uint32_t id, unsigned depth) {
        require(depth < 256, "graph too deep");
        auto found = nodes.find(id); require(found != nodes.end(), "missing node");
        require(state[id] != 1, "cycle"); if (state[id] == 2) return;
        state[id] = 1; const auto &node = *found->second;
        std::vector<const Schema *> inputs;
        for (auto child : node.children) { visit(child, depth + 1); inputs.push_back(&nodes.at(child)->schema); }
        require(node.kind!=LocalNodeKind::PartitionSort || plan.version>=39,"partition sort requires v39");
        const auto contract=operator_contract(node.kind);
        require(ranking_type(node.kind).kind!=TypeKind::Double || plan.version>=46,"fractional rankings require v46");
        require(node.window_rankings.empty() || (plan.version>=18 && is_window_node(node.kind) && !is_ranking_node(node.kind)),"mixed rankings require v18 aggregate window");
        require(node.window_offsets.empty() || (plan.version>=45 && is_window_node(node.kind) && !is_ranking_node(node.kind)),"offset windows require v45 aggregate window");
        require(unsigned(node.window_exclusion)<=unsigned(LocalWindowExclusion::Ties),"invalid window exclusion");
        require(node.window_exclusion==LocalWindowExclusion::NoOthers || (plan.version>=48 && is_window_node(node.kind) && !is_ranking_node(node.kind)),"window exclusion requires v48 aggregate window");
        require(node.window_values.empty() || (plan.version>=49 && is_window_node(node.kind) && !is_ranking_node(node.kind)),"frame value windows require v49 aggregate window");
        require(!node.mark_true_only || (plan.version>=66 && node.kind==LocalNodeKind::LeftMarkJoin),"truth-only Mark requires v66 Mark node");
        if(node.frame_initialization_only) {
            require(plan.version>=65 && node.kind==LocalNodeKind::WindowAggregate,"frame initialization-only requires v65 WindowAggregate");
            require(node.aggregates.empty(),"frame initialization-only cannot contain aggregates");
            require(bool(node.rows_frame)!=bool(node.range_frame),"frame initialization-only requires exactly one frame");
            require(!node.window_offsets.empty() || !node.window_values.empty(),"frame initialization-only needs frameless functions");
            require(std::all_of(node.window_values.begin(),node.window_values.end(),[](const auto &value){return value.kind==LocalValueWindowKind::Ntile;}),"frame initialization-only value functions must be NTILE");
        }
        if(node.range_frame){
            const auto &f=*node.range_frame;using B=LocalWindowBoundary;
            require(plan.version>=55 && (node.kind==LocalNodeKind::WindowRange || node.frame_initialization_only) && !node.rows_frame,"RANGE requires v55 and exclusive frame");
            const bool calendar=f.start_calendar || f.end_calendar;
            const bool offset=f.start_offset || f.end_offset || calendar;
            require(!calendar || (plan.version>=59 && !f.start_offset && !f.end_offset),"calendar RANGE version/exclusivity");
            require(!offset || node.sort_keys.size()==1,"RANGE offsets require one order key");
            require(unsigned(f.start)<=unsigned(B::Following) && unsigned(f.end)>=unsigned(B::Preceding) && unsigned(f.end)<=unsigned(B::UnboundedFollowing) && f.start<=f.end,"invalid RANGE boundaries");
            auto exact=[](DataType t){return t.kind!=TypeKind::Double && t.kind!=TypeKind::Float && (numeric(t) || widened_integer_type(t)!=t);};
            bool floating=false;
            if(offset){expression(node.sort_keys[0].expression,inputs,0,plan.version);auto key=node.sort_keys[0].expression->type;floating=key.kind==TypeKind::Float || key.kind==TypeKind::Double;require(calendar?(key.kind==TypeKind::Date || key.kind==TypeKind::Timestamp || (plan.version>=60 && key.kind==TypeKind::Time) || (plan.version>=62 && key.kind==TypeKind::TimestampTz)):(exact(key) || (plan.version>=56 && floating)),"RANGE order type/version");}
            for(const auto &item:{std::make_pair(f.start,&f.start_offset),std::make_pair(f.end,&f.end_offset)}){
                require(calendar?!bool(*item.second):(bool(*item.second)==(item.first==B::Preceding || item.first==B::Following)),"RANGE offset arity");
                if(*item.second){expression(**item.second,{},0,plan.version);require(exact((**item.second)->type) || (plan.version>=56 && floating && numeric((**item.second)->type)),"RANGE offset type/version");}
            }
            for(const auto &item:{std::make_pair(f.start,&f.start_calendar),std::make_pair(f.end,&f.end_calendar)}){
                if(calendar)require(bool(*item.second)==(item.first==B::Preceding || item.first==B::Following),"calendar RANGE offset arity");
                if(*item.second){const auto &value=**item.second;require(value.infinity>=-1 && value.infinity<=1 && (!value.infinity || (!value.months && !value.days && !value.micros)),"invalid calendar infinity");
                    std::function<void(const LocalCalendarOffset &,unsigned)> calendar=[&](const LocalCalendarOffset &v,unsigned depth){
                        require(depth<64 && v.operation<=6 && (!v.operation || plan.version>=64),"calendar expression version/depth/operation");
                        require(v.operation==0 || (!v.months && !v.days && !v.micros && !v.infinity),"calendar expression literal metadata");
                        const unsigned arity=v.operation==2 || v.operation==3?2:v.operation>=4?1:0;
                        require(v.arguments.size()==arity && bool(v.factor)==(v.operation==5 || v.operation==6),"calendar expression arity/factor");
                        require(v.infinity>=-1 && v.infinity<=1 && (!v.infinity || (!v.months && !v.days && !v.micros)),"calendar expression infinity");
                        require(node.sort_keys[0].expression->type.kind!=TypeKind::TimestampTz || (!v.months && !v.days),"TIMESTAMPTZ calendar RANGE requires owned session timezone semantics");
                        if(v.factor){expression(*v.factor,{},0,plan.version);require((*v.factor)->type.kind==TypeKind::Double,"calendar factor requires DOUBLE");}
                        for(const auto &child:v.arguments)calendar(child,depth+1);
                    };calendar(value,0);}
            }
        }
        if(node.rows_frame){
            const auto &f=*node.rows_frame;using B=LocalWindowBoundary;
            require(!f.groups || plan.version>=48,"GROUPS requires v48");
            require(plan.version>=19 && (node.kind==LocalNodeKind::WindowRows || node.frame_initialization_only),"explicit ROWS frame requires v19 WindowRows");
            require(unsigned(f.start)<=unsigned(B::Following) && unsigned(f.end)>=unsigned(B::Preceding) && unsigned(f.end)<=unsigned(B::UnboundedFollowing) && f.start<=f.end,"invalid ROWS boundaries");
            require(f.start_offset<=INT64_MAX && f.end_offset<=INT64_MAX,"ROWS offset range");
            require((f.start==B::Preceding || f.start==B::Following || !f.start_offset) && (f.end==B::Preceding || f.end==B::Following || !f.end_offset),"unused ROWS offset");
            for(const auto &item:{std::make_pair(f.start,std::make_pair(f.start_offset,&f.start_expression)),std::make_pair(f.end,std::make_pair(f.end_offset,&f.end_expression))})if(*item.second.second){
                require(plan.version>=65 && !item.second.first && (item.first==B::Preceding || item.first==B::Following),"ROWS expression version/offset/boundary");
                expression(**item.second.second,{},0,plan.version);const auto type=(**item.second.second)->type.kind;
                require(type==TypeKind::BigInt || type==TypeKind::Integer || type==TypeKind::SmallInt,"ROWS expression requires signed integer");
            }
        }
        const bool set_operation=node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll || node.kind==LocalNodeKind::Except || node.kind==LocalNodeKind::ExceptAll;
        require(!set_operation || plan.version>=6,"set operation requires v6");
        const bool outer=node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin;
        const bool anti=node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin;
        require(node.kind!=LocalNodeKind::LeftSemiJoin || plan.version>=14,"semi Join requires v14");
        require((!outer && !anti) || plan.version>=5,"outer Join requires v5");
        require(node.kind!=LocalNodeKind::NestedLoopJoin || plan.version>=4,"nested loop Join requires v4");
        require(inputs.size()>=contract.min_children && inputs.size()<=contract.max_children,"operator child arity");
        require(node.kind==LocalNodeKind::Sort || node.kind==LocalNodeKind::PartitionSort || node.kind==LocalNodeKind::LocalTopK || is_ranking_node(node.kind) || (plan.version>=10 && is_window_node(node.kind)) || node.sort_keys.empty(),"sort keys on other operator");
        require(node.kind==LocalNodeKind::Limit || node.kind==LocalNodeKind::LocalTopK || (!node.limit && !node.offset),"limit on other operator");
        require((node.kind!=LocalNodeKind::Sort && node.kind!=LocalNodeKind::Limit) || plan.version>=2,"operator requires v2");
        if (node.kind == LocalNodeKind::Input) {
            require(inputs.empty() && ports.count(node.input_port) && node.schema == *ports.at(node.input_port), "input port schema");
            require(!node.predicate && node.expressions.empty() && node.aggregates.empty(), "input has computation");
            used_ports.insert(node.input_port);
        } else {
            require(!node.input_port, "port on non-input node");
            if (node.predicate) {
                expression(*node.predicate, inputs,0,plan.version);
                require((*node.predicate)->type == DataType{TypeKind::Boolean}, "predicate type");
            }
            auto output_inputs=inputs;std::vector<Schema> extended;
            if(outer){
                extended.resize(2);
                for(size_t side=0;side<2;++side)if(node.kind==LocalNodeKind::FullJoin || (node.kind==LocalNodeKind::LeftJoin?side==1:side==0)){
                    extended[side]=*inputs[side];for(auto &field:extended[side])field.nullable=true;
                    output_inputs[side]=&extended[side];
                }
            }
            for (const auto &e : node.expressions) {
                expression(e, output_inputs,0,plan.version);
                if(anti){
                    std::function<void(const Expression &)> retained=[&](const Expression &value){
                        if(value->kind==ExpressionKind::Column)require(value->relation_id==(node.kind==LocalNodeKind::RightAntiJoin?1u:0u),"anti Join output references non-preserved side");
                        for(const auto &child:value->children)retained(child);
                    };retained(e);
                }
            }
            if (node.kind != LocalNodeKind::Aggregate && node.kind != LocalNodeKind::GroupingSets && (is_ranking_node(node.kind) || !is_window_node(node.kind))) require(node.aggregates.empty(), "aggregates on non-aggregate node");
            switch (node.kind) {
            case LocalNodeKind::IntegerSeries:
                require(plan.version>=63 && !node.predicate && (node.schema.size()==1 || node.schema.size()==2) && node.expressions.size()==3,"integer series requires v63 and one value/optional ordinal");
                require(!node.schema[0].nullable && (node.schema[0].type.kind==TypeKind::Integer || node.schema[0].type.kind==TypeKind::BigInt),"integer series output type/nullability");
                if(node.schema.size()==2)require(node.schema[1].type==DataType{} && !node.schema[1].nullable,"integer series ordinality must be BIGINT NOT NULL");
                for(const auto &value:node.expressions)require(value->type==node.schema[0].type,"integer series bound type mismatch");
                (void)integer_series_cardinality(node);
                break;
            case LocalNodeKind::Values:
                require((node.children.empty() || plan.version>=57) && plan.version>=52 && !node.predicate && !node.expressions.empty() && node.expressions.size()<=10000 && node.expressions.size()%node.schema.size()==0,"VALUES requires v52 and complete row-major expressions");
                for(size_t i=0;i<node.expressions.size();++i){
                    const auto &value=node.expressions[i];const auto &field=node.schema[i%node.schema.size()];
                    require(value->type==field.type && (field.nullable || !value->nullable),"VALUES field type/nullability mismatch");
                }
                break;
            case LocalNodeKind::Empty:
                require(plan.version>=35 && !node.predicate && node.expressions.empty(),"empty relation requires v35 and only Schema");break;
            case LocalNodeKind::LocalTopK: case LocalNodeKind::PartitionSort: case LocalNodeKind::Sort: case LocalNodeKind::Limit:
                require(!node.predicate && node.expressions.empty() && node.schema==*inputs[0],"sort/limit schema contract");
                if(node.kind==LocalNodeKind::LocalTopK){
                    require(plan.version>=24 && node.limit && *node.limit<=uint64_t(INT64_MAX) && !node.offset,"local TopK requires v24 and fixed nonnegative K without offset");
                }
                if(node.kind==LocalNodeKind::Sort || node.kind==LocalNodeKind::PartitionSort || node.kind==LocalNodeKind::LocalTopK) {
                    require(!node.sort_keys.empty(),"empty sort keys");
                    for(const auto &key:node.sort_keys)expression(key.expression,inputs,0,plan.version);
                } else require(node.offset<=uint64_t(INT64_MAX) && (!node.limit || *node.limit<=uint64_t(INT64_MAX)),"limit range");
                break;
            case LocalNodeKind::Filter:
                require(inputs.size() == 1 && node.predicate && node.schema == *inputs[0] && node.expressions.empty(), "filter contract"); break;
            case LocalNodeKind::Project: case LocalNodeKind::InnerJoin: case LocalNodeKind::NestedLoopJoin:
            case LocalNodeKind::LeftJoin: case LocalNodeKind::RightJoin: case LocalNodeKind::FullJoin:
            case LocalNodeKind::LeftSemiJoin: case LocalNodeKind::LeftAntiJoin: case LocalNodeKind::RightAntiJoin:
                require(inputs.size() == (node.kind == LocalNodeKind::Project ? 1 : 2) &&
                    (outer || anti || node.kind==LocalNodeKind::NestedLoopJoin || bool(node.predicate) == (node.kind == LocalNodeKind::InnerJoin)) &&
                    node.schema.size() == node.expressions.size(), "project/join contract");
                for (size_t i = 0; i < node.schema.size(); ++i) output_expression(node.schema[i], node.expressions[i]);
                break;
            case LocalNodeKind::Intersect:case LocalNodeKind::IntersectAll:case LocalNodeKind::Except:case LocalNodeKind::ExceptAll:
            case LocalNodeKind::UnionAll:
                require(inputs.size() >= 2 && !node.predicate && node.expressions.empty(), "union contract");
                for (const auto *schema : inputs) require(*schema == node.schema, "union schema");
                break;
            case LocalNodeKind::WindowPercentRank:case LocalNodeKind::WindowCumeDist:
            case LocalNodeKind::WindowDenseRank:case LocalNodeKind::WindowRowNumber:
                require(plan.version>=11,"ranking family requires v11");
                [[fallthrough]];
            case LocalNodeKind::WindowRank:
                require(plan.version>=9 && !node.predicate && node.schema.size()==inputs[0]->size()+1,"rank window contract");
                require(std::equal(inputs[0]->begin(),inputs[0]->end(),node.schema.begin()) && node.schema.back().type==ranking_type(node.kind) && !node.schema.back().nullable,"rank output schema");
                for(const auto &key:node.sort_keys)expression(key.expression,inputs,0,plan.version);
                break;
            case LocalNodeKind::WindowRows:case LocalNodeKind::WindowRange:
                require(plan.version>=10,"cumulative window requires v10");
                [[fallthrough]];
            case LocalNodeKind::WindowAggregate:
                for(const auto &key:node.sort_keys)expression(key.expression,inputs,0,plan.version);
                require(plan.version>=7 && !node.predicate && (!node.aggregates.empty() || !node.window_offsets.empty() || !node.window_values.empty()) &&
                    node.schema.size()==inputs[0]->size()+node.aggregates.size()+node.window_rankings.size()+node.window_offsets.size()+node.window_values.size(),"whole-partition window contract");
                require(std::equal(inputs[0]->begin(),inputs[0]->end(),node.schema.begin()),"window must retain child fields");
                for(size_t i=0;i<node.aggregates.size();++i){
                    const auto &a=node.aggregates[i];
                    require(a.kind!=LocalAggregateKind::Average || plan.version>=8,"window AVG requires v8");
                    require((a.arguments.empty() || plan.version>=32) && !a.distinct && ((plan.version>=33 && is_pair_statistical_aggregate(a.kind)) || (plan.version>=23 && is_statistical_aggregate(a.kind)) || (plan.version>=10 && a.kind==LocalAggregateKind::StddevSamp) || a.kind==LocalAggregateKind::Average || a.kind==LocalAggregateKind::Sum || a.kind==LocalAggregateKind::Count || a.kind==LocalAggregateKind::CountStar || a.kind==LocalAggregateKind::Min || a.kind==LocalAggregateKind::Max),"unsupported window aggregate");
                    aggregate_result(node.schema[inputs[0]->size()+i],a,inputs,plan.version);
                }
                for(size_t i=0;i<node.window_rankings.size();++i){
                    require(is_ranking_node(node.window_rankings[i]),"invalid mixed ranking kind");
                    const auto &field=node.schema[inputs[0]->size()+node.aggregates.size()+i];
                    require(ranking_type(node.window_rankings[i]).kind!=TypeKind::Double || plan.version>=46,"mixed fractional rankings require v46");
                    require(field.type==ranking_type(node.window_rankings[i]) && !field.nullable,"mixed ranking output schema");
                }
                for(size_t i=0;i<node.window_offsets.size();++i){
                    const auto &w=node.window_offsets[i];
                    for(const auto &arg:{w.value,w.offset,w.default_value}){
                        expression(arg,inputs,0,plan.version);
                        require(plan.version>=50 || !expression_requires_acceptance(arg),"offset window fallible arguments require v50 lazy evaluation");
                    }
                    require(w.offset->type==DataType{TypeKind::Integer} && w.value->type==w.default_value->type,"offset window argument types");
                    const auto &field=node.schema[inputs[0]->size()+node.aggregates.size()+node.window_rankings.size()+i];
                    require(field.type==w.value->type && field.nullable,"offset window output schema");
                }
                for(size_t i=0;i<node.window_values.size();++i){
                    const auto &w=node.window_values[i];require(unsigned(w.kind)<=unsigned(plan.version>=54?LocalValueWindowKind::Ntile:LocalValueWindowKind::Nth),"invalid frame value function");
                    expression(w.value,inputs,0,plan.version);require(w.kind!=LocalValueWindowKind::Ntile || w.value->type==DataType{TypeKind::Integer},"NTILE requires INTEGER bucket expression");require(plan.version>=51 || !expression_requires_acceptance(w.value),"frame value fallible argument requires v51 lazy evaluation");
                    require(bool(w.index)==(w.kind==LocalValueWindowKind::Nth),"frame value index arity");
                    if(w.index){expression(*w.index,inputs,0,plan.version);require((*w.index)->type==DataType{TypeKind::Integer} && (plan.version>=51 || !expression_requires_acceptance(*w.index)),"frame value index type/evaluation");}
                    const auto &field=node.schema[inputs[0]->size()+node.aggregates.size()+node.window_rankings.size()+node.window_offsets.size()+i];
                    require(field.type==w.value->type && field.nullable,"frame value output schema");
                }
                break;
            case LocalNodeKind::LeftMarkJoin:
                require(plan.version>=15 && inputs.size()==2 && !inputs[1]->empty() && node.schema.size()==inputs[0]->size()+1 && node.expressions.empty() && node.predicate,"mark Join contract");
                for(size_t i=0;i<inputs[0]->size();++i)require(node.schema[i]==(*inputs[0])[i],"mark Join left prefix");
                if(node.mark_true_only){
                    std::function<bool(const Expression &,uint32_t)> side=[&](const Expression &e,uint32_t input){if(e->kind==ExpressionKind::Column && e->relation_id!=input)return false;for(const auto &child:e->children)if(!side(child,input))return false;return true;};
                    std::function<void(const Expression &)> conjunct=[&](const Expression &e){
                        if(e->kind==ExpressionKind::And){for(const auto &child:e->children)conjunct(child);return;}
                        require(e->kind==ExpressionKind::Compare && e->children.size()==2 && side(e->children[0],0) && side(e->children[1],1),"truth-only Mark requires conjunctive left/right comparisons");
                    };conjunct(*node.predicate);
                }else{
                    require(inputs[1]->size()==1 && (*node.predicate)->kind==ExpressionKind::Compare,"nullable Mark requires single column/comparison");
                    require((*node.predicate)->name=="=" || plan.version>=47,"ordered/unequal mark comparisons require v47");
                }
                require(node.schema.back().type==DataType{TypeKind::Boolean} && node.schema.back().nullable!=node.mark_true_only,"mark Join BOOLEAN nullability");
                break;
            case LocalNodeKind::ScalarSubquery:
                require(plan.version>=13 && inputs.size()==1 && inputs[0]->size()==1 && node.schema.size()==1 &&
                    node.schema[0].type==inputs[0]->front().type && node.schema[0].nullable && !node.predicate && node.expressions.empty(),"scalar subquery contract");
                break;
            case LocalNodeKind::GroupingSets:
                require(plan.version>=12 && !node.grouping_sets.empty(),"grouping sets require v12 and explicit sets");
                for(const auto &set:node.grouping_sets){std::set<uint32_t> seen;for(auto key:set)require(key<node.expressions.size() && seen.insert(key).second,"invalid grouping set key");}
                for(size_t i=0;i<node.grouping_functions.size();++i){
                    const auto &keys=node.grouping_functions[i];require(!keys.empty() && keys.size()<32,"GROUPING argument count");
                    for(auto key:keys)require(key<node.expressions.size(),"GROUPING key outside domain");
                    const auto &field=node.schema.at(node.expressions.size()+node.aggregates.size()+i);
                    require(field.type==DataType{} && !field.nullable,"GROUPING output contract");
                }
                for(size_t i=0;i<node.expressions.size();++i)require(node.schema[i].nullable,"grouping set keys must allow subtotal NULL");
                [[fallthrough]];
            case LocalNodeKind::Aggregate:
                require(inputs.size() == 1 && !node.predicate && (!node.aggregates.empty() || !node.expressions.empty() || node.kind==LocalNodeKind::GroupingSets) &&
                    node.schema.size() == node.expressions.size() + node.aggregates.size() + node.grouping_functions.size(), "aggregate contract");
                for (size_t i = 0; i < node.expressions.size(); ++i) output_expression(node.schema[i], node.expressions[i]);
                for (size_t i = 0; i < node.aggregates.size(); ++i) {
                    const auto &a = node.aggregates[i]; const auto &field = node.schema[node.expressions.size() + i];
                    aggregate_result(field,a,inputs,plan.version);
                }
                break;
            default: require(false, "unknown node kind");
            }
        }
        state[id] = 2; order.push_back(id);
    };
    std::set<uint32_t> outputs; bool required_output = false;
    for (const auto &port : plan.outputs) {
        require(outputs.insert(port.id).second, "duplicate output port");
        required_output |= port.required; visit(port.node, 0);
    }
    require(required_output && order.size() == nodes.size() && used_ports.size() == ports.size(), "unused node/port or no required output");
    return order;
}
std::vector<uint32_t> local_input_ports(const LocalPlan &plan, uint32_t root) {
    std::map<uint32_t,const LocalPlanNode *> nodes;
    for(const auto &node:plan.nodes)nodes.emplace(node.id,&node);
    std::set<uint32_t> seen,ports;
    std::function<void(uint32_t)> visit=[&](uint32_t id){
        if(!seen.insert(id).second)return;
        require(nodes.count(id),"missing input traversal node");
        const auto &node=*nodes.at(id);
        if(node.kind==LocalNodeKind::Input)ports.insert(node.input_port);
        else for(auto child:node.children)visit(child);
    };
    visit(root);return {ports.begin(),ports.end()};
}
bool is_statistical_aggregate(LocalAggregateKind kind) {
    return kind==LocalAggregateKind::StddevSamp || kind==LocalAggregateKind::VarianceSamp || kind==LocalAggregateKind::VariancePop || kind==LocalAggregateKind::StddevPop;
}
bool is_pair_statistical_aggregate(LocalAggregateKind kind) {
    return kind==LocalAggregateKind::CovarianceSamp || kind==LocalAggregateKind::CovariancePop || kind==LocalAggregateKind::Correlation || kind==LocalAggregateKind::RegressionAvgX || kind==LocalAggregateKind::RegressionAvgY;
}
bool supports_partial_merge(const LocalAggregate &aggregate) {
    if(aggregate.distinct)return false;
    if(!aggregate.arguments.empty())return aggregate.kind==LocalAggregateKind::Count;
    switch(aggregate.kind){
    case LocalAggregateKind::Sum:case LocalAggregateKind::Count:case LocalAggregateKind::CountStar:
    case LocalAggregateKind::Min:case LocalAggregateKind::Max:return true;
    case LocalAggregateKind::StddevSamp:case LocalAggregateKind::Average:
    case LocalAggregateKind::VarianceSamp:case LocalAggregateKind::VariancePop:case LocalAggregateKind::StddevPop:
    case LocalAggregateKind::CovarianceSamp:case LocalAggregateKind::CovariancePop:case LocalAggregateKind::Correlation:case LocalAggregateKind::RegressionAvgX:case LocalAggregateKind::RegressionAvgY:return false;
    }
    throw std::invalid_argument("unknown aggregate capability");
}
} // namespace cspark
