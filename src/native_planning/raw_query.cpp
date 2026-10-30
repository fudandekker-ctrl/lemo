#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/optimizer.hpp"
#include "query_internal.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/plan/native_aggregate.hpp"
#include "cspark/plan/native_scalar.hpp"
#include <duckdb/main/config.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/common/enums/optimizer_type.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/parsed_expression_iterator.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/query_node/set_operation_node.hpp>
#include <duckdb/parser/tableref/basetableref.hpp>
#include <duckdb/parser/tableref/subqueryref.hpp>
#include <duckdb/parser/tableref/joinref.hpp>
#include <duckdb/parser/tableref/expressionlistref.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/window_expression.hpp>
#include <duckdb/parser/expression/subquery_expression.hpp>
#include <set>

namespace cspark {
namespace {
namespace d=duckdb;
void require(bool condition,const std::string &reason) {
    if(!condition)throw NativeQueryPlanningError("sql_admission","unsupported_sql",reason);
}
// This is a pre-Binder admission boundary, not an alternative name/type binder.
// Only registered fixed sources and existing public native value functions can
// reach catalog lookup; the native Binder retains all SQL meaning and typing.
class Admission {
public:
    explicit Admission(const TableCatalog &fixed) {
        require(fixed.size()<=128,"fixed source limit");
        for(const auto &entry:fixed)
            require(available_.emplace(d::Identifier(entry.first),entry.first).second,"ambiguous fixed source identity");
    }
    void query(d::QueryNode &node,const d::identifier_set_t &outer={},unsigned depth=0) {
        count(depth);auto visible=outer;
        for(auto &entry:node.cte_map.map){
            require(bool(entry.second->query_node),"missing CTE query");
            query(*entry.second->query_node,visible,depth+1);visible.insert(entry.first);
        }
        const auto expr=[&](d::unique_ptr<d::ParsedExpression> &value){if(value)expression(*value,visible,depth+1);};
        if(node.type==d::QueryNodeType::SELECT_NODE){
            auto &select=node.Cast<d::SelectNode>();require(!select.sample,"sampling is not admitted");
            for(auto &value:select.select_list)expr(value);for(auto &value:select.groups.group_expressions)expr(value);
            expr(select.where_clause);expr(select.having);expr(select.qualify);
            if(select.from_table)table(*select.from_table,visible,depth+1);
        } else if(node.type==d::QueryNodeType::SET_OPERATION_NODE){
            for(auto &child:node.Cast<d::SetOperationNode>().children)query(*child,visible,depth+1);
        } else require(false,"only SELECT and nonrecursive set queries are admitted");
        for(const auto &modifier:node.modifiers)
            require(modifier->type==d::ResultModifierType::LIMIT_MODIFIER || modifier->type==d::ResultModifierType::ORDER_MODIFIER || modifier->type==d::ResultModifierType::DISTINCT_MODIFIER,"unsupported result modifier");
        d::ParsedExpressionIterator::EnumerateQueryNodeModifiers(node,expr);
    }
    std::set<std::string> used;
private:
    d::identifier_map_t<std::string> available_;
    size_t nodes_=0;
    void count(unsigned depth){require(depth<64 && ++nodes_<=100000,"SQL tree limit");}
    void expression(d::ParsedExpression &value,const d::identifier_set_t &visible,unsigned depth){
        count(depth);
        require(value.GetExpressionClass()!=d::ExpressionClass::PARAMETER && value.GetExpressionClass()!=d::ExpressionClass::LAMBDA,"unbound parameters and lambdas are not admitted");
        if(value.GetExpressionClass()==d::ExpressionClass::FUNCTION){
            const auto &function=value.Cast<d::FunctionExpression>();const auto &qualified=function.GetQualifiedName();
            require(qualified.Path().size()==1 && !function.ExportState(),"qualified/private function lookup is not admitted");
            const auto name=d::StringUtil::Lower(function.FunctionName().GetIdentifierName());bool admitted=false;
            if(function.IsOperator())admitted=name=="+" || name=="-" || name=="*" || name=="/" || name=="//" || name=="%" || name=="||";
            else if(name=="row" || name=="struct_pack")admitted=true;
            else if(name=="sha256")admitted=function.GetArguments().size()==1; // Fixed-kernel pure VARCHAR/BLOB digest.
            else {
                try{(void)native_scalar_contract(name,function.GetArguments().size());admitted=true;}catch(const std::invalid_argument &){}
                if(!admitted)try{native_aggregate_contract(name,function.GetArguments().size(),function.Distinct());admitted=true;}catch(const std::invalid_argument &){}
            }
            require(admitted,"function is outside the native SQL admission contract: "+name);
        } else if(value.GetExpressionClass()==d::ExpressionClass::WINDOW){
            const auto &window=value.Cast<d::WindowExpression>();
            require(window.GetQualifiedName().Path().size()==1 && !window.Distinct() && !window.IgnoreNulls() && window.ArgOrders().empty(),"unsupported window modifiers");
            const auto name=d::StringUtil::Lower(window.FunctionName().GetIdentifierName());
            try{native_window_contract(name,window.GetArguments().size(),bool(window.Filter()));}catch(const std::invalid_argument &error){require(false,error.what());}
        } else if(value.GetExpressionClass()==d::ExpressionClass::SUBQUERY){
            auto &subquery=value.Cast<d::SubqueryExpression>();require(subquery.Subquery() && subquery.Subquery()->node,"missing scalar subquery");
            query(*subquery.Subquery()->node,visible,depth+1);
        }
        d::ParsedExpressionIterator::EnumerateChildren(value,[&](d::ParsedExpression &child){expression(child,visible,depth+1);});
    }
    void table(d::TableRef &ref,const d::identifier_set_t &visible,unsigned depth){
        count(depth);require(!ref.sample && !ref.external_dependency,"external or sampled table reference");
        switch(ref.type){
        case d::TableReferenceType::EMPTY_FROM:return;
        case d::TableReferenceType::BASE_TABLE:{
            const auto &base=ref.Cast<d::BaseTableRef>();require(base.GetQualifiedName().Path().size()==1 && !base.at_clause,"only unqualified fixed table identities are admitted");
            if(visible.count(base.Table()))return;
            const auto found=available_.find(base.Table());require(found!=available_.end(),"table is not an explicitly fixed source: "+base.Table().GetIdentifierName());used.insert(found->second);return;
        }
        case d::TableReferenceType::SUBQUERY:query(*ref.Cast<d::SubqueryRef>().subquery->node,visible,depth+1);return;
        case d::TableReferenceType::JOIN:{
            auto &join=ref.Cast<d::JoinRef>();require(!join.ranking_expression && join.duplicate_eliminated_columns.empty(),"unsupported Join metadata");
            table(*join.left,visible,depth+1);table(*join.right,visible,depth+1);if(join.condition)expression(*join.condition,visible,depth+1);return;
        }
        case d::TableReferenceType::EXPRESSION_LIST:
            for(auto &row:ref.Cast<d::ExpressionListRef>().values)for(auto &value:row)expression(*value,visible,depth+1);return;
        default:require(false,"raw table functions and other external table references are not admitted");
        }
    }
};
}
native_query_detail::AdmittedNativeSql native_query_detail::admit_physical_sql(
    const std::string &sql, const TableCatalog &fixed) {
    require(!sql.empty() && sql.size() <= 65536 && sql.find('\0') == std::string::npos,
        "invalid SQL bytes");
    auto parser = d::Parser::GetBuiltinParser();
    parser.ParseQuery(sql);
    require(parser.statements.size() == 1 &&
        parser.statements[0]->type == d::StatementType::SELECT_STATEMENT,
        "exactly one SELECT statement is required");
    Admission admission(fixed);
    admission.query(*parser.statements[0]->Cast<d::SelectStatement>().node);
    AdmittedNativeSql result;
    result.statement = std::move(parser.statements[0]);
    result.sources.assign(admission.used.begin(), admission.used.end());
    return result;
}

} // namespace cspark
