#include "cspark/native_planning/catalyst_query.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "../native_query_fixture.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace cspark;
namespace c=cspark::catalyst;
namespace d=duckdb;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f,const std::string &fragment) {
    try { f(); } catch (const std::exception &error) { if(std::string(error.what()).find(fragment)!=std::string::npos)return;throw; }
    throw std::runtime_error("expected ingress refusal");
}
void scan_filter_project(d::Connection &connection) {
    Schema schema{{7,"k",{TypeKind::BigInt},false},{31,"v",{TypeKind::Varchar},true}};
    TableDefinition table({"must_not_be_opened.parquet"},schema);
    auto query=test::scan_query_fixture("physical_table",table);
    auto key=test::query_column(query,1,"k"),text=test::query_column(query,1,"v");
    query.native_blocks[0].filter=comparison_expression(">",key,integer_expression(2));
    test::query_outputs(query,{{"value_out",text},{"key_out",key},{"again",text}});
    auto first=build_catalyst_query(connection,query),second=build_catalyst_query(connection,query);
    auto project=std::dynamic_pointer_cast<const c::Project>(first);check(project && project->resolved(),"permanent Project is resolved without whole-query analysis");
    auto filter=std::dynamic_pointer_cast<const c::Filter>(project->child());check(bool(filter),"permanent Filter remains a real tree node");
    auto alias=std::dynamic_pointer_cast<const c::SubqueryAlias>(filter->child());check(bool(alias),"permanent relation alias");
    auto scan=std::dynamic_pointer_cast<const c::DataSourceV2Relation>(alias->child());check(bool(scan),"permanent DataSourceV2Relation, not temporary LP Scan");
    auto metadata=std::dynamic_pointer_cast<const NativeQueryTable>(scan->table());check(metadata && metadata->relation().table=="physical_table" && metadata->relation().definition.files.empty() && metadata->capabilities().empty() && metadata->capabilities().empty(),"fixed metadata retained and no reader capability fabricated");
    check(filter->output()[0]->expr_id()==alias->output()[0]->expr_id() && project->output()[0]->expr_id()!=project->output()[2]->expr_id() && project->output()[0]->expr_id()!=second->output()[0]->expr_id(),"filter preserves IDs, PG targets and adapter invocations get fresh alias identities");
    const auto expressions=project->project_list();auto selected=std::dynamic_pointer_cast<const c::Alias>(expressions[0]);check(selected && selected->child()->references().contains(*alias->output()[1]),"PG noncontiguous column ID selects actual second attribute without name rebinding");
    auto native=CatalystExpressionCompiler(connection,c::AttributeSeq(filter->output())).compile(selected->child());check(native->GetReturnType()==d::LogicalType::VARCHAR,"permanent reference is consumed by actual native compiler");
    rejects([&] { scan->compute_stats(c::StatisticsOptions{}); },"SupportsRead/Scan");
    auto malformed=query;auto changed=std::make_shared<BoundExpression>(*text);changed->column_id=999;test::query_outputs(malformed,{{"bad",changed}});rejects([&] { build_catalyst_query(connection,malformed); },"column");
    auto duplicates=query;test::query_outputs(duplicates,{{"duplicate",text},{"duplicate",key}});rejects([&] { build_catalyst_query(connection,duplicates); },"invalid/duplicate column");
    auto nary=query;auto conjunction=std::make_shared<BoundExpression>(*query.native_blocks[0].filter);conjunction->kind=ExpressionKind::And;conjunction->name.clear();conjunction->children={query.native_blocks[0].filter,query.native_blocks[0].filter,query.native_blocks[0].filter};nary.native_blocks[0].filter=conjunction;rejects([&] { build_catalyst_query(connection,nary); },"boolean arity");
    auto scalar_query=query;test::query_outputs(scalar_query,{{"sum",arithmetic_expression(ExpressionKind::Add,key,integer_expression(1))}});rejects([&] { build_catalyst_query(connection,scalar_query); },"scalar family");
    auto unsupported=query;unsupported.native_blocks[0].order.push_back({key,false,false});rejects([&] { build_catalyst_query(connection,unsupported); },"relational shape");
}
void joins(d::Connection &connection) {
    const Schema schema{{17,"k",{TypeKind::BigInt},false},{29,"v",{TypeKind::BigInt},false}};
    TableDefinition table({},schema);TableCatalog tables{{"left",table},{"right",table}};
    for(auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
        auto query=test::join_query_fixture(tables,"left","right",kind);
        // BoundRelation/source IDs are global descriptors; join leaves and
        // BoundExpression.relation_id address query-local input occurrences.
        query.relational->relations[0].id=41;query.relational->relations[1].id=99;query.native_blocks[0].inputs[0].source=41;query.native_blocks[0].inputs[1].source=99;
        auto lhs=std::make_shared<BoundExpression>(*test::query_column(query,1,"k"));lhs->nullable=(kind==NativeJoinKind::Right || kind==NativeJoinKind::Full);
        auto rhs=std::make_shared<BoundExpression>(*test::query_column(query,2,"k"));rhs->nullable=(kind==NativeJoinKind::Left || kind==NativeJoinKind::Full);
        query.native_blocks[0].joins.back().condition=comparison_expression("=",lhs,rhs);
        test::query_outputs(query,{{"lhs",lhs},{"rhs",rhs}});
        auto plan=std::dynamic_pointer_cast<const c::Project>(build_catalyst_query(connection,query));auto join=std::dynamic_pointer_cast<const c::Join>(plan->child());
        check(join && join->resolved() && join->duplicate_resolved(),"actual permanent Join with distinct source occurrence IDs");
        check(plan->output()[0]->nullable()==(kind==NativeJoinKind::Right || kind==NativeJoinKind::Full) && plan->output()[1]->nullable()==(kind==NativeJoinKind::Left || kind==NativeJoinKind::Full),"outer join extension comes from permanent Join outputs, not prejoin PG nullable field");
        check(join->left()->output()[0]->expr_id()!=join->right()->output()[0]->expr_id(),"equal schemas never merge input identities");
    }
    auto self=test::join_query_fixture(tables,"left","right");self.relational->relations.pop_back();self.native_blocks[0].inputs[1].source=1;
    test::query_outputs(self,{{"left_key",test::query_column(self,1,"k")},{"right_key",test::query_column(self,2,"k")}});
    auto project=std::dynamic_pointer_cast<const c::Project>(build_catalyst_query(connection,self));auto join=std::dynamic_pointer_cast<const c::Join>(project->child());
    auto lhs_alias=std::dynamic_pointer_cast<const c::SubqueryAlias>(join->left()),rhs_alias=std::dynamic_pointer_cast<const c::SubqueryAlias>(join->right());
    auto lhs_scan=std::dynamic_pointer_cast<const c::DataSourceV2Relation>(lhs_alias->child()),rhs_scan=std::dynamic_pointer_cast<const c::DataSourceV2Relation>(rhs_alias->child());
    auto lhs_table=std::dynamic_pointer_cast<const NativeQueryTable>(lhs_scan->table()),rhs_table=std::dynamic_pointer_cast<const NativeQueryTable>(rhs_scan->table());
    check(lhs_table->relation().id==rhs_table->relation().id && lhs_alias->output()[0]->expr_id()!=rhs_alias->output()[0]->expr_id(),"same global source used twice still has distinct local occurrence identities");
}
void source_free(d::Connection &connection) {
    TableDefinition table({},Schema{{1,"dummy",{TypeKind::BigInt},true}});auto query=test::scan_query_fixture("unused",table);query.relational->relations.clear();auto &block=query.native_blocks[0];block.inputs.clear();block.joins.clear();block.join_root=0;
    test::query_outputs(query,{{"constant",integer_expression(42)},{"missing",null_expression({TypeKind::BigInt})}});
    auto project=std::dynamic_pointer_cast<const c::Project>(build_catalyst_query(connection,query));check(project && project->child()->node_name()=="OneRowRelation" && !project->output()[0]->nullable() && project->output()[1]->nullable(),"source-free query uses permanent OneRowRelation and typed literals");
    auto alias=std::dynamic_pointer_cast<const c::Alias>(project->project_list()[0]);auto native=CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(alias->child());check(native->GetReturnType()==d::LogicalType::BIGINT,"source-free literal consumed by native compiler");
}
}
int main() {
    try { d::DuckDB database(nullptr);d::Connection connection(database);scan_filter_project(connection);joins(connection);source_free(connection);std::cout<<"Permanent Catalyst query ingress passed\n";return 0; }
    catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
