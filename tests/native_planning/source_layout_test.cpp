#include "cspark/cli/sql_execution.hpp"
#include "cspark/common/planning_trace.hpp"
#include "../../src/native_planning/query_internal.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/view_catalog_entry.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <sstream>
#include "cspark/plan/native_query.hpp"
#include <unistd.h>
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/task.hpp"
#include <duckdb.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <unistd.h>
#include "cspark/executor/executor.hpp"
namespace fs=std::filesystem;
using namespace cspark;
namespace {
void check(bool ok,const std::string &message){if(!ok)throw std::runtime_error(message);}
template<class F>void rejects(F action){bool rejected=false;try{action();}catch(const std::exception &){rejected=true;}check(rejected,"invalid source layout accepted");}
std::vector<std::string> execute(const ExecutionPlan &plan,const std::vector<std::string> &files,bool empty=false){
    check(plan.stages.size()==1 && plan.stages[0].native_fragment,"layout fixture escaped one native region");
    const auto &fragment=*plan.stages[0].native_fragment;
    check(fragment.sources.size()==1 && fragment.sources[0].schema.size()==3,"physical proxy Schema was replaced by logical Schema");
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    auto graph=restore_native_task(connection,fragment,{{fragment.sources[0].port,files,empty,{}}});
    auto result=connection.Query(duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(graph)));
    check(!result->HasError(),result->GetError());std::vector<std::string> rows;
    while(auto chunk=result->Fetch())for(duckdb::idx_t row=0;row<chunk->size();++row){std::string text;
        for(duckdb::idx_t col=0;col<chunk->ColumnCount();++col){if(col)text+='|';text+=chunk->GetValue(col,row).ToString();}rows.push_back(text);}
    std::sort(rows.begin(),rows.end());return rows;
}
NativeQuery owned(const Schema &schema){
    TableDefinition definition;definition.schema=schema;NativeQuery query;query.native_query_version=19;query.native_root=1;query.relational=LogicalPlan{};
    query.relational->relations={{1,"orders","s1",definition}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=schema;
    for(const auto &field:schema)block.projections.push_back({field.name,bind_column(1,"s1",schema,field.name)});
    query.native_blocks={block};return query;
}

void direct_source_contracts(const TableCatalog &fixed,const NativeQuery &query,const NativePlanningOptions &options) {
    namespace d=duckdb;
    const char *old=std::getenv("CSPARK_QUERY_TRACE");
    const auto saved=old ? std::optional<std::string>(old) : std::nullopt;
    check(setenv("CSPARK_QUERY_TRACE","1",1)==0,"enable source binding trace");
    auto restore=trace_finally([&] {if(saved)setenv("CSPARK_QUERY_TRACE",saved->c_str(),1);else unsetenv("CSPARK_QUERY_TRACE");});
    WallIntervals intervals;PlanningTraceContext trace(intervals);
    d::DuckDB database(nullptr);d::Connection connection(database),separate(database);
    rejects([&]{(void)native_query_detail::build_query(separate,query);});
    // A failed layout validation must not publish a partial source mapping.
    auto invalid=options;
    invalid.source_layout=[&](const auto &,const auto &)->std::optional<NativeSourceLayout> {
        return NativeSourceLayout{fixed.at("orders").schema,{999}};
    };
    rejects([&]{(void)native_query_detail::bind_sources(connection,query,fixed,invalid);});
    const auto sources=native_query_detail::bind_sources(connection,query,fixed,options);
    check(sources.size()==1 && sources[0].schema.size()==3,"source registration lost physical Schema");
    rejects([&]{(void)native_query_detail::bind_sources(connection,query,fixed,options);});
    auto first=native_query_detail::build_query(connection,query);
    auto second=native_query_detail::build_query(connection,query);
    check(first.get()!=second.get(),"mutable parsed nodes were shared between bindings");
    connection.context->RunFunctionInTransaction([&] {
        const auto view=d::Catalog::GetEntry<d::ViewCatalogEntry>(*connection.context,
            d::QualifiedName("temp","main","__cspark_logical_source_1"),d::OnEntryNotFound::RETURN_NULL);
        check(!view,"source registration created a temporary view");
    });
    std::ostringstream before;intervals.write_json(before);
    check(before.str().find("planning.source_proxy_bind")==std::string::npos,
        "source registration/AST construction bound the source eagerly");
    auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(first);
    const auto bound=plan_native_query(connection,std::move(statement));
    check(bound.names.size()==2 && bound.names[0]==d::Identifier("label") && bound.names[1]==d::Identifier("n") &&
        bound.types[0]==d::LogicalType::VARCHAR && bound.types[1]==d::LogicalType::BIGINT,
        "direct source projection changed output names/order/types");
    std::ostringstream after;intervals.write_json(after);const auto measured=after.str();
    const std::string phase="planning.source_proxy_bind";const auto pos=measured.find(phase);
    check(pos!=std::string::npos && measured.find(phase,pos+phase.size())==std::string::npos,
        "single source was not bound exactly once by the formal planner");
    // The immutable function definition may be shared, but its contract and
    // logical projection are owned by each connection.
    const Schema other_schema{{1,"other",{TypeKind::Double},true}};
    auto other=owned(other_schema);TableCatalog other_fixed{{"orders",TableDefinition(fixed.at("orders").files,other_schema)}};
    native_query_detail::bind_sources(separate,other,other_fixed);
    auto other_statement=d::make_uniq<d::SelectStatement>();
    other_statement->node=native_query_detail::build_query(separate,other);
    check(plan_native_query(separate,std::move(other_statement)).types[0]==d::LogicalType::DOUBLE,
        "connection-local source contract was not isolated");
    statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(second);
    check(plan_native_query(connection,std::move(statement)).types[0]==d::LogicalType::VARCHAR,
        "another connection overwrote the source projection");
}
}
int main(){const auto root=fs::temp_directory_path()/("cspark-source-layout-"+std::to_string(getpid()));try{
    check(fs::create_directory(root),"fresh layout fixture required");const auto file=root/"physical.parquet",bad=root/"bad.parquet";
    duckdb::DuckDB database(nullptr);duckdb::Connection writer(database);
    auto result=writer.Query("COPY (SELECT * FROM (VALUES ('c'::VARCHAR,11::BIGINT,'a'::VARCHAR),('d',12,'b'),('d',12,'b')) t(_hoodie_commit_time,n,label)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");check(!result->HasError(),result->GetError());
    result=writer.Query("COPY (SELECT 11::BIGINT n,'a'::VARCHAR label) TO "+sql_string(bad.string())+" (FORMAT PARQUET)");check(!result->HasError(),result->GetError());
    const Schema logical{{107,"label",{TypeKind::Varchar},true},{42,"n",{},true}};
    const Schema physical{{1,"_hoodie_commit_time",{TypeKind::Varchar},true},{2,"n",{},true},{3,"label",{TypeKind::Varchar},true}};
    TableDefinition source({file},logical);TableCatalog fixed{{"orders",source}};
    NativePlanningOptions options;options.source_layout=[&](const std::string &name,const TableDefinition &value)->std::optional<NativeSourceLayout>{check(name=="orders" && value.schema==logical,"layout lost logical fixed source contract");return NativeSourceLayout{physical,{2,1}};};
    const auto query=owned(logical);
    direct_source_contracts(fixed,query,options);
    const auto expected=std::vector<std::string>{"a|11","b|12","b|12"};
    const auto compiled=compile_native_query(query,fixed,1,options);
    check(compiled.stages[0].tasks[0].inputs[0].uri=="file://"+file.string(),"source was not bound to Worker storage");
    auto retired_plan=encode_plan(compiled,"retired-source");
    const auto uri_position=retired_plan.find("uri \"");check(uri_position!=std::string::npos,"source URI missing from plan");
    retired_plan.replace(uri_position,3,"file");
    rejects([&]{decode_plan(retired_plan,"retired-source");});
    auto public_schema=logical;
    for(size_t i=0;i<public_schema.size();++i)public_schema[i].id=static_cast<uint32_t>(i+1);
    check(compiled.stages[0].native_fragment->output_schema==public_schema,"public output slots/order changed");
    check(execute(compiled,{file.string()})==expected,"owned physical-to-logical projection changed bag");
    auto hidden=query;auto reference=*hidden.native_blocks[0].projections[0].expression;reference.column_id=1;reference.name="_hoodie_commit_time";
    hidden.native_blocks[0].projections[0].expression=std::make_shared<const BoundExpression>(reference);
    rejects([&]{(void)compile_native_query(hidden,fixed,1,options);});
    rejects([&]{(void)execute(compiled,{file.string(),bad.string()});});
    auto empty=fixed;empty["orders"].files.clear();empty["orders"].empty_source=true;
    check(execute(compile_native_query(query,empty,1,options),{},true).empty(),"empty layout source invented rows");
    for(unsigned scenario=0;scenario<3;++scenario){auto invalid=options;invalid.source_layout=[&,scenario](const auto &,const auto &)->std::optional<NativeSourceLayout>{auto layout=NativeSourceLayout{physical,{2,1}};if(!scenario)layout.logical_to_physical={2};else if(scenario==1)layout.logical_to_physical={2,2};else layout.physical_schema[1].type={TypeKind::Varchar};return layout;};rejects([&]{(void)compile_native_query(query,fixed,1,invalid);});}
    fs::remove_all(root);std::cout<<"PASS native physical source layout and logical projection\n";return 0;
}catch(const std::exception &error){std::cerr<<error.what()<<"; retained "<<root<<'\n';return 1;}}
