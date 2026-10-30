#include "cspark/frontend/sql.hpp"
#include <libpq-fe.h>
#include <cstdlib>
#include <memory>
#include <stdexcept>

namespace cspark {
namespace {
[[noreturn]] void fail(const std::string &message){throw std::invalid_argument("resident PG frontend: "+message);}
}
BoundPlan bind_sql(const std::string &sql,const TableCatalog &tables){
    if(sql.empty() || sql.size()>65536 || sql.find('\0')!=std::string::npos || tables.size()>128)fail("invalid SQL/source dimensions");
    const auto dsn=std::getenv("CSPARK_FRONTEND_DSN");
    if(!dsn || !*dsn)fail("set CSPARK_FRONTEND_DSN for the resident service");
    std::unique_ptr<PGconn,decltype(&PQfinish)> connection(PQconnectdb(dsn),PQfinish);
    if(!connection || PQstatus(connection.get())!=CONNECTION_OK)fail(connection?PQerrorMessage(connection.get()):"connection allocation failed");
    if(PQserverVersion(connection.get())!=170004)fail("requires pinned PostgreSQL 17.4");
    std::unique_ptr<PGresult,decltype(&PQclear)> setting(PQexec(connection.get(),"SET cspark.native_planning=on"),PQclear);
    if(!setting || PQresultStatus(setting.get())!=PGRES_COMMAND_OK)fail("cannot select native frontend planning");
    const char *parameters[]={sql.c_str()};
    std::unique_ptr<PGresult,decltype(&PQclear)> result(PQexecParams(connection.get(),"SELECT pg_catalog.cspark_compile($1)",1,nullptr,parameters,nullptr,nullptr,0),PQclear);
    if(!result)fail(PQerrorMessage(connection.get()));
    if(PQresultStatus(result.get())!=PGRES_TUPLES_OK){const auto state=PQresultErrorField(result.get(),PG_DIAG_SQLSTATE);fail(std::string(state?state:"XX000")+": "+PQresultErrorMessage(result.get()));}
    if(PQntuples(result.get())!=1 || PQnfields(result.get())!=1 || PQgetisnull(result.get(),0,0))fail("invalid compiler response");
    auto plan=decode_bound_plan(std::string(PQgetvalue(result.get(),0,0),PQgetlength(result.get(),0,0)));
    if(!plan.native_query)fail("native frontend returned a historical plan");
    const auto check=[&](const std::string &name,const Schema &schema,const std::optional<SourceSnapshot> &snapshot){
        const auto found=tables.find(name);if(found==tables.end() || found->second.schema!=schema || bool(found->second.snapshot)!=bool(snapshot))fail("resident mapping differs from requested fixed source");
        if(snapshot){const auto &a=*snapshot,&b=*found->second.snapshot;if(a.table_id!=b.table_id || a.catalog_revision!=b.catalog_revision || a.metadata_uri!=b.metadata_uri || a.snapshot_id!=b.snapshot_id)fail("resident snapshot differs from requested fixed source");}
    };
    if(const auto *relations=bound_relations(plan))for(const auto &relation:*relations)check(relation.table,relation.definition.schema,relation.definition.snapshot);
    else check(plan.source_name,plan.source_schema,plan.snapshot);
    return plan;
}
} // namespace cspark
