#include "../registered_cluster_fixture.hpp"
#include "../native_sort_aggregate_fixture.hpp"
#include "cspark/cli/query_planning.hpp"
#include "cspark/worker/server.hpp"
#include <iostream>
namespace {
using namespace cspark;
namespace f=test::sort_aggregate;
struct Built {NativeRDDExecution execution;bool complete,empty,enabled;std::weak_ptr<NativePlanningRuntime> runtime;};
Built compile(const TableDefinition &fixed,bool enabled,bool complete,bool empty) {
    f::Fixture fixture(fixed,enabled,complete,empty);
    auto execution=lower_native_rdd_execution(fixture.wrapper,{physical::PlanId(211),0},physical::SessionId(212));
    f::check(execution.query.stages.size()==2 && validate_plan(execution.query).size()==2,
        "aggregate core/local Sort added a materialization Stage");
    unsigned tasks=0;
    for(const auto &stage:execution.query.stages) {
        tasks+=unsigned(stage.tasks.size());
        f::check(stage.tasks.size()==size_t(stage.id==execution.query.result_stage?(complete?1:4):3),
            "SortAggregate changed the original map/reducer partition domain");
    }
    f::check(tasks==(complete?4U:7U),"core/local Sort dispatched extra Tasks");
    return {std::move(execution),complete,empty,enabled,fixture.runtime};
}
void run(f::Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto first=directory.path/"a.parquet",second=directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(NULL,NULL),(1,20),(1,20),(2,NULL))t(key,value)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,30::BIGINT),(2,NULL))t(key,value)) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    const auto nonempty=discover_parquet_table({first,second,first});
    const auto source="read_parquet(["+sql_string(first.string())+","+sql_string(second.string())+","+sql_string(first.string())+"])";
    std::vector<Built> plans;
    for(bool enabled:{false,true})for(bool complete:{false,true})for(bool no_rows:{false,true}) {
        plans.push_back(compile(nonempty,enabled,complete,no_rows));
        f::check(plans.back().runtime.expired(),"compiled artifact retained its planning runtime");
    }
    WorkerServer first_worker({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first_worker.start();
    WorkerServer second_worker({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second_worker.start();
    for(size_t i=0;i<plans.size()+2;++i) {
        const auto &built=plans.at(i<plans.size()?i:(i==plans.size()?4:6));
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(i)),{first_worker.endpoint(),second_worker.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        const auto expected="SELECT key,count(value) FILTER(WHERE key IS NULL),count(*) FROM "+
            source+(built.empty?" WHERE FALSE":"")+" GROUP BY key";
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
        f::check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "network SortAggregate FILTER/NULL/duplicate grouping differs from independent SQL oracle");
        if(built.empty)f::check(oracle.query(actual).rows==0,"empty grouped partitions synthesized a result row");
        if(built.complete) {
            duckdb::DuckDB order_database(nullptr);duckdb::Connection order_connection(order_database);
            auto rows=order_connection.Query(actual);
            auto ordered=order_connection.Query(expected+" ORDER BY key ASC NULLS FIRST");
            if(rows->HasError())rows->ThrowError();if(ordered->HasError())ordered->ThrowError();
            f::check(rows->RowCount()==ordered->RowCount(),"Complete output ordering changed row count");
            for(duckdb::idx_t row=0;row<rows->RowCount();++row)
                for(duckdb::idx_t column=0;column<3;++column)
                    f::check(rows->Collection().GetValue(column,row).ToString()==ordered->Collection().GetValue(column,row).ToString(),
                        "removed outer Sort was not realized by the Complete core/local Sort Task");
        }
        unsigned selected=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected")++selected;
        f::check(selected==(built.complete?4U:7U),"core/local Sort changed selected Task count");
    }
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        auto binding=util::ThreadContext::bind_root();f::Directory directory;run(directory);directory.success=true;
        std::cout<<"Native SortAggregate enabled/disabled Partial/Final/Complete two-Worker bags and replay passed\n";return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
