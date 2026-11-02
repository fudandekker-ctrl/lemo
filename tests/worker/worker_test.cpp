#include "../schema_fixture.hpp"
#include "../expression_builders.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/sql_execution.hpp"
#include <limits>
#include "cspark/worker/worker.hpp"
#include "cspark/executor/native_plan.hpp"
#include <duckdb/storage/buffer_manager.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <chrono>
#include <future>
#include <fstream>
#include <iostream>
#include <thread>
#include <unistd.h>

using namespace cspark;
namespace fs=std::filesystem;
using namespace std::chrono_literals;
void check(bool ok,const char *message) { if (!ok) throw std::runtime_error(message); }
int64_t scalar(DuckDBExecutor &db,const std::string &sql) {
    int64_t result=0;
    db.query(sql,[&](duckdb_data_chunk chunk) {
        result=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0))); return true;
    }); return result;
}
int main() {
    const auto root=fs::temp_directory_path()/("cspark-worker-"+std::to_string(getpid()));
    try {
        WorkerNode node(root,{2,64000000});
        auto first=node.open_task(),second=node.open_task();
        check(first->instance()==second->instance(),"tasks did not share the Worker database");
        first->query("CREATE TABLE shared_marker AS SELECT 17::BIGINT AS value");
        check(scalar(*second,"SELECT value FROM shared_marker")==17,"connections use different catalogs");
        first->query("CREATE TEMP VIEW input AS SELECT 11::BIGINT AS value");
        second->query("CREATE TEMP VIEW input AS SELECT 22::BIGINT AS value");
        check(scalar(*first,"SELECT value FROM input")==11 && scalar(*second,"SELECT value FROM input")==22,"temporary view crossed connections");
        first->query("SET enable_progress_bar=false");
        check(second->query("SELECT 1 WHERE current_setting('threads')=2 AND current_setting('memory_limit')=format_bytes(64000000)").rows==1,
            "Worker resource settings not installed on connections");
        // Both connections hold the same temporary names during actual task execution.
        const auto data=root/"input.parquet";
        first->query("COPY (SELECT 1::BIGINT user_id,2::BIGINT amount) TO "+sql_string(data.string())+" (FORMAT PARQUET)");
        const TableDefinition source({data},raw_schema());
        auto task_spec=[&](int id, bool fail = false) {
            auto query=test::scan_query_fixture("worker_input",source);
            const auto amount=test::query_column(query,1,"amount");
            test::query_outputs(query,{{"user_id",test::query_column(query,1,"user_id")},
                {"amount",cast_expression(arithmetic_expression(ExpressionKind::Add,amount,
                    integer_expression(fail ? std::numeric_limits<int64_t>::max() : id)),DataType{})}});
            const auto plan=compile_native_query(query,{{"worker_input",source}},1);
            check(plan.stages.size()==1 && plan.stages.front().tasks.size()==1 &&
                  plan.stages.front().native_fragment.has_value(),"Worker fixture must compile to one native task");
            auto spec=plan_task_spec(plan,plan.stages.front(),plan.stages.front().tasks.front(),
                {"local",0,static_cast<uint32_t>(id),0},root/("task-"+std::to_string(id)));
            for(auto &input:spec.inputs)input.bytes=fs::file_size(input.path);
            return spec;
        };
        auto task=[&](int id) {
            auto executor=node.open_task();
            auto spec=task_spec(id);
            node.execute(spec,*executor);
            return spec;
        };
        auto left=std::async(std::launch::async,task,0),right=std::async(std::launch::async,task,1);
        const auto l=left.get(),r=right.get();
        check(scalar(*second,"SELECT amount FROM read_parquet("+sql_string(accept_result(l).outputs[0].path.string())+")")==2 &&
              scalar(*second,"SELECT amount FROM read_parquet("+sql_string(accept_result(r).outputs[0].path.string())+")")==3,"concurrent task results crossed");
        {
            auto spec=task_spec(0,true);
            spec.output_directory=root/"failed-task";
            auto failing=node.open_task();
            bool failed=false;
            try { node.execute(spec,*failing); } catch (const DuckDBQueryError &) { failed=true; }
            check(failed && !fs::exists(spec.output_directory) && !fs::exists(spec.output_directory.string()+".tmp"),
                  "failed task retained incomplete output");
            auto stopped=node.open_task(); stopped->request_stop();
            bool cancelled=false;
            try { node.execute(spec,*stopped); } catch (const Cancelled &) { cancelled=true; }
            check(cancelled && !fs::exists(spec.output_directory.string()+".tmp"),"stopped task created output");
            const auto existing=spec.output_directory.string()+".tmp";
            fs::create_directory(existing);
            bool rejected=false;
            try { node.execute(spec,*stopped); } catch (const std::runtime_error &) { rejected=true; }
            check(rejected && fs::is_directory(existing),"task removed another invocation's temporary output");
            check(accept_result(l).outputs.size()==1,"failed task removed a successful output");
        }
        // One task cancellation must not interrupt another connection on the same database.
        auto slow=std::async(std::launch::async,[&] {
            try { first->query("SELECT SUM(SIN(i::DOUBLE)) FROM range(1000000000000) t(i)"); return false; }
            catch (const Cancelled &) { return true; }
        });
        std::this_thread::sleep_for(20ms);
        auto survivor=std::async(std::launch::async,[&] { return scalar(*second,"SELECT SUM(i)::BIGINT FROM range(10000000) t(i)"); });
        const auto deadline=std::chrono::steady_clock::now()+5s;
        while (slow.wait_for(2ms)!=std::future_status::ready) {
            first->request_stop();
            if (std::chrono::steady_clock::now()>deadline) std::_Exit(2);
        }
        check(slow.get() && survivor.get()==49999995000000LL,"cancellation leaked to another task");
        first.reset();
        auto fresh=node.open_task();
        check(scalar(*fresh,"SELECT count(*)::BIGINT FROM duckdb_views() WHERE temporary AND view_name='input'")==0,"task temporary view survived disconnect");
        check(scalar(*fresh,"SELECT value FROM shared_marker")==17,"task end destroyed Worker instance");
        {
            WorkerNode low(root/"low",{1,1000000});
            auto failing=low.open_task(); bool oom=false;
            try { failing->query("SELECT i,count(*) FROM range(1000000) t(i) GROUP BY i"); }
            catch (const std::runtime_error &e) { oom=std::string(e.what()).find("Out of Memory")!=std::string::npos; }
            check(oom,"low-memory query did not exhaust Worker budget"); failing.reset();
            auto after=low.open_task(); check(scalar(*after,"SELECT 42::BIGINT")==42,"Worker unusable after OOM");
            try { low.execute(l,*fresh); throw std::logic_error("foreign connection accepted"); }
            catch (const std::invalid_argument &) {}
        }
        {
            WorkerNode spill(root/"external",{1,64000000});
            auto sorting=spill.open_task();
            auto work=std::async(std::launch::async,[&] {
                return sorting->query("SELECT i,repeat(md5(i::VARCHAR),2) payload FROM range(1000000) t(i) ORDER BY hash(i)").rows;
            });
            bool spilled=false;
            while (work.wait_for(1ms)!=std::future_status::ready) {
                for (const auto &entry:fs::directory_iterator(root/"external/spill")) {
                    std::error_code error;
                    const bool regular=entry.is_regular_file(error);
                    if (error==std::errc::no_such_file_or_directory) continue;
                    if (error) throw fs::filesystem_error("inspect spill file",entry.path(),error);
                    if (!regular) continue;
                    // DuckDB may remove a spill file between discovery and stat.
                    const auto bytes=entry.file_size(error);
                    if (error==std::errc::no_such_file_or_directory) continue;
                    if (error) throw fs::filesystem_error("size spill file",entry.path(),error);
                    if (bytes>0) spilled=true;
                }
            }
            check(work.get()==1000000 && spilled,"external sort did not exercise Worker spill");
        }
        for (const auto &entry:fs::directory_iterator(root/"external/spill"))
            check(!entry.is_regular_file(),"DuckDB spill file survived Worker shutdown");
        {
            WorkerNode limited(root/"no-spill",{1,16000000,0});
            auto sorting=limited.open_task();
            check(sorting->query("SELECT 1 WHERE current_setting('max_temp_directory_size')=format_bytes(0)").rows==1,
                  "Worker spill limit not configured");
            bool failed=false;
            try { sorting->query("SELECT i,repeat(md5(i::VARCHAR),2) payload FROM range(1000000) t(i) ORDER BY hash(i)"); }
            catch (const DuckDBQueryError &) { failed=true; }
            check(failed,"sort ignored disabled spill and memory budget");
            sorting.reset();
            auto after=limited.open_task();
            check(scalar(*after,"SELECT 42::BIGINT")==42,"Worker unusable after spill limit failure");
            for (const auto &entry:fs::directory_iterator(root/"no-spill/spill"))
                check(!entry.is_regular_file() || entry.file_size()==0,"disabled spill wrote data");
        }
        {
            WorkerResourceConfig config{"fixed",2,2,32000000,0,false};
            WorkerNode fixed(root/"fixed",config);
            auto a=fixed.open_task(), b=fixed.open_task();
            check(a->instance()!=b->instance(),"fixed slots shared an instance");
            a->query("CREATE TABLE slot_marker AS SELECT 7::BIGINT AS value");
            bool missing=false;
            try { b->query("SELECT * FROM slot_marker"); } catch(const std::exception &) { missing=true; }
            check(missing,"fixed catalogs crossed slots");
            check(a->resources().threads==1 && b->resources().memory_bytes==16000000,"fixed quota was not divided");
            b.reset();
            check(a->resources().memory_bytes==16000000,"idle slot quota was borrowed");
            auto replacement=fixed.open_task();
            check(replacement->instance()!=a->instance(),"busy slot was reused");
            bool exhausted=false;
            try { fixed.open_task(); } catch(const std::exception &) { exhausted=true; }
            check(exhausted,"fixed slot capacity exceeded");
            bool failed=false;
            try { a->query("SELECT i,repeat(md5(i::VARCHAR),2) payload FROM range(1000000) t(i) ORDER BY hash(i)"); }
            catch(const DuckDBQueryError &) { failed=true; }
            check(failed && scalar(*replacement,"SELECT 42::BIGINT")==42,"fixed quota failure affected another slot");
            replacement.reset();a.reset();
            config.mode="shared";fixed.configure(config);
            auto shared_a=fixed.open_task(),shared_b=fixed.open_task();
            check(shared_a->instance()==shared_b->instance(),"mode switch did not share instance");
            const auto identity=shared_a->instance();
            config.threads=3;config.memory_bytes=64000000;config.process_partial=true;
            fixed.configure(config);
            check(shared_a->instance()==identity && shared_a->query("SELECT 1 WHERE current_setting('threads')=3 AND current_setting('memory_limit')=format_bytes(64000000) AND current_setting('scheduler_process_partial')").rows==1,"online settings did not reach existing connections");
            // Hold a real pinned engine allocation: lowering the pool below it must fail.
            duckdb::BufferHandle pin;
            duckdb::BufferManager *manager=nullptr;
            DuckDBPlan allocation{[&](duckdb::Connection &connection) -> duckdb::unique_ptr<duckdb::LogicalOperator> {
                manager=&duckdb::BufferManager::GetBufferManager(*connection.context);
                pin=manager->Allocate(duckdb::MemoryTag::HASH_TABLE,8000000);
                return duckdb::make_uniq<duckdb::LogicalDummyScan>(duckdb::TableIndex(0));
            }};
            shared_a->query(allocation);
            auto lower=config;lower.memory_bytes=4000000;
            bool rejected=false;
            try { fixed.configure(lower); } catch(const std::exception &) { rejected=true; }
            check(rejected && manager->GetMaxMemory()==64000000 && shared_a->query("SELECT 1 WHERE current_setting('memory_limit')=format_bytes(64000000)").rows==1,
                "failed memory reduction left config and pool inconsistent");

        }
        {
            const auto directory=root/"rebuild-retry";
            WorkerResourceConfig target{"shared",2,2,32000000,0,false};
            WorkerNode retry(directory,target);target.mode="fixed";
            // Fail after the first slot was created; partial instances must not
            // survive, and retrying an identical target must really rebuild.
            for (unsigned generation=1;generation<=2;++generation) {
                const auto blocker=directory/("resources-"+std::to_string(generation))/"slot-1";
                fs::create_directories(blocker.parent_path());
                {std::ofstream file(blocker);file<<"test-owned path conflict";check(bool(file),"cannot create rebuild fault");}
                bool failed=false;
                try {retry.configure(target);}catch(const fs::filesystem_error &){failed=true;}
                check(failed,"same-target retry falsely succeeded without rebuilding instances");
                failed=false;
                try {retry.open_task();}catch(const std::runtime_error &){failed=true;}
                check(failed,"failed rebuild exposed a partial instance set");
                check(fs::is_regular_file(blocker),"rebuild removed an unrelated conflicting path");
            }
            retry.configure(target);
            auto first=retry.open_task(),second=retry.open_task();
            check(first->instance()!=second->instance() && scalar(*first,"SELECT 42::BIGINT")==42 &&
                scalar(*second,"SELECT 43::BIGINT")==43,"same-target retry did not restore all fixed instances");
        }
        for (const bool restoration_fails : {false, true}) {
            const uint64_t spill_limit = 64ULL * 1024 * 1024;
            WorkerResourceConfig config{"shared",2,1,4ULL*1024*1024,
                restoration_fails ? 0 : spill_limit,false};
            WorkerNode spill(root/(restoration_fails ? "spill-restore-failure" : "spill-restore"),config);
            auto task=spill.open_task();
            // The second case models a previously confirmed budget that can no
            // longer be restored. Faults remain confined to this test instance.
            if (restoration_fails) task->query("SET max_temp_directory_size='64MiB'");
            task->query("SET force_compression='uncompressed'");
            task->query("CREATE TABLE spill_data AS SELECT random() AS value FROM range(1000000)");
            duckdb::BufferManager *manager=nullptr;
            duckdb::DBConfig *native_config=nullptr;
            DuckDBPlan inspect{[&](duckdb::Connection &connection) -> duckdb::unique_ptr<duckdb::LogicalOperator> {
                manager=&duckdb::BufferManager::GetBufferManager(*connection.context);
                native_config=&duckdb::DBConfig::GetConfig(*connection.context);
                return duckdb::make_uniq<duckdb::LogicalDummyScan>(duckdb::TableIndex(0));
            }};
            task->query(inspect);
            check(manager->GetUsedSwap()>1 && manager->GetMaxSwap().GetIndex()==spill_limit,
                "spill rollback fixture did not retain real occupied swap");
            // Inject RESET's pre-throw side effect without exhausting host disk.
            // The following SET fails in the real engine because swap is occupied.
            native_config->options.maximum_swap_space=duckdb::DConstants::INVALID_INDEX;
            auto lower=config;lower.max_temp_bytes=1;
            bool rejected=false;
            try {spill.configure(lower);}catch(const std::exception &){rejected=true;}
            check(rejected,"occupied spill accepted a lower limit");
            if (restoration_fails) {
                rejected=false;
                try {spill.configure(config);}catch(const std::exception &){rejected=true;}
                check(rejected,"unconfirmed spill restoration was skipped on retry");
            } else {
                check(native_config->options.maximum_swap_space==spill_limit &&
                    manager->GetMaxSwap().GetIndex()==spill_limit && task->resources().max_temp_bytes==spill_limit,
                    "failed spill update did not restore configuration and actual limit");
                task->query("DROP TABLE spill_data");
                auto defaults=config;defaults.max_temp_bytes.reset();spill.configure(defaults);
                check(native_config->options.maximum_swap_space==duckdb::DConstants::INVALID_INDEX &&
                    !task->resources().max_temp_bytes,"successful spill RESET did not clear the explicit budget");
                spill.configure(config);
                check(native_config->options.maximum_swap_space==spill_limit &&
                    manager->GetMaxSwap().GetIndex()==spill_limit,"explicit spill limit did not recover after RESET");
            }
            check(scalar(*task,"SELECT 42::BIGINT")==42,"spill update failure damaged the task connection");
        }
        std::cout<<"PASS shared catalog, task temporary isolation, concurrent execution, connection cancellation, disconnect cleanup and OOM reuse\n";
    } catch (const std::exception &e) { std::cerr<<e.what()<<" root="<<root<<'\n'; return 1; }
    fs::remove_all(root); return 0;
}
