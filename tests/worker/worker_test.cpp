#include "cspark/worker/worker.hpp"
#include <chrono>
#include <future>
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
        auto task=[&](int id) {
            auto executor=node.open_task();
            TaskSpec spec; spec.identity={"local",0,static_cast<uint32_t>(id),0};
            spec.operation=TaskOperation::ScanProject; spec.inputs={{data,fs::file_size(data)}};
            spec.input_schema=raw_schema(); spec.output_schema=raw_schema(); spec.output_directory=root/("task-"+std::to_string(id));
            spec.local_sql="SELECT user_id,(amount+"+std::to_string(id)+")::BIGINT amount FROM input";
            node.execute(spec,*executor);
            return spec;
        };
        auto left=std::async(std::launch::async,task,0),right=std::async(std::launch::async,task,1);
        const auto l=left.get(),r=right.get();
        check(scalar(*second,"SELECT amount FROM read_parquet("+sql_string(accept_result(l).outputs[0].path.string())+")")==2 &&
              scalar(*second,"SELECT amount FROM read_parquet("+sql_string(accept_result(r).outputs[0].path.string())+")")==3,"concurrent task results crossed");
        {
            auto spec=l;
            spec.output_directory=root/"failed-task";
            spec.local_sql="SELECT missing_column FROM input";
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
        std::cout<<"PASS shared catalog, task temporary isolation, concurrent execution, connection cancellation, disconnect cleanup and OOM reuse\n";
    } catch (const std::exception &e) { std::cerr<<e.what()<<" root="<<root<<'\n'; return 1; }
    fs::remove_all(root); return 0;
}
