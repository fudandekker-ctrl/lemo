#include "lemo/common/wire_namespace.hpp"
#include "lemo/result/cursor.hpp"
#include "lemo/protocol/result_wire.hpp"
#include <filesystem>
#include <functional>
#include <iostream>
#include <future>
#include <thread>
#include <chrono>
#include <unistd.h>
using namespace lemo;
namespace fs=std::filesystem;
void check(bool ok) {if(!ok)throw std::runtime_error("result cursor assertion");}
void rejects(const std::function<void()> &f) {try{f();}catch(const std::exception &){return;}throw std::runtime_error("invalid cursor operation accepted");}
int main() {
    auto root=fs::temp_directory_path()/("lemo-result-cursor-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);auto instance=std::make_shared<DuckDBInstance>((root/"spill").string(),ExecutorResources{1,64000000,{}});
        DuckDBExecutor db(instance);auto file=root/"result.parquet";
        db.query("COPY (SELECT i::BIGINT AS n, CASE WHEN i%7=0 THEN NULL ELSE repeat('你好',20) END AS label FROM range(3000) t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        LogicalSchema schema{{1,"n",{},false},{2,"label",{LogicalTypeId::Varchar},true}};
        ResultDescriptor descriptor{"result-123",schema,{17,900}};
        const auto encoded=protobuf::to_wire(descriptor);const auto decoded=protobuf::from_wire(encoded);
        check(decoded.schema==schema && decoded.token==descriptor.token && decoded.limits.bytes==900);
        auto invalid_descriptor=encoded;invalid_descriptor.set_token("../invalid");
        rejects([&]{protobuf::from_wire(invalid_descriptor);});
        ResultCursor cursor(instance,file.string(),descriptor);uint64_t count=0,sequence=0,batches=0;
        rejects([&]{cursor.fetch_batch_shared(1);});
        const auto shared=cursor.fetch_batch_shared(0);
        check(shared && cursor.fetch_batch_shared(0)==shared);
        for(;;) {
            const auto response=cursor.fetch_batch_shared(sequence);check(response->ByteSizeLong()+32<=900 && cursor.fetch_batch_shared(sequence)==response);
            const auto batch=protobuf::from_wire(*response,descriptor.limits);check(batch.sequence==sequence && batch.rows.size()<=17);
            for(const auto &row:batch.rows) {
                check(row[0]==std::to_string(count) && bool(row[1])==(count%7!=0));
                if(row[1])check(*row[1]==std::string("你好你好你好你好你好你好你好你好你好你好你好你好你好你好你好你好你好你好你好你好"));
                ++count;
            }
            ++sequence;++batches;if(batch.end)break;
        }
        check(count==3000 && batches>100);rejects([&]{cursor.fetch_batch_shared(sequence);});rejects([&]{cursor.fetch_batch_shared(0);});
        cursor.close();cursor.close();check(cursor.closed());rejects([&]{cursor.fetch_batch_shared(sequence-1);});
        // Reassemble an oversized row, including replay of every fragment.
        const auto oversized=root/"oversized.parquet";
        db.query("COPY (SELECT i::BIGINT n,CASE WHEN i=0 THEN NULL ELSE repeat('x',1500000) END label FROM range(2) t(i)) TO "+sql_string(oversized.string())+" (FORMAT PARQUET)");
        for (const uint32_t budget : {256u, 1024u*1024}) {
            ResultLimits limits{1,budget};
            ResultCursor small(instance,oversized.string(),{"result-small",schema,limits});
            protobuf::ResultBatchDecoder decoder;
            size_t rows=0;
            for (;;) {
                auto seq = decoder.sequence();
                const auto reply = small.fetch_batch_shared(seq);
                check(reply->ByteSizeLong()+32<=budget && small.fetch_batch_shared(seq)==reply);
                auto batch=decoder.consume(*reply,limits,2);
                if (!batch) continue;
                for (const auto &row:batch->rows) {
                    check(row.front() == std::to_string(rows));
                    check(rows++ ? row[1] == std::string(1500000,'x') : !row[1]);
                }
                if (batch->end) break;
            }
            check(rows==2);
            small.close();
        }
        // Three 100-byte cells fit one at a time under the existing byte
        // accounting. A row deferred at a byte boundary survives replay.
        const auto boundary=root/"boundary.parquet";
        db.query("COPY (SELECT i::BIGINT n,repeat('x',100) label FROM range(3) t(i)) TO "+sql_string(boundary.string())+" (FORMAT PARQUET)");
        ResultCursor bounded(instance,boundary.string(),{"result-boundary",schema,{17,256}});
        for(uint64_t seq=0;seq<3;++seq) {
            const auto batch=bounded.fetch_batch_shared(seq);
            check(batch->rows_size()==1 && batch->rows(0).cells(0).value()==std::to_string(seq));
            check(batch->rows(0).cells(1).value()==std::string(100,'x'));
            check(batch->ByteSizeLong()+32<=256 && bounded.fetch_batch_shared(seq)==batch);
            check(batch->end()==(seq==2));
        }
        bounded.close();
        const auto empty=root/"empty.parquet";
        db.query("COPY (SELECT NULL::BIGINT AS n, NULL::VARCHAR AS label WHERE FALSE) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
        ResultCursor parts(instance,std::vector<std::string>{empty.string(),file.string(),empty.string(),file.string(),empty.string()},descriptor);
        count=0;
        for(uint64_t seq=0;;++seq) {
            const auto response=parts.fetch_batch_shared(seq);check(parts.fetch_batch_shared(seq)==response);
            const auto batch=protobuf::from_wire(*response,descriptor.limits);
            for(const auto &row:batch.rows){check(row[0]==std::to_string(count%3000));++count;}
            if(batch.end)break;
        }
        check(count==6000);parts.close();
        std::optional<size_t> held;size_t acquired=0,released=0;
        const std::vector<std::string> remote_paths{empty.string(),file.string()};
        ResultCursor lazy(instance,std::vector<std::string>(2),descriptor,
            [&](size_t index,const std::function<void()> &check_cancelled) {
                check_cancelled();check(!held);held=index;++acquired;return remote_paths.at(index);
            },[&](size_t index) {check(held && *held==index);held.reset();++released;});
        const auto initial=lazy.fetch_batch_shared(0);
        check(acquired==2 && released==1 && held==1 && lazy.fetch_batch_shared(0)==initial && acquired==2);
        lazy.close();check(!held && released==2);
        {
            ResultCursor scoped(instance,std::vector<std::string>(1),descriptor,
                [&](size_t index,const std::function<void()> &check_cancelled) {
                    check_cancelled();check(!held);held=index;++acquired;return file.string();
                },[&](size_t index) {check(held && *held==index);held.reset();++released;});
            scoped.fetch_batch_shared(0);check(held==0);
        }
        check(!held && acquired==3 && released==3);
        unsigned cleanup_attempts=0;
        {
            ResultCursor retry_cleanup(instance,std::vector<std::string>(1),descriptor,
                [&](size_t index,const std::function<void()> &) {check(!held);held=index;return file.string();},
                [&](size_t index) {
                    check(held && *held==index);
                    if(++cleanup_attempts==1)throw std::runtime_error("temporary cleanup failure");
                    held.reset();
                });
            retry_cleanup.fetch_batch_shared(0);retry_cleanup.close();
            check(retry_cleanup.closed() && held==0 && cleanup_attempts==1);
        }
        check(!held && cleanup_attempts==2);
        std::promise<void> entered;auto entered_future=entered.get_future();
        ResultCursor downloading(instance,std::vector<std::string>(1),descriptor,
            [&](size_t,const std::function<void()> &check_cancelled)->std::string {
                entered.set_value();const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(2);
                for(;;) {
                    check_cancelled();check(std::chrono::steady_clock::now()<deadline);
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            });
        auto fetching=std::async(std::launch::async,[&] {return downloading.fetch_batch_shared(0);});
        check(entered_future.wait_for(std::chrono::seconds(2))==std::future_status::ready);
        downloading.close();bool cancelled=false;
        try {fetching.get();}catch(const Cancelled &){cancelled=true;}
        check(cancelled && downloading.closed());
        {
            std::promise<void> entered;auto started=entered.get_future();
            ResultCursor remote(descriptor,[&](uint64_t,const CancellationContext &cancelled)->std::shared_ptr<const wire::ResultBatch> {
                CancellationEvent event;auto subscribed=cancelled.subscribe(event.notifier());std::mutex mutex;
                std::unique_lock<std::mutex> lock(mutex);const auto generation=event.version();entered.set_value();
                cancelled();event.wait(lock,generation);cancelled();throw std::runtime_error("unexpected wake");
            },[]{});
            auto read=std::async(std::launch::async,[&] {try {remote.fetch_batch_shared(0);}catch(const Cancelled &){return true;}return false;});
            check(started.wait_for(std::chrono::seconds(2))==std::future_status::ready);
            remote.close();check(read.get() && remote.closed());
        }
        unsigned failed_loads=0;
        ResultCursor empty_error(instance,std::vector<std::string>(1),descriptor,
            [&](size_t,const std::function<void()> &)->std::string {++failed_loads;throw ResultFetchError("08006","");});
        for(unsigned i=0;i<2;++i) {
            bool typed=false;try {empty_error.fetch_batch_shared(0);}catch(const ResultFetchError &e){typed=e.sqlstate=="08006" && std::string(e.what()).empty();}
            check(typed);
        }
        check(failed_loads==1);empty_error.close();
        {
            unsigned fetches=0,closes=0;
            ResultCursor remote(descriptor,[&](uint64_t sequence,const CancellationContext &) {
                ++fetches;ResultBatch batch;batch.sequence=sequence;batch.columns=descriptor.schema.size();batch.end=true;
                batch.rows={{{"1"},std::string(256,'x')},{{"2"},std::nullopt}};
                return std::make_shared<const wire::ResultBatch>(protobuf::to_wire(batch));
            },[&]{++closes;});
            const auto first=remote.fetch_batch_shared(0);
            check(first==remote.fetch_batch_shared(0) && fetches==1 && first->end() && first->rows_size()==2);
            check(first->rows(0).cells(1).value()==std::string(256,'x') && !first->rows(1).cells(1).has_value());
            remote.close();remote.close();check(closes==1);
        }
        for(unsigned mode=0;mode<5;++mode) {
            unsigned fetches=0;
            ResultCursor malformed(descriptor,[&](uint64_t sequence,const CancellationContext &) {
                ++fetches;ResultBatch batch;batch.sequence=sequence;batch.columns=2;batch.end=true;
                batch.rows={{{"1"},{"text"}}};
                if(mode==0) batch.rows[0].pop_back();
                if(mode==1) batch.rows[0][1]=std::string(900,'x');
                if(mode==2) ++batch.sequence;
                if(mode==3) ++batch.columns;
                if(mode==4) {batch.rows.clear();batch.end=false;}
                return std::make_shared<const wire::ResultBatch>(protobuf::to_wire(batch));
            },[]{});
            rejects([&]{malformed.fetch_batch_shared(0);});
            rejects([&]{malformed.fetch_batch_shared(0);});
            check(fetches==1);malformed.close();
        }
        {
            std::promise<void> entered;
            std::atomic<bool> stopped{false};
            ResultCursor waiting(instance,std::vector<std::string>{file.string()},descriptor,
                [&](size_t,const std::function<void()> &cancelled) {
                    entered.set_value();
                    while(!stopped.load())std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    cancelled();return file.string();
                },{},[&] {stopped=true;});
            auto reading=std::async(std::launch::async,[&] {rejects([&] {waiting.fetch_batch_shared(0);});});
            check(entered.get_future().wait_for(std::chrono::seconds(2))==std::future_status::ready);
            waiting.close();reading.get();check(waiting.closed() && stopped);
        }
        ResultCursor broken(instance,std::vector<std::string>{empty.string(),(root/"missing.parquet").string()},descriptor);
        rejects([&]{broken.fetch_batch_shared(0);});rejects([&]{broken.fetch_batch_shared(0);});broken.close();
        std::cout<<"PASS bounded multi-batch cursor, exact lost-response replay, order, NULL/UTF8, EOF, close and failed-row retention\n";
    }catch(const std::exception &e){std::cerr<<e.what()<<" artifacts="<<root<<'\n';return 1;}
    fs::remove_all(root);return 0;
}
