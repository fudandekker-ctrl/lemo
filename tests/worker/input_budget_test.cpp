#include "cspark/worker/shuffle_io.hpp"
#include "cspark/common/cancellation.hpp"
#include "../../src/worker/staging_cleanup.hpp"
#include "../../src/worker/shuffle_input_filesystem.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <cstring>
#include <fstream>
#include "../../src/worker/cancellation_marks.hpp"
#include "../../src/common/runtime_sessions.hpp"
#include <atomic>
#include <filesystem>
#include <future>
#include <iostream>
#include <unistd.h>

namespace {
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
}
int main() {
    using namespace cspark;
    const auto directory=std::filesystem::temp_directory_path()/("cspark-input-budget-"+std::to_string(getpid()));
    try {
        std::filesystem::create_directories(directory);
        ShuffleReadBudget budget(100, 1);
        {
            using namespace worker_detail;
            auto store=std::make_shared<ShuffleInputStore>(8,"memory-budget");
            auto block=store->allocate(6);require(bool(block) && store->used()==6,"memory input was not reserved");
            require(!store->allocate(3) && !store->allocate(9),"Worker memory quota admitted excess buffers");
            std::memcpy(block->memory.get(),"abcdef",6);
            auto inputs=std::make_shared<ShuffleTaskInputs>(store);inputs->add(0,block);
            const auto path=inputs->location(0);auto fs=shuffle_input_file_system(store);
            auto handle=fs->OpenFile(path,duckdb::FileFlags::FILE_FLAGS_READ);
            char tail[3];handle->Read(tail,3,3);require(std::string(tail,3)=="def","memory random read changed bytes");
            bool rejected=false;try {handle->Read(tail,3,5);}catch(const std::exception &){rejected=true;}
            require(rejected,"memory read crossed block boundary");
            block.reset();inputs.reset();require(!fs->FileExists(path) && store->used()==6,"routing or readers lost memory ownership");
            handle.reset();require(store->used()==0 && bool(store->allocate(8)),"last reader did not return memory quota");
            ShuffleInputStore disabled(0,"disabled");require(!disabled.allocate(1),"disabled memory tier did not select disk fallback");
        }
        {
            namespace fs=std::filesystem;
            const auto file=directory/"segment.bin";{std::ofstream out(file);out<<"xxABCyy";}
            NetworkServer server({"127.0.0.1",0},"127.0.0.1",directory/"local-artifacts");
            server.publish_segments({{"selected",file,2,3,{},std::string(64,'a')}});
            auto artifact=server.acquire_local_artifact("selected",3);require(bool(artifact) && artifact->sha256==std::string(64,'a'),"local output lost its immutable receipt");
            auto store=std::make_shared<worker_detail::ShuffleInputStore>(0,"local-segment");
            auto block=std::make_shared<worker_detail::ShuffleInputBlock>();block->bytes=3;block->local=std::move(*artifact);artifact.reset();
            auto inputs=std::make_shared<worker_detail::ShuffleTaskInputs>(store);inputs->add(0,block);
            auto adapter=worker_detail::shuffle_input_file_system(store);
            auto handle=adapter->OpenFile(inputs->location(0),duckdb::FileFlags::FILE_FLAGS_READ);
            char bytes[2];handle->Read(bytes,2,1);require(std::string(bytes,2)=="BC","local segment read exposed container bytes");
            require(!server.erase_artifacts("selected") && !server.acquire_local_artifact("selected",3),"local reader did not fence artifact deletion");
            inputs.reset();block.reset();require(!server.erase_artifacts("selected"),"active local handle lost its lease");
            handle.reset();require(server.erase_artifacts("selected"),"local handle close did not drain artifact lease");
            // ctime-only changes from retention links must revalidate this exact
            // segment (not its neighboring bytes), and keep ordinary drain rules.
            const auto digest=fingerprint_local_segment(file,2,3).sha256;
            server.publish_segments({{"linked",file,2,3,{},digest}});
            const auto alias=directory/"retained.bin";
            fs::create_hard_link(file,alias);
            auto linked=server.acquire_local_artifact("linked",3);
            require(bool(linked) && linked->sha256==digest,"hard link rejected an unchanged local segment");
            fs::remove(alias);
            auto unlinked=server.acquire_local_artifact("linked",3);
            require(bool(unlinked),"hard link release rejected an unchanged local segment");
            require(!server.erase_artifacts("linked") && !server.acquire_local_artifact("linked",3),
                "revalidated reader bypassed revocation");
            linked.reset();require(!server.erase_artifacts("linked"),"revalidation lost a second reader");
            unlinked.reset();require(server.erase_artifacts("linked"),"revalidated readers did not drain");
            const auto pieces=std::make_shared<const std::vector<FileSegment>>(
                std::vector<FileSegment>{{0,4,1},{1,2,1}});
            const auto view_digest=fingerprint_local_segments(file,*pieces).sha256;
            server.publish_segments({{"view",file,0,2,{},view_digest,pieces}});
            fs::create_hard_link(file,alias);
            auto view=server.acquire_local_artifact("view",2);
            require(view && view->segments==pieces,"hard link rejected an unchanged segmented view");
            fs::remove(alias);view.reset();
            view=server.acquire_local_artifact("view",2);
            require(bool(view),"segmented view did not survive link removal");
            view.reset();require(server.erase_artifacts("view"),"segmented view did not drain");
            server.publish_segments({{"forged",file,2,3,{},digest}});
            const auto modified=fs::last_write_time(file);
            {std::ofstream changed(file);changed<<"xxBADyy";}
            fs::last_write_time(file,modified);
            bool forged_rejected=false;
            try {server.acquire_local_artifact("forged",3);}catch(const std::exception &){forged_rejected=true;}
            require(forged_rejected && server.erase_artifacts("forged"),
                "restored mtime bypassed checksum validation or leaked a failed reader");
            server.publish_segments({{"changed",file,2,3,{},std::string(64,'a')}});
            {std::ofstream changed(file);changed<<"xxBADyy";}
            bool rejected=false;try {server.acquire_local_artifact("changed",3);}catch(const std::exception &){rejected=true;}
            require(rejected,"modified local artifact reused its old checksum receipt");
        }

        {
            const auto file=directory/"prefetch-source";{std::ofstream out(file);out<<"ready";}
            NetworkServer fast({"127.0.0.1",0},"127.0.0.1",directory/"fast");
            NetworkServer slow({"127.0.0.1",0},"127.0.0.1",directory/"slow");
            fast.publish("block",file);slow.publish("block",file);fast.start();slow.start();
            ShuffleReadBudget reads(100,2,1);
            auto held=reads.reserve_read(slow.endpoint(),[]{});
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            const auto check=[&]{if(std::chrono::steady_clock::now()>deadline)throw std::runtime_error("prefetch retained whole-Task barrier");};
            const auto digest=fingerprint_local_file(file).sha256;
            ShufflePrefetch prefetch({{0,{fast.endpoint(),"block",5},directory/"fast-copy",digest},
                {1,{slow.endpoint(),"block",5},directory/"slow-copy",digest}},reads,check);
            prefetch.wait(0);
            require(std::filesystem::exists(directory/"fast-copy") && !std::filesystem::exists(directory/"slow-copy"),
                "ready Shuffle block waited for unrelated blocked input");
            held.reset();prefetch.finish();prefetch.wait(1);
            require(std::filesystem::file_size(directory/"slow-copy")==5,"prefetch finish did not drain selected inputs");
            // An abandoned/cancelled query must not leave a reader waiting for
            // an owner permit while its staging directory is being destroyed.
            held=reads.reserve_read(slow.endpoint(),check);
            {ShufflePrefetch abandoned({{2,{slow.endpoint(),"block",5},directory/"abandoned",digest}},reads,check);}
            held.reset();
            bool failed=false;
            try {
                ShufflePrefetch invalid({{7,{fast.endpoint(),"block",5},directory/"bad-prefetch",std::string(64,'0')}},reads,check);
                invalid.wait(7);
            } catch(const ShuffleFetchFailure &error) {failed=error.input==7;}
            require(failed && !std::filesystem::exists(directory/"bad-prefetch"),"prefetch exposed unverified input or lost failure identity");
            fast.stop();slow.stop();fast.join();slow.join();
        }

        {
            using namespace worker_detail;
            const auto cache=directory/"disk-window";std::filesystem::create_directory(cache);
            const auto a=directory/"window-a",b=directory/"window-b",c=directory/"window-c";
            {std::ofstream out(a);out<<"abcde";}{std::ofstream out(b);out<<"uvwxy";}{std::ofstream out(c);out<<"12345";}
            NetworkServer source({"127.0.0.1",0},"127.0.0.1",directory/"window-source");source.start();
            source.publish("a",a);source.publish("b",b);source.publish("c",c);
            const auto digest=fingerprint_local_file(a).sha256;
            const std::vector<ShuffleReadRequest> requests{{0,{source.endpoint(),"a",5},cache/"a",digest},
                {1,{source.endpoint(),"b",5},cache/"b",fingerprint_local_file(b).sha256},
                {2,{source.endpoint(),"c",5},cache/"c",fingerprint_local_file(c).sha256}};
            ShuffleReadBudget quota(5,2,2);auto reservation=quota.reserve_staging(5,[]{});
            auto window=std::make_shared<ShuffleReadWindow>(requests,quota,5,[]{});
            auto store=std::make_shared<ShuffleInputStore>(0,"bounded-disk");auto inputs=std::make_shared<ShuffleTaskInputs>(store);
            std::atomic<unsigned> source_failures{0};
            for(const auto &request:requests) {
                auto block=std::make_shared<ShuffleInputBlock>();block->bytes=5;
                block->read_failed=[&](const std::string &){++source_failures;};
                block->await_ready=[weak=std::weak_ptr<ShuffleReadWindow>(window),id=request.input] {
                    auto value=weak.lock();if(!value)throw Cancelled();value->wait(id);
                };
                block->read_at=[weak=std::weak_ptr<ShuffleReadWindow>(window),id=request.input](void *data,int64_t bytes,uint64_t offset) {
                    auto value=weak.lock();if(!value)throw Cancelled();value->read(id,data,bytes,offset);
                };
                inputs->add(request.input,block);
            }
            auto adapter=shuffle_input_file_system(store);
            auto first=adapter->OpenFile(inputs->location(0),duckdb::FileFlags::FILE_FLAGS_READ);
            char data[5];first->Read(data,5,0);require(std::string(data,5)=="abcde","window changed first block");
            auto second=adapter->OpenFile(inputs->location(1),duckdb::FileFlags::FILE_FLAGS_READ);
            require(!std::filesystem::exists(cache/"a") && std::filesystem::file_size(cache/"b")==5,"window kept consumed physical files");
            first->Read(data,2,1);require(std::string(data,2)=="bc" && window->resident_bytes()<=5,
                "live logical handle could not reread an evicted block");
            const auto check_parallel=[&](uint32_t id,const char *expected) {
                for(unsigned i=0;i<8;++i){char value[5];window->read(id,value,5,0);require(std::string(value,5)==expected,"concurrent window read changed bytes");}
            };
            auto left=std::async(std::launch::async,[&]{check_parallel(0,"abcde");});
            auto right=std::async(std::launch::async,[&]{check_parallel(1,"uvwxy");});left.get();right.get();
            window->finish();require(window->resident_bytes()<=5 && std::filesystem::file_size(cache/"c")==5,
                "finish skipped a never-consumed selected block or exceeded its window");
            std::filesystem::remove(cache/"c");std::filesystem::create_directory(cache/"c");
            {std::ofstream out(cache/"c"/"busy");out<<"busy";}
            bool resource_failed=false;
            try{first->Read(data,5,0);}catch(const ShuffleStagingError &){resource_failed=true;}
            require(resource_failed && !source_failures,"cache deletion failure was reported as producer loss");
            std::filesystem::remove_all(cache/"c");first->Read(data,5,0);
            require(std::string(data,5)=="abcde","failed eviction could not recover after disk cleanup");
            first.reset();second.reset();window.reset();inputs.reset();
            std::filesystem::remove_all(cache);std::filesystem::create_directory(cache);reservation.reset();
            auto bad_reservation=quota.reserve_staging(5,[]{});
            auto invalid=requests;invalid[2].input=9;invalid[2].expected_sha256=std::string(64,'0');
            invalid[0].destination=cache/"bad-a";invalid[1].destination=cache/"bad-b";invalid[2].destination=cache/"bad-c";
            bool failed=false;
            try{ShuffleReadWindow bad(std::move(invalid),quota,5,[]{});bad.wait(0);bad.finish();}
            catch(const ShuffleFetchFailure &error){failed=error.input==9;}
            require(failed,"unconsumed bad input lost its original FetchFailed identity");
            std::filesystem::remove_all(cache);std::filesystem::create_directory(cache);bad_reservation.reset();
            auto cancel_reservation=quota.reserve_staging(5,[]{});
            auto held=quota.reserve_read(source.endpoint(),[]{});auto held2=quota.reserve_read(source.endpoint(),[]{});
            std::atomic<bool> stopped{false};auto cancelled_requests=requests;
            for(auto &request:cancelled_requests)request.destination=cache/("cancel-"+std::to_string(request.input));
            std::atomic<unsigned> checks{0};std::promise<void> waiting;auto ready=waiting.get_future();
            auto cancelled=std::make_shared<ShuffleReadWindow>(std::move(cancelled_requests),quota,5,[&] {
                if(++checks==5)waiting.set_value();if(stopped)throw Cancelled();
            });
            auto pending=std::async(std::launch::async,[&]{try{cancelled->wait(0);}catch(const Cancelled &){return true;}return false;});
            const bool observed=ready.wait_for(std::chrono::seconds(2))==std::future_status::ready;
            stopped=true;if(!observed){held.reset();held2.reset();}
            require(pending.get() && observed,"window quota wait ignored cancellation");held.reset();held2.reset();cancelled.reset();
            for (const size_t descriptor_limit : {size_t(0),size_t(64)}) {
                for (const bool warm : {false,true}) {
                    for (const bool replace : {false,true}) {
                        const auto copy=cache/("identity-copy-"+std::to_string(descriptor_limit)+
                            "-"+std::to_string(warm)+"-"+std::to_string(replace));
                        ShuffleReadWindow checked({{0,{source.endpoint(),"a",5},copy,digest}},quota,5,[]{},descriptor_limit);
                        checked.wait(0);checked.finish();
                        char value[5];
                        if(warm)checked.read(0,value,5,0);
                        const auto modified=std::filesystem::last_write_time(copy);
                        const auto target=replace?cache/"replacement":copy;
                        {std::ofstream out(target,std::ios::binary|std::ios::trunc);out<<"XXXXX";}
                        if(replace)std::filesystem::rename(target,copy);
                        // Explicitly move mtime so this does not depend on the
                        // filesystem clock resolution or scheduling delays.
                        std::filesystem::last_write_time(copy,modified+std::chrono::seconds(2));
                        bool rejected=false;
                        try {checked.read(0,value,5,0);}catch(const ShuffleStagingError &) {rejected=true;}
                        require(rejected,"verified window accepted replaced or modified cache bytes");
                    }
                }
            }
            source.stop();source.join();
        }

        {
            namespace fs=std::filesystem;
            const auto base=directory/"sessions";
            const std::string current="session-"+std::string(32,'a'),old="session-"+std::string(32,'b');
            fs::create_directories(base/current/"tasks");fs::create_directories(base/old/"spill");
            fs::create_directories(base/"logs");fs::create_directories(base/"session-custom");
            const auto outside=directory/"external";fs::create_directories(outside);
            fs::create_directory_symlink(outside,base/("session-"+std::string(32,'c')));
            reap_runtime_sessions(base,current);
            require(!fs::exists(base/old) && fs::exists(base/current) && fs::exists(base/"logs") &&
                fs::exists(base/"session-custom") && fs::exists(outside),"session cleanup crossed its ownership boundary");
        }

    {
        worker_detail::CancellationMarks marks;
        using Clock=worker_detail::CancellationMarks::Clock;
        const auto start=Clock::time_point{};
        const auto lifetime=worker_detail::CancellationMarks::retention;
        marks.remember("cancel-before-launch",start);
        require(marks.contains("cancel-before-launch",start+lifetime/2),"early cancellation mark disappeared");
        require(!marks.contains("another-attempt",start),"cancellation crossed Attempt identity");
        marks.remember("cancel-before-launch",start+lifetime/2);
        marks.reap(start+lifetime);
        require(marks.contains("cancel-before-launch",start+lifetime),"repeated cancellation did not refresh retention");
        marks.reap(start+lifetime*2);
        require(!marks.contains("cancel-before-launch",start+lifetime*2),"cancellation history did not expire");
        marks.remember("consumed",start);
        marks.forget("consumed");
        require(!marks.contains("consumed",start),"admitted cancellation retained its pending mark");
    }

    {
        std::mutex state,serial;
        std::promise<void> entered,finish;auto released=finish.get_future().share();
        auto cleanup=std::async(std::launch::async,[&] {
            std::unique_lock<std::mutex> lock(state);
            worker_detail::CleanupClaim claim(lock,serial);
            if(!claim)return false;
            const bool result=claim.run([&]{entered.set_value();released.wait();return true;});
            return result && lock.owns_lock();
        });
        entered.get_future().wait();
        bool responsive=false,exclusive=false;
        {
            std::unique_lock<std::mutex> lock(state,std::try_to_lock);
            responsive=lock.owns_lock();
            if(responsive){worker_detail::CleanupClaim competing(lock,serial);exclusive=!competing;}
        }
        finish.set_value();const bool restored=cleanup.get();
        require(responsive && exclusive && restored,"blocking cleanup held Worker state or allowed duplicate deletion");
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim claim(lock,serial);
        bool failed=false;
        try {claim.run([]()->bool{throw std::runtime_error("delete failure");});}
        catch(const std::runtime_error &){failed=true;}
        require(failed && lock.owns_lock(),"cleanup exception lost Worker state locking");
    }
    {
        ShuffleReadBudget owners(100, 4, 1);
        const Endpoint a{"127.0.0.1",2}; const Endpoint b{"127.0.0.1",1};
        auto first = owners.reserve_read(a,[]{});
        std::atomic<bool> stop{false}; std::atomic<unsigned> checks{0}; std::promise<void> waiting;
        auto ready = waiting.get_future();
        auto blocked = std::async(std::launch::async,[&] {
            return owners.reserve_read(a,[&] { if (++checks == 2) waiting.set_value(); if (stop.load()) throw Cancelled(); });
        });
        struct StopWaiter {
            std::atomic<bool> &stop; std::shared_ptr<void> &first;
            ~StopWaiter() {stop = true; first.reset();}
        } stop_waiter{stop,first};
        const bool observed = ready.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
        if (!observed) {stop = true; first.reset();}
        require(observed,"same-owner request did not wait");
        // A waiter for A must not consume the otherwise free Worker permits.
        const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto other = owners.reserve_read(b,[&] { if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("owner waiter held global quota"); });
        stop = true;
        bool cancelled = false;try {blocked.get();} catch (const Cancelled &) {cancelled = true;}
        require(cancelled,"owner quota wait ignored cancellation");
        first.reset();
        auto reused = owners.reserve_read(a,[]{});
        require(bool(reused) && bool(other),"owner cancellation/release leaked quota");
    }
    {
        ShuffleReadBudget cleanup_budget(100);
        // This lease models the retained deduplication Entry, not a stack-local
        // permit that would disappear automatically when execution finishes.
        auto retained=cleanup_budget.reserve_staging(100,[]{});
        const auto task=directory/"staging-cleanup-retry";
        // A self-referential symlink forces ELOOP for task/inputs, including
        // under root. Whole-task removal can later remove the link itself.
        std::filesystem::create_symlink(task.filename(),task);
        require(!worker_detail::remove_staged_files(task/"inputs",retained) && bool(retained),
            "failed input cleanup prematurely released staging quota");
        std::atomic<bool> stop{false},signalled{false};std::promise<void> waiting;
        auto ready=waiting.get_future();
        auto successor=std::async(std::launch::async,[&] {
            return cleanup_budget.reserve_staging(100,[&] {
                if(!signalled.exchange(true))waiting.set_value();
                if(stop.load())throw Cancelled();
            });
        });
        struct CancelWaiter {std::atomic<bool> &stop;~CancelWaiter(){stop.store(true);}} cancel_waiter{stop};
        require(ready.wait_for(std::chrono::seconds(2))==std::future_status::ready &&
            successor.wait_for(std::chrono::milliseconds(50))==std::future_status::timeout,
            "failed cleanup did not retain its occupied staging budget");
        require(worker_detail::remove_staged_files(task,retained) && !retained &&
            !std::filesystem::exists(std::filesystem::symlink_status(task)),
            "whole-task cleanup did not remove files and release the retained lease");
        require(successor.wait_for(std::chrono::seconds(2))==std::future_status::ready,
            "successful cancellation cleanup left the next task waiting for staging quota");
        auto next_lease=successor.get();require(bool(next_lease),"successor did not acquire staging quota");
        require(worker_detail::remove_staged_files(task,retained),"repeated cleanup was not idempotent");
        next_lease.reset();
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto final_lease=cleanup_budget.reserve_staging(100,[&] {
            require(std::chrono::steady_clock::now()<until,"repeated cleanup corrupted staging accounting");
        });
    }
    bool oversized = false;
    try { budget.reserve_staging(101, []{}); } catch (const std::runtime_error &) { oversized = true; }
    require(oversized, "oversized task bypassed staging budget");
    auto staged = budget.reserve_staging(100, []{});
    bool cancelled = false;
    try { budget.reserve_staging(1, []{throw Cancelled();}); } catch (const Cancelled &) { cancelled = true; }
    require(cancelled, "staging admission ignored cancellation");
    staged.reset();
    staged = budget.reserve_staging(100, []{});
    auto reading = budget.reserve_read([]{});
    cancelled = false;
    try { budget.reserve_read([]{throw Cancelled();}); } catch (const Cancelled &) { cancelled = true; }
    require(cancelled, "read admission ignored cancellation");
    reading.reset();
        std::filesystem::remove_all(directory);
        return 0;
    } catch(const std::exception &error) {
        std::cerr<<error.what()<<'\n';std::filesystem::remove_all(directory);return 1;
    }
}
