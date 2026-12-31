#include "gtest_runner.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/worker/block_store.hpp"
#include "lemo/common/cancellation.hpp"
#include "../src/staging_cleanup.hpp"
#include "../src/shuffle_input_filesystem.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/transport/client.hpp"
#include <cstring>
#include <fstream>
#include "../src/cancellation_marks.hpp"
#include "lemo/common/runtime_sessions.hpp"
#include "log_capture.hpp"
#include <atomic>
#include <filesystem>
#include <future>
#include <iostream>
#include <set>
#include <thread>
#include <unistd.h>
#include <cstdlib>

namespace {
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
}
void cancellation_event_contracts() {
    using namespace lemo;using namespace std::chrono_literals;
    CancellationEvent event;std::mutex mutex;
    const auto before=event.version();event.notify_all();
    {std::unique_lock<std::mutex> lock(mutex);event.wait(lock,before);require(lock.owns_lock(),"event wait lost its owner lock");}
    for (const bool cancel_first : {true, false}) {
        CancellationSource first, second;
        const auto combined = CancellationContext{}.with(first.token()).with(second.token());
        unsigned wakes = 0;
        auto subscription = combined.subscribe([&] { ++wakes; });
        combined();
        (cancel_first ? first : second).cancel();
        require(wakes == 1, "one of the combined cancellation sources did not wake the subscriber");
        bool cancelled = false;
        try { combined(); } catch (const Cancelled &) { cancelled = true; }
        require(cancelled, "one of the combined cancellation sources did not cancel the context");
    }
    CancellationSource early;early.cancel();unsigned notified=0;
    auto early_subscription=early.token().subscribe([&]{++notified;});
    early.cancel();require(notified==1,"early cancellation was lost or delivered twice");
    CancellationSource revoked;auto removed=revoked.token().subscribe([&]{++notified;});removed.reset();revoked.cancel();
    require(notified==1,"cancel invoked a revoked callback");
    {
        CancellationSource source;std::promise<void> entered,release;
        auto ready=entered.get_future();auto gate=release.get_future().share();
        auto subscription=source.token().subscribe([&]{entered.set_value();gate.wait();});
        auto cancelling=std::async(std::launch::async,[&]{source.cancel();});
        const bool started=ready.wait_for(2s)==std::future_status::ready;
        auto resetting=std::async(std::launch::async,[&]{subscription.reset();});
        const bool drained=resetting.wait_for(20ms)==std::future_status::timeout;
        release.set_value();cancelling.get();resetting.get();
        require(started && drained,"subscription exit did not drain an in-flight callback");
    }
    {
        ShuffleReadBudget budget(1,1);auto occupied=budget.reserve_staging(1,[]{});
        CancellationSource source;std::promise<void> entered;auto ready=entered.get_future();std::atomic<unsigned> checks{0};
        std::future<bool> waiting;
        struct Stop {CancellationSource &source;~Stop(){source.cancel();}} stop{source};
        waiting=std::async(std::launch::async,[&]{
            try {budget.reserve_staging(1,CancellationContext([&]{if(++checks==1)entered.set_value();}).with(source.token()));}
            catch(const Cancelled &){return true;}return false;
        });
        require(ready.wait_for(2s)==std::future_status::ready,"staging waiter did not enter");
        const bool blocked=waiting.wait_for(80ms)==std::future_status::timeout;
        const auto idle_checks=checks.load();source.cancel();
        require(waiting.wait_for(2s)==std::future_status::ready && waiting.get() && blocked && idle_checks==1,
            "staging wait polled, ignored cancellation or consumed an occupied byte");
        occupied.reset();require(bool(budget.reserve_staging(1,[]{})),"cancelled staging waiter leaked quota");
    }
    std::cout<<"PASS cancellation events: early notification revoked subscription callback drain idle staging cancellation\n";
}
void multi_fetch_contracts(const std::filesystem::path &,bool,bool);
void shuffle_busy_contracts(const std::filesystem::path &,bool);
void shuffle_output_check_contracts(const std::filesystem::path &);
namespace lemo::test {
void artifact_lifecycle_contracts(const std::filesystem::path &);
void resource_configuration_contracts(const std::filesystem::path &,const std::string &);
void task_runtime_contracts();
}
void staging_wait_diagnostics() {
    using namespace lemo;
    using namespace std::chrono_literals;
    test::WorkerLogCapture logs;
    ShuffleReadBudget budget(8,1);
    LogContext context;
    context.query_id="staging-diagnostic";
    context.task_id=0;
    auto immediate=budget.reserve_task_staging(4,4,8,[]{},context);
    require(logs.text().empty(),"immediate staging admission emitted a wait");
    immediate.hold.reset();
    for (const bool cancel : {false,true}) {
        auto occupied=budget.reserve_staging(8,[]{});
        CancellationSource source;
        std::future<ShuffleStagingReservation> pending;
        struct CancelOnExit {CancellationSource &source;~CancelOnExit(){source.cancel();}} stop{source};
        context.attempt_id=cancel ? 1 : 0;
        const auto before=logs.text().size();
        pending=std::async(std::launch::async,[&] {
            return budget.reserve_task_staging(4,4,8,CancellationContext{}.with(source.token()),context);
        });
        const auto deadline=std::chrono::steady_clock::now()+2s;
        while (logs.text().substr(before).find("\"state\":\"waiting\"")==std::string::npos &&
                std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(1ms);
        const auto waiting=logs.text().substr(before);
        require(waiting.find("\"state\":\"waiting\"")!=std::string::npos &&
            waiting.find("\"used_bytes\":8")!=std::string::npos &&
            waiting.find("\"requested_bytes\":4")!=std::string::npos &&
            waiting.find("\"limit_bytes\":8")!=std::string::npos &&
            waiting.find("\"query_id\":\"staging-diagnostic\"")!=std::string::npos &&
            waiting.find("\"task_id\":0")!=std::string::npos,"staging wait lost budget or Attempt context");
        if(cancel)source.cancel();else occupied.reset();
        require(pending.wait_for(2s)==std::future_status::ready,"staging wait diagnostic prevented progress");
        if(cancel) {
            bool cancelled=false;
            try {pending.get();}catch(const Cancelled &){cancelled=true;}
            require(cancelled,"staging diagnostic changed cancellation identity");
        } else {
            auto admitted=pending.get();
            require(admitted.bytes==4 && admitted.hold,"staging diagnostic changed reservation");
        }
        const auto finished=logs.text().substr(before);
        require(finished.find(cancel ? "\"state\":\"interrupted\"" : "\"state\":\"acquired\"")!=std::string::npos &&
            finished.find("\"wait_ns\":")!=std::string::npos,"staging wait has no measured outcome");
    }
    auto reused=budget.reserve_staging(8,[]{});
    require(bool(reused),"staging diagnostic leaked quota");
}
#include "input_admission_contracts.hpp"
namespace {
class WorkerInputBudget : public testing::Test {
protected:
    std::filesystem::path directory;

    void SetUp() override {
        auto pattern = (std::filesystem::temp_directory_path()/"lemo-input-budget-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        ASSERT_NE(created,nullptr) << "cannot create Worker test fixture";
        directory=created;
    }

    void TearDown() override {
        if(directory.empty())return;
        if(HasFailure()) {std::cerr<<"retained Worker fixture: "<<directory<<'\n';return;}
        std::error_code error;std::filesystem::remove_all(directory,error);
        EXPECT_FALSE(error) << "cannot remove Worker fixture "<<directory<<": "<<error.message();
    }
};
} // namespace


TEST_F(WorkerInputBudget, LocalBorrowReusesVerifiedLogicalBytesWithinBudget) {
    using namespace lemo;
    NetworkServer server({"127.0.0.1",0}, "127.0.0.1", directory / "local");
    const auto file = directory / "container";
    const std::string payload = std::string(65539, 'a') + "BC";
    auto store = std::make_shared<worker_detail::ShuffleInputStore>(payload.size(), "snapshot");
    const auto digest = fingerprint_bytes(payload).sha256;
    ShuffleReadRequest request{0, {server.endpoint(), "local", payload.size(), {}, {}, InputOrigin::ExchangeOutput, {}}, {}, digest};
    for (bool segmented : {false, true}) {
        FileSegmentList parts;
        if (segmented) parts = std::make_shared<const std::vector<FileSegment>>(
            std::vector<FileSegment>{{0, 4, 65539}, {65539, 1, 2}});
        { std::ofstream out(file); out << (segmented ? "xBCy" + payload.substr(0, 65539) : "x" + payload + "y"); }
        server.publish_segments({{"local", file, segmented ? 0u : 1u, payload.size(), {}, digest, parts, {}}});
        auto wrong = request;
        wrong.expected_sha256 = empty_sha256();
        EXPECT_THROW(borrow_local_shuffle_input(server, wrong, [] {}, store), ShuffleFetchFailure);
        EXPECT_EQ(store->used(), 0u);
        EXPECT_THROW(borrow_local_shuffle_input(server, request, [&] {
            if (store->used()) throw Cancelled();
        }, store), Cancelled);
        EXPECT_EQ(store->used(), 0u);
        auto block = borrow_local_shuffle_input(server, request, [] {}, store);
        ASSERT_TRUE(block && block->snapshot);
        EXPECT_EQ(store->used(), payload.size());
        auto fallback = borrow_local_shuffle_input(server, request, [] {}, store);
        ASSERT_TRUE(fallback && !fallback->snapshot);
        auto adapter = worker_detail::shuffle_input_file_system(store);
        auto inputs = std::make_shared<worker_detail::ShuffleTaskInputs>(store);
        inputs->add(0, block);
        inputs->add(1, fallback);
        auto disk = adapter->OpenFile(inputs->location(1), duckdb::FileFlags::FILE_FLAGS_READ);
        std::string data(payload.size(), '?');
        disk->Read(data.data(), data.size(), 0);
        EXPECT_EQ(data, payload);
        disk.reset();
        auto reader = adapter->OpenFile(inputs->location(0), duckdb::FileFlags::FILE_FLAGS_READ);
        // A snapshot hit must not read payload bytes from the open file.
        std::filesystem::resize_file(file, 0);
        data.assign(payload.size(), '?');
        reader->Read(data.data(), data.size(), 0);
        EXPECT_EQ(data, payload);
        inputs.reset();
        block.reset();
        fallback.reset();
        EXPECT_FALSE(server.erase_artifacts("local"));
        reader.reset();
        EXPECT_TRUE(server.erase_artifacts("local"));
        EXPECT_EQ(store->used(), 0u);
    }
}

TEST_F(WorkerInputBudget, CancellingOneBorrowKeepsTheSharedOutputUntilTheLastHandleCloses) {
    using namespace lemo;
    std::vector<std::string> drained;
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", directory / "shared");
    server.set_artifact_drained_handler([&](const std::string &key) { drained.push_back(key); });
    const auto file = directory / "shared-map";
    const std::string payload = "one selected map";
    { std::ofstream out(file); out << payload; }
    const auto digest = fingerprint_bytes(payload).sha256;
    server.publish_segments({{"map", file, 0, payload.size(), {}, digest, {}, {}}});
    auto store = std::make_shared<worker_detail::ShuffleInputStore>(2 * payload.size(), "two-readers");
    auto adapter = worker_detail::shuffle_input_file_system(store);
    const ShuffleReadRequest request{0, {server.endpoint(), "map", payload.size(), {}, {},
        InputOrigin::ExchangeOutput, {}}, {}, digest};
    // Each consumer has its own cancellation context and a lease on the
    // same selected bytes. Drop the routes, leaving just the open handles.
    auto open = [&](const CancellationContext &check) {
        auto block = borrow_local_shuffle_input(server, request, check, store);
        if (!block) throw std::runtime_error("missing local shared output");
        block->check_cancelled = check;
        worker_detail::ShuffleTaskInputs inputs(store);
        inputs.add(0, block);
        return adapter->OpenFile(inputs.location(0), duckdb::FileFlags::FILE_FLAGS_READ);
    };
    CancellationSource stop;
    auto first = open(CancellationContext{}.with(stop.token()));
    auto second = open({});
    ASSERT_EQ(store->used(), 2 * payload.size());
    EXPECT_FALSE(server.erase_artifacts("map"));
    EXPECT_FALSE(borrow_local_shuffle_input(server, request, {}, store));
    stop.cancel();
    std::string actual(payload.size(), '?');
    EXPECT_THROW(first->Read(actual.data(), actual.size(), 0), Cancelled);
    first.reset();
    EXPECT_TRUE(drained.empty());
    EXPECT_EQ(store->used(), payload.size());
    EXPECT_FALSE(server.erase_artifacts("map"));
    second->Read(actual.data(), actual.size(), 0);
    EXPECT_EQ(actual, payload);
    second.reset();
    EXPECT_EQ(store->used(), 0u);
    EXPECT_EQ(drained, (std::vector<std::string>{"map"}));
    EXPECT_TRUE(server.erase_artifacts("map"));
}

TEST_F(WorkerInputBudget, RemoteAdmissionReclaimsLocalSnapshotsBeforeStaging) {
    using namespace lemo;
    constexpr uint64_t kib = 1024;
    auto store = std::make_shared<worker_detail::ShuffleInputStore>(64 * kib, "mixed");
    ShuffleReadBudget staging(16 * kib, 1);
    const std::string payload(48 * kib, 'x');
    const auto file = directory / "mixed.bin";
    { std::ofstream out(file); out << "BC" << payload; }
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", directory / "local");
    auto parts = std::make_shared<const std::vector<FileSegment>>(
        std::vector<FileSegment>{{0, 2, payload.size()}, {payload.size(), 0, 2}});
    const auto expected = payload + "BC";
    const auto hash = fingerprint_bytes(expected).sha256;
    server.publish_segments({{"mixed", file, 0, expected.size(), {}, hash, parts, {}}});
    ShuffleReadRequest request{0, {server.endpoint(), "mixed", expected.size(), {}, {}, InputOrigin::ExchangeOutput, {}}, {}, hash};
    auto local = borrow_local_shuffle_input(server, request, [] {}, store);
    ASSERT_TRUE(local && local->snapshot);
    auto adapter = worker_detail::shuffle_input_file_system(store);
    worker_detail::ShuffleTaskInputs inputs(store);
    inputs.add(0, local);
    auto reader = adapter->OpenFile(inputs.location(0), duckdb::FileFlags::FILE_FLAGS_READ);
    char bytes[4]{};
    reader->Read(bytes, 4, 0);
    EXPECT_EQ(std::string(bytes, 4), "xxxx");
    // Replacing the path must not redirect an already-open reader on eviction.
    const auto replacement = directory / "replacement.bin";
    { std::ofstream out(replacement); out << "DE" << payload; }
    std::filesystem::rename(replacement, file);
    // This remote block cannot fall back to the disk window.
    EXPECT_THROW(staging.reserve_task_staging(32 * kib, 32 * kib, 64 * kib, [] {}), worker_detail::ShuffleStagingError);
    auto remote = store->allocate(32 * kib);
    ASSERT_TRUE(remote);
    EXPECT_EQ(store->used(), 32 * kib);
    reader->Read(bytes, 4, payload.size() - 2);
    EXPECT_EQ(std::string(bytes, 4), "xxBC");
    remote.reset();
    EXPECT_EQ(store->used(), 0u);
}

TEST_F(WorkerInputBudget, LocalSpillReusesOneVerifiedPagePerBorrow) {
    using namespace lemo;
    constexpr uint64_t page = 65536;
    const std::string data = std::string(page, 'a') + std::string(page, 'b') + "end";
    NetworkServer server({"127.0.0.1",0}, "127.0.0.1", directory / "local");
    ShuffleBlockStore output(directory / "spill", 1024 * 1024, 1024 * 1024);
    auto writer = output.create("payload");
    writer->append(data.data(), data.size());
    const auto digest = fingerprint_bytes(data).sha256;
    server.publish_buffer("block", writer->seal(), digest);
    ShuffleReadRequest request{0, {server.endpoint(), "block", data.size(), {}, {}, InputOrigin::ExchangeOutput, {}}, {}, digest};
    auto store = std::make_shared<worker_detail::ShuffleInputStore>(page, "page");
    auto block = borrow_local_shuffle_input(server, request, [] {}, store);
    ASSERT_TRUE(block && block->read_at);
    char bytes[4]{};
    block->read_at(bytes, 4, 0);
    EXPECT_EQ(store->used(), 0u);
    output.request_spill();
    output.wait_idle();
    ASSERT_EQ(output.disk_used(), data.size());
    for (unsigned i = 0; i < 16; ++i) {
        block->read_at(bytes, 4, i);
        EXPECT_EQ(std::string(bytes, 4), "aaaa");
    }
    RecordProperty("reused_pread_bytes", std::to_string(output.disk_read_bytes()));
    EXPECT_EQ(output.disk_read_bytes(), page);
    EXPECT_EQ(store->used(), page);
    const auto before = output.disk_read_bytes();
    auto other = borrow_local_shuffle_input(server, request, [] {}, store);
    ASSERT_TRUE(other && other->read_at);
    for (unsigned i = 0; i < 16; ++i) other->read_at(bytes, 4, i);
    RecordProperty("uncached_pread_bytes", std::to_string(output.disk_read_bytes() - before));
    EXPECT_EQ(output.disk_read_bytes() - before, 16 * page);
    other.reset();
    auto remote = store->allocate(page);
    ASSERT_TRUE(remote);
    const auto evicted = output.disk_read_bytes();
    block->read_at(bytes, 4, 0);
    EXPECT_EQ(output.disk_read_bytes(), evicted + page);
    EXPECT_EQ(std::string(bytes, 4), "aaaa");
    remote.reset();
    EXPECT_EQ(store->used(), 0u);
    block->read_at(bytes, 4, page - 2);
    EXPECT_EQ(std::string(bytes, 4), "aabb");
    block->read_at(bytes, 2, 2 * page + 1);
    EXPECT_EQ(std::string(bytes, 2), "nd");
    EXPECT_EQ(store->used(), page);
    auto read = [&](uint64_t base) {
        char buf[4];
        for (unsigned i = 0; i < 24; ++i) {
            block->read_at(buf, 4, base + i);
            if (std::string(buf, 4) != data.substr(base + i, 4)) return false;
        }
        return true;
    };
    auto concurrent = std::async(std::launch::async, read, page);
    EXPECT_TRUE(read(0));
    EXPECT_TRUE(concurrent.get());
    block->read_at(bytes, 4, 0);
    const auto path = std::filesystem::directory_iterator(directory / "spill")->path();
    const auto modified = std::filesystem::last_write_time(path);
    { std::fstream changed(path, std::ios::in | std::ios::out | std::ios::binary); changed.seekp(42); changed.put('x'); }
    std::filesystem::last_write_time(path, modified - std::chrono::seconds(5));
    EXPECT_THROW(block->read_at(bytes, 4, 0), std::runtime_error);
    std::filesystem::last_write_time(path, modified);
    auto fresh = borrow_local_shuffle_input(server, request, [] {}, store);
    ASSERT_TRUE(fresh && fresh->read_at);
    EXPECT_THROW(fresh->read_at(bytes, 4, 0), std::runtime_error);
    fresh.reset();
    block.reset();
    EXPECT_EQ(store->used(), 0u);
    EXPECT_TRUE(server.erase_artifacts("block"));
}

TEST_F(WorkerInputBudget, CancellationEvents) {
    using namespace lemo;
    cancellation_event_contracts();
}


TEST_F(WorkerInputBudget, StagingWaitDiagnostics) {
    using namespace lemo;
    staging_wait_diagnostics();
}


TEST_F(WorkerInputBudget, ArtifactLifecycle) {
    using namespace lemo;
    test::artifact_lifecycle_contracts(directory / "artifact-lifecycle");
}


TEST_F(WorkerInputBudget, MultiFetch) {
    using namespace lemo;
    multi_fetch_contracts(directory / "multi-contract", true, false);
}


TEST_F(WorkerInputBudget, AdmissionFairness) {
    using namespace lemo;
    admission_fairness_contracts(directory / "fair-admission");
}


TEST_F(WorkerInputBudget, BudgetAdmissionStagingAndCleanup) {
    using namespace lemo;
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
            bool rejected=false;try {handle->Read(tail,3,5);}catch(const std::runtime_error &error){rejected=std::string(error.what())=="Shuffle input read outside selected block";}
            require(rejected,"memory read crossed block boundary");
            block.reset();inputs.reset();require(!fs->FileExists(path) && store->used()==6,"routing or readers lost memory ownership");
            handle.reset();require(store->used()==0 && bool(store->allocate(8)),"last reader did not return memory quota");
            ShuffleInputStore disabled(0,"disabled");require(!disabled.allocate(1),"disabled memory tier did not select disk fallback");
        }
        {
            // Admission uses byte accounting only: these cases cross the real
            // 64 MiB window threshold without allocating payload buffers.
            constexpr uint64_t mib=1024*1024;
            ShuffleReadBudget quota(160*mib);
            auto full=quota.reserve_task_staging(96*mib,32*mib,160*mib,[]{});
            require(full.bytes==96*mib,"complete Task residency retained the old 64 MiB cap");
            auto fallback=quota.reserve_task_staging(96*mib,32*mib,160*mib,[]{});
            require(fallback.bytes==64*mib,"busy Worker did not immediately select its bounded window");
            full.hold.reset();fallback.hold.reset();
            auto disk=quota.reserve_task_staging(96*mib,32*mib,64*mib,[]{});
            require(disk.bytes==64*mib,"complete residency ignored available disk");disk.hold.reset();
            bool disk_short = false;
            try {
                quota.reserve_task_staging(96*mib, 32*mib, 64*mib-1, [] {});
            } catch (const std::runtime_error &error) {
                disk_short = std::string(error.what()) == "insufficient free disk for task inputs";
            }
            require(disk_short, "Task window accepted disk one byte below its requirement");
            int admission_checks = 0;
            auto after_disk_rejection = quota.reserve_task_staging(160*mib, 160*mib, 160*mib, [&] {
                require(++admission_checks == 1, "disk rejection retained staging quota");
            });
            after_disk_rejection.hold.reset();
            auto large=quota.reserve_task_staging(192*mib,32*mib,256*mib,[]{});
            require(large.bytes==64*mib,"oversized total did not retain the legal window fallback");large.hold.reset();
            // Competing complete requests must atomically reserve or fall back,
            // not each retain part of an upgrade while waiting for the rest.
            std::promise<void> start;auto gate=start.get_future().share();
            const auto admit=[&]{gate.wait();return quota.reserve_task_staging(96*mib,32*mib,160*mib,[]{});};
            auto a=std::async(std::launch::async,admit),b=std::async(std::launch::async,admit);start.set_value();
            auto first=a.get(),second=b.get();
            require(first.bytes+second.bytes==160*mib && first.bytes!=second.bytes,
                "concurrent Task residency overcommitted or retained partial upgrades");
            first.hold.reset();second.hold.reset();
            auto occupied=quota.reserve_staging(160*mib,[]{});
            CancellationSource stop_source;
            std::atomic<bool> stop{false};std::promise<void> waiting;auto ready=waiting.get_future();
            std::atomic<bool> signalled{false};
            auto pending=std::async(std::launch::async,[&]{
                try {quota.reserve_task_staging(96*mib,32*mib,160*mib,CancellationContext([&]{
                    if(!signalled.exchange(true))waiting.set_value();if(stop)throw Cancelled();
                }).with(stop_source.token()));}catch(const Cancelled &){return true;}return false;
            });
            const bool observed=ready.wait_for(std::chrono::seconds(2))==std::future_status::ready;
            stop=true;stop_source.cancel();require(pending.get() && observed,"Task window fallback wait ignored cancellation");
            occupied.reset();
            bool cancelled=false;
            try {quota.reserve_task_staging(96*mib,32*mib,160*mib,[]{throw Cancelled();});}
            catch(const Cancelled &){cancelled=true;}
            require(cancelled,"complete residency admission ignored cancellation");
            auto reused=quota.reserve_staging(160*mib,[]{});
        }
        {
            namespace fs=std::filesystem;
            const auto file=directory/"segment.bin";{std::ofstream out(file);out<<"xxABCyy";}
            NetworkServer server({"127.0.0.1",0},"127.0.0.1",directory/"local-artifacts");
            const auto selected_digest=fingerprint_local_segment(file,2,3).sha256;
            server.publish_segments({{"selected",file,2,3,{},selected_digest}});
            auto artifact=server.acquire_local_artifact("selected",3);require(bool(artifact) && artifact->sha256==selected_digest,"local output lost its immutable receipt");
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
            try {server.acquire_local_artifact("forged",3);}catch(const std::runtime_error &error){forged_rejected=std::string(error.what())=="network protocol: immutable local artifact changed after publication";}
            require(forged_rejected,"restored mtime bypassed checksum validation");
            require(server.erase_artifacts("forged"),"failed restored-mtime read leaked its reader");

            {std::ofstream restored(file);restored<<"xxABCyy";}
            server.publish_segments({{"unchanged",file,2,3,{},digest}});
            unsigned checkpoints=0;
            auto unchanged=server.acquire_local_artifact("unchanged",3,[&]{++checkpoints;});
            require(unchanged && checkpoints>1,"unchanged file stamps skipped content verification");
            require(!server.erase_artifacts("unchanged"),"verified reader did not protect its artifact");
            unchanged.reset();
            require(server.erase_artifacts("unchanged"),"verified unchanged reader did not drain");

            server.publish_segments({{"stale-sample",file,2,3,{},digest}});
            const auto original_mtime=fs::last_write_time(file);
            checkpoints=0;bool stale_rejected=false;std::string stale_error;
            try {
                // At the second checkpoint acquire has already sampled the
                // unchanged publication stamp. Mutate before hashing to make
                // this stale-stamp case independent of filesystem clock ticks.
                server.acquire_local_artifact("stale-sample",3,[&]{
                    if(++checkpoints==2) {
                        std::ofstream changed(file);changed<<"xxBADyy";changed.close();
                        fs::last_write_time(file,original_mtime);
                    }
                });
            } catch(const std::runtime_error &error) {
                stale_error=error.what();
                // wire_text::require adds the shared protocol error prefix.
                stale_rejected=stale_error=="network protocol: immutable local artifact changed after publication";
            }
            if(checkpoints<2 || !stale_rejected)std::cerr<<"STALE_STAMP checkpoints="<<checkpoints<<" error="<<stale_error<<'\n';
            require(checkpoints>=2 && stale_rejected,"stale unchanged stamp bypassed the published digest");
            require(server.erase_artifacts("stale-sample"),"stale-stamp failure leaked its reader");

            {std::ofstream restored(file);restored<<"xxABCyy";}
            server.publish_segments({{"cancelled",file,2,3,{},digest}});
            checkpoints=0;bool cancelled=false;
            try {server.acquire_local_artifact("cancelled",3,[&]{
                if(++checkpoints==2) {
                    require(!server.erase_artifacts("cancelled"),"verification did not hold its reader outside the lock");
                    throw Cancelled();
                }
            });}
            catch(const Cancelled &){cancelled=true;}
            require(cancelled,"unchanged-stamp verification ignored cancellation");
            require(server.erase_artifacts("cancelled"),"cancelled verification leaked its reader");

            server.publish_segments({{"borrow-cancelled",file,2,3,{},digest}});
            ShuffleReadRequest borrowed{0,{server.endpoint(),"borrow-cancelled",3},{},digest};
            borrowed.source.origin=InputOrigin::ExchangeOutput;
            checkpoints=0;cancelled=false;
            try {borrow_local_shuffle_input(server,borrowed,[&]{if(++checkpoints==3)throw Cancelled();});}
            catch(const Cancelled &){cancelled=true;}
            require(cancelled,"local Shuffle borrow did not forward hash cancellation");
            require(server.erase_artifacts("borrow-cancelled"),"cancelled Shuffle borrow leaked its reader");
            server.publish_segments({{"changed",file,2,3,{},std::string(64,'a')}});
            {std::ofstream changed(file);changed<<"xxBADyy";}
            bool rejected=false;try {server.acquire_local_artifact("changed",3);}catch(const std::runtime_error &error){rejected=std::string(error.what())=="network protocol: immutable local artifact changed after publication";}
            require(rejected,"modified local artifact reused its old checksum receipt");
            require(server.erase_artifacts("changed"),"modified artifact rejection leaked its reader");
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
            // Single requests use the same persistent Worker readers as larger groups;
            // the calling loader only waits for the verified completion.
            for(bool in_memory:{false,true}) {
                auto store=std::make_shared<worker_detail::ShuffleInputStore>(5,"single-fetch");
                ShuffleReadRequest request{11,{fast.endpoint(),"block",5},directory/"single-copy",digest};
                if(in_memory)request.memory=store->allocate(5);
                const auto caller=std::this_thread::get_id();
                unsigned callbacks=0;bool same_thread=false;
                ShuffleReader{}.fetch_many({request},reads,check,[&](uint32_t input,bool success) {
                    require(input==11 && success,"single fetch changed completion identity");
                    ++callbacks;same_thread=std::this_thread::get_id()==caller;
                });
                require(callbacks==1 && !same_thread,"single fetch bypassed the shared read executor");
                if(in_memory)require(std::string(request.memory->memory.get(),5)=="ready","single memory fetch changed payload");
                else require(fingerprint_local_file(request.destination).sha256==digest,"single file fetch changed payload");
                callbacks=0;bool cancelled=false;
                try {ShuffleReader{}.fetch_many({request},reads,[]{throw Cancelled();},
                    [&](uint32_t,bool){++callbacks;});}
                catch(const Cancelled &){cancelled=true;}
                require(cancelled && callbacks==0,"cancelled single fetch reported completion");
                bool failed=false;
                try {ShuffleReader{}.fetch_many({request},reads,check,[](uint32_t,bool){throw std::runtime_error("completion failure");});}
                catch(const std::runtime_error &error){failed=std::string(error.what())=="completion failure";}
                require(failed,"single fetch lost completion callback failure");
                // Reacquiring the only per-owner permit checks both success
                // and callback failure released their read leases.
                auto permit=reads.reserve_read(fast.endpoint(),check);
            }
            {
                auto store=std::make_shared<worker_detail::ShuffleInputStore>(5,"single-prefetch");
                ShuffleReadRequest request{12,{fast.endpoint(),"block",5},{},digest,store->allocate(5)};
                auto permit=reads.reserve_read(fast.endpoint(),check);
                ShufflePrefetch single({request},reads,check);
                // Construction must return while the loader waits for quota.
                permit.reset();single.wait(12);single.finish();
                require(std::string(request.memory->memory.get(),5)=="ready","single prefetch lost verified memory input");
            }
            {
                // More blocked inputs than the old four task-local readers must
                // not prevent a later, eligible owner from using free quota.
                std::vector<ShuffleReadRequest> requests;
                for(uint32_t i=20;i<25;++i)requests.push_back({i,{slow.endpoint(),"block",5},directory/("queued-"+std::to_string(i)),digest});
                requests.push_back({25,{fast.endpoint(),"block",5},directory/"bypassed",digest});
                {
                    ShufflePrefetch routing(requests,reads,check);routing.wait(25);
                    while(reads.execution_stats().running){check();std::this_thread::yield();}
                    const auto stats=reads.execution_stats();
                    require(stats.threads==2 && !stats.running && !stats.queued && stats.batches==1,
                        "owner-blocked inputs consumed admission slots or lost their live batch");
                    for(uint32_t i=20;i<25;++i)require(!std::filesystem::exists(directory/("queued-"+std::to_string(i))),
                        "owner quota was bypassed by a shared reader");
                } // Cancel while the owner permit remains held: queue must drain.
                require(!reads.execution_stats().queued && !reads.execution_stats().running,
                    "cancelled group retained shared queued/running work");
                // Exceptions after admission must drain all borrowed request/
                // callback references before the calling stack is released.
                requests.back().destination=directory/"callback-bad-alloc";
                bool failed=false;
                try {ShuffleReader{}.fetch_many(requests,reads,check,[](uint32_t,bool){throw std::bad_alloc();});}
                catch(const std::bad_alloc &){failed=true;}
                require(failed && !reads.execution_stats().queued && !reads.execution_stats().running,
                    "callback allocation failure escaped without draining its batch");
                const auto caller=std::this_thread::get_id();failed=false;
                try {
                    ShuffleReader{}.fetch_many({{26,{fast.endpoint(),"block",5},directory/"check-bad-alloc",digest}},reads,[&] {
                        check();if(std::this_thread::get_id()!=caller)throw std::bad_alloc();
                    },{});
                } catch(const std::bad_alloc &){failed=true;}
                require(failed && !std::filesystem::exists(directory/"check-bad-alloc") &&
                    !reads.execution_stats().queued && !reads.execution_stats().running,
                    "reader exception terminated execution or left admitted work");
                std::set<std::thread::id> readers;
                for(uint32_t i=0;i<8;++i) {
                    ShuffleReader{}.fetch_many({{i,{fast.endpoint(),"block",5},directory/("reuse-"+std::to_string(i)),digest}},reads,check,
                        [&](uint32_t,bool success){require(success,"reuse fetch failed");readers.insert(std::this_thread::get_id());});
                }
                require(!readers.empty() && readers.size()<=2 && reads.execution_stats().threads==2,
                    "consecutive groups did not reuse fixed reader threads");
            }
            {
                ShuffleReadBudget bounded(100,2,1,2);
                auto occupied=bounded.reserve_read(slow.endpoint(),check);
                std::promise<void> admission_started;auto admission=admission_started.get_future();
                std::atomic<unsigned> admission_checks{0};
                std::future<void> eligible; // Join before destroying its callback state.
                {
                    ShufflePrefetch pending({{30,{slow.endpoint(),"block",5},directory/"bounded-a",digest},
                        {31,{slow.endpoint(),"block",5},directory/"bounded-b",digest},
                        {32,{slow.endpoint(),"block",5},directory/"bounded-c",digest}},bounded,check);
                    while(bounded.execution_stats().batches!=1){check();std::this_thread::yield();}
                    const auto stats=bounded.execution_stats();
                    require(stats.capacity==2 && stats.threads==2 && !stats.queued && !stats.running,
                        "full shared queue consumed reader threads or exceeded its bound");
                    eligible=std::async(std::launch::async,[&] {
                        ShuffleReader{}.fetch_many({{34,{fast.endpoint(),"block",5},directory/"admission-peer",digest}},bounded,[&] {
                            check();if(++admission_checks==2)admission_started.set_value();
                        },{});
                    });
                    while(admission.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready) {
                        check();std::this_thread::yield();
                    }
                    // The eligible owner must finish while the blocked batch
                    // and its external slow-owner permit are still alive.
                    require(eligible.wait_for(std::chrono::seconds(1))==std::future_status::ready,
                        "eligible owner waited behind another owner's admission backlog");
                    eligible.get();
                    const bool blocked=false;
                    const auto observed=bounded.execution_stats();
                    std::cout<<"SHUFFLE_ADMISSION blocked="<<blocked<<" queued="<<observed.queued
                        <<" running="<<observed.running<<" threads="<<observed.threads
                        <<" capacity="<<observed.capacity<<" held_slow_permit=1\n";
                } // The slow group is cancelled only after its peer completed.
                {std::ifstream in(directory/"admission-peer");
                    require(std::string(std::istreambuf_iterator<char>(in),{})=="ready",
                        "eligible owner did not progress after blocked admission drained");}
                require(!bounded.execution_stats().queued && !bounded.execution_stats().running,
                    "queue admission wait ignored cancellation");
                occupied.reset();
                ShuffleReader{}.fetch_many({{33,{fast.endpoint(),"block",5},directory/"bounded-reuse",digest}},bounded,check,{});
                require(fingerprint_local_file(directory/"bounded-reuse").sha256==digest,"cancelled full queue could not be reused");
            }
            ShufflePrefetch prefetch({{0,{fast.endpoint(),"block",5},directory/"fast-copy",digest},
                {1,{slow.endpoint(),"block",5},directory/"slow-copy",digest}},reads,check);
            prefetch.wait(0);
            require(std::filesystem::exists(directory/"fast-copy") && !std::filesystem::exists(directory/"slow-copy"),
                "ready Shuffle block waited for unrelated blocked input");
            held.reset();prefetch.finish();prefetch.wait(1);
            require(fingerprint_local_file(directory/"slow-copy").sha256==digest,"prefetch finish did not drain selected inputs");
            // An abandoned/cancelled query must not leave a reader waiting for
            // an owner permit while its staging directory is being destroyed.
            held=reads.reserve_read(slow.endpoint(),check);
            {ShufflePrefetch abandoned({{2,{slow.endpoint(),"block",5},directory/"abandoned",digest}},reads,check);}
            held.reset();
            bool failed=false;
            try {
                ShufflePrefetch invalid({{7,{fast.endpoint(),"block",5},directory/"bad-prefetch",std::string(64,'0')}},reads,check);
                invalid.wait(7);
            } catch(const ShuffleFetchFailure &error) {failed=error.input==7 && std::string(error.what())=="Shuffle input digest differs from selected output";}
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
            catch(const ShuffleFetchFailure &error){failed=error.input==9 && std::string(error.what())=="Shuffle input digest differs from selected output";}
            require(failed,"unconsumed bad input lost its original FetchFailed identity");
            std::filesystem::remove_all(cache);std::filesystem::create_directory(cache);bad_reservation.reset();
            auto cancel_reservation=quota.reserve_staging(5,[]{});
            auto held=quota.reserve_read(source.endpoint(),[]{});auto held2=quota.reserve_read(source.endpoint(),[]{});
            CancellationSource window_cancel;
            std::atomic<bool> stopped{false};auto cancelled_requests=requests;
            for(auto &request:cancelled_requests)request.destination=cache/("cancel-"+std::to_string(request.input));
            std::atomic<unsigned> checks{0};std::promise<void> waiting;auto ready=waiting.get_future();
            auto cancelled=std::make_shared<ShuffleReadWindow>(std::move(cancelled_requests),quota,5,CancellationContext([&] {
                if(++checks==1)waiting.set_value();if(stopped)throw Cancelled();
            }).with(window_cancel.token()));
            auto pending=std::async(std::launch::async,[&]{try{cancelled->wait(0);}catch(const Cancelled &){return true;}return false;});
            const bool observed=ready.wait_for(std::chrono::seconds(2))==std::future_status::ready;
            stopped=true;window_cancel.cancel();if(!observed){held.reset();held2.reset();}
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
            // A full residency lease spans metadata-style opens and repeated
            // concurrent reads. Distinct selected blocks each cross the network once.
            std::filesystem::remove_all(cache);std::filesystem::create_directory(cache);
            cancel_reservation.reset();
            ShuffleReadBudget resident_budget(15,2,2);
            auto resident=resident_budget.reserve_task_staging(15,5,15,[]{});
            auto resident_hold=std::move(resident.hold);
            const auto before=RpcClient(source.endpoint()).stats().files_sent;
            {
                ShuffleReadWindow complete(requests,resident_budget,resident.bytes,[]{});
                for(uint32_t id=0;id<3;++id)complete.wait(id);
                const auto read=[&](uint32_t id,const char *expected){
                    for(unsigned n=0;n<16;++n){char value[5];complete.read(id,value,5,0);
                        require(std::string(value,5)==expected,"resident concurrent scan changed bytes");}
                };
                auto one=std::async(std::launch::async,[&]{read(0,"abcde");});
                auto two=std::async(std::launch::async,[&]{read(1,"uvwxy");});one.get();two.get();read(2,"12345");
                complete.finish();
                require(complete.resident_bytes()==15 && RpcClient(source.endpoint()).stats().files_sent==before+3,
                    "complete residency redownloaded a selected block after metadata or scan reads");
            }
            // Reuse the production cleanup helper with the enlarged lease.
            const auto retained_cache=directory/"resident-retained";
            std::filesystem::rename(cache,retained_cache);
            std::filesystem::create_symlink(cache.filename(),cache);
            require(!remove_staged_files(cache/"inputs",resident_hold) && resident_hold,
                "failed complete-residency cleanup released staging quota");
            std::filesystem::remove(cache);std::filesystem::rename(retained_cache,cache);
            require(remove_staged_files(cache,resident_hold) && !resident_hold && !std::filesystem::exists(cache),
                "complete-residency cleanup did not delete payloads and release its full lease");
            auto all=resident_budget.reserve_staging(15,[]{});all.reset();
            // Cancel the complete-residency background loader while it waits
            // for an owner permit, then drain it before deleting private files.
            auto enlarged=resident_budget.reserve_task_staging(15,5,15,[]{});
            std::filesystem::create_directories(cache);
            auto owner_one=resident_budget.reserve_read(source.endpoint(),[]{});
            auto owner_two=resident_budget.reserve_read(source.endpoint(),[]{});
            CancellationSource resident_cancel;
            std::atomic<bool> cancel_full{false},loader_seen{false};
            std::promise<void> loader_entered;auto loader_ready=loader_entered.get_future();
            std::shared_ptr<ShuffleReadWindow> downloading;
            std::atomic<unsigned> loader_checks{0};
            downloading=std::make_shared<ShuffleReadWindow>(requests,resident_budget,enlarged.bytes,CancellationContext([&]{
                if(++loader_checks==1 && !loader_seen.exchange(true))loader_entered.set_value();
                if(cancel_full)throw Cancelled();
            }).with(resident_cancel.token()));
            const bool loading=loader_ready.wait_for(std::chrono::seconds(2))==std::future_status::ready;
            cancel_full=true;resident_cancel.cancel();
            bool cancelled_full=false;try {downloading->finish();}catch(const Cancelled &){cancelled_full=true;}
            downloading.reset();owner_one.reset();owner_two.reset();
            require(loading && cancelled_full,"complete-residency loader did not drain on cancellation");
            require(remove_staged_files(cache,enlarged.hold) && !enlarged.hold,
                "cancelled complete residency retained private inputs or staging quota");
            auto recovered=resident_budget.reserve_staging(15,[]{});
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
        marks.remember("expiry-boundary",start);
        require(marks.contains("expiry-boundary",start+lifetime-Clock::duration{1}),
            "cancellation mark expired before its deadline");
        require(!marks.contains("expiry-boundary",start+lifetime),
            "contains retained a cancellation mark at its deadline");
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
        catch(const std::runtime_error &error){failed=std::string(error.what())=="delete failure";}
        require(failed && lock.owns_lock(),"cleanup exception lost Worker state locking");
    }
    {
        ShuffleReadBudget owners(100, 4, 1);
        const Endpoint a{"127.0.0.1",2}; const Endpoint b{"127.0.0.1",1};
        auto first = owners.reserve_read(a,[]{});
        CancellationSource owner_cancel;
        std::atomic<bool> stop{false}; std::atomic<unsigned> checks{0}; std::promise<void> waiting;
        auto ready = waiting.get_future();
        auto blocked = std::async(std::launch::async,[&] {
            return owners.reserve_read(a,CancellationContext([&] { if (++checks == 1) waiting.set_value(); if (stop.load()) throw Cancelled(); }).with(owner_cancel.token()));
        });
        struct StopWaiter {
            std::atomic<bool> &stop; std::shared_ptr<void> &first; CancellationSource &source;
            ~StopWaiter() {stop = true; source.cancel(); first.reset();}
        } stop_waiter{stop,first,owner_cancel};
        const bool observed = ready.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
        if (!observed) {stop = true; owner_cancel.cancel(); first.reset();}
        require(observed,"same-owner request did not wait");
        // A waiter for A must not consume the otherwise free Worker permits.
        const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto other = owners.reserve_read(b,[&] { if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("owner waiter held global quota"); });
        stop = true;owner_cancel.cancel();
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
        CancellationSource cleanup_cancel;
        std::atomic<bool> stop{false},signalled{false};std::promise<void> waiting;
        auto ready=waiting.get_future();
        auto successor=std::async(std::launch::async,[&] {
            return cleanup_budget.reserve_staging(100,CancellationContext([&] {
                if(!signalled.exchange(true))waiting.set_value();
                if(stop.load())throw Cancelled();
            }).with(cleanup_cancel.token()));
        });
        struct CancelWaiter {std::atomic<bool> &stop;CancellationSource &source;~CancelWaiter(){stop.store(true);source.cancel();}} cancel_waiter{stop,cleanup_cancel};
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
    try { budget.reserve_staging(101, []{}); } catch (const std::runtime_error &error) { oversized = std::string(error.what())=="task inputs exceed Worker Shuffle staging budget"; }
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
}


TEST_F(WorkerInputBudget, MultiFetchCost) {
    using namespace lemo;
    multi_fetch_contracts(directory / "multi-cost", false, true);
}


TEST_F(WorkerInputBudget, ShuffleBusy) {
    using namespace lemo;
    shuffle_busy_contracts(directory / "busy-contract", false);
}


TEST_F(WorkerInputBudget, ShuffleOutputCheck) {
    shuffle_output_check_contracts(directory / "qualification");
}

TEST_F(WorkerInputBudget, ShuffleIoRetry) {
    using namespace lemo;
    shuffle_busy_contracts(directory / "busy-contract", true);
}

TEST_F(WorkerInputBudget, TaskRuntime) {
    lemo::test::task_runtime_contracts();
}

TEST_F(WorkerInputBudget, ResourceConfiguration) {
    lemo::test::resource_configuration_contracts(directory / "resource-configuration","drain");
}

TEST_F(WorkerInputBudget, ResourceConfigurationStandalone) {
    lemo::test::resource_configuration_contracts(directory / "resource-configuration","standalone");
}

TEST_F(WorkerInputBudget, ResourceConfigurationRollback) {
    lemo::test::resource_configuration_contracts(directory / "resource-configuration","rollback");
}

TEST_F(WorkerInputBudget, ResourceConfigurationUnavailable) {
    lemo::test::resource_configuration_contracts(directory / "resource-configuration","unavailable");
}

TEST_F(WorkerInputBudget, ResourceConfigurationPersistence) {
    lemo::test::resource_configuration_contracts(directory / "resource-configuration","persistence");
}

TEST_F(WorkerInputBudget, ResourceConfigurationShutdown) {
    lemo::test::resource_configuration_contracts(directory / "resource-configuration","shutdown");
}

TEST_F(WorkerInputBudget, ResourceConfigurationCapacity) {
    lemo::test::resource_configuration_contracts(directory / "resource-configuration","capacity");
}

TEST_F(WorkerInputBudget, ResourceConfigurationRestart) {
    lemo::test::resource_configuration_contracts(directory / "resource-configuration","restart");
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    if (argc == 2) {
        const std::string mode = argv[1];
        if (mode == "--multi-fetch-cost-only") {
            testing::GTEST_FLAG(filter) = "WorkerInputBudget.MultiFetchCost";
        } else if (mode == "--busy-contract-only") {
            testing::GTEST_FLAG(filter) = "WorkerInputBudget.ShuffleBusy";
        } else if (mode == "--io-retry-contract-only") {
            testing::GTEST_FLAG(filter) = "WorkerInputBudget.ShuffleIoRetry";
        } else if (mode == "--task-runtime-only") {
            testing::GTEST_FLAG(filter) = "WorkerInputBudget.TaskRuntime";
        } else if (mode == "--resource-configuration-only") {
            testing::GTEST_FLAG(filter) = "WorkerInputBudget.ResourceConfiguration*";
        } else {
            return 1;
        }
    } else if (argc != 1) {
        return 1;
    } else if (testing::GTEST_FLAG(filter) == "*") {
        testing::GTEST_FLAG(filter) =
            "*-WorkerInputBudget.MultiFetchCost:WorkerInputBudget.ShuffleBusy:WorkerInputBudget.ShuffleIoRetry:"
            "WorkerInputBudget.TaskRuntime:WorkerInputBudget.ResourceConfiguration*";
    }
    return RUN_ALL_TESTS();
}
