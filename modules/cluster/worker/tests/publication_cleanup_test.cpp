#include "lemo/common/wire_namespace.hpp"
#include "gtest_runner.hpp"
#include "publication_cleanup_faults.hpp"
#include "lemo/protocol/worker_wire.hpp"

namespace lemo::worker_detail::publication_test {
Faults *faults=nullptr;
FaultScope::FaultScope(){faults=&value;}
FaultScope::~FaultScope(){faults=nullptr;}
void writer_finish() {
    if(faults && ++faults->finishes==faults->fail_finish)
        throw std::runtime_error("test second output finish failure");
}
}
namespace {
using namespace lemo;
using namespace lemo::test::worker_contracts;
using namespace lemo::worker_detail::publication_test;
namespace fs=std::filesystem;
using namespace std::chrono_literals;
template<class Predicate> void until(Predicate predicate,const char *message) {
    const auto deadline=std::chrono::steady_clock::now()+5s;
    while(!predicate()) {
        require(std::chrono::steady_clock::now()<deadline,message);
        std::this_thread::sleep_for(5ms);
    }
}
RemoteTask task_for(const std::string &query,const fs::path &input,bool multiple=false) {
    const TableDefinition source({input},{{1,"k",{},false}});
    auto fragment=test::fixed_task_fragment(test::scan_query_fixture("cleanup_input",source),{{"cleanup_input",source}});
    const auto port=fragment.sources.at(0).port;
    RemoteTask task;task.registration="test-registration";task.spec.identity={query,1,0,0};
    if(multiple) {
        NativeTaskRegion region;
        region.nodes={{1,fragment,{{port,0,port,{}}},true},
            {2,fragment,{{port,1,0,{}}}},{3,fragment,{{port,1,0,{}}}}};
        region.outputs={{0,2},{1,3}};
        fragment=make_native_region_base(std::move(region),fragment.sources)->fragment();
    }
    task.spec.native_fragment=fragment;
    task.spec.input_ports={{port,{0}}};
    task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    if(multiple)task.spec.output_ports.push_back({1,OutputLayout::Single,1,0,0});
    task.spec.inputs={{{},0,"file://"+input.string()}};task.files={RemoteFile{}};
    task.spec.output_directory="/network/output";
    return task;
}
std::string object(const RemoteTask &task,uint32_t port=0) {
    return remote_task_key(task.spec.identity)+output_suffix(port,0);
}
RemoteStatus finished(NetworkClient &client,const WorkerServer &worker,const RemoteTask &task) {
    RemoteStatus status;
    until([&] {status=client.status(worker.incarnation(),task.spec.identity);
        return terminal_task_status(status.state) && !client.capacity(worker.incarnation()).running;
    },"execution thread did not exit");
    return status;
}
void closed(NetworkClient &client,const WorkerServer &worker,const std::string &query) {
    until([&]{return client.close_query(worker.incarnation(),query);},"query cleanup did not finish");
}
void absent(const WorkerServer &worker,const std::string &key) {
    auto stub=wire::Transport::NewStub(grpc::CreateChannel(worker.endpoint().str(),grpc::InsecureChannelCredentials()));
    grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+1s);
    wire::ArtifactRequest request;request.set_key(key);request.set_expected_bytes(0);
    auto reader=stub->Download(&context,request);wire::ArtifactChunk chunk;
    require(!reader->Read(&chunk),"unpublished output transferred bytes");
    require(reader->Finish().error_code()==grpc::StatusCode::NOT_FOUND,
        "artifact was present or transport failed for an unrelated reason");
}
void run_case(const fs::path &base,const fs::path &input,const std::string &mode,bool consolidated=false) {
    require(setenv("LEMO_WORKER_SHUFFLE_STORAGE_MODE",consolidated?"consolidated":"direct",1)==0,
        "cannot configure Shuffle layout");
    FaultScope scope;auto &fault=scope.value;
    auto task=task_for(mode,input,mode=="baseline" || mode=="finish-failure" || mode=="batch-conflict");
    const bool reregister = mode == "broadcast-registration";
    if (reregister) task.spec.identity.stage_id = 2;
    if(consolidated)task.spec.output_ports.front()={0,OutputLayout::Hash,2,0,1};
    fault.key=remote_task_key(task.spec.identity);
    fault.candidate.enabled=mode=="baseline" || mode=="cancel" || mode=="batch-conflict" || reregister;
    fault.inputs.enabled=mode!="baseline" && !reregister;
    fault.maintenance.enabled=mode=="cleanup" || mode=="input-retry" || mode=="cancel";
    fault.fail_inputs=mode=="cleanup" || mode=="input-retry";fault.fail_removal=fault.fail_inputs.load();
    if(mode=="finish-failure")fault.fail_finish=2;
    const auto root=base/mode;
    NetworkServer producer({"127.0.0.1",0},"127.0.0.1",base/(mode+"-producer"));
    producer.publish("selected",input);producer.start();
    // The unwind gate must intercept real private input cleanup. The
    // direct-read baseline must reach publication with no staging at all.
    if(fault.inputs.enabled || reregister) {
        const auto proof=fingerprint_local_file(input);
        task.spec.inputs={{"/network/input.parquet",proof.bytes}};
        task.files={{producer.endpoint(),"selected",proof.bytes,{},{},InputOrigin::ExchangeOutput}};
        task.input_sha256={{0,proof.sha256}};
    }
    if (reregister) {
        task.broadcast_inputs = task.input_sha256;
        BroadcastObject broadcast;
        broadcast.id = std::string(64, 'a');
        broadcast.port = task.spec.input_ports.front().port;
        broadcast.schema = task.spec.native_fragment->sources.at(0).schema;
        broadcast.blocks = {{0, {mode, 1, 0, 0}, producer.incarnation(), 0, 0}};
        broadcast.version = broadcast_version(task, broadcast);
        task.broadcasts = {broadcast};
    }
    std::atomic<unsigned> notifications{0};
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root);
    worker.set_cluster_registration("test-registration");
    worker.set_task_status_callback([&](const TaskStatusUpdate &){++notifications;});worker.start();
    ReleaseGate release{fault}; // Always unblock before Worker joins its threads.
    NetworkClient client(worker.endpoint(),1000);
    const auto folder=root/ "tmp" / ("session-" +worker.incarnation())/"tasks"/fault.key;
    client.submit(worker.incarnation(),task);
    if(fault.candidate.enabled) {
        fault.candidate.wait();
        require(fs::is_regular_file(folder/"output"/"manifest.txt"),"gate did not follow candidate rename");
        if(consolidated)require(fs::is_regular_file(folder/"output"/"port-0.data"),
            "candidate did not materialize the multi-bucket container");
        const auto status=client.status(worker.incarnation(),task.spec.identity);
        require(status.state=="running" && !status.result && client.capacity(worker.incarnation()).running==1,
            "candidate was exposed before publication");
        absent(worker,object(task));
        if (reregister) {
            const auto cache = root / "tmp" / ("session-" + worker.incarnation()) / "broadcast";
            require(!fs::is_empty(cache), "broadcast candidate has no disk cache");
            until([&] { return producer.erase_artifacts("selected"); }, "broadcast producer did not drain");
            worker.set_cluster_registration("replacement-registration");
            const auto inventory = worker.inventory_value();
            require(!inventory.registration_ready && inventory.retiring_attempts == 1 &&
                client.capacity(worker.incarnation()).running == 1 && !fs::is_empty(cache),
                "re-registration lost a live broadcast reader or reported ready too early");
            fault.candidate.release();
            until([&] { return worker.inventory_value().registration_ready; }, "broadcast retirement did not drain");
            require(!fault.candidate.timed_out && !fs::exists(folder) && fs::is_empty(cache),
                "registration retained broadcast files or the old attempt");
            absent(worker, object(task));
            task.registration = "replacement-registration";
            ++task.spec.identity.attempt_id;
            client.submit(worker.incarnation(), task);
            const auto retry = finished(client, worker, task);
            require(retry.state == "fetch_failed" && retry.failed_input() == 0 && !retry.result,
                "new registration reused stale broadcast data or lost the missing input identity");
            closed(client, worker, mode);
            return;
        }
        if(mode=="baseline") {
            require(fault.staging.expired() && !fs::exists(folder/"inputs"),
                "direct read acquired a private staging lease or directory");
        } else if(mode=="cancel") {
            require(!client.close_query(worker.incarnation(),mode),"close acknowledged active candidate execution");
            require(fs::exists(folder/"output"),"close deleted active candidate output");
        } else worker.publish(object(task,1),input); // Conflict in the second key of one atomic batch.
        fault.candidate.release();
    }
    if(mode=="finish-failure" || mode=="cancel" || mode=="batch-conflict") {
        fault.inputs.wait(); // Before the catch/exit and any maintenance revocation.
        absent(worker,object(task));
        require(client.capacity(worker.incarnation()).running==1,"failure released execution before unwind");
        if(mode=="batch-conflict") {
            const auto proof=fingerprint_local_file(input);std::string original;
            RpcClient(worker.endpoint(),1000).read_artifact(object(task,1),proof.bytes,
                [&](const char *bytes,size_t count){original.append(bytes,count);});
            require(fingerprint_bytes(original).sha256==proof.sha256,"failed batch changed the preexisting artifact");
        }
        if(mode=="finish-failure")require(fault.successful_finishes==1,"first output did not finish before second failed");
        fault.inputs.release();
    }
    if(mode=="cleanup" || mode=="unwind" || mode=="input-retry") {
        fault.inputs.wait();
        const auto status=client.status(worker.incarnation(),task.spec.identity);
        require(status.state=="succeeded" && status.result && status.executions==1 &&
            client.capacity(worker.incarnation()).running==1,"success bypassed the execution unwind boundary");
        client.submit(worker.incarnation(),task);
        require(client.status(worker.incarnation(),task.spec.identity).executions==1,"replay executed twice");
        auto next=task_for("later",input);
        bool busy=false;
        try {client.submit(worker.incarnation(),next);}catch(const WorkerBusy &){busy=true;}
        require(busy,"success admitted work before execution exit");
        const auto before=notifications.load();
        const auto notices=worker.task_status_updates("test-registration");
        require(notices.size()==1 && notices.front().state=="running","terminal notice preceded execution exit");
        if(mode=="unwind") {
            fault.inputs.release();
            require(finished(client,worker,task).state=="succeeded" && notifications.load()>before,
                "execution exit did not notify successful completion");
            const auto updates=worker.task_status_updates("test-registration");
            require(updates.size()==1 && updates.front().state=="succeeded" &&
                updates.front().sequence>notices.front().sequence,"terminal notice did not advance observation order");
            client.submit(worker.incarnation(),next);
            require(finished(client,worker,next).state=="succeeded","unwind did not wake admission");
            closed(client,worker,mode);closed(client,worker,"later");
            require(!fault.inputs.timed_out,"execution unwind gate timed out");
            std::cout<<"PASS publication cleanup "<<mode<<'\n';return;
        }
        if(mode=="cleanup")require(!client.close_query(worker.incarnation(),mode),"close acknowledged active successful execution");
        require(client.status(worker.incarnation(),task.spec.identity).state=="succeeded","close rewrote published success");
        fault.inputs.release();fault.maintenance.wait();
        require(!client.capacity(worker.incarnation()).running &&
            (mode=="cleanup"?notifications.load()==before:notifications.load()>before),
            "execution exit retained capacity or violated notification fencing");
        require(!fault.staging.expired(),"failed input deletion released its staging reservation");
        require(fs::exists(folder/"inputs") && (mode!="cleanup" || !client.close_query(worker.incarnation(),mode)),
            "slow deletion lost files or acknowledged cleanup");
        if(mode=="cleanup")absent(worker,object(task));
        else {
            std::string bytes;
            const auto output=status.result->outputs.at(0);
            RpcClient(worker.endpoint(),1000).read_artifact(object(task),output.bytes,
                [&](const char *data,size_t count){bytes.append(data,count);});
            require(bytes.size()==output.bytes,"failed input cleanup revoked successful output");
        }
        client.submit(worker.incarnation(),next);
        require(finished(client,worker,next).state=="succeeded","slow cleanup blocked another query execution");
        fault.maintenance.release();
        until([&]{return fault.removals.load()>=2;},"failed deletion was not retried");
        require(fs::exists(folder) && !fault.staging.expired() && (mode!="cleanup" || !client.close_query(worker.incarnation(),mode)),
            "deletion failure forgot files, quota or close responsibility");
        fault.fail_removal=false;
        if(mode=="input-retry") {
            until([&]{return fault.staging.expired() && !fs::exists(folder/"inputs");},"input retry did not reclaim quota");
            require(fs::exists(folder/"output"),"input retry deleted successful output");
            client.submit(worker.incarnation(),task);
            require(client.status(worker.incarnation(),task.spec.identity).executions==1,"cleanup discarded replay receipt");
        }
        closed(client,worker,mode);
        require(!fs::exists(folder) && fault.staging.expired(),"cleanup retry failed to reclaim directory/quota");
        closed(client,worker,"later");
    } else {
        if(mode=="cancel")fault.maintenance.wait(); // Keep the closed receipt until its terminal state is observed.
        const auto status=finished(client,worker,task);
        if(mode=="baseline") {
            require(status.state=="succeeded" && status.result && status.result->outputs.size()==2 && fault.finishes==2,
                "two-port baseline failed");
            for(uint32_t port=0;port<2;++port) {
                const auto &output=status.result->outputs.at(port);
                std::string data;
                RpcClient(worker.endpoint(),1000).read_artifact(object(task,port),output.bytes,
                    [&](const char *bytes,size_t count){data.append(bytes,count);});
                require(data.size()==output.bytes && output.rows==1,"baseline output incomplete");
                const auto downloaded=base/("download-"+std::to_string(port)+".parquet");
                {std::ofstream file(downloaded,std::ios::binary);file.write(data.data(),data.size());}
                DuckDBExecutor check((base/("check-"+std::to_string(port))).string());
                const auto actual="read_parquet("+sql_string(downloaded.string())+")";
                require(check.query("SELECT k FROM "+actual).rows==1 &&
                    check.query("SELECT k FROM "+actual+" WHERE k IS DISTINCT FROM 42").rows==0,
                    "baseline output changed its complete row bag");
            }
        } else {
            require(status.state==(mode=="cancel"?"cancelled":"failed") && !status.result,
                "publication failure/cancellation returned success or partial result");
            if(mode=="finish-failure")require(fault.finishes==2 && status.detail().find("test second output finish failure")!=std::string::npos,
                "test did not fail after the first output finished");
            absent(worker,object(task));
            if(consolidated)absent(worker,fault.key+output_suffix(0,1));
        }
        if(mode=="cancel")fault.maintenance.release();
        closed(client,worker,mode);
        require(!fs::exists(folder),"terminal query retained its candidate directory");
    }
    require(!fault.candidate.timed_out && !fault.inputs.timed_out && !fault.maintenance.timed_out,"fault gate timed out");
    std::cout<<"PASS publication cleanup "<<mode<<'\n';
}

class WorkerPublicationCleanup : public ::testing::Test {
protected:
    enum class Fault { None, WrongDigest, ZeroLength, CancelHolder };
    enum class Peer { None, Shared, Ordinary };
    void shared_remote(const std::string &query, unsigned memory_blocks, Fault fault = Fault::None,
                       Peer competing = Peer::None) {
        const bool compete = competing != Peer::None;
        // A fixed map selection over the real metadata RPC. Distinct payloads
        // make an omitted or duplicated map visible in the output bag.
        struct Tracker final : wire::Cluster::CallbackService {
            std::vector<ShuffleBlockMetadata> blocks;
            grpc::ServerUnaryReactor *ShuffleMetadata(grpc::CallbackServerContext *context,
                const wire::ShuffleMetadataRequest *, wire::ShuffleMetadataPage *response) override {
                response->set_snapshot(blocks.front().identity.snapshot);
                response->set_total(blocks.size());
                for (const auto &block : blocks) *response->add_blocks() = protobuf::to_wire(block);
                auto *reactor = context->DefaultReactor();
                reactor->Finish(grpc::Status::OK);
                return reactor;
            }
        } tracker;
        const auto second = root / (query + "-second.parquet");
        DuckDBExecutor check((root / (query + "-spill")).string());
        check.query("COPY (SELECT i::BIGINT k FROM range(100) t(i)) TO " + sql_string(second.string()) + " (FORMAT PARQUET)");
        const auto first_proof = fingerprint_local_file(input);
        const auto second_proof = fingerprint_local_file(second);
        const auto total = first_proof.bytes + second_proof.bytes;
        // The mixed case admits either block alone. In the competing case
        // the first reservation must fill the entire Worker allowance.
        ASSERT_NE(first_proof.bytes, second_proof.bytes);
        const auto budget = compete ? first_proof.bytes : memory_blocks == 2 ? total :
                            memory_blocks * std::max(first_proof.bytes, second_proof.bytes);
        const auto directory = root / query;
        const auto snapshot = std::string(64, 'b');
        NetworkServer producer({"127.0.0.1", 0}, "127.0.0.1", root / (query + "-source"));
        producer.add_service(&tracker);
        producer.start();
        for (uint32_t map = 0; map < 2; ++map) {
            const auto key = "selected-" + std::to_string(map);
            producer.publish(key, map ? second : input);
            const auto &proof = map ? second_proof : first_proof;
            tracker.blocks.push_back({{{query, 0, map, 0}, producer.incarnation(), 0, 0, snapshot},
                {producer.endpoint(), key, map && fault == Fault::ZeroLength ? 0 : proof.bytes, {}, {}, InputOrigin::ExchangeOutput},
                map && fault == Fault::WrongDigest ? std::string(64, '0') : proof.sha256});
        }
        auto task = task_for(query, input);
        task.spec.inputs = {{{}, 0, {}, true}};
        task.shuffle_reads = {{0, producer.endpoint(), snapshot, 0, 0, 1, 0, 2, 0, 1}};
        FaultScope scope;
        scope.value.key = remote_task_key(task.spec.identity);
        auto peer = task;
        peer.spec.identity.task_id = 1;
        if (competing == Peer::Ordinary) {
            peer.shuffle_reads.clear();
            peer.spec.inputs = {{"/network/input.parquet", first_proof.bytes}};
            peer.files = {{producer.endpoint(), "selected-0", first_proof.bytes, {}, {}, InputOrigin::ExchangeOutput}};
            peer.input_sha256 = {{0, first_proof.sha256}};
        }
        auto next = task;
        next.spec.identity.task_id = 2;
        struct RestoreBudget {
            ~RestoreBudget() {
                setenv("LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES", "0", 1);
                setenv("LEMO_WORKER_SLOTS", "1", 1);
            }
        } restore;
        if (compete) {
            ASSERT_EQ(memory_blocks, 1u);
            ASSERT_EQ(setenv("LEMO_WORKER_SLOTS", "2", 1), 0);
            scope.value.peer_key = remote_task_key(peer.spec.identity);
            scope.value.retry_key = remote_task_key(next.spec.identity);
            scope.value.reserved.enabled = true;
        }
        ASSERT_EQ(setenv("LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES",
                         std::to_string(budget).c_str(), 1), 0);
        WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", directory);
        worker.set_cluster_registration(task.registration);
        worker.start();
        ReleaseGate release{scope.value};
        NetworkClient client(worker.endpoint(), 1000);
        auto verify_bag = [&](const RemoteTask &current, const RemoteStatus &result) {
            ASSERT_EQ(result.state, "succeeded") << result.detail();
            ASSERT_TRUE(result.result);
            ASSERT_EQ(result.result->outputs.size(), 1u);
            const auto output = root / (remote_task_key(current.spec.identity) + ".parquet");
            client.download(object(current), result.result->outputs.front().bytes, output);
            const auto actual = "SELECT k FROM read_parquet(" + sql_string(output.string()) + ")";
            const std::string expected = current.shuffle_reads.empty() ? "(SELECT 42::BIGINT k)" :
                                          "(SELECT 42::BIGINT k UNION ALL SELECT i FROM range(100) t(i))";
            EXPECT_EQ(check.query("(" + actual + " EXCEPT ALL " + expected + ") UNION ALL (" +
                                  expected + " EXCEPT ALL " + actual + ")").rows, 0u);
        };
        client.submit(worker.incarnation(), task);
        if (compete) {
            scope.value.reserved.wait();
            EXPECT_EQ(scope.value.held_memory.load(), first_proof.bytes);
            client.submit(worker.incarnation(), peer);
            RemoteStatus other;
            until([&] {
                other = client.status(worker.incarnation(), peer.spec.identity);
                return terminal_task_status(other.state) && client.capacity(worker.incarnation()).running == 1;
            }, "second Task could not finish while the first held memory");
            EXPECT_EQ(scope.value.peer_staging.load(), competing == Peer::Ordinary ? first_proof.bytes : total);
            EXPECT_EQ(scope.value.peer_memory.load(), first_proof.bytes);
            EXPECT_EQ(scope.value.current_memory(), first_proof.bytes);
            if (fault == Fault::WrongDigest) {
                EXPECT_EQ(other.state, "fetch_failed");
                EXPECT_FALSE(other.result);
                absent(worker, object(peer));
            } else {
                verify_bag(peer, other);
            }
            if (fault == Fault::CancelHolder)
                ASSERT_TRUE(client.cancel(worker.incarnation(), task.spec.identity));
            scope.value.reserved.release();
        }
        const auto status = finished(client, worker, task);
        const auto expected_staging = memory_blocks == 1 ? second_proof.bytes : total - budget;
        EXPECT_EQ(scope.value.staging_bytes.load(), expected_staging);
        EXPECT_TRUE(scope.value.staging.expired());
        if (fault == Fault::CancelHolder) {
            ASSERT_EQ(status.state, "cancelled") << status.detail();
            EXPECT_FALSE(status.result);
            absent(worker, object(task));
        } else if (fault == Fault::ZeroLength) {
            ASSERT_EQ(status.state, "failed") << status.detail();
            EXPECT_NE(status.detail().find("Shuffle block exceeds disk window capacity"), std::string::npos);
            EXPECT_FALSE(status.failed_input());
            EXPECT_FALSE(status.result);
            absent(worker, object(task));
        } else if (fault == Fault::WrongDigest) {
            ASSERT_EQ(status.state, "fetch_failed") << status.detail();
            EXPECT_FALSE(status.result);
            ASSERT_EQ(status.failed_input(), 0u);
            ASSERT_TRUE(status.failure->shuffle);
            const auto &failed = *status.failure->shuffle;
            EXPECT_EQ(failed.producer.task_id, 1u);
            EXPECT_EQ(failed.snapshot, snapshot);
            EXPECT_EQ(failed.incarnation, producer.incarnation());
            absent(worker, object(task));
        } else {
            verify_bag(task, status);
        }
        if (compete) {
            EXPECT_FALSE(scope.value.reserved.timed_out);
            EXPECT_EQ(scope.value.current_memory(), 0u);
            if (fault != Fault::WrongDigest) {
                client.submit(worker.incarnation(), next);
                verify_bag(next, finished(client, worker, next));
                EXPECT_EQ(scope.value.retry_staging.load(), second_proof.bytes);
                EXPECT_EQ(scope.value.current_memory(), 0u);
            }
        }
        closed(client, worker, query);
        EXPECT_FALSE(fs::exists(directory / "tmp" / ("session-" + worker.incarnation()) / "tasks" / scope.value.key));
    }
    inline static const fs::path root = fs::temp_directory_path() / ("lemo-publication-cleanup-" + std::to_string(getpid()));
    inline static const fs::path input = root / "source.parquet";
    static void SetUpTestSuite() {
        setenv("LEMO_WORKER_SLOTS","1",1);setenv("LEMO_WORKER_ENGINE_THREADS","1",1);
        setenv("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES","0",1);
        setenv("LEMO_WORKER_SHUFFLE_INPUT_MEMORY_BYTES","0",1);
        require(setenv("LEMO_WORKER_BROADCAST_CACHE_BYTES", "2097152", 1) == 0,
                "cannot configure broadcast cache for the registration test");
        fs::create_directories(root / "consolidated");
        DuckDBExecutor executor((root/"spill").string());
        executor.query("COPY (SELECT 42::BIGINT k) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
    }
    static void TearDownTestSuite() {
        if (!::testing::UnitTest::GetInstance()->Failed()) fs::remove_all(root);
    }
};
TEST_F(WorkerPublicationCleanup, SharedRemoteFitsMemory) { shared_remote("shared-memory", 2); }
TEST_F(WorkerPublicationCleanup, SharedRemoteMixedMedia) { shared_remote("shared-mixed", 1); }
TEST_F(WorkerPublicationCleanup, CompetingRemoteReadersFallBackAndReuseMemory) {
    shared_remote("shared-compete", 1, Fault::None, Peer::Shared);
}
TEST_F(WorkerPublicationCleanup, OrdinaryReaderStagesWhileSharedTaskOwnsMemory) {
    shared_remote("ordinary-compete", 1, Fault::None, Peer::Ordinary);
}
TEST_F(WorkerPublicationCleanup, CancelledRemoteReaderReturnsMemoryToNextTask) {
    shared_remote("shared-cancel", 1, Fault::CancelHolder, Peer::Shared);
}
TEST_F(WorkerPublicationCleanup, FailedCompetingRemoteReadersReturnMemory) {
    shared_remote("shared-bad", 1, Fault::WrongDigest, Peer::Shared);
}
TEST_F(WorkerPublicationCleanup, SharedRemoteMemoryDisabled) { shared_remote("shared-disk", 0); }
TEST_F(WorkerPublicationCleanup, SharedRemoteCorruptSecondMap) { shared_remote("shared-corrupt", 2, Fault::WrongDigest); }
TEST_F(WorkerPublicationCleanup, SharedRemoteRejectsZeroLength) { shared_remote("shared-zero", 2, Fault::ZeroLength); }
TEST_F(WorkerPublicationCleanup, PublishesCompleteBatch) { run_case(root, input, "baseline"); }
TEST_F(WorkerPublicationCleanup, UnwindsInputs) { run_case(root, input, "unwind"); }
TEST_F(WorkerPublicationCleanup, RejectsFailedFinish) { run_case(root, input, "finish-failure"); }
TEST_F(WorkerPublicationCleanup, CancelsCandidate) { run_case(root, input, "cancel"); }
TEST_F(WorkerPublicationCleanup, RejectsBatchConflict) { run_case(root, input, "batch-conflict"); }
TEST_F(WorkerPublicationCleanup, RetriesInputCleanup) { run_case(root, input, "input-retry"); }
TEST_F(WorkerPublicationCleanup, RetriesTaskCleanup) { run_case(root, input, "cleanup"); }
TEST_F(WorkerPublicationCleanup, RetiresBroadcastDuringRegistration) { run_case(root, input, "broadcast-registration"); }
TEST_F(WorkerPublicationCleanup, ConsolidatedFailedFinish) { run_case(root / "consolidated", input, "finish-failure", true); }
TEST_F(WorkerPublicationCleanup, ConsolidatedCancel) { run_case(root / "consolidated", input, "cancel", true); }
TEST_F(WorkerPublicationCleanup, ConsolidatedBatchConflict) { run_case(root / "consolidated", input, "batch-conflict", true); }
}
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
