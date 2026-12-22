#include "lemo/common/wire_namespace.hpp"
#include "log_capture.hpp"
#include "gtest_runner.hpp"
#include <cstdlib>
#include <optional>
#include "lemo/common/query_trace.h"
#include "lemo/worker/shuffle_io.hpp"
#include "../src/shuffle_inputs.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/common/fingerprint.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <fstream>
#include <future>
#include <iostream>
#include <thread>
using namespace lemo;
namespace fs=std::filesystem;
using namespace std::chrono_literals;
namespace {
void check(bool value,const std::string &message){if(!value)throw std::runtime_error(message);}
template<class F> void await(F predicate) {
    const auto until=std::chrono::steady_clock::now()+5s;
    while(!predicate()){check(std::chrono::steady_clock::now()<until,"batch gate expired");std::this_thread::sleep_for(1ms);}
}
const std::string payload="verified-small-block";
class Peer final:public wire::Transport::Service {
public:
    enum Mode {Good,Partial,Missing,Corrupt,Stall,Deadline,Exhausted,Malformed,Old,Busy};
    explicit Peer(Mode value, const std::array<std::string,2> *blocks=nullptr,
                  const char *only_key=nullptr):mode(value),blocks_(blocks),only_key_(only_key) {
        grpc::ServerBuilder builder;int port=0;
        builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);builder.RegisterService(this);
        server=builder.BuildAndStart();check(bool(server),"batch peer start");address={"127.0.0.1",static_cast<uint16_t>(port)};
    }
    ~Peer(){server->Shutdown();server->Wait();}
    Endpoint address;Mode mode;std::atomic<unsigned> batches{0},singles{0},cancelled{0};
    grpc::Status Download(grpc::ServerContext *,const wire::ArtifactRequest *request,grpc::ServerWriter<wire::ArtifactChunk> *writer) override {
        if (blocks_) {
            ++singles;
            wire::ArtifactChunk chunk;
            return send(*request,chunk,writer) ? grpc::Status::OK : grpc::Status::CANCELLED;
        }
        ++singles;wire::ArtifactChunk chunk;chunk.set_data(payload);writer->Write(chunk);return grpc::Status::OK;
    }
    grpc::Status DownloadBatch(grpc::ServerContext *context,const wire::ArtifactBatchRequest *request,
        grpc::ServerWriter<wire::ArtifactBatchChunk> *writer) override {
        ++batches;if(mode==Old)return {grpc::StatusCode::UNIMPLEMENTED,"old peer"};
        for(int i=0;i<request->artifacts_size();++i) {
            if(i==1 && mode==Partial)return {grpc::StatusCode::UNAVAILABLE,"lost tail"};
            if(i==1 && mode==Busy)return {grpc::StatusCode::RESOURCE_EXHAUSTED,"busy tail"};
            if(i==1 && (mode==Stall || mode==Deadline)) {
                while(!context->IsCancelled())std::this_thread::sleep_for(1ms);
                ++cancelled;return grpc::Status::CANCELLED;
            }
            wire::ArtifactBatchChunk chunk;chunk.set_slot(mode==Malformed?7:i);
            if(i==0 && (mode==Missing || mode==Exhausted)) {
                chunk.set_end(true);chunk.set_status_code(static_cast<int>(grpc::StatusCode::NOT_FOUND));chunk.set_error("missing");
                if(!writer->Write(chunk))return grpc::Status::CANCELLED;continue;
            }
            if (blocks_) {
                if (!send(request->artifacts(i),chunk,writer)) return grpc::Status::CANCELLED;
            } else {
                chunk.set_data(i==1 && mode==Corrupt?std::string(payload.size(),'!'):payload);
                if(!writer->Write(chunk))return grpc::Status::CANCELLED;
            }
            chunk.clear_data();chunk.set_end(true);if(!writer->Write(chunk))return grpc::Status::CANCELLED;
        }
        return grpc::Status::OK;
    }
private:
    template<class Chunk>
    bool send(const wire::ArtifactRequest &request, Chunk &chunk, grpc::ServerWriter<Chunk> *writer) {
        if (request.key() != "first" && request.key() != "second") return false;
        if (only_key_ && request.key() != only_key_) return false;
        const auto &data = blocks_->at(request.key() == "first" ? 0 : 1);
        if (data.size() != request.expected_bytes()) return false;
        for (size_t offset = 0; offset < data.size(); offset += 65536) {
            chunk.set_data(data.data() + offset, std::min<size_t>(65536, data.size() - offset));
            if (!writer->Write(chunk)) return false;
        }
        return true;
    }
    const std::array<std::string,2> *blocks_;
    const char *only_key_;
    std::unique_ptr<grpc::Server> server;
};

void check_permit_return(ShuffleReadBudget &budget, const Endpoint &owner) {
    CancellationSource stop;
    auto reuse = std::async(std::launch::async, [&] {
        const auto context = CancellationContext{}.with(stop.token());
        std::vector<std::shared_ptr<void>> holds;
        for (unsigned i = 0; i < 2; ++i) holds.push_back(budget.reserve_read(owner, context));
        for (unsigned i = 0; i < 2; ++i) holds.push_back(budget.reserve_read(context));
        return holds.size();
    });
    const auto ready = reuse.wait_for(2s) == std::future_status::ready;
    stop.cancel();
    check(ready && reuse.get() == 4, "batch retained an owner or global read permit");
}

class BatchPolicyGuard {
public:
    explicit BatchPolicyGuard(const char *value) {
        if (const auto *old = std::getenv(key)) previous_ = old;
        check(setenv(key, value, 1) == 0, "cannot set batch policy");
    }
    ~BatchPolicyGuard() {
        if (previous_) setenv(key, previous_->c_str(), 1);
        else unsetenv(key);
    }
private:
    static constexpr const char *key = "LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED";
    std::optional<std::string> previous_;
};

enum class Policy { Enabled, Disabled, CrossOwner, HoldOwner, HoldGlobal };
constexpr size_t half = 512 * 1024;
void check_boundary(const char *name, Policy policy, bool paired,
                    size_t first_bytes = 4096, size_t second_bytes = 8192) {
    BatchPolicyGuard guard(policy == Policy::Disabled ? "0" : "1");
    const bool cross_owner = policy == Policy::CrossOwner;
    const std::array<std::string,2> blocks{std::string(first_bytes,'a'), std::string(second_bytes,'b')};
    Peer first(Peer::Good, &blocks, cross_owner ? "first" : nullptr), second(Peer::Good, &blocks, "second");
    ShuffleReadBudget budget(2 * half);
    std::vector<std::shared_ptr<void>> held;
    if (policy == Policy::HoldOwner) held.push_back(budget.reserve_read(first.address, {}));
    if (policy == Policy::HoldGlobal) for (int i = 0; i < 3; ++i) held.push_back(budget.reserve_read({}));
    const auto capacity = first_bytes + second_bytes;
    worker_detail::ShuffleInputStore store(capacity, name);
    std::vector<ShuffleReadRequest> requests;
    for (uint32_t i = 0; i < 2; ++i) {
        const auto &owner = i && cross_owner ? second.address : first.address;
        requests.push_back({i, {owner, i ? "second" : "first", blocks[i].size()}, {},
            fingerprint_bytes(blocks[i]).sha256, store.allocate(blocks[i].size())});
        check(bool(requests.back().memory), "input buffer admission failed");
    }
    const auto peak = store.used();
    check(peak == capacity && !store.allocate(1), "input store exceeded its capacity");
    std::atomic<unsigned> completed[2]{{0},{0}};
    ShuffleReader{}.fetch_many(requests, budget, {}, [&](uint32_t input, bool ok) {
        check(ok && input < 2 && ++completed[input] == 1, "wrong batch completion");
    });
    for (size_t i = 0; i < 2; ++i) {
        check(completed[i] == 1 && blocks[i].compare(0, blocks[i].size(),
            requests[i].memory->memory.get(), blocks[i].size()) == 0, "batch changed a block");
    }
    check(first.batches == unsigned(paired) && !second.batches &&
        first.singles == (paired ? 0U : cross_owner ? 1U : 2U) &&
        second.singles == unsigned(cross_owner), std::string("unexpected RPCs: ") + name);
    requests.clear();
    held.clear();
    const auto stats = budget.execution_stats();
    check(!store.used() && !stats.batches && !stats.running && !stats.queued, "batch did not drain");
    check_permit_return(budget, first.address);
    if (cross_owner) check_permit_return(budget, second.address);
    std::cout << "BATCH_FETCH case=" << name << " batches=" << first.batches
              << " singles=" << first.singles + second.singles << " input_peak=" << peak
              << " input_after=" << store.used() << '\n';
}

TEST(ShuffleBatch, SameOwnerDisabled) { check_boundary("disabled", Policy::Disabled, false); }
TEST(ShuffleBatch, SameOwnerEnabled) { check_boundary("enabled", Policy::Enabled, true); }
TEST(ShuffleBatch, ExactByteLimit) { check_boundary("limit", Policy::Enabled, true, half, half); }
TEST(ShuffleBatch, OverByteLimit) { check_boundary("over", Policy::Enabled, false, half, half + 1); }
TEST(ShuffleBatch, CrossOwner) { check_boundary("cross", Policy::CrossOwner, false); }
TEST(ShuffleBatch, OneOwnerPermitLeft) { check_boundary("owner", Policy::HoldOwner, false); }
TEST(ShuffleBatch, OneGlobalPermitLeft) { check_boundary("global", Policy::HoldGlobal, false); }

void worker_cases(const fs::path &root) {
    for(const auto mode:{Peer::Good,Peer::Partial,Peer::Missing,Peer::Corrupt,Peer::Stall,Peer::Deadline,Peer::Exhausted,Peer::Malformed,Peer::Old,Peer::Busy}) {
        const auto directory=root/std::to_string(mode);fs::create_directories(directory);
        Peer peer(mode);const auto file=directory/"source";{std::ofstream out(file);out<<payload;}
        NetworkServer mirror({"127.0.0.1",0},"127.0.0.1",directory/"mirror");mirror.publish("backup",file);mirror.start();
        ShuffleReadBudget budget(1024*1024);CancellationSource stop;
        std::vector<ShuffleReadRequest> requests;
        for(uint32_t i=0;i<2;++i)requests.push_back({20+i,{peer.address,"block",payload.size(),mirror.endpoint(),"backup"},
            directory/("input-"+std::to_string(i)),fingerprint_bytes(payload).sha256});
        if(mode==Peer::Good){requests[1].memory=std::make_shared<worker_detail::ShuffleInputBlock>();requests[1].memory->bytes=payload.size();requests[1].memory->memory=std::shared_ptr<char[]>(new char[payload.size()]);}
        // The first file has only a length. The corrupt second file must still use its own digest and mirror.
        if (mode == Peer::Corrupt) {
            requests[0].expected_sha256.clear();
            requests[0].source.fallback_key.clear();
        }
        if(mode==Peer::Exhausted)requests[0].source.fallback_key="absent";
        if(mode==Peer::Stall || mode==Peer::Deadline || mode==Peer::Malformed)for(auto &request:requests)request.source.fallback_key.clear();
        std::atomic<unsigned> success{0},failure{0},failed_tail{0};std::atomic<bool> first{false};
        auto call=std::async(std::launch::async,[&] {
            ShuffleReader{}.fetch_many(requests,budget,CancellationContext{}.with(stop.token()),[&](uint32_t input,bool ok) {
                if(ok){++success;if(input==20)first=true;}else {++failure;if(input==21)++failed_tail;}
            });
        });
        struct Stop {CancellationSource &source;~Stop(){source.cancel();}} stopping{stop};
        if(mode==Peer::Stall){await([&]{return first.load();});check(call.wait_for(0ms)!=std::future_status::ready,"early completion lost tail");stop.cancel();}
        // The idle failure takes 3s to detect, then retries after the existing
        // 5s backoff. The overall test timeout and other drain bounds stay put.
        check(call.wait_for(mode==Peer::Deadline?12s:6s)==std::future_status::ready,
            "batch did not finish/drain: mode="+std::to_string(mode));
        bool rejected=false;
        try{call.get();}catch(const Cancelled &){rejected=mode==Peer::Stall;}
        catch(const ShuffleFetchFailure &error){rejected=(mode==Peer::Deadline && error.input==21) || (mode==Peer::Exhausted && error.input==20);}
        catch(const std::runtime_error &){rejected=mode==Peer::Malformed;}
        if(mode==Peer::Stall || mode==Peer::Exhausted || mode==Peer::Malformed)check(rejected,"batch failure classification changed");
        else {
            check(success==2 && failure==0,"partial batch lost success or exposed a recovered primary failure");
            for(const auto &request:requests) {
                if(request.memory)check(std::string(request.memory->memory.get(),payload.size())==payload,"memory batch changed payload");
                else check(fingerprint_local_file(request.destination).sha256==fingerprint_bytes(payload).sha256,"batch changed payload");
            }
        }
        const bool recovered=mode==Peer::Partial || mode==Peer::Deadline || mode==Peer::Busy;
        check(peer.batches==1 && peer.singles==(mode==Peer::Old?2u:recovered?1u:0u),"batch bypassed grouping or repeated a completed block");
        const auto stats=budget.execution_stats();check(!stats.queued && !stats.running && !stats.batches,"batch retained admission state");
        check_permit_return(budget, peer.address);
        check(stats.busy_retries==(mode==Peer::Busy?1u:0u),"batch changed its structured Busy classification");
        for(const auto &entry:fs::directory_iterator(directory))check(entry.path().filename().string().find(".lemo-download-")!=0,"batch retained temporary file");
        if(mode==Peer::Stall || mode==Peer::Deadline){await([&]{return peer.cancelled==1;});
            check(mode==Peer::Deadline?(success==2 && failure==0):(success==1 && failure==1 && failed_tail==1),"cancelled batch repeated a completion");}
        mirror.stop();mirror.join();
    }
    setenv("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED","invalid",1);
    Peer peer(Peer::Good);ShuffleReadBudget serial(1024*1024);
    std::vector<ShuffleReadRequest> requests;
    for(uint32_t i=0;i<2;++i)requests.push_back({i,{peer.address,"block",payload.size()},root/("off-"+std::to_string(i)),fingerprint_bytes(payload).sha256});
    bool refused=false;
    try { ShuffleReader{}.fetch_many(requests,serial,{},{}); }
    catch(const std::invalid_argument &error) {
        refused=std::string(error.what()).find("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED")!=std::string::npos;
    }
    check(refused && !peer.batches && !peer.singles,"invalid batch fetch policy reached transport");
    setenv("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED","0",1);
    requests[0].expected_sha256.clear();
    test::WorkerLogCapture logs;
    const auto previous_trace = lemo_query_trace_exchange(1);
    ShuffleReader{}.fetch_many(requests,serial,{},{});unsetenv("LEMO_WORKER_SHUFFLE_BATCH_FETCH_ENABLED");
    lemo_query_trace_exchange(previous_trace);
    check(logs.text().find(R"("worker_shuffle_batch_fetch_enabled":0)")!=std::string::npos,
        "disabled fetch policy was not observable");
    check(!peer.batches && peer.singles==2,"disabled batch fetch changed conservative path");
    check(fingerprint_local_file(requests[0].destination).sha256==fingerprint_bytes(payload).sha256,
        "single download without an expected digest changed payload");
}
void callback_failure(const fs::path &root) {
    Peer peer(Peer::Good);ShuffleReadBudget budget(1024*1024);unsigned calls[2]={0,0};
    std::vector<ShuffleReadRequest> requests;
    for(uint32_t i=0;i<2;++i)requests.push_back({i,{peer.address,"block",payload.size()},root/("throw-"+std::to_string(i)),fingerprint_bytes(payload).sha256});
    bool rejected=false;
    try {ShuffleReader{}.fetch_many(requests,budget,{},[&](uint32_t input,bool ok) {
        check(++calls[input]==1,"batch callback repeated");if(input==0 && ok)throw std::runtime_error("batch callback failed");
    });} catch(const std::runtime_error &error){rejected=std::string(error.what())=="batch callback failed";}
    const auto stats=budget.execution_stats();
    check(rejected && calls[0]==1 && calls[1]==1 && peer.batches==1 && !stats.batches && !stats.running && !stats.queued,
        "batch callback failure lost its exception or did not drain");
    check_permit_return(budget, peer.address);
}
void production_transport(const fs::path &root) {
    const auto file=root/"payload";{std::ofstream out(file);out<<payload;}
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root/"server");server.publish("block",file);server.publish_buffer("memory",std::make_shared<MemoryManagedBuffer>(payload));server.start();
    std::vector<std::string> values(2);unsigned completed=0,failed=0;
    RpcClient client(server.endpoint(),3000);
    client.read_artifacts({{"missing",payload.size()},{"block",payload.size()}},
        [&](size_t i,const char *data,size_t size){values[i].append(data,size);},
        [&](size_t i,std::exception_ptr error){++completed;if(error){check(i==0,"wrong failed batch slot");++failed;}});
    check(completed==2 && failed==1 && values[1]==payload,"server failed whole request after missing block");
    check(client.stats().files_sent==1 && client.stats().bytes_sent==payload.size(),"batch changed logical artifact statistics");
    values.assign(2,{});completed=0;
    client.read_artifacts({{"memory",payload.size()},{"block",payload.size()}},
        [&](size_t i,const char *data,size_t size){values[i].append(data,size);},
        [&](size_t,std::exception_ptr error){check(!error,"buffer/file batch failed");++completed;});
    check(completed==2 && values[0]==payload && values[1]==payload,"buffer/file batch changed bytes");
    server.stop();server.join();
}

TEST(ShuffleBatch, FaultsAndTransport) {
    BatchPolicyGuard guard("1");
    const auto root = fs::temp_directory_path() / ("lemo-shuffle-batch-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        worker_cases(root);
        callback_failure(root);
        production_transport(root);
    } catch (...) {
        fs::remove_all(root);
        throw;
    }
    fs::remove_all(root);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
