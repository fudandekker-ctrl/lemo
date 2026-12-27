#include "lemo/common/wire_namespace.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/plan/query_wire.hpp"
#include "lemo/plan/source_binding.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <thread>
#include <unistd.h>

using namespace lemo;
namespace fs = std::filesystem;
namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class Predicate> void eventually(Predicate ready, const char *message) {
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!ready()) {
        require(std::chrono::steady_clock::now() < until, message);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
}
NativeQuery query() {
    NativeQuery result;
    result.native_root = 1;
    result.relational = LogicalPlan{};
    NativeQueryBlock block;
    block.output_schema = {{1, "v", {LogicalTypeId::BigInt}, false}};
    BoundExpression value{ExpressionKind::Integer, {LogicalTypeId::BigInt}, false};
    value.integer = 1;
    block.projections = {{"v", std::make_shared<const BoundExpression>(value)}};
    result.native_blocks.push_back(std::move(block));
    validate_native_query(result);
    return result;
}
struct Reply {
    grpc::Status status;
    std::string error, result;
};
struct Call {
    std::shared_ptr<grpc::ClientContext> context;
    std::future<Reply> reply;
};
class Harness {
public:
    std::mutex mutex;
    std::condition_variable changed;
    CancellationEvent resolver_wake;
    bool open = false;
    unsigned active = 0;
    std::map<std::string, unsigned> entered, cancelled;
    std::unique_ptr<ClusterQueryService> service;
    std::shared_ptr<grpc::Channel> channel;
    std::vector<Call> calls;
    std::future<void> stopping;
    explicit Harness(const fs::path &root, ClusterWriteResolver write = {}) {
        service = std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1", 0}, "127.0.0.1", root,
            NetworkOptions{}, 10000,
            [this](const NativeQuery &, uint32_t, const std::string &principal,
                    const PlanningCheck &check) -> CompiledQuery {
                resolve(principal, check);
                throw ClusterQueryError("42501", "fixture explain denied");
            }, QueryConsumptionOptions{600000, 10},
            [this](const std::vector<std::string> &names,const std::string &principal,const PlanningCheck &check) {
                resolve(principal,check);std::vector<SourceBinding> result;
                for(const auto &name:names)result.push_back(source_binding(name,TableDefinition({},LogicalSchema{{1,"v",{LogicalTypeId::BigInt},false}})));
                return result;
            },
            std::vector<ClusterCatalogSource>{}, std::move(write),
            [this](const NativeAnalysisRequest &, const std::string &principal, const PlanningCheck &check) {
                resolve(principal, check);
                NativeAnalysisResult result;
                result.fields.push_back({"v", {0, "BIGINT", LogicalType{LogicalTypeId::BigInt}}});
                return result;
            },ClusterSchemaResolver{},
            [this](const std::string &operation,const std::string &principal,const PlanningCheck &check) {
                require(operation=="receipt-operation","receipt operation changed");
                resolve(principal,check);wire::WriteReceiptResponse result;
                result.set_state(principal=="committed"?"committed":"unknown");
                if(result.state()=="committed") {
                    auto *receipt=result.mutable_receipt();receipt->set_operation(operation);
                    receipt->set_table_id("table");receipt->set_revision(7);receipt->set_rows(42);
                    receipt->set_metadata("file:///fixed.metadata.json");
                }
                return result.SerializeAsString();
            });
        channel = grpc::CreateChannel(service->endpoint().str(), grpc::InsecureChannelCredentials());
    }
    ~Harness() {
        { std::lock_guard<std::mutex> lock(mutex); open = true; }
        changed.notify_all();resolver_wake.notify_all();
        for (auto &call : calls) call.context->TryCancel();
        if (stopping.valid()) stopping.wait();
        for (auto &call : calls) if (call.reply.valid()) call.reply.wait();
        service.reset();
    }
    void resolve(const std::string &principal, const PlanningCheck &check) {
        auto subscription = check.subscribe(resolver_wake.notifier());
        std::unique_lock<std::mutex> lock(mutex);
        ++entered[principal]; ++active; changed.notify_all();
        struct Exit { Harness &owner; ~Exit() { --owner.active; owner.changed.notify_all(); } } exit{*this};
        if (principal == "hold" || principal == "uncancellable") {
            while(!open) {
                // Capture before checking cancellation; the independent event
                // closes notification-before-wait without taking this mutex
                // from a cancellation callback.
                const auto seen=resolver_wake.version();
                if(principal!="uncancellable") {
                    try {check();}catch(const Cancelled &) {break;}
                }
                resolver_wake.wait(lock,seen);
            }
        }
        // A noncooperative resolver returns successfully after the gate even
        // when cancelled. The RPC owner must discard that late result itself.
        if (principal == "uncancellable") return;
        try { check(); }
        catch (const Cancelled &) { ++cancelled[principal]; throw; }
        if (principal == "denied") throw ClusterQueryError("42501", "fixture denied");
        if (principal == "invalid") throw std::invalid_argument("fixture invalid");
        if (principal == "allocation") throw std::bad_alloc();
        if (principal == "failure") throw std::runtime_error("fixture failure");
        if (principal == "unknown") throw 42;
    }
    Reply invoke(int kind, const std::string &principal, grpc::ClientContext &context) {
        auto stub = wire::Cluster::NewStub(channel);
        Reply result;
        if (kind==3) {
            wire::WriteReceiptRequest request;request.set_principal(principal);request.set_operation("receipt-operation");
            wire::WriteReceiptResponse response;
            result.status=stub->LookupWriteReceipt(&context,request,&response);
            result.error=response.error().sqlstate();
            if(!response.has_error())result.result=response.SerializeAsString();
        } else if (kind==2) {
            wire::ReadContextRequest request;request.set_principal(principal);
            request.add_sources("second");request.add_sources("first");
            wire::ReadContextResponse response;
            result.status=stub->ReadContext(&context,request,&response);result.result=response.SerializeAsString();
        } else if (kind==1) {
            wire::PlanExplanationRequest request;
            request.set_principal(principal); request.set_partitions(1);
            request.set_plan(encode_native_query(query()));
            wire::PlanExplanationResponse response;
            result.status = stub->ExplainPlan(&context, request, &response);
            result.error = response.error().sqlstate(); result.result = response.description();
        } else {
            wire::NativeDescribeRequest request;
            auto analysis = query(); analysis.native_analysis_only = true;
            request.set_principal(principal); request.set_analysis(encode_native_analysis({analysis}));
            wire::NativeDescribeResponse response;
            result.status = stub->DescribeNative(&context, request, &response);
            result.error = response.error().sqlstate(); result.result = response.result();
        }
        return result;
    }
    Reply queued_deadline(int kind) {
        // Admission may refuse before queueing. Retry only that refusal, with
        // a fresh gRPC context and the same absolute 80ms deadline. Queue-full
        // remains observable in fill_queue(); cancellation assertions below
        // still require that this request never reaches the resolver.
        const auto deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(80);
        for (;;) {
            grpc::ClientContext context;
            context.set_deadline(deadline);
            auto reply = invoke(kind, "queued", context);
            if (reply.status.error_code() != grpc::StatusCode::RESOURCE_EXHAUSTED ||
                reply.status.error_message() != "metadata planning registry busy; retry" ||
                std::chrono::system_clock::now() >= deadline) return reply;
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    }
    size_t launch(int kind, const std::string &principal, int timeout_ms = 10000) {
        auto context = std::make_shared<grpc::ClientContext>();
        context->set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms));
        auto reply = std::async(std::launch::async, [this, kind, principal, context] {
            return invoke(kind, principal, *context);
        });
        calls.push_back({std::move(context), std::move(reply)}); return calls.size() - 1;
    }
    Reply get(size_t index) {
        require(calls[index].reply.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
            "metadata RPC did not complete");
        return calls[index].reply.get();
    }
    void wait_active(unsigned count) {
        std::unique_lock<std::mutex> lock(mutex);
        require(changed.wait_for(lock, std::chrono::seconds(5), [&] { return active == count; }),
            "resolver did not enter expected state");
    }
    void control() {
        auto stub = wire::Cluster::NewStub(channel);
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(1));
        wire::Empty request; wire::SourcesResponse response;
        require(stub->Sources(&context, request, &response).ok(), "slow planning blocked Control RPC");
    }
    size_t fill_queue() {
        size_t first = calls.size();
        // Calls admitted to the queue cannot finish while both resolver lanes hold.
        // Sequential starts reduce registry try-lock contention without inspecting
        // private pool state. Refused calls do not count towards the queued set.
        bool full = false;
        unsigned pending = 0;
        for (unsigned i = 0; i < 140 && !full; ++i) {
            auto index = launch(i % 4, "queued");
            if (calls[index].reply.wait_for(std::chrono::milliseconds(10)) != std::future_status::ready) {
                if (!pending) first = index;
                ++pending; continue;
            }
            auto reply = get(index);
            require(reply.status.error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED, "unexpected admission response");
            full = reply.status.error_message().find("queue full") != std::string::npos;
        }
        require(full && pending == 64, "metadata queue is not bounded to 64 pending requests");
        return first;
    }
    void release() {
        { std::lock_guard<std::mutex> lock(mutex); open = true; }
        changed.notify_all();resolver_wake.notify_all();
    }
};
void read_context(const fs::path &root) {
    Harness h(root);
    auto reply=h.get(h.launch(2,"ok"));wire::ReadContextResponse response;
    require(reply.status.ok() && response.ParseFromString(reply.result) && response.bindings_size()==2 &&
        response.bindings(0).source_name()=="second" && response.bindings(1).source_name()=="first",
        "ReadContext changed source order");
    for(const auto &principal:{"denied","invalid","allocation","failure"}) {
        auto denied=h.get(h.launch(2,principal));
        require(denied.status.error_code()==grpc::StatusCode::INVALID_ARGUMENT && denied.result.empty(),
            "ReadContext changed legacy transport error mapping");
    }
    require(h.get(h.launch(2,"unknown")).status.error_code()==grpc::StatusCode::INTERNAL,
        "ReadContext unknown failure stranded response");
    auto a=h.launch(2,"hold");h.wait_active(1);
    auto b=h.launch(2,"hold");h.wait_active(2);h.control();
    auto stub=wire::Cluster::NewStub(h.channel);grpc::ClientContext submit_context;
    submit_context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(1));
    wire::SubmitPlanRequest submit;submit.set_submission_version(1);submit.set_partitions(1);submit.set_principal("ok");
    *submit.mutable_plan()=protobuf::to_wire(query());wire::QuerySubmission submitted;
    require(stub->SubmitPlan(&submit_context,submit,&submitted).ok() && !submitted.query_id().empty(),
        "ReadContext blocked independent query admission");
    require(h.queued_deadline(2).status.error_code()==grpc::StatusCode::DEADLINE_EXCEEDED,"queued ReadContext ignored deadline");
    h.calls[a].context->TryCancel();h.calls[b].context->TryCancel();
    h.get(a);h.get(b);
    eventually([&]{std::lock_guard<std::mutex> lock(h.mutex);return h.cancelled["hold"]==2;},
        "ReadContext cancellation did not reach resolver");
    require(h.get(h.launch(2,"barrier")).status.ok(),"ReadContext did not reclaim planning capacity");
    std::lock_guard<std::mutex> lock(h.mutex);
    require(!h.entered["queued"],"cancelled queued ReadContext reached resolver");
}
void read_context_shutdown(const fs::path &root) {
    Harness h(root);auto slow=h.launch(2,"uncancellable");h.wait_active(1);
    h.launch(2,"hold");h.wait_active(2);const auto queued=h.launch(2,"queued");
    require(h.calls[queued].reply.wait_for(std::chrono::milliseconds(20))==std::future_status::timeout,
        "ReadContext was not queued before shutdown");
    h.stopping=std::async(std::launch::async,[&]{h.service.reset();});
    eventually([&]{std::lock_guard<std::mutex> lock(h.mutex);return h.cancelled["hold"]==1;},
        "shutdown did not cancel ReadContext resolver");
    require(h.get(queued).status.error_code()==grpc::StatusCode::CANCELLED,"shutdown ran queued ReadContext");
    require(h.stopping.wait_for(std::chrono::milliseconds(20))==std::future_status::timeout,
        "shutdown did not drain noncooperative ReadContext");
    h.release();auto late=h.get(slow);
    require(late.status.error_code()==grpc::StatusCode::CANCELLED && late.result.empty(),"late ReadContext result escaped stop fence");
    require(h.stopping.wait_for(std::chrono::seconds(5))==std::future_status::ready,"ReadContext shutdown did not drain");
    h.stopping.get();
}
void write_receipt(const fs::path &root) {
    Harness h(root);
    auto result=h.get(h.launch(3,"committed"));wire::WriteReceiptResponse response;
    require(result.status.ok() && result.error.empty() && response.ParseFromString(result.result) &&
        response.state()=="committed" && response.receipt().operation()=="receipt-operation" &&
        response.receipt().table_id()=="table" && response.receipt().revision()==7 && response.receipt().rows()==42,
        "receipt payload or original operation changed");
    auto unknown=h.get(h.launch(3,"ok"));
    require(unknown.status.ok() && response.ParseFromString(unknown.result) &&
        response.state()=="unknown" && !response.has_receipt(),"unknown receipt became a write outcome");
    for(const auto &item:std::vector<std::pair<std::string,std::string>>{
        {"","0A000"},{"denied","42501"},{"invalid","0A000"},{"allocation","53200"},{"failure","XX000"}}) {
        const auto failed=h.get(h.launch(3,item.first));
        require(failed.status.ok() && failed.error==item.second && failed.result.empty(),"receipt SQLSTATE mapping changed");
    }
    require(h.get(h.launch(3,"unknown")).status.error_code()==grpc::StatusCode::INTERNAL,
        "unknown receipt exception stranded response");
    auto a=h.launch(3,"hold");h.wait_active(1);auto b=h.launch(3,"hold");h.wait_active(2);h.control();
    auto stub=wire::Cluster::NewStub(h.channel);grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(1));
    wire::SubmitPlanRequest request;request.set_submission_version(1);request.set_partitions(1);request.set_principal("ok");
    *request.mutable_plan()=protobuf::to_wire(query());wire::QuerySubmission submitted;
    require(stub->SubmitPlan(&context,request,&submitted).ok() && !submitted.query_id().empty(),
        "slow receipts blocked independent query admission");
    require(h.queued_deadline(3).status.error_code()==grpc::StatusCode::DEADLINE_EXCEEDED,"queued receipt ignored deadline");
    h.calls[a].context->TryCancel();h.calls[b].context->TryCancel();h.get(a);h.get(b);
    eventually([&]{std::lock_guard<std::mutex> lock(h.mutex);return h.cancelled["hold"]==2;},
        "receipt cancel did not reach both resolvers");
    require(h.get(h.launch(3,"committed")).status.ok(),"receipt capacity was not reusable after cancellation");
    std::lock_guard<std::mutex> lock(h.mutex);require(!h.entered["queued"],"cancelled queued receipt entered resolver");
}
void write_receipt_shutdown(const fs::path &root) {
    Harness h(root);auto slow=h.launch(3,"uncancellable");h.wait_active(1);
    auto cooperative=h.launch(3,"hold");h.wait_active(2);auto queued=h.launch(3,"queued");
    require(h.calls[queued].reply.wait_for(std::chrono::milliseconds(20))==std::future_status::timeout,
        "receipt not queued before stop");
    h.stopping=std::async(std::launch::async,[&]{h.service.reset();});
    eventually([&]{std::lock_guard<std::mutex> lock(h.mutex);return h.cancelled["hold"]==1;},
        "stop did not cancel receipt resolver");
    require(h.get(cooperative).error=="57014" && h.get(queued).error=="57014","stop receipt SQLSTATE changed");
    require(h.stopping.wait_for(std::chrono::milliseconds(20))==std::future_status::timeout,
        "stop abandoned accepted noncooperative receipt");
    h.release();auto late=h.get(slow);
    require(late.status.ok() && late.error=="57014" && late.result.empty(),"late receipt escaped stop fence");
    require(h.stopping.wait_for(std::chrono::seconds(5))==std::future_status::ready,"receipt stop did not drain");
    h.stopping.get();
}
void ordinary(const fs::path &root) {
    Harness h(root);
    // Bypass ClusterClient to verify that raw RPCs cannot evade the same budget.
    auto stub = wire::Cluster::NewStub(h.channel);
    for (const auto count : {0u, 4097u, 10000u, 10001u}) {
        wire::SubmitPlanRequest request;
        request.set_submission_version(1);
        request.set_principal("out-of-range");
        request.set_partitions(count);
        *request.mutable_plan() = protobuf::to_wire(query());
        for (const bool cursor : {false, true}) {
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(1));
            wire::QuerySubmission submitted;
            const auto status = cursor ? stub->SubmitCursorPlan(&context, request, &submitted)
                                       : stub->SubmitPlan(&context, request, &submitted);
            require(status.error_code() == grpc::StatusCode::INVALID_ARGUMENT &&
                status.error_message().find("query_partitions") != std::string::npos && submitted.query_id().empty(),
                "invalid partition count must fail before query admission");
        }
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(1));
        wire::PlanExplanationRequest explain_request;
        explain_request.set_principal("out-of-range");
        explain_request.set_partitions(count);
        explain_request.set_plan(encode_native_query(query()));
        wire::PlanExplanationResponse response;
        require(stub->ExplainPlan(&context, explain_request, &response).ok() &&
            response.error().sqlstate() == "0A000" && response.error().message().find("query_partitions") != std::string::npos &&
            response.description().empty(), "invalid EXPLAIN count must fail before compilation");
    }
    {
        std::lock_guard<std::mutex> guard(h.mutex);
        require(!h.entered["out-of-range"], "out-of-range query reached the resolver");
    }
    auto success = h.get(h.launch(false, "ok"));
    require(success.status.ok() && success.error.empty(), "Describe success changed");
    auto described = decode_native_analysis_result(success.result);
    require(described.fields.size() == 1 && described.fields[0].name == "v", "Describe result changed");
    for (const auto &item : std::vector<std::pair<std::string, std::string>>{
            {"", "0A000"}, {"denied", "42501"}, {"invalid", "0A000"}, {"allocation", "53200"}, {"failure", "XX000"}}) {
        auto reply = h.get(h.launch(false, item.first));
        require(reply.status.ok() && reply.error == item.second && reply.result.empty(), "metadata error mapping changed");
    }
    auto explain = h.get(h.launch(true, "ok"));
    require(explain.status.ok() && explain.error == "42501", "Explain resolver error changed");
    auto unknown = h.get(h.launch(false, "unknown"));
    require(unknown.status.error_code() == grpc::StatusCode::INTERNAL, "unknown exception stranded reply");
    require(!h.service->maintenance_query_running("unused"), "metadata request created executable query");
}
void cancellation(const fs::path &root) {
    Harness h(root);
    auto describe = h.launch(false, "hold"); h.wait_active(1);
    auto explain = h.launch(true, "hold"); h.wait_active(2);
    h.control();
    require(h.queued_deadline(0).status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
        "queued metadata deadline was ignored");
    h.calls[describe].context->TryCancel(); h.calls[explain].context->TryCancel();
    require(!h.get(describe).status.ok() && !h.get(explain).status.ok(), "in-flight cancellation was ignored");
    eventually([&] { std::lock_guard<std::mutex> lock(h.mutex); return h.active == 0 && h.cancelled["hold"] == 2; },
        "RPC cancellation did not wake both resolvers");
    auto barrier = h.get(h.launch(false, "barrier"));
    require(barrier.status.ok() && barrier.error.empty(), "planning capacity was not reusable");
    std::lock_guard<std::mutex> lock(h.mutex);
    require(h.entered["queued"] == 0, "cancelled queued request reached resolver");
}
void saturation(const fs::path &root) {
    Harness h(root);
    h.launch(false, "uncancellable"); h.wait_active(1);
    h.launch(true, "uncancellable"); h.wait_active(2);
    h.fill_queue();
    h.control();
    for (size_t i = 2; i < h.calls.size(); ++i)
        if (h.calls[i].reply.valid()) h.calls[i].context->TryCancel();
    for (size_t i = 2; i < h.calls.size(); ++i)
        if (h.calls[i].reply.valid())
            require(h.get(i).status.error_code() == grpc::StatusCode::CANCELLED,
                "queued metadata call did not observe cancellation");
    h.control();
    h.release(); h.wait_active(0);
    for (size_t i = 0; i < 2; ++i) h.get(i);
    auto barrier = h.get(h.launch(false, "barrier"));
    require(barrier.status.ok() && barrier.error.empty(), "queue did not recover after cancellation");
    std::lock_guard<std::mutex> lock(h.mutex);
    require(h.entered["queued"] == 0, "cancelled full queue executed resolver work");
}
void client_busy_retry(const fs::path &root) {
    Harness h(root);
    h.launch(0, "uncancellable"); h.wait_active(1);
    h.launch(1, "uncancellable"); h.wait_active(2);
    h.fill_queue();
    ClusterClient client(h.service->endpoint(), 1000);
    auto result = std::async(std::launch::async, [&] { return client.read_context("ok", {"source"}); });
    // With both lanes and all queue slots held, an unhandled Busy would
    // complete immediately. The production transport must feed the retry.
    require(result.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout,
        "metadata client did not retry Busy from the real transport");
    h.release();
    require(result.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
        "metadata client did not recover after admission reopened");
    const auto bindings = result.get();
    require(bindings.size() == 1 && bindings[0].source_name == "source",
        "metadata retry changed the source request");
}
void shutdown(const fs::path &root) {
    Harness h(root);
    auto describe = h.launch(false, "uncancellable"); h.wait_active(1);
    auto explain = h.launch(true, "hold"); h.wait_active(2);
    auto queued = h.fill_queue();
    h.stopping = std::async(std::launch::async, [&] { h.service.reset(); });
    eventually([&] { std::lock_guard<std::mutex> lock(h.mutex); return h.cancelled["hold"] == 1; },
        "shutdown did not cancel active planning");
    auto refusal = h.get(h.launch(false, "after-stop"));
    require(refusal.status.error_code() == grpc::StatusCode::UNAVAILABLE, "shutdown accepted new planning");
    require(h.stopping.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout,
        "shutdown failed to drain noncooperative resolver");
    auto skipped = h.get(queued);
    require(skipped.status.ok() && skipped.error == "57014", "shutdown did not cancel queued work");
    h.release();
    auto late = h.get(describe);
    require(late.status.ok() && late.error == "57014" && late.result.empty(), "late cancelled result was published");
    require(h.get(explain).error == "57014", "shutdown cancellation SQLSTATE changed");
    require(h.stopping.wait_for(std::chrono::seconds(5)) == std::future_status::ready, "shutdown did not drain");
    h.stopping.get();
    std::lock_guard<std::mutex> lock(h.mutex);
    require(h.entered["queued"] == 0 && h.entered["after-stop"] == 0, "shutdown executed fenced work");
}
void write_preparation_cleanup(const fs::path &root, bool cancel) {
    std::promise<std::string> prepared;
    std::promise<void> resume;
    auto gate = resume.get_future().share();
    Harness h(root, [&](const StatementPlan &, uint32_t, const std::string &, const std::string &,
                        bool, const PlanningCheck &, PlanningJobExecutor &) {
        PreparedClusterWrite write{CompiledQuery(ExecutionPlan{}), {}, {}, {}, {}};
        write.publish = [](const auto &, const auto &) -> WriteResult {
            throw std::runtime_error("unexpected publication");
        };
        write.prepare = [&](const std::string &id) {
            prepared.set_value(id);
            require(gate.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
                    "write preparation gate timeout");
            if (!cancel) throw std::runtime_error("write preparation refused");
        };
        return write;
    });
    ClusterClient client(h.service->endpoint(), 2000);
    auto ready = prepared.get_future();
    StatementPlan statement{query(), SourceBinding{"target", {{1, "v", {LogicalTypeId::BigInt}, false}},
        SourceSnapshot{"target-id", 1, "s3://fixture/metadata/v1.json", 1}}};
    const auto id = client.submit_write("prepare-test", 1, "owner", statement);
    require(ready.wait_for(std::chrono::seconds(5)) == std::future_status::ready, "write preparation not entered");
    const auto execution = ready.get();
    fs::path spool;
    for (const auto &entry : fs::directory_iterator(root/"tmp")) {
        const auto candidate = entry.path()/".query-logs"/execution;
        if (fs::is_directory(candidate)) spool = candidate;
    }
    require(!spool.empty(), "missing preparation event directory");
    if (cancel) require(client.cancel_query(id), "preparation cancellation refused");
    resume.set_value();
    // Status and release use nonblocking registry admission. Busy leaves
    // the same request retryable, including during the terminal handoff.
    eventually([&] {
        try { return client.query_status(id).state == (cancel ? "cancelled" : "failed"); }
        catch (const WorkerBusy &) { return false; }
    }, "unexpected preparation outcome");
    eventually([&] {
        try { client.release_query(id); return true; }
        catch (const WorkerBusy &) { return false; }
    }, "preparation cleanup admission timeout");
    eventually([&] { return !fs::exists(spool); }, "uninstalled coordinator leaked event directory");
}
}
int main() {
    const auto root = fs::temp_directory_path() / ("lemo-metadata-planning-" + std::to_string(getpid()));
    try {
        write_preparation_cleanup(root/"write-failure", false);
        write_preparation_cleanup(root/"write-cancel", true);
        client_busy_retry(root/"client-retry");
        read_context(root/"read-context");read_context_shutdown(root/"read-context-stop");
        write_receipt(root/"receipt");write_receipt_shutdown(root/"receipt-stop");
        ordinary(root / "ordinary"); cancellation(root / "cancel"); saturation(root / "full"); shutdown(root / "stop");
        fs::remove_all(root);
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
}
