#include "lemo/common/wire_namespace.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/plan/query_wire.hpp"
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
    block.output_schema = {{1, "v", {TypeKind::BigInt}, false}};
    BoundExpression value{ExpressionKind::Integer, {TypeKind::BigInt}, false};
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
    bool open = false;
    unsigned active = 0;
    std::map<std::string, unsigned> entered, cancelled;
    std::unique_ptr<ClusterQueryService> service;
    std::shared_ptr<grpc::Channel> channel;
    std::vector<Call> calls;
    std::future<void> stopping;
    explicit Harness(const fs::path &root) {
        service = std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1", 0}, "127.0.0.1", root,
            NetworkOptions{}, 10000,
            [this](const NativeQuery &, uint32_t, const std::string &principal,
                    const PlanningCheck &check) -> CompiledQuery {
                resolve(principal, check);
                throw ClusterQueryError("42501", "fixture explain denied");
            }, QueryConsumptionOptions{600000, 10}, ClusterReadContextResolver{},
            std::vector<ClusterCatalogSource>{}, ClusterWriteResolver{},
            [this](const NativeAnalysisRequest &, const std::string &principal, const PlanningCheck &check) {
                resolve(principal, check);
                NativeAnalysisResult result;
                result.fields.push_back({"v", {0, "BIGINT", DataType{TypeKind::BigInt}}});
                return result;
            });
        channel = grpc::CreateChannel(service->endpoint().str(), grpc::InsecureChannelCredentials());
    }
    ~Harness() {
        { std::lock_guard<std::mutex> lock(mutex); open = true; }
        changed.notify_all();
        for (auto &call : calls) call.context->TryCancel();
        if (stopping.valid()) stopping.wait();
        for (auto &call : calls) if (call.reply.valid()) call.reply.wait();
        service.reset();
    }
    void resolve(const std::string &principal, const PlanningCheck &check) {
        auto subscription = check.subscribe([this] { changed.notify_all(); });
        std::unique_lock<std::mutex> lock(mutex);
        ++entered[principal]; ++active; changed.notify_all();
        struct Exit { Harness &owner; ~Exit() { --owner.active; owner.changed.notify_all(); } } exit{*this};
        if (principal == "hold" || principal == "uncancellable") {
            changed.wait(lock, [&] {
                if (open) return true;
                if (principal == "uncancellable") return false;
                try { check(); return false; }
                catch (const Cancelled &) { return true; }
            });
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
    Reply invoke(bool explain, const std::string &principal, grpc::ClientContext &context) {
        auto stub = wire::Cluster::NewStub(channel);
        Reply result;
        if (explain) {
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
    size_t launch(bool explain, const std::string &principal, int timeout_ms = 10000) {
        auto context = std::make_shared<grpc::ClientContext>();
        context->set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms));
        auto reply = std::async(std::launch::async, [this, explain, principal, context] {
            return invoke(explain, principal, *context);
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
            auto index = launch(i % 2, "queued");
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
        changed.notify_all();
    }
};
void ordinary(const fs::path &root) {
    Harness h(root);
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
    auto queued = h.launch(false, "queued", 80);
    require(h.get(queued).status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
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
    for (size_t i = 2; i < h.calls.size(); ++i) h.calls[i].context->TryCancel();
    h.release(); h.wait_active(0);
    for (size_t i = 0; i < h.calls.size(); ++i) if (h.calls[i].reply.valid()) h.get(i);
    auto barrier = h.get(h.launch(false, "barrier"));
    require(barrier.status.ok() && barrier.error.empty(), "queue did not recover after cancellation");
    std::lock_guard<std::mutex> lock(h.mutex);
    require(h.entered["queued"] == 0, "cancelled full queue executed resolver work");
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
}
int main() {
    const auto root = fs::temp_directory_path() / ("lemo-metadata-planning-" + std::to_string(getpid()));
    try {
        ordinary(root / "ordinary"); cancellation(root / "cancel"); saturation(root / "full"); shutdown(root / "stop");
        fs::remove_all(root);
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
}
