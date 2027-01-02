#include <duckdb_frontend.grpc.pb.h>
#include "service.hpp"
#include "adapter.hpp"
#include "lemo/duckdb/projection.hpp"
#include "lemo/plan/projection_wire.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/transport/value_wire.hpp"

#include <chrono>
#include <iostream>
#include <thread>

namespace lemo::duckdb_frontend {
namespace {
using Context = grpc::CallbackServerContext;
using Reactor = grpc::ServerUnaryReactor;
using RpcClass = transport_detail::RpcClass;

class Service final : public wire::DuckDBFrontend::CallbackService {
public:
    Service(NetworkServer &server, const ServiceOptions &options)
        : server_(server), options_(options), master_(options.master, 5000) {
        std::string config = std::to_string(options.partitions) + "." + options.role;
        if (!options.managed_schema.empty()) config += std::string(2, '\0') + options.managed_schema;
        for (const auto &name : options.sources) config += '\0' + name;
        pool_ = fingerprint_bytes(config).sha256;
    }

    Reactor *Ready(Context *context, const wire::Empty *, wire::DuckDBReady *reply) override {
        return server_.dispatch(context, [this, reply] {
            // Detect misconfigured replicas without acquiring a session or starting a query.
            reply->set_pool(pool_ + "." + RpcClient(options_.master, 600).health());
            reply->set_supports_web_queries(true);
        });
    }

    Reactor *Execute(Context *context, const wire::DuckDBSql *request, wire::DuckDBRead *reply) override {
        return server_.dispatch(context, [this, context, request, reply] {
            const auto partitions = request->has_query_partitions() ? request->query_partitions() : options_.partitions;
            if (!valid_query_partitions(partitions)) throw std::invalid_argument(query_partitions_error);
            const auto &sql = request->has_explain_sql() ? request->explain_sql() : request->sql();
            const auto &key = options_.projection_key;
            wire::ProjectionGrant grant;
            std::optional<wire::SignedProjection> projection;
            bool explain = request->has_explain_sql();
            ConsumeProjection consume;
            const auto capture = [&](const ProjectionBinding &binding) {
                // Physical mapping is not visible here. A required output
                // needs either a predicate proof or the COUNT(*) contract.
                if (binding.projection.shared_join() && !grant.shared_join_allowed()) return false;
                if (!binding.projection.proves_required_outputs(binding.output)) return false;
                if (context->IsCancelled()) throw NetworkError("cancelled before projection export");
                wire::ProjectionPayload payload;
                payload.add_aliases(binding.source.alias);
                if (binding.right) payload.add_aliases(binding.right->alias);
                payload.set_environment(binding.environment);
                for (const auto &field : binding.output) *payload.add_output() = protobuf::to_wire(field);
                payload.set_logical_plan(options_.exporter(binding));
                if (payload.ByteSizeLong() > projection_wire::max_payload) return false;
                explain = explain || binding.explain;
                projection = projection_wire::seal(*key, grant, payload, explain);
                // seal() owns the signed bytes. Reuse the exact encoded
                // columns for the cursor response only after acceptance.
                if (!explain) reply->mutable_schema()->Swap(payload.mutable_output());
                return true;
            };
            auto read = bind_read(sql, [&](const std::vector<std::string> &names) {
                for (const auto &name : names) {
                    if (options_.managed_schema.empty() && !options_.sources.count(name))
                        throw std::invalid_argument("DuckDB frontend source is not authorized: " + name);
                }
                if (!key || !options_.exporter || names.size() > 2)
                    return master_.read_context(options_.role, names);
                const auto hello = projection_wire::hello(*key, options_.role, names, partitions);
                auto bindings = master_.read_context(options_.role, names, &hello, &grant);
                if (grant.ByteSizeLong()) {
                    for (size_t i = 0; i < names.size(); ++i)
                        if (bindings[i].source_name != names[i] || !bindings[i].snapshot)
                            throw std::invalid_argument("invalid DuckDB projection binding");
                    projection_wire::verify_grant(*key, hello, bindings, grant);
                    consume = capture;
                }
                return bindings;
            }, consume, options_.managed_schema);
            if (context->IsCancelled()) throw NetworkError("cancelled before submission");
            if (read) explain = explain || read->explain;
            if (explain) {
                reply->set_explanation(projection ?
                    master_.explain_projection(partitions, options_.role, std::move(*projection)) :
                    master_.explain_plan(options_.role, partitions, encode_native_query(read->query)));
                return;
            }
            if (read) {
                for (const auto &field : read->output()) *reply->add_schema() = protobuf::to_wire(field);
            }
            if (reply->ByteSizeLong() > 512 * 1024) throw std::invalid_argument("result schema too large");
            // A lost response belongs to the Master's existing consumer lease.
            reply->set_query_id(projection ?
                master_.submit_projection(partitions, options_.role, std::move(*projection)) :
                master_.submit_plan(partitions, options_.role, read->query, true));
        });
    }

    Reactor *WaitQuery(Context *c, const wire::WaitQueryRequest *r, wire::QueryStatus *out) override {
        return forward(c, r, out, &wire::Cluster::Stub::WaitQuery);
    }
    Reactor *OpenResult(Context *c, const wire::OpenResultRequest *r, wire::ResultDescriptor *out) override {
        return forward(c, r, out, &wire::Cluster::Stub::OpenResult);
    }
    Reactor *FetchBatch(Context *c, const wire::FetchBatchRequest *r, wire::FetchBatchResponse *out) override {
        return forward(c, r, out, &wire::Cluster::Stub::FetchBatch);
    }
    Reactor *CloseResult(Context *c, const wire::CloseResultRequest *r, wire::Ack *out) override {
        // Master validates the deadline and EOF and owns the retained result.
        return forward(c, r, out, &wire::Cluster::Stub::CloseResult, RpcClass::Lifecycle);
    }
    Reactor *CancelQuery(Context *c, const wire::QueryId *r, wire::Ack *out) override {
        return forward(c, r, out, &wire::Cluster::Stub::CancelQuery, RpcClass::Lifecycle);
    }
    Reactor *ReleaseQuery(Context *c, const wire::QueryId *r, wire::Ack *out) override {
        return forward(c, r, out, &wire::Cluster::Stub::ReleaseQuery, RpcClass::Lifecycle);
    }

private:
    template<class Request, class Response, class Method>
    Reactor *forward(Context *context, const Request *request, Response *response, Method method,
                     RpcClass kind = RpcClass::Control) {
        return server_.dispatch(context, [this, request, response, method, kind] {
            if (request->ByteSizeLong() > 4096) throw std::invalid_argument("frontend request too large");
            *response = master_.call<Response>(*request, method, kind);
        }, kind == RpcClass::Lifecycle ? RpcDispatch::Lifecycle : RpcDispatch::Control);
    }

    NetworkServer &server_;
    const ServiceOptions &options_;
    ClusterClient master_;
    std::string pool_;
};
} // namespace

Server::Server(ServiceOptions options)
    : options_(std::move(options)), server_(options_.listen, options_.listen.host, options_.root) {
    service_ = std::make_unique<Service>(server_, options_);
    server_.add_service(service_.get());
    try {
        server_.start();
    } catch (...) {
        // Publishing the endpoint can fail after gRPC starts accepting calls.
        server_.stop();
        server_.join();
        throw;
    }
}

Server::~Server() {
    // Callbacks use NetworkServer::dispatch, so drain before its destructor runs.
    server_.stop();
    server_.join();
}

void serve(const ServiceOptions &options, const volatile std::sig_atomic_t &stopped) {
    Server server(options);
    std::cout << "duckdb-frontend=" << server.endpoint().str() << std::endl;
    while (!stopped) std::this_thread::sleep_for(std::chrono::milliseconds(50));
}
} // namespace lemo::duckdb_frontend
