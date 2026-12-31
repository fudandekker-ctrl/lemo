#include <duckdb_frontend.grpc.pb.h>
#include "service.hpp"
#include "adapter.hpp"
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
        for (const auto &name : options.sources) config += '\0' + name;
        pool_ = fingerprint_bytes(config).sha256;
    }

    Reactor *Ready(Context *context, const wire::Empty *, wire::DuckDBReady *reply) override {
        return server_.dispatch(context, [this, reply] {
            // Detect misconfigured replicas without acquiring a session or starting a query.
            reply->set_pool(pool_ + "." + RpcClient(options_.master, 600).health());
        });
    }

    Reactor *Execute(Context *context, const wire::DuckDBSql *request, wire::DuckDBRead *reply) override {
        return server_.dispatch(context, [this, context, request, reply] {
            auto read = prepare_read(request->sql(), [&](const std::string &name) {
                if (!options_.sources.count(name))
                    throw std::invalid_argument("DuckDB frontend source is not authorized: " + name);
                return master_.read_context(options_.role, {name}).at(0);
            });
            if (context->IsCancelled()) throw NetworkError("cancelled before submission");
            if (read.explain) {
                reply->set_explanation(master_.explain_plan(options_.role, options_.partitions,
                                                            encode_native_query(read.query)));
                return;
            }
            for (const auto &field : read.query.native_blocks.at(read.query.native_root - 1).output_schema)
                *reply->add_schema() = protobuf::to_wire(field);
            if (reply->ByteSizeLong() > 512 * 1024) throw std::invalid_argument("result schema too large");
            // Once dispatched there is no safe second Submit. A lost reply is
            // handled by the original Master's consumer lease.
            reply->set_query_id(master_.submit_plan(options_.partitions, options_.role, read.query, true));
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
        if (r->retain_ms()) return server_.dispatch(c, [] { throw std::invalid_argument("retention not supported"); });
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

void serve(const ServiceOptions &options, const volatile std::sig_atomic_t &stopped) {
    std::optional<Service> service;
    NetworkServer server(options.listen, options.listen.host, options.root);
    service.emplace(server, options);
    server.add_service(&*service);
    server.start();
    std::cout << "duckdb-frontend=" << server.endpoint().str() << std::endl;
    while (!stopped) std::this_thread::sleep_for(std::chrono::milliseconds(50));
    server.stop();
    server.join();
}
} // namespace lemo::duckdb_frontend
