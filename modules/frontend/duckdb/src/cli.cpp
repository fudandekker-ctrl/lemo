#include "lemo/frontend/duckdb.hpp"
#include "service.hpp"
#include "lemo/plan/projection_wire.hpp"
#include "client.hpp"
#include "lemo/common/query_partitions.h"
#include "lemo/common/environment.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/transport/grpc.hpp"
#include <duckdb_frontend.grpc.pb.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <optional>
#include <random>
#include <sstream>
#include <thread>
#include <unistd.h>

namespace lemo {
namespace {
using Stub = wire::DuckDBFrontend::Stub;
using RpcClass = transport_detail::RpcClass;
constexpr auto usage =
    "usage: lemo frontend [duckdb] -e SQL | -f FILE (LEMO_FRONTEND_DUCKDB_ENDPOINTS=HOST:PORT[,HOST:PORT...])\n"
    "       lemo frontend [duckdb] serve HOST:PORT ROOT --frontend-duckdb-master-endpoint HOST:PORT --frontend-duckdb-role ROLE "
    "[--frontend-duckdb-source NAME ... | --frontend-duckdb-managed-schema NAME] [--query_partitions N]\n"
    "       lemo frontend spark-sql -e SQL | -f FILE (experimental)\n"
    "       lemo frontend pg init|start|bootstrap|stop|status|bind [OPTIONS] (experimental)";
volatile std::sig_atomic_t stopped = 0;
void interrupt(int) { stopped = 1; }
void check_interrupt() {
    if (stopped) throw std::runtime_error("query interrupted");
}

duckdb_frontend::ServiceOptions options(int argc, char **argv) {
    if (argc < 7 || argc % 2 == 0) throw std::invalid_argument(usage);
    duckdb_frontend::ServiceOptions result;
    std::string bind = argv[1];
    if (bind.size() > 2 && bind.substr(bind.size() - 2) == ":0") {
        result.listen = Endpoint::parse(bind.substr(0, bind.size() - 1) + "1");
        result.listen.port = 0;
    } else result.listen = Endpoint::parse(bind);
    result.root = argv[2];
    std::set<std::string> seen;
    for (int i = 3; i < argc; i += 2) {
        const std::string key = argv[i], value = argv[i + 1];
        if (value.empty() || (key != "--frontend-duckdb-source" && !seen.insert(key).second)) throw std::invalid_argument(usage);
        if (key == "--frontend-duckdb-master-endpoint") result.master = Endpoint::parse(value);
        else if (key == "--frontend-duckdb-role") result.role = value;
        else if (key == "--frontend-duckdb-source") result.sources.insert(value);
        else if (key == "--frontend-duckdb-managed-schema") result.managed_schema = value;
        else if (key == "--query_partitions") result.partitions = wire_text::integer(value, LEMO_QUERY_PARTITIONS_MAX);
        else throw std::invalid_argument(usage);
    }
    if (!result.managed_schema.empty() && (!result.sources.empty() || result.managed_schema.size() >= 64 ||
        result.managed_schema.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") != std::string::npos))
        throw std::invalid_argument("expected one managed schema without individual sources");
    if (result.root.empty() || !result.master.port || result.role.empty() || result.role.size() > 256 ||
        !valid_query_partitions(result.partitions)) throw std::invalid_argument(usage);
    return result;
}

// A one-statement process starts at a uniformly chosen replica. Advance
// through the ring on transport failure, never on a SQL/permission error.
class Replicas {
public:
    explicit Replicas(const std::string &addresses) {
        std::istringstream input(addresses);
        std::set<std::string> seen;
        for (std::string address; std::getline(input, address, ',');) {
            auto endpoint = Endpoint::parse(address);
            if (seen.insert(endpoint.str()).second) peers_.push_back(std::move(endpoint));
        }
        if (peers_.empty() || peers_.size() > 16 || addresses.back() == ',') throw std::invalid_argument(usage);
        std::random_device entropy;
        index_ = std::uniform_int_distribution<size_t>(0, peers_.size() - 1)(entropy);
    }

    wire::DuckDBRead execute(const std::string &sql) {
        try {
            retry([](const Endpoint &, int) {});
        } catch (const NetworkError &error) {
            throw std::runtime_error(std::string("no available DuckDB frontend: ") + error.what());
        } catch (const WorkerBusy &error) {
            throw std::runtime_error(std::string("all DuckDB frontends busy or unavailable: ") + error.what());
        }
        check_interrupt();
        wire::DuckDBSql request;
        request.set_sql(sql);
        try {
            return invoke_rpc<wire::DuckDBRead, Stub>(peers_[index_], 15000, request, &Stub::Execute);
        } catch (const NetworkError &error) {
            throw std::runtime_error(std::string("submission status unknown; SQL was not replayed: ") + error.what());
        }
    }

    template<class Response, class Request, class Method>
    Response resume(const Request &request, Method method, RpcClass kind = RpcClass::Control) {
        return retry([&](const Endpoint &endpoint, int timeout) {
            return invoke_rpc<Response, Stub>(endpoint, timeout, request, method, kind);
        });
    }

    wire::QueryStatus poll(const wire::WaitQueryRequest &request) {
        return retry([&](const Endpoint &endpoint, int timeout) {
            return invoke_rpc<wire::QueryStatus, Stub>(endpoint, timeout, request, &Stub::WaitQuery);
        }, true);
    }

private:
    void ready(const Endpoint &endpoint, int timeout) {
        auto reply = invoke_rpc<wire::DuckDBReady, Stub>(endpoint, timeout, wire::Empty{}, &Stub::Ready);
        if (reply.pool().empty() || (!pool_.empty() && pool_ != reply.pool()))
            throw NetworkError("incompatible DuckDB frontend replica");
        pool_ = reply.pool();
    }
    template<class F>
    auto retry(F call, bool polling = false) -> decltype(call(Endpoint{}, 0)) {
        using namespace std::chrono;
        const auto until = steady_clock::now() + seconds(12);
        auto budget = [&](int limit) {
            if (!polling) return limit;
            check_interrupt();
            const auto left = duration_cast<milliseconds>(until - steady_clock::now()).count();
            if (left <= 0) throw NetworkError("DuckDB wait failover deadline exceeded");
            return std::min(limit, static_cast<int>(left));
        };
        size_t candidate = index_;
        std::optional<size_t> busy;
        unsigned retries = 0;
        for (size_t attempt = 0;; ++attempt) {
            bool connected = false;
            const bool last = attempt + 1 >= peers_.size();
            try {
                if (pool_.empty() || candidate != index_) ready(peers_[candidate], budget(1000));
                // Cleanup must never use an address that failed the pool check.
                index_ = candidate;
                connected = true;
                return call(peers_[index_], budget(6000));
            } catch (const NetworkError &) {
                if (retries || (last && !busy) || steady_clock::now() >= until) throw;
            } catch (const WorkerBusy &) {
                if (polling && connected) busy = candidate;
                else if (retries) throw;
                if (retries == 7 || (last && !busy) || steady_clock::now() >= until) throw;
            }
            if (!last) {
                candidate = (candidate + 1) % peers_.size();
                continue;
            }
            // Only an admitted pool member that rejected WaitQuery is eligible.
            // Keep the original request and deadline, never replay Execute.
            candidate = *busy;
            const auto delay = milliseconds(std::min(2u << retries++, 20u));
            if (steady_clock::now() + delay >= until) throw WorkerBusy("DuckDB wait retry budget exhausted");
            std::this_thread::sleep_for(delay);
        }
    }

    std::vector<Endpoint> peers_;
    size_t index_ = 0;
    std::string pool_;
};

void print_batch(const ResultBatch &batch, std::ostream &out) {
    for (const auto &row : batch.rows) {
        for (size_t i = 0; i < row.size(); ++i) {
            if (i) out << '\t';
            if (!row[i]) {
                out << "\\N";
                continue;
            }
            for (char c : *row[i]) {
                switch (c) {
                case '\\': out << "\\\\"; break;
                case '\t': out << "\\t"; break;
                case '\n': out << "\\n"; break;
                case '\r': out << "\\r"; break;
                case '\0': out << "\\0"; break;
                default: out << c;
                }
            }
        }
        out << '\n';
    }
    out.flush();
    if (!out) throw std::runtime_error("failed to write DuckDB result");
}

void consume(Replicas &replicas, const wire::DuckDBRead &read, std::ostream &out) {
    if (read.has_explanation()) {
        out << read.explanation() << std::endl;
        if (!out) throw std::runtime_error("failed to write plan");
        return;
    }
    if (read.query_id().empty()) throw std::runtime_error("submission status unknown: no query ID");
    wire::QueryId query;
    query.set_request_id(read.query_id());
    wire::CloseResultRequest close;
    close.set_request_id(read.query_id());
    close.set_cursor_id("duckdb-" + std::to_string(getpid()));
    bool opening = false;
    auto release = [&] {
        if (replicas.resume<wire::Ack>(query, &Stub::ReleaseQuery, RpcClass::Lifecycle).state() != "released")
            throw std::runtime_error("unexpected release acknowledgement");
    };
    auto close_cursor = [&] {
        if (replicas.resume<wire::Ack>(close, &Stub::CloseResult, RpcClass::Lifecycle).state() != "closed")
            throw std::runtime_error("unexpected cursor acknowledgement");
    };
    wire::WaitQueryRequest wait;
    wait.set_request_id(read.query_id());
    wait.set_wait_ms(500);
    auto wait_status = [&](bool polling) {
        auto status = protobuf::from_wire(polling ? replicas.poll(wait)
                                                : replicas.resume<wire::QueryStatus>(wait, &Stub::WaitQuery));
        if (status.id != read.query_id()) throw std::runtime_error("query status identity mismatch");
        return status;
    };
    try {
        LogicalSchema bound;
        for (const auto &field : read.schema()) bound.push_back(protobuf::from_wire(field));
        validate_schema(bound);
        // Retain the query identity and bound types even for empty results.
        // The result descriptor is checked against this binding before any output.
        capture_log([&] {
            std::string types;
            for (const auto &field : bound) {
                if (!types.empty()) types += '|';
                types += type_sql(field.type);
            }
            LogRecord record("client", "duckdb", "INFO", "duckdb_query_bound");
            record.field("query_id", read.query_id()).field("types", types);
            emit_log(std::clog, std::move(record));
        });
        for (;;) {
            check_interrupt();
            const auto status = wait_status(true);
            if (status.state == "succeeded") break;
            if (status.state == "failed" || status.state == "cancelled")
                throw std::runtime_error(status.sqlstate + ": " + status.message);
        }
        check_interrupt();
        ResultLimits limits;
        wire::OpenResultRequest open;
        open.set_request_id(read.query_id());
        open.set_cursor_id(close.cursor_id());
        open.mutable_limits()->set_rows(limits.rows);
        open.mutable_limits()->set_bytes(limits.bytes);
        opening = true;
        const auto descriptor = protobuf::from_wire(replicas.resume<wire::ResultDescriptor>(open, &Stub::OpenResult));
        if (!result_schema_matches_binding(descriptor.schema, bound) || descriptor.limits.rows != limits.rows ||
            descriptor.limits.bytes != limits.bytes) throw std::runtime_error("result descriptor mismatch");

        protobuf::ResultBatchDecoder decoder;
        wire::FetchBatchRequest fetch;
        fetch.set_request_id(read.query_id());
        fetch.set_cursor_id(close.cursor_id());
        for (;;) {
            check_interrupt();
            fetch.set_sequence(decoder.sequence());
            const auto reply = replicas.resume<wire::FetchBatchResponse>(fetch, &Stub::FetchBatch);
            if (reply.sequence() != fetch.sequence()) throw std::runtime_error("result sequence mismatch");
            if (reply.has_error()) throw ResultFetchError(reply.error().sqlstate(), reply.error().message());
            if (!reply.has_batch()) throw std::runtime_error("missing result batch");
            const auto batch = decoder.consume(reply.batch(), limits, bound.size());
            if (!batch) continue;
            check_interrupt();
            print_batch(*batch, out);
            if (batch->end) break;
        }
        close_cursor();
        opening = false;
    } catch (...) {
        bool cancelling = false;
        try {
            cancelling = replicas.resume<wire::Ack>(query, &Stub::CancelQuery, RpcClass::Lifecycle).state() == "accepted";
        } catch (...) {}
        if (opening) {
            try { close_cursor(); } catch (...) {}
        }
        // Master requires terminal state and execution cleanup before release.
        // If unreachable, leave cleanup to the consumer lease.
        for (int attempt = 0; attempt < (cancelling ? 3 : 1); ++attempt) {
            try {
                if (cancelling) {
                    const auto state = wait_status(false).state;
                    if (state != "succeeded" && state != "failed" && state != "cancelled") continue;
                }
                release();
                break;
            } catch (const NetworkError &) {
                break;
            } catch (...) {
                if (cancelling) std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        }
        throw;
    }
    release();
}
} // namespace

void duckdb_frontend::run_query(const std::string &addresses, const std::string &sql, std::ostream &out) {
    Replicas replicas(addresses);
    consume(replicas, replicas.execute(sql), out);
}

int run_duckdb_frontend(int argc, char **argv, ProjectionExporter exporter) {
    if (argc == 1 && std::string_view(argv[0]) == "--help") {
        std::cout << usage << '\n';
        return 0;
    }
    std::signal(SIGINT, interrupt);
    std::signal(SIGTERM, interrupt);
    std::signal(SIGPIPE, SIG_IGN);
    if (argc && std::string_view(argv[0]) == "serve") {
        auto config = options(argc, argv);
        config.exporter = exporter;
        config.projection_key = projection_wire::configured_key();
        duckdb_frontend::serve(config, stopped);
        return 0;
    }
    if (argc != 2) throw std::invalid_argument(usage);
    const std::string_view mode(argv[0]);
    std::string sql;
    if (mode == "-e") sql = argv[1];
    else if (mode == "-f") {
        std::ifstream file(argv[1], std::ios::binary);
        if (!file) throw std::invalid_argument("cannot open SQL file");
        sql.resize(512 * 1024 + 1);
        file.read(sql.data(), sql.size());
        if (file.bad()) throw std::runtime_error("cannot read SQL file");
        sql.resize(file.gcount());
    } else throw std::invalid_argument(usage);
    if (sql.size() > 512 * 1024) throw std::invalid_argument("SQL exceeds 512 KiB");
    const char *addresses = get_environment("LEMO_FRONTEND_DUCKDB_ENDPOINTS");
    if (!addresses) throw std::invalid_argument("missing LEMO_FRONTEND_DUCKDB_ENDPOINTS");
    duckdb_frontend::run_query(addresses, sql, std::cout);
    return 0;
}
} // namespace lemo
