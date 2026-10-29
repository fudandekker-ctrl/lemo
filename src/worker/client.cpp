#include "cspark/protocol/rpc_commands.hpp"
#include "cspark/worker/client.hpp"
#include "../transport/detail.hpp"

namespace cspark {
using namespace transport_detail;
using namespace worker_rpc;
NetworkClient::NetworkClient(Endpoint endpoint, int timeout_ms) : RpcClient(std::move(endpoint), timeout_ms) {}
WorkerCapacity NetworkClient::capacity(const std::string &incarnation) {
    std::istringstream in(rpc(endpoint_, timeout_ms_, capacity_command, session_request(incarnation, "")));
    std::string slots, running, queued;
    require(bool(in >> slots >> running >> queued), "missing worker capacity"); finish(in);
    WorkerCapacity result{static_cast<uint32_t>(integer(slots, 10000)), static_cast<uint32_t>(integer(running, 10000)),
                          static_cast<uint32_t>(integer(queued, 10000))};
    require(result.slots > 0, "invalid capacity");
    return result;
}
WorkerInventory NetworkClient::inventory(const std::string &incarnation) {
    std::istringstream in(rpc(endpoint_, timeout_ms_, inventory_command, session_request(incarnation, "")));
    std::string magic, version, protocol, slots, threads, memory, count;
    require(bool(in >> magic >> version) && magic == "CSPARK_WORKER_INVENTORY" && (version == "1" || version == "2" || version == "3" || version == "4"), "invalid inventory version");
    WorkerInventory result;
    result.worker_id = quoted(in); result.duckdb_version = quoted(in);
    require(bool(in >> protocol), "missing inventory protocol"); result.task_protocol = static_cast<uint32_t>(integer(protocol, UINT32_MAX));
    require(bool(in >> protocol), "missing remote protocol"); result.remote_protocol = static_cast<uint32_t>(integer(protocol, UINT32_MAX));
    result.hash_semantics = quoted(in);
    require(bool(in >> slots >> threads >> memory >> count), "missing inventory resources");
    result.slots = static_cast<uint32_t>(integer(slots, 10000));
    result.threads = integer(threads, UINT64_MAX); result.memory_bytes = integer(memory, UINT64_MAX);
    const auto size = integer(count, 4096);
    require(result.slots > 0 && result.threads > 0 && result.memory_bytes > 0, "invalid inventory capacity");
    std::set<std::string> keys;
    for (uint64_t i = 0; i < size; ++i) {
        auto key = quoted(in); require(valid_key(key) && keys.insert(key).second, "invalid active attempt");
        result.active_attempts.push_back(std::move(key));
    }
    if (version == "2" || version == "3" || version == "4") {
        std::string revision, ready;
        require(bool(in >> revision >> ready), "missing resource revision");
        result.resource_revision = integer(revision, UINT64_MAX);
        result.resource_ready = integer(ready, 1);
        result.resource_config = decode_worker_resources(quoted(in));
        require(result.resource_revision>0 && result.resource_config.slots==result.slots &&
            result.resource_config.threads==result.threads && result.resource_config.memory_bytes==result.memory_bytes,
            "inconsistent resource inventory");
    }
    if (version == "3" || version == "4") {
        require(bool(in>>protocol),"missing result lease capability");
        result.result_lease_protocol=static_cast<uint32_t>(integer(protocol,UINT32_MAX));
    }
    finish(in); return result;
}
WorkerResourceStatus NetworkClient::resources(const std::string &incarnation) {
    return decode_worker_resource_status(rpc(endpoint_, timeout_ms_, resources_command, session_request(incarnation,"get")));
}
std::string NetworkClient::retain_result(const std::string &incarnation, const ResultManifest &result,
    uint32_t output, const std::string &sha256, uint32_t lease_ms) {
    std::ostringstream body;
    body << "hold " << lease_ms << ' ' << output << ' ' << std::quoted(sha256) << ' ' << std::quoted(encode_result_manifest(result));
    const auto key = rpc(endpoint_, timeout_ms_, result_lease_command, session_request(incarnation,body.str()));
    require(valid_key(key),"invalid retained result key");
    return key;
}
void NetworkClient::renew_result(const std::string &incarnation, const std::string &key, uint32_t lease_ms) {
    std::ostringstream body;body << "renew " << lease_ms << ' ' << std::quoted(key);
    require(rpc(endpoint_,timeout_ms_,result_lease_command,session_request(incarnation,body.str()))=="renewed","invalid result renewal");
}
bool NetworkClient::release_result(const std::string &incarnation, const std::string &key) {
    std::ostringstream body;body << "release " << std::quoted(key);
    const auto value=rpc(endpoint_,timeout_ms_,result_lease_command,session_request(incarnation,body.str()));
    require(value=="released" || value=="draining","invalid result release");
    return value=="released";
}
bool NetworkClient::release_results(const std::string &incarnation, const std::string &query) {
    std::ostringstream body;body << "release_query " << std::quoted(query);
    const auto value=rpc(endpoint_,timeout_ms_,result_lease_command,session_request(incarnation,body.str()));
    require(value=="released" || value=="draining","invalid query result release");
    return value=="released";
}
void NetworkClient::renew_results(const std::string &incarnation, const std::string &query, uint32_t lease_ms) {
    std::ostringstream body;body << "renew_query " << lease_ms << ' ' << std::quoted(query);
    require(rpc(endpoint_,timeout_ms_,result_lease_command,session_request(incarnation,body.str()))=="renewed","invalid query result renewal");
}
WorkerResourceStatus NetworkClient::configure_resources(const std::string &incarnation, uint64_t revision,
    const std::string &id, const WorkerResourceConfig &config) {
    std::ostringstream body; body << "set " << revision << ' ' << std::quoted(id) << ' ' << std::quoted(encode_worker_resources(config));
    return decode_worker_resource_status(rpc(endpoint_, timeout_ms_, resources_command, session_request(incarnation,body.str())));
}
std::string NetworkClient::attempt_timings(const std::string &incarnation, const TaskIdentity &id) {
    return rpc(endpoint_,timeout_ms_,attempt_timings_command,session_request(incarnation,remote_task_key(id)));
}
WorkerTimings NetworkClient::timings() {
    std::istringstream in(rpc(endpoint_, timeout_ms_, timings_command, ""));
    std::string magic, version, count, total, fetch, execute, publish;
    require(bool(in >> magic >> version >> count >> total >> fetch >> execute >> publish) &&
        magic == "CSPARK_WORKER_TIMINGS" && (version == "1" || version == "2" || version == "3" || version == "4" || version == "5"), "bad timings response");
    WorkerTimings result{integer(count, UINT64_MAX), integer(total, UINT64_MAX), integer(fetch, UINT64_MAX),
        integer(execute, UINT64_MAX), integer(publish, UINT64_MAX)};
    if (version == "2" || version == "3" || version == "4" || version == "5") {
        std::string source_ns, exchange_ns, unknown_ns, source_bytes, exchange_bytes, unknown_bytes;
        require(bool(in >> source_ns >> exchange_ns >> unknown_ns >> source_bytes >> exchange_bytes >> unknown_bytes), "missing classified timings");
        result.source_fetch_ns = integer(source_ns, UINT64_MAX); result.exchange_fetch_ns = integer(exchange_ns, UINT64_MAX);
        result.unknown_fetch_ns = integer(unknown_ns, UINT64_MAX); result.source_bytes = integer(source_bytes, UINT64_MAX);
        result.exchange_bytes = integer(exchange_bytes, UINT64_MAX); result.unknown_bytes = integer(unknown_bytes, UINT64_MAX);
    } else result.unknown_fetch_ns = result.input_fetch_ns;
    if (version == "3" || version == "4" || version == "5") {
        std::string user, system;
        require(bool(in >> user >> system), "missing process CPU counters");
        result.process_user_ns = integer(user, UINT64_MAX);
        result.process_system_ns = integer(system, UINT64_MAX);
        result.process_cpu_available = true;
    }
    finish(in);
    // v5 also permits downloads hidden behind execution. Outer phases remain
    // disjoint; classified counters are elapsed sums from at most four readers.
    const auto fetch_wall = version == "5" ? result.input_fetch_ns +
        std::min(result.task_execute_ns, UINT64_MAX - result.input_fetch_ns) : result.input_fetch_ns;
    const auto fetch_limit = (version == "4" || version == "5") ?
        (fetch_wall > UINT64_MAX/4 ? UINT64_MAX : fetch_wall*4) : fetch_wall;
    require(result.source_fetch_ns <= fetch_limit && result.exchange_fetch_ns <= fetch_limit - result.source_fetch_ns &&
        result.unknown_fetch_ns <= fetch_limit - result.source_fetch_ns - result.exchange_fetch_ns, "invalid classified fetch timings");
    require(result.input_fetch_ns <= result.total_ns && result.task_execute_ns <= result.total_ns - result.input_fetch_ns &&
        result.publication_ns <= result.total_ns - result.input_fetch_ns - result.task_execute_ns, "overlapping timing totals");
    return result;
}
void NetworkClient::submit(const std::string &incarnation, const RemoteTask &task) {
    if (task.spec.native_fragment && inventory(incarnation).task_protocol < (task.spec.native_fragment->partitioning.scope == NativePartitionScope::HashAggregate ? 8u : (task.spec.native_fragment->format_version == 2 ? 7u : 6u)))
        throw WorkerCapabilityError("Worker does not support native fragments");
    rpc(endpoint_, timeout_ms_, submit_command, session_request(incarnation, encode_remote_task(task)));
}
bool NetworkClient::close_query(const std::string &incarnation, const std::string &query_id) {
    remote_task_key({query_id, 0, 0, 0});
    std::ostringstream payload; payload << std::quoted(query_id);
    const auto value = rpc(endpoint_, timeout_ms_, close_query_command, session_request(incarnation, payload.str()));
    require(value == "closed" || value == "draining", "invalid close query response");
    return value == "closed";
}
void NetworkClient::release_publication(const std::string &incarnation, const TaskIdentity &id) {
    std::ostringstream payload; payload << std::quoted(id.query_id) << ' ' << std::quoted(remote_task_key(id));
    require(rpc(endpoint_, timeout_ms_, release_publication_command, session_request(incarnation, payload.str())) == "released",
        "invalid publication release response");
}
void NetworkClient::release_previous_publication(const std::string &incarnation,
    const std::string &previous, const TaskIdentity &id) {
    require(valid_key(previous) && previous != incarnation, "invalid previous incarnation");
    std::ostringstream payload;
    payload << std::quoted(previous) << ' ' << std::quoted(id.query_id) << ' ' << std::quoted(remote_task_key(id));
    require(rpc(endpoint_, timeout_ms_, release_previous_command, session_request(incarnation, payload.str())) == "released",
        "invalid previous publication release response");
}
void NetworkClient::reconcile_publication(const std::string &incarnation, const TaskIdentity &id) {
    std::ostringstream payload; payload << std::quoted(id.query_id) << ' ' << std::quoted(remote_task_key(id));
    require(rpc(endpoint_, timeout_ms_, reconcile_publication_command, session_request(incarnation, payload.str())) == "reconciled",
        "invalid publication release response");
}
void NetworkClient::reconcile_previous_publication(const std::string &incarnation,
    const std::string &previous, const TaskIdentity &id) {
    require(valid_key(previous) && previous != incarnation, "invalid previous incarnation");
    std::ostringstream payload;
    payload << std::quoted(previous) << ' ' << std::quoted(id.query_id) << ' ' << std::quoted(remote_task_key(id));
    require(rpc(endpoint_, timeout_ms_, reconcile_previous_command, session_request(incarnation, payload.str())) == "reconciled",
        "invalid previous publication release response");
}
bool NetworkClient::cancel(const std::string &incarnation, const TaskIdentity &id) {
    const auto value = rpc(endpoint_, timeout_ms_, cancel_command, session_request(incarnation, remote_task_key(id)));
    require(value == "accepted" || value == "terminal", "invalid cancel response");
    return value == "accepted";
}
std::string NetworkClient::profile(const std::string &incarnation, const TaskIdentity &id) {
    return rpc(endpoint_, timeout_ms_, profile_command, session_request(incarnation, remote_task_key(id)));
}
std::vector<std::string> NetworkClient::output_hashes(const std::string &incarnation, const ResultManifest &result) {
    std::istringstream in(rpc(endpoint_, timeout_ms_, output_metadata_command,
        session_request(incarnation, encode_result_manifest(result))));
    std::string magic, version, count;
    require(bool(in >> magic >> version >> count) && magic == "CSPARK_OUTPUT_HASHES" && version == "1",
        "invalid output metadata response");
    const auto size = integer(count, 10000);
    require(size == result.outputs.size(), "output metadata count mismatch");
    std::vector<std::string> hashes;
    for (uint64_t i = 0; i < size; ++i) {
        auto digest = quoted(in);
        require(digest.size() == 64 && digest.find_first_not_of("0123456789abcdef") == std::string::npos,
            "invalid output digest");
        hashes.push_back(std::move(digest));
    }
    finish(in);
    return hashes;
}
RemoteStatus NetworkClient::status(const std::string &incarnation, const TaskIdentity &id) {
    auto response = rpc(endpoint_, timeout_ms_, status_command, session_request(incarnation, remote_task_key(id)));
    std::istringstream in(response);
    RemoteStatus status;
    std::string executions;
    require(bool(in >> status.state >> executions), "bad status response");
    status.executions = integer(executions, UINT64_MAX);
    status.detail = quoted(in);
    const auto result = quoted(in);
    if (!result.empty()) status.result = decode_result_manifest(result);
    if (status.state == "fetch_failed") {
        std::string index;
        require(bool(in >> index) && !status.result, "invalid fetch failure status");
        status.failed_input = static_cast<uint32_t>(integer(index, 9999));
    }
    finish(in);
    return status;
}
} // namespace cspark
