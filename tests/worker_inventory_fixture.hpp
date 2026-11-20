#pragma once
// Text notation belongs only to fault fixtures; production uses generated messages.
#include "lemo/protocol/remote_task.hpp"
#include "lemo/common/wire_text.hpp"
#include <set>
#include <sstream>
namespace lemo::test_fixture {
using namespace wire_text;
inline WorkerInventory decode_fixture_worker_inventory(const std::string &wire) {
    require(wire.size()<=1024*1024,"inventory too large");
    std::istringstream in(wire);
    std::string magic, version, protocol, slots, threads, memory, count;
    require(bool(in >> magic >> version) && magic == "LEMO_WORKER_INVENTORY" && (version == "1" || version == "2" || version == "3" || version == "4" || version == "5"), "invalid inventory version");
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
    if (version == "2" || version == "3" || version == "4" || version == "5") {
        std::string revision, ready;
        require(bool(in >> revision >> ready), "missing resource revision");
        result.resource_revision = integer(revision, UINT64_MAX);
        result.resource_ready = integer(ready, 1);
        result.resource_config = decode_worker_resources(quoted(in));
        require(result.resource_revision>0 && result.resource_config.slots==result.slots &&
            result.resource_config.threads==result.threads && result.resource_config.memory_bytes==result.memory_bytes,
            "inconsistent resource inventory");
    }
    if (version == "3" || version == "4" || version == "5") {
        require(bool(in>>protocol),"missing result lease capability");
        result.result_lease_protocol=static_cast<uint32_t>(integer(protocol,UINT32_MAX));
    }
    if(version=="4" || version=="5") {
        require(bool(in>>protocol),"missing task status capability");
        result.task_status_protocol=static_cast<uint32_t>(integer(protocol,1));
    }
    if (version == "5") {
        require(bool(in >> protocol), "missing inventory snapshot sequence");
        result.snapshot_sequence = integer(protocol, UINT64_MAX);
        require(result.snapshot_sequence > 0, "invalid inventory snapshot sequence");
    }
    in >> std::ws;
    if (in.peek()!=std::char_traits<char>::eof()) {
        std::string tag, protocol, ready, retiring;
        require(bool(in>>tag>>protocol) && (tag=="registration_v1" || tag=="registration_v2"),"invalid fixture registration extension");
        result.registration_protocol=static_cast<uint32_t>(integer(protocol,1));
        result.installed_registration=quoted(in);
        require(bool(in>>ready>>retiring),"missing fixture registration readiness");
        result.registration_ready=integer(ready,1);
        result.retiring_attempts=static_cast<uint32_t>(integer(retiring,4096));
        if (tag=="registration_v2") {
            result.root_lock_identity=quoted(in);
            result.previous_incarnation=quoted(in);
            result.boot_sequence_id=quoted(in);
            std::string generation;
            require(bool(in>>generation),"missing fixture boot generation");
            result.boot_generation=integer(generation,UINT64_MAX);
        }
    }
    in >> std::ws;
    if(in.peek()!=std::char_traits<char>::eof()) {
        std::string tag, capability;
        require(bool(in>>tag>>capability) && tag=="scan_preparation_v1","invalid fixture scan capability extension");
        result.scan_preparation_protocol=static_cast<uint32_t>(integer(capability,UINT32_MAX));
    }
    in >> std::ws;
    if(in.peek()!=std::char_traits<char>::eof()) {
        std::string tag,capability;
        require(bool(in>>tag>>capability) && tag=="task_result_v1","invalid fixture task result extension");
        result.task_result_protocol=static_cast<uint32_t>(integer(capability,1));
    }
    in >> std::ws;
    if(in.peek()!=std::char_traits<char>::eof()) {
        std::string tag,capability;
        require(bool(in>>tag>>capability) && tag=="task_definition_v1","invalid fixture task definition extension");
        result.task_definition_protocol=static_cast<uint32_t>(integer(capability,1));
    }
    in >> std::ws;
    if(in.peek()!=std::char_traits<char>::eof()) {
        std::string tag,capability;
        require(bool(in>>tag>>capability) && tag=="broadcast_metadata_v1","invalid fixture metadata extension");
        result.broadcast_metadata_protocol=static_cast<uint32_t>(integer(capability,1));
    }
    in >> std::ws;
    if(in.peek()!=std::char_traits<char>::eof()) {
        std::string tag,capability;
        require(bool(in>>tag>>capability) && tag=="result_archive_v1","invalid fixture result archive extension");
        result.result_archive_protocol=static_cast<uint32_t>(integer(capability,1));
    }
    in >> std::ws;
    if(in.peek()!=std::char_traits<char>::eof()) {
        std::string tag,generation;
        require(bool(in>>tag) && tag=="restart_v1","invalid fixture restart evidence extension");
        result.root_lock_identity=quoted(in);result.previous_incarnation=quoted(in);result.boot_sequence_id=quoted(in);
        require(bool(in>>generation),"missing fixture boot generation");
        result.boot_generation=integer(generation,UINT64_MAX);
    }
    finish(in); return result;
}

} // namespace lemo::test_fixture
