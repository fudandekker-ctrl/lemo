#include "cspark/protocol/remote_task.hpp"
#include "cspark/storage/uri.hpp"
#include "cspark/common/wire_text.hpp"
#include <algorithm>
#include <sstream>
#include <set>

namespace cspark {
using namespace wire_text;
std::string remote_task_key(const TaskIdentity &id) {
    require(!id.query_id.empty() && id.query_id.size() <= 80, "query id must be 1..80 bytes");
    std::ostringstream out;
    out << 'q' << std::hex << std::setfill('0');
    for (unsigned char c : id.query_id) out << std::setw(2) << static_cast<unsigned int>(c);
    out << '-' << task_name(id);
    return out.str();
}

WorkerInventory decode_worker_inventory(const std::string &wire) {
    require(wire.size()<=1024*1024,"inventory too large");
    std::istringstream in(wire);
    std::string magic, version, protocol, slots, threads, memory, count;
    require(bool(in >> magic >> version) && magic == "CSPARK_WORKER_INVENTORY" && (version == "1" || version == "2" || version == "3" || version == "4" || version == "5"), "invalid inventory version");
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
    finish(in); return result;
}

bool terminal_task_status(const std::string &state) {
    return state=="succeeded" || state=="failed" || state=="fetch_failed" || state=="cancelled" || state=="lost";
}
std::string encode_task_status_updates(const std::vector<TaskStatusUpdate> &updates) {
    require(updates.size()<=64,"too many task status updates");
    std::ostringstream out;out<<"CSPARK_TASK_STATUS_UPDATES 1 "<<updates.size();
    for(const auto &update:updates) {
        require(update.sequence && (update.state=="queued" || update.state=="running" || terminal_task_status(update.state)),"invalid task status update");
        require(update.identity.query_id.find('\0')==std::string::npos,"invalid task status query identity");
        (void)remote_task_key(update.identity);
        out<<' '<<update.sequence<<' '<<std::quoted(update.identity.query_id)<<' '<<update.identity.stage_id<<' '
            <<update.identity.task_id<<' '<<update.identity.attempt_id<<' '<<update.state;
    }
    return out.str();
}
std::vector<TaskStatusUpdate> decode_task_status_updates(const std::string &wire) {
    require(wire.size()<=65536,"task status update payload too large");
    std::istringstream in(wire);std::string magic,version,count;
    require(bool(in>>magic>>version>>count) && magic=="CSPARK_TASK_STATUS_UPDATES" && version=="1","invalid task status update version");
    const auto size=integer(count,64);std::vector<TaskStatusUpdate> result;
    for(uint64_t i=0;i<size;++i) {
        TaskStatusUpdate update;std::string sequence,stage,task,attempt;
        require(bool(in>>sequence),"missing task status sequence");update.sequence=integer(sequence,UINT64_MAX);
        update.identity.query_id=quoted(in);
        require(bool(in>>stage>>task>>attempt>>update.state),"missing task status identity/state");
        update.identity.stage_id=static_cast<uint32_t>(integer(stage,UINT32_MAX));
        update.identity.task_id=static_cast<uint32_t>(integer(task,UINT32_MAX));
        update.identity.attempt_id=static_cast<uint32_t>(integer(attempt,UINT32_MAX));
        result.push_back(std::move(update));
    }
    finish(in);(void)encode_task_status_updates(result);return result;
}

namespace {
// TaskSpec is checked by its encoder/decoder. Validate only RemoteTask's own
// envelope here; decoding must not serialize the checked LocalPlan again.
void validate_remote_envelope(const RemoteTask &task) {
    require(task.files.size() == task.spec.inputs.size(), "input reference count mismatch");
    const auto key = remote_task_key(task.spec.identity);
    for (const auto &port : task.spec.output_ports) {
        const auto partition = partitioned_output(port.layout) ? port.buckets - 1 : port.partition;
        require(valid_key(key + output_suffix(task.spec.operation, port.port, partition)), "output artifact key too long");
    }
    for (const auto &entry : task.input_sha256) {
        require(entry.first < task.files.size() && task.files[entry.first].origin == InputOrigin::ExchangeOutput &&
            !task.spec.inputs[entry.first].empty && task.spec.inputs[entry.first].uri.empty(), "invalid Exchange digest index");
        require(entry.second.size() == 64 && entry.second.find_first_not_of("0123456789abcdef") == std::string::npos,
            "invalid Exchange digest");
    }
    for (const auto &entry : task.broadcast_inputs) {
        if (!task.input_sha256.empty()) require(task.input_sha256.count(entry.first) && task.input_sha256.at(entry.first)==entry.second, "cache digest differs from selected input");
        require(task.spec.operation == TaskOperation::LocalPlan && entry.first < task.files.size(), "invalid broadcast input index");
        const auto &input = task.spec.inputs[entry.first];
        require(!input.empty && input.uri.empty() && !input.range && task.files[entry.first].origin == InputOrigin::ExchangeOutput,
            "broadcast requires a whole Exchange block");
        require(entry.second.size() == 64 && entry.second.find_first_not_of("0123456789abcdef") == std::string::npos,
            "invalid broadcast input digest");
    }
    for (size_t i = 0; i < task.files.size(); ++i) {
        const auto &file = task.files[i];
        if (!task.spec.inputs[i].uri.empty() || task.spec.inputs[i].empty) {
            require(file.key.empty() && !file.owner.port && !file.bytes && file.fallback_key.empty() && !file.fallback.port && file.origin == InputOrigin::Unknown,
                    "object input cannot carry network source");
            continue;
        }
        require(file.origin == InputOrigin::Unknown || file.origin == InputOrigin::CoordinatorSource || file.origin == InputOrigin::ExchangeOutput,
            "invalid input origin");
        require(valid_key(file.key) && file.owner.port && file.bytes == task.spec.inputs[i].bytes,
                "invalid remote input");
        require(file.fallback_key.empty() || (valid_key(file.fallback_key) && file.fallback.port), "invalid fallback");
    }
    if (task.publication) {
        const auto &target = *task.publication;
        require(is_table_output(task.spec), "publication requires table output");
        require(target.catalog.port && !target.request_id.empty() && target.request_id.size() <= 16384 &&
            target.request_id.find('\0') == std::string::npos, "invalid publication target");
        Endpoint::parse(target.catalog.str()); validate_s3_uri(target.uri);
    }
    if (!task.broadcast_inputs.empty() || !task.registration.empty() || !task.native_write.empty())
        require(task.registration.empty() || valid_key(task.registration), "invalid cluster registration");
    if (!task.native_write.empty())
        require(!task.publication && is_table_output(task.spec) && task.native_write.size() <= 16384 && task.native_write.find('\0') == std::string::npos, "invalid native write context");
}
}
std::string encode_remote_task(const RemoteTask &task) {
    const auto spec = encode_task_spec(task.spec);
    validate_remote_envelope(task);
    std::ostringstream out;
    const bool verified = !task.input_sha256.empty();
    const bool broadcast = !task.broadcast_inputs.empty();
    const bool classified = verified || broadcast || !task.native_write.empty() || !task.registration.empty() || std::any_of(task.files.begin(), task.files.end(), [](const auto &file) { return file.origin != InputOrigin::Unknown; });
    const bool objects = classified || task.publication.has_value() || std::any_of(task.spec.inputs.begin(), task.spec.inputs.end(), [](const auto &input) { return !input.uri.empty() || input.empty; });
    out << "CSPARK_REMOTE " << (verified ? 8 : broadcast ? 7 : (!task.native_write.empty() ? 6 : (!task.registration.empty() ? 5 : (classified ? 4 : (task.publication ? 3 : (objects ? 2 : 1)))))) << '\n' << std::quoted(spec) << '\n' << task.files.size() << '\n';
    for (size_t i = 0; i < task.files.size(); ++i) {
        const auto &file = task.files[i];
        if (!task.spec.inputs[i].uri.empty() || task.spec.inputs[i].empty) {
            out << (task.spec.inputs[i].empty ? "empty\n" : "object\n"); continue;
        }
        if (objects) out << "file ";
        if (classified) out << (file.origin == InputOrigin::CoordinatorSource ? "source " :
            (file.origin == InputOrigin::ExchangeOutput ? "exchange " : "unknown "));
        out << std::quoted(file.owner.str()) << ' ' << std::quoted(file.key) << ' ' << file.bytes << ' '
            << std::quoted(file.fallback_key.empty() ? "" : file.fallback.str()) << ' ' << std::quoted(file.fallback_key) << '\n';
    }
    if (classified) out << "has_publication " << (task.publication ? 1 : 0) << '\n';
    if (task.publication) {
        const auto &target = *task.publication;
        out << "publication " << std::quoted(target.catalog.str()) << ' ' << std::quoted(target.request_id) << ' '
            << std::quoted(target.uri) << '\n';
    }
    if (verified || broadcast || !task.registration.empty() || !task.native_write.empty())
        out << "registration " << std::quoted(task.registration) << '\n';
    if (!verified && !task.native_write.empty()) out << "native_write " << std::quoted(task.native_write) << '\n';
    if (broadcast && !verified) {
        out << "broadcast_inputs " << task.broadcast_inputs.size() << '\n';
        for (const auto &entry : task.broadcast_inputs) out << entry.first << ' ' << std::quoted(entry.second) << '\n';
    }
    if (verified) {
        out << "input_sha256 " << task.input_sha256.size() << '\n';
        for (const auto &entry : task.input_sha256) out << entry.first << ' ' << std::quoted(entry.second) << '\n';
        out << "cache_inputs " << task.broadcast_inputs.size() << '\n';
        for (const auto &entry : task.broadcast_inputs) out << entry.first << ' ' << std::quoted(entry.second) << '\n';
        out << "native_write " << std::quoted(task.native_write) << '\n';
    }
    return out.str();
}

RemoteTask decode_remote_task(const std::string &text) {
    std::istringstream in(text);
    std::string name, version, count;
    require(bool(in >> name >> version) && name == "CSPARK_REMOTE" && (version == "1" || version == "2" || version == "3" || version == "4" || version == "5" || version == "5" || version == "6" || (version == "7" || version == "8")), "unsupported remote task");
    RemoteTask task;
    task.spec = decode_task_spec(quoted(in));
    require(bool(in >> count), "missing input count");
    auto size = integer(count, 10000);
    require(size == task.spec.inputs.size(), "input reference count mismatch");
    for (uint64_t i = 0; i < size; ++i) {
        if (version != "1") {
            std::string kind; in >> kind;
            if (kind == "object" || kind == "empty") {
                require(kind == "empty" ? task.spec.inputs[i].empty : !task.spec.inputs[i].uri.empty(), "source marker mismatch");
                task.files.push_back({}); continue;
            }
            require(kind == "file" && task.spec.inputs[i].uri.empty() && !task.spec.inputs[i].empty, "invalid file marker");
        } else require(task.spec.inputs[i].uri.empty() && !task.spec.inputs[i].empty, "object input requires remote v2");
        RemoteFile file;
        if (version == "4" || version == "5" || version == "6" || (version == "7" || version == "8")) {
            std::string origin; in >> origin;
            require(origin == "source" || origin == "exchange" || origin == "unknown", "invalid input origin");
            file.origin = origin == "source" ? InputOrigin::CoordinatorSource :
                (origin == "exchange" ? InputOrigin::ExchangeOutput : InputOrigin::Unknown);
        }
        file.owner = Endpoint::parse(quoted(in));
        file.key = quoted(in);
        std::string bytes;
        require(bool(in >> bytes), "missing input bytes");
        file.bytes = integer(bytes, UINT64_MAX);
        auto fallback = quoted(in);
        file.fallback_key = quoted(in);
        if (!fallback.empty()) file.fallback = Endpoint::parse(fallback);
        task.files.push_back(std::move(file));
    }
    bool has_publication = version == "3";
    if (version == "4" || version == "5" || version == "6" || (version == "7" || version == "8")) {
        std::string marker, flag; in >> marker >> flag;
        require(marker == "has_publication" && (flag == "0" || flag == "1"), "invalid publication flag");
        has_publication = flag == "1";
    }
    if (has_publication) {
        std::string marker; in >> marker; require(marker == "publication", "missing publication target");
        RemoteTableWrite target; target.catalog = Endpoint::parse(quoted(in));
        target.request_id = quoted(in); target.uri = quoted(in); task.publication = std::move(target);
    }
    if (version == "5" || version == "6" || (version == "7" || version == "8")) {
        std::string marker; in >> marker; require(marker == "registration", "missing cluster registration");
        task.registration = quoted(in); require(((version == "6" || (version == "7" || version == "8")) && task.registration.empty()) || valid_key(task.registration), "invalid cluster registration");
    }
    if (version == "6") {
        std::string marker; in >> marker; require(marker == "native_write", "missing native write context");
        task.native_write = quoted(in); require(!task.native_write.empty(), "empty native write context");
    }
    if (version == "7") {
        std::string marker, size; in >> marker >> size;
        require(marker == "broadcast_inputs", "missing broadcast inputs");
        const auto count = integer(size, 10000); require(count > 0, "empty broadcast inputs");
        for (uint64_t i = 0; i < count; ++i) {
            std::string index; require(bool(in >> index), "missing broadcast index");
            const auto value = static_cast<uint32_t>(integer(index, UINT32_MAX));
            require(task.broadcast_inputs.emplace(value, quoted(in)).second, "duplicate broadcast index");
        }
    }
    if (version == "8") {
        for (const auto &marker : {"input_sha256", "cache_inputs"}) {
            std::string name, count; require(bool(in >> name >> count) && name == marker, "missing input digest map");
            auto &values = name == "input_sha256" ? task.input_sha256 : task.broadcast_inputs;
            for (uint64_t n = integer(count,10000); n; --n) {
                std::string index; require(bool(in >> index), "missing input digest index");
                const auto key = static_cast<uint32_t>(integer(index,UINT32_MAX));
                require(values.emplace(key,quoted(in)).second, "duplicate input digest index");
            }
        }
        std::string marker; require(bool(in >> marker) && marker == "native_write", "missing native write context");
        task.native_write = quoted(in);
        for (size_t i=0;i<task.files.size();++i)
            require(task.files[i].origin!=InputOrigin::ExchangeOutput || task.input_sha256.count(static_cast<uint32_t>(i)),
                "selected Exchange input lacks digest");
    } else task.input_sha256 = task.broadcast_inputs;
    finish(in);
    validate_remote_envelope(task);
    return task;
}

} // namespace cspark
