#include "task_replay.hpp"
#include "task_snapshot.hpp"
#include "lemo/protocol/execution_capacity.hpp"
#include "lemo/protocol/remote_task.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/common/wire_text.hpp"
#include <algorithm>
#include <charconv>
#include <sstream>
#include <set>
#include <locale>
#include <string_view>

namespace lemo {
using namespace wire_text;
void validate_task_result_metadata(const TaskResultMetadata &value,const TaskIdentity &identity) {
    if(value.use_legacy) {require(!value.result && value.sha256.empty() && !value.observation_sequence,"invalid legacy result fallback");return;}
    require(value.result && value.result->identity==identity && value.observation_sequence,"task result identity/observation differs");
    // This success-only envelope has no failure/cancellation payload to mix.
    require(value.sha256.size()==value.result->outputs.size(),"output digest count mismatch");
    for(const auto &digest:value.sha256)require(digest.size()==64 && digest.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid output digest");
}
std::string remote_task_key(const TaskIdentity &id) {
    require(!id.query_id.empty() && id.query_id.size() <= 80, "query id must be 1..80 bytes");
    std::ostringstream out;
    out << 'q' << std::hex << std::setfill('0');
    for (unsigned char c : id.query_id) out << std::setw(2) << static_cast<unsigned int>(c);
    out << '-' << task_name(id);
    return out.str();
}

bool terminal_task_status(const std::string &state) {
    return state=="succeeded" || state=="failed" || state=="fetch_failed" || state=="cancelled" || state=="lost";
}
void validate_task_status_updates(const std::vector<TaskStatusUpdate> &updates) {
    require(updates.size()<=64,"too many task status updates");
    for(const auto &update:updates) {
        require(update.sequence && (update.state=="queued" || update.state=="running" || terminal_task_status(update.state)),"invalid task status update");
        require(update.identity.query_id.find('\0')==std::string::npos,"invalid task status query identity");
        (void)remote_task_key(update.identity);
    }
}

std::string broadcast_version(const RemoteTask &task, const BroadcastObject &object) {
    std::ostringstream out;
    out << (object.empty_blocks.empty()?"broadcast-parquet-v1 ":"broadcast-parquet-v2 ") << std::quoted(task.spec.identity.query_id) << ' ' << std::quoted(object.id);
    out << " schema " << object.schema.size();
    for (const auto &field : object.schema)
        out << ' ' << field.id << ' ' << std::quoted(field.name) << ' ' << static_cast<unsigned>(field.type.kind)
            << ' ' << field.type.precision << ' ' << field.type.scale << storage_type_suffix(field.type) << ' ' << field.nullable;
    out << " blocks " << object.blocks.size();
    for (const auto &block : object.blocks) {
        require(block.input < task.files.size() && task.input_sha256.count(block.input), "broadcast block lacks selected proof");
        out << ' ' << std::quoted(remote_task_key(block.producer)) << ' ' << std::quoted(block.incarnation)
            << ' ' << block.port << ' ' << block.partition << ' ' << task.files[block.input].bytes
            << ' ' << std::quoted(task.input_sha256.at(block.input));
        const auto &parts = task.files[block.input].parquet_parts;
        if (task.files[block.input].format == ShuffleFormat::DuckDB) out << " format duckdb";
        if (!parts.empty()) {
            out << " parts " << parts.size();
            for (const auto size : parts) out << ' ' << size;
        }
    }
    if(!object.empty_blocks.empty()) {
        out << " empty_blocks " << object.empty_blocks.size();
        for(const auto &block:object.empty_blocks) {
            require(block.input<task.spec.inputs.size() && task.spec.inputs[block.input].empty,"empty broadcast proof requires typed empty input");
            out << ' ' << std::quoted(remote_task_key(block.producer)) << ' ' << std::quoted(block.incarnation)
                << ' ' << block.port << ' ' << block.partition;
        }
    }
    return fingerprint_bytes(out.str()).sha256;
}

namespace {
bool disk_cache_artifact(std::string_view key) {
    constexpr std::string_view prefix = "disk-cache-";
    constexpr std::string_view suffix = "-data";
    if (key.size() <= prefix.size() + suffix.size() ||
        key.substr(0, prefix.size()) != prefix || key.substr(key.size() - suffix.size()) != suffix) return false;
    key.remove_prefix(prefix.size());
    key.remove_suffix(suffix.size());
    const auto number = [](std::string_view text, uint64_t &value) {
        if (text.empty() || (text.size() > 1 && text.front() == '0')) return false;
        const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
        return parsed.ec == std::errc{} && parsed.ptr == text.data() + text.size();
    };
    const auto first = key.find('-');
    const auto second = first == key.npos ? key.npos : key.find('-', first + 1);
    uint64_t id = 0, partition = 0, version = 0;
    return second != key.npos && number(key.substr(0, first), id) && id &&
        number(key.substr(first + 1, second - first - 1), partition) && partition < 4096 &&
        number(key.substr(second + 1), version) && version;
}

// TaskSpec is checked by its encoder/decoder. Validate only RemoteTask's own
// envelope here; decoding must not serialize the checked computation again.
void validate_remote_envelope(const RemoteTask &task) {
    validate_scan_key_domains(task.scan_keys, task.spec);
    require(task.input_checks.size() <= 10000, "too many Shuffle output checks");
    for (const auto &[index, check] : task.input_checks) {
        const auto &id = check.block.producer;
        require(index < task.files.size() && index < task.spec.inputs.size() &&
            task.files[index].origin == InputOrigin::ExchangeOutput && !task.spec.inputs[index].empty &&
            task.spec.inputs[index].uri.empty() && task.input_sha256.count(index), "invalid Shuffle check input");
        require(check.tracker.port && !check.tracker.host.empty() && id.query_id == task.spec.identity.query_id &&
            !check.block.incarnation.empty() && check.block.incarnation.size() <= 256 &&
            check.block.snapshot.empty(), "invalid concrete Shuffle check identity");
        (void)remote_task_key(id);
    }
    require(task.shuffle_reads.size() <= 10000, "too many shared Shuffle reads");
    std::set<uint32_t> shared_inputs;
    for (const auto &read : task.shuffle_reads) {
        require(read.input < task.spec.inputs.size() && shared_inputs.insert(read.input).second,
            "invalid/duplicate shared Shuffle input");
        const auto &input = task.spec.inputs[read.input];
        require(input.empty && input.uri.empty() && input.path.empty() && !input.range,
            "shared Shuffle requires a typed logical placeholder");
        require(read.tracker.port && !read.tracker.host.empty() && read.exchange &&
            read.snapshot.size() == 64 && read.snapshot.find_first_not_of("0123456789abcdef") == std::string::npos,
            "invalid shared Shuffle snapshot identity");
        require(read.map_begin < read.map_end && read.map_end <= max_execution_partitions &&
            read.bucket_begin < read.bucket_end && read.bucket_end <= 10000,
            "invalid shared Shuffle range");
        require(!task.input_sha256.count(read.input) && !task.broadcast_inputs.count(read.input),
            "shared Shuffle cannot also bind a concrete input");
    }

    require(task.files.size() == task.spec.inputs.size(), "input reference count mismatch");
    const auto key = remote_task_key(task.spec.identity);
    for (const auto &port : task.spec.output_ports) {
        const auto partition = partitioned_output(port.layout) ? port.buckets - 1 : port.partition;
        require(valid_key(key + output_suffix(port.port, partition)), "output artifact key too long");
    }
    for (const auto &entry : task.input_sha256) {
        require(entry.first < task.files.size() && !task.spec.inputs[entry.first].empty &&
            task.spec.inputs[entry.first].uri.empty(), "invalid input digest index");
        const auto &file = task.files[entry.first];
        require(file.origin == InputOrigin::ExchangeOutput ||
            (file.origin == InputOrigin::Unknown && disk_cache_artifact(file.key)), "invalid input digest origin");
        require(entry.second.size() == 64 && entry.second.find_first_not_of("0123456789abcdef") == std::string::npos,
            "invalid input digest");
    }
    for (const auto &entry : task.broadcast_inputs) {
        if (!task.input_sha256.empty()) require(task.input_sha256.count(entry.first) && task.input_sha256.at(entry.first)==entry.second, "cache digest differs from selected input");
        require(entry.first < task.files.size(), "invalid broadcast input index");
        const auto &input = task.spec.inputs[entry.first];
        require(!input.empty && input.uri.empty() && !input.range && task.files[entry.first].origin == InputOrigin::ExchangeOutput,
            "broadcast requires a whole Exchange block");
        require(entry.second.size() == 64 && entry.second.find_first_not_of("0123456789abcdef") == std::string::npos,
            "invalid broadcast input digest");
    }
    require(task.broadcasts.size() <= 128, "too many broadcast objects");
    std::set<uint32_t> covered,empty_covered;
    std::set<uint32_t> ports;
    for (const auto &object : task.broadcasts) {
        require(object.id.size()==64 && object.id.find_first_not_of("0123456789abcdef")==std::string::npos && object.version.size()==64 && object.blocks.size()+object.empty_blocks.size()<=10000,
            "invalid broadcast object identity");
        require(ports.insert(object.port).second, "duplicate broadcast port");
        validate_storage_schema(object.schema);
        std::vector<uint32_t> indices;
        for (const auto &block : object.blocks) {
            require(block.producer.query_id==task.spec.identity.query_id && valid_key(block.incarnation),
                "invalid broadcast producer identity");
            require(task.broadcast_inputs.count(block.input) && covered.insert(block.input).second,
                "invalid or repeated broadcast binding");
            indices.push_back(block.input);
        }
        for(const auto &block:object.empty_blocks) {
            require(block.producer.query_id==task.spec.identity.query_id && valid_key(block.incarnation) &&
                block.input<task.spec.inputs.size() && task.spec.inputs[block.input].empty && empty_covered.insert(block.input).second,
                "invalid or repeated empty broadcast proof");
            const auto port=std::find_if(task.spec.input_ports.begin(),task.spec.input_ports.end(),[&](const auto &p){return p.port==object.port;});
            require(port!=task.spec.input_ports.end() && std::find(port->inputs.begin(),port->inputs.end(),block.input)!=port->inputs.end(),
                "empty broadcast proof outside port");
        }
        const auto *fragment=task_native_fragment(task.spec);
        bool matched=false;
        for (const auto &port : task.spec.input_ports) if(port.port==object.port && fragment) {
            std::vector<uint32_t> nonempty;
            for(auto index:port.inputs)if(!task.spec.inputs.at(index).empty)nonempty.push_back(index);
            if(nonempty!=indices)continue;
            for(const auto &source:fragment->sources) if(source.port==port.port && source.schema==object.schema)matched=true;
        }
        require(matched, "broadcast object differs from complete input port/schema");
        require(object.version==broadcast_version(task,object), "broadcast version differs from selected content");
    }
    if(!task.broadcasts.empty())require(covered.size()==task.broadcast_inputs.size(), "incomplete broadcast objects");
    for (size_t i = 0; i < task.files.size(); ++i) {
        const auto &file = task.files[i];
        validate_parquet_parts(file.parquet_parts, file.bytes);
        if (file.format == ShuffleFormat::DuckDB)
            require(file.parquet_parts.empty() && file.bytes && task.spec.inputs[i].uri.empty() &&
                    !task.spec.inputs[i].empty, "invalid native Shuffle input");
        if (!file.parquet_parts.empty() || file.format == ShuffleFormat::DuckDB)
            require(file.origin == InputOrigin::ExchangeOutput && !task.spec.inputs[i].range,
                    "multipart input requires a whole Shuffle block");
        if (!task.spec.inputs[i].uri.empty() || task.spec.inputs[i].empty) {
            require(file.key.empty() && !file.owner.port && !file.bytes && file.fallback_key.empty() && !file.fallback.port && file.origin == InputOrigin::Unknown,
                    "object input cannot carry network source");
            continue;
        }
        require(file.origin == InputOrigin::Unknown || file.origin == InputOrigin::ExchangeOutput,
            "invalid input origin");
        if (disk_cache_artifact(file.key)) {
            const auto &input = task.spec.inputs[i];
            require(file.origin == InputOrigin::Unknown && file.format == ShuffleFormat::Parquet &&
                file.bytes && file.parquet_parts.empty() && file.fallback_key.empty() && !file.fallback.port &&
                !input.range && input.parquet_read_schema.empty() && task.input_sha256.count(static_cast<uint32_t>(i)),
                "disk cache input requires one complete verified Parquet artifact");
        }
        require(valid_key(file.key) && file.owner.port && file.bytes == task.spec.inputs[i].bytes,
                "invalid remote input");
        require(!disk_cache_artifact(file.fallback_key), "disk cache artifact cannot be a fallback input");
        require(file.fallback_key.empty() || (valid_key(file.fallback_key) && file.fallback.port), "invalid fallback");
    }
    if (!task.broadcast_inputs.empty() || !task.registration.empty())
        require(task.registration.empty() || valid_key(task.registration), "invalid cluster registration");
}
}
namespace {
void write_broadcast_replay_body(std::ostream &out,const BroadcastObject &object,bool empty_counts) {
    out << std::quoted(object.id) << ' ' << std::quoted(object.version) << ' ' << object.port << ' ' << object.schema.size() << '\n';
    for(const auto &f:object.schema)out << f.id << ' ' << std::quoted(f.name) << ' ' << unsigned(f.type.kind)
        << ' ' << f.type.precision << ' ' << f.type.scale << storage_type_suffix(f.type) << ' ' << f.nullable << '\n';
    out << object.blocks.size() << '\n';
    for(const auto &b:object.blocks)out << b.input << ' ' << std::quoted(b.producer.query_id) << ' '
        << b.producer.stage_id << ' ' << b.producer.task_id << ' ' << b.producer.attempt_id << ' '
        << std::quoted(b.incarnation) << ' ' << b.port << ' ' << b.partition << '\n';
    if(empty_counts) {
        out << object.empty_blocks.size() << '\n';
        for(const auto &b:object.empty_blocks)out << b.input << ' ' << std::quoted(b.producer.query_id) << ' '
            << b.producer.stage_id << ' ' << b.producer.task_id << ' ' << b.producer.attempt_id << ' '
            << std::quoted(b.incarnation) << ' ' << b.port << ' ' << b.partition << '\n';
    }
}
} // namespace
std::string encode_broadcast_replay_body(const BroadcastObject &object,bool empty_counts) {
    std::ostringstream out;write_broadcast_replay_body(out,object,empty_counts);return out.str();
}
namespace {
void write_remote_task(std::ostringstream &out,const RemoteTask &task,
    const std::function<void(std::ostringstream &)> &spec,
    const std::function<void(std::ostringstream &,size_t,const BroadcastObject &,bool)> &broadcast_body = {}) {
    validate_remote_envelope(task);
    const bool checking = !task.input_checks.empty();
    const bool formatted = checking || std::any_of(task.files.begin(), task.files.end(),
        [](const auto &file) { return file.format != ShuffleFormat::Parquet; });
    const bool multipart = formatted || std::any_of(task.files.begin(), task.files.end(),
        [](const auto &file) { return !file.parquet_parts.empty(); });
    const bool shared_v12 = multipart || !task.shuffle_reads.empty();
    const bool scan_v11 = shared_v12 || !task.scan_keys.empty();
    const bool objects_v9 = scan_v11 || !task.broadcasts.empty();
    const bool objects_v10=scan_v11 || std::any_of(task.broadcasts.begin(),task.broadcasts.end(),[](const auto &object){return !object.empty_blocks.empty();});
    const bool verified = objects_v9 || !task.input_sha256.empty();
    const bool broadcast = !task.broadcast_inputs.empty();
    const bool classified = verified || broadcast || !task.registration.empty() || std::any_of(task.files.begin(), task.files.end(), [](const auto &file) { return file.origin != InputOrigin::Unknown; });
    const bool objects = classified || std::any_of(task.spec.inputs.begin(), task.spec.inputs.end(), [](const auto &input) { return !input.uri.empty() || input.empty; });
    out << "LEMO_REMOTE " << (checking ? 15 : formatted ? 14 : multipart ? 13 : shared_v12 ? 12 : scan_v11 ? 11 : objects_v10 ? 10 : objects_v9 ? 9 : verified ? 8 : broadcast ? 7 : (!task.registration.empty() ? 5 : (classified ? 4 : (objects ? 2 : 1)))) << '\n';
    spec(out);out << '\n' << task.files.size() << '\n';
    for (size_t i = 0; i < task.files.size(); ++i) {
        const auto &file = task.files[i];
        if (!task.spec.inputs[i].uri.empty() || task.spec.inputs[i].empty) {
            out << (task.spec.inputs[i].empty ? "empty\n" : "object\n"); continue;
        }
        if (objects) out << "file ";
        if (classified) out << (file.origin == InputOrigin::ExchangeOutput ? "exchange " : "unknown ");
        out << std::quoted(file.owner.str()) << ' ' << std::quoted(file.key) << ' ' << file.bytes << ' '
            << std::quoted(file.fallback_key.empty() ? "" : file.fallback.str()) << ' ' << std::quoted(file.fallback_key);
        if (formatted) out << ' ' << static_cast<unsigned>(file.format);
        if (multipart) {
            out << ' ' << file.parquet_parts.size();
            for (const auto size : file.parquet_parts) out << ' ' << size;
        }
        out << '\n';
    }
    if (classified) out << "has_publication 0\n";
    if (verified || broadcast || !task.registration.empty())
        out << "registration " << std::quoted(task.registration) << '\n';
    if (broadcast && !verified) {
        out << "broadcast_inputs " << task.broadcast_inputs.size() << '\n';
        for (const auto &entry : task.broadcast_inputs) out << entry.first << ' ' << std::quoted(entry.second) << '\n';
    }
    if (verified) {
        out << "input_sha256 " << task.input_sha256.size() << '\n';
        for (const auto &entry : task.input_sha256) out << entry.first << ' ' << std::quoted(entry.second) << '\n';
        out << "cache_inputs " << task.broadcast_inputs.size() << '\n';
        for (const auto &entry : task.broadcast_inputs) out << entry.first << ' ' << std::quoted(entry.second) << '\n';
        // Preserve the Remote8 text layout with an empty retired slot.
        out << "native_write " << std::quoted(std::string{}) << '\n';
    }
    if(objects_v9) {
        out << "broadcast_objects " << task.broadcasts.size() << '\n';
        for(size_t i=0;i<task.broadcasts.size();++i) {
            const auto &object=task.broadcasts[i];
            if(broadcast_body)broadcast_body(out,i,object,objects_v10);
            else write_broadcast_replay_body(out,object,objects_v10);
        }
    }
    if(scan_v11) out << "scan_keys " << std::quoted(encode_scan_key_domains(task.scan_keys)) << '\n';
    if (shared_v12) {
        out << "shuffle_reads " << task.shuffle_reads.size() << '\n';
        for (const auto &read : task.shuffle_reads)
            out << read.input << ' ' << std::quoted(read.tracker.str()) << ' ' << std::quoted(read.snapshot)
                << ' ' << read.stage << ' ' << read.port << ' ' << read.exchange
                << ' ' << read.map_begin << ' ' << read.map_end
                << ' ' << read.bucket_begin << ' ' << read.bucket_end << ' ' << read.broadcast << '\n';
    }
    if (checking) {
        out << "input_checks " << task.input_checks.size() << '\n';
        for (const auto &[index, check] : task.input_checks) {
            const auto &id = check.block.producer;
            out << index << ' ' << std::quoted(check.tracker.str()) << ' ' << std::quoted(id.query_id)
                << ' ' << id.stage_id << ' ' << id.task_id << ' ' << id.attempt_id
                << ' ' << std::quoted(check.block.incarnation) << ' ' << check.block.port << ' ' << check.block.bucket << '\n';
        }
    }
}
} // namespace
std::string encode_remote_task(const RemoteTask &task) {
    const auto encoded=encode_task_spec(task.spec);
    std::ostringstream out;write_remote_task(out,task,[&](auto &target){target<<std::quoted(encoded);});return out.str();
}
TaskReplayProof make_task_replay(const RemoteTask &task,const TaskReplayShare &share,const TaskReplayBody &prepared,const TaskReplayComputation &computation) {
    const auto *fragment = task_native_fragment(task.spec);
    if(!share || !task.spec.computation_base || (fragment && task_has_metrics(task.spec)))
        return TaskReplayProof(encode_remote_task(task));
    std::vector<TaskReplayProof::Bytes> pieces;bool refused=false;
    const auto flush=[&](std::ostringstream &out) {
        auto text=out.str();out.str("");if(!text.empty())pieces.push_back(std::make_shared<const std::string>(std::move(text)));
    };
    std::ostringstream out;
    write_remote_task(out,task,[&](auto &target) {
        const auto spec=task_text_parts(task.spec);
        target<<'"'<<replay_bytes(spec.prefix,true);flush(target);
        const auto build=[&] {return share(*spec.computation,true);};
        auto bytes=computation?computation(task,build):build();
        if(!bytes)refused=true;else pieces.push_back(std::move(bytes));
        target<<replay_bytes(spec.suffix,true)<<'"';
    },[&](auto &target,size_t index,const BroadcastObject &object,bool empty_counts) {
        if(refused)return;
        flush(target);
        const auto build=[&] {return share(encode_broadcast_replay_body(object,empty_counts),false);};
        auto bytes=prepared?prepared(task,index,empty_counts,build):build();
        if(!bytes)refused=true;
        else pieces.push_back(std::move(bytes));
    });
    flush(out);
    // The complete codec remains the legal path for refused/oversized sharing.
    if(refused || pieces.size()>256)return TaskReplayProof(encode_remote_task(task));
    return TaskReplayProof(std::move(pieces));
}

RemoteTask decode_remote_task(const std::string &text) {
    std::istringstream in(text);
    std::string name, version, count;
    require(bool(in >> name >> version) && name == "LEMO_REMOTE", "invalid remote task header");
    const bool checking = version == "15";
    const bool formatted = checking || version == "14";
    const bool multipart = formatted || version == "13";
    if (multipart) version = "12";
    require((version == "1" || version == "2" || version == "4" || version == "5" || version == "7" || (version == "8" || version == "9" || (version == "10" || (version == "11" || version == "12")))), "unsupported remote task");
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
        if (version == "4" || version == "5" || version == "7" || (version == "8" || version == "9" || (version == "10" || (version == "11" || version == "12")))) {
            std::string origin; in >> origin;
            require(origin == "exchange" || origin == "unknown", "retired or invalid input origin");
            file.origin = origin == "exchange" ? InputOrigin::ExchangeOutput : InputOrigin::Unknown;
        }
        file.owner = Endpoint::parse(quoted(in));
        file.key = quoted(in);
        std::string bytes;
        require(bool(in >> bytes), "missing input bytes");
        file.bytes = integer(bytes, UINT64_MAX);
        auto fallback = quoted(in);
        file.fallback_key = quoted(in);
        if (!fallback.empty()) file.fallback = Endpoint::parse(fallback);
        if (formatted) {
            std::string format;
            require(bool(in >> format), "missing Shuffle format");
            file.format = static_cast<ShuffleFormat>(integer(format, 1));
        }
        if (multipart) {
            std::string count;
            require(bool(in >> count), "missing Parquet part count");
            for (auto n = integer(count, 10000); n; --n) {
                std::string part;
                require(bool(in >> part), "missing Parquet part size");
                file.parquet_parts.push_back(integer(part, UINT64_MAX));
            }
        }
        task.files.push_back(std::move(file));
    }
    if (version == "4" || version == "5" || version == "7" || (version == "8" || version == "9" || (version == "10" || (version == "11" || version == "12")))) {
        std::string marker, flag; in >> marker >> flag;
        require(marker == "has_publication" && flag == "0", "retired or invalid publication flag");
    }
    if (version == "5" || version == "7" || (version == "8" || version == "9" || (version == "10" || (version == "11" || version == "12")))) {
        std::string marker; in >> marker; require(marker == "registration", "missing cluster registration");
        task.registration = quoted(in); require(((version == "7" || (version == "8" || version == "9" || (version == "10" || (version == "11" || version == "12")))) && task.registration.empty()) || valid_key(task.registration), "invalid cluster registration");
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
    if ((version == "8" || version == "9" || (version == "10" || (version == "11" || version == "12")))) {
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
        require(quoted(in).empty(), "retired native write context");
        for (size_t i=0;i<task.files.size();++i)
            require(task.files[i].origin!=InputOrigin::ExchangeOutput || task.input_sha256.count(static_cast<uint32_t>(i)),
                "selected Exchange input lacks digest");
    } else task.input_sha256 = task.broadcast_inputs;
    if(version=="9" || version=="10" || (version=="11" || version=="12")) {
        const auto number=[&](uint64_t maximum) {std::string n;require(bool(in>>n),"missing broadcast field");return integer(n,maximum);};
        std::string marker;require(bool(in>>marker) && marker=="broadcast_objects","missing broadcast objects");
        const auto count=number(128);require(count>0 || (version=="11" || version=="12"),"empty broadcast objects");
        for(uint64_t i=0;i<count;++i) {
            BroadcastObject object;object.id=quoted(in);object.version=quoted(in);object.port=number(UINT32_MAX);
            for(uint64_t n=number(10000);n;--n) {
                StorageField f;f.id=number(UINT32_MAX);f.name=quoted(in);f.type.kind=static_cast<StorageTypeId>(number(unsigned(StorageTypeId::InternalList)));
                f.type.precision=number(38);f.type.scale=number(38);read_storage_type_suffix(in,f.type);f.nullable=number(1);object.schema.push_back(std::move(f));
            }
            for(uint64_t n=number(10000);n;--n) {
                BroadcastBlock b;b.input=number(UINT32_MAX);b.producer.query_id=quoted(in);b.producer.stage_id=number(UINT32_MAX);
                b.producer.task_id=number(UINT32_MAX);b.producer.attempt_id=number(UINT32_MAX);b.incarnation=quoted(in);
                b.port=number(UINT32_MAX);b.partition=number(UINT32_MAX);object.blocks.push_back(std::move(b));
            }
            if(version=="10" || (version=="11" || version=="12"))for(uint64_t n=number(10000);n;--n) {
                BroadcastBlock b;b.input=number(UINT32_MAX);b.producer.query_id=quoted(in);b.producer.stage_id=number(UINT32_MAX);
                b.producer.task_id=number(UINT32_MAX);b.producer.attempt_id=number(UINT32_MAX);b.incarnation=quoted(in);
                b.port=number(UINT32_MAX);b.partition=number(UINT32_MAX);object.empty_blocks.push_back(std::move(b));
            }
            task.broadcasts.push_back(std::move(object));
        }
    }
    if((version=="11" || version=="12")) { require(bool(in >> name) && name=="scan_keys", "missing scan keys"); task.scan_keys=decode_scan_key_domains(quoted(in)); }
    if (version == "12") {
        require(bool(in >> name) && name == "shuffle_reads", "missing shared Shuffle reads");
        const auto number = [&](uint64_t maximum) { std::string text; require(bool(in >> text),"missing shared Shuffle field"); return integer(text,maximum); };
        const auto count = number(10000); require(count || multipart,"empty shared Shuffle reads");
        for (uint64_t i = 0; i < count; ++i) {
            RemoteShuffleRead read;
            read.input = number(UINT32_MAX); read.tracker = Endpoint::parse(quoted(in)); read.snapshot = quoted(in);
            read.stage = number(UINT32_MAX); read.port = number(UINT32_MAX); read.exchange = number(UINT32_MAX);
            read.map_begin = number(max_execution_partitions); read.map_end = number(max_execution_partitions);
            read.bucket_begin = number(10000); read.bucket_end = number(10000);
            read.broadcast = number(1);
            task.shuffle_reads.push_back(std::move(read));
        }
    }
    if (checking) {
        require(bool(in >> name) && name == "input_checks", "missing Shuffle output checks");
        const auto number = [&](uint64_t maximum) { std::string text; require(bool(in >> text),"missing Shuffle check field"); return integer(text,maximum); };
        for (uint64_t n = number(10000); n; --n) {
            const auto index = number(UINT32_MAX);
            ShuffleOutputCheck check; check.tracker = Endpoint::parse(quoted(in));
            auto &id = check.block.producer; id.query_id = quoted(in);
            id.stage_id = number(UINT32_MAX); id.task_id = number(UINT32_MAX); id.attempt_id = number(UINT32_MAX);
            check.block.incarnation = quoted(in); check.block.port = number(UINT32_MAX); check.block.bucket = number(UINT32_MAX);
            require(task.input_checks.emplace(index,std::move(check)).second,"duplicate Shuffle check input");
        }
    }
    finish(in);
    validate_remote_envelope(task);
    return task;
}

namespace {
void normalize_remote_envelope(RemoteTask &task) {
    validate_remote_envelope(task);
    for (auto &read : task.shuffle_reads) read.tracker=Endpoint::parse(read.tracker.str());
    for (auto &[index, check] : task.input_checks) check.tracker=Endpoint::parse(check.tracker.str());
    // Match the Remote decoder's canonical values and endpoint checks. Source
    // placeholders and absent fallbacks have no serialized endpoint fields.
    for (size_t i = 0; i < task.files.size(); ++i) {
        auto &file = task.files[i];
        if (!task.spec.inputs[i].uri.empty() || task.spec.inputs[i].empty) {
            file = {};
            continue;
        }
        file.owner = Endpoint::parse(file.owner.str());
        file.fallback = file.fallback_key.empty() ? Endpoint{} : Endpoint::parse(file.fallback.str());
    }
    if (!task.input_sha256.empty()) {
        for (size_t i = 0; i < task.files.size(); ++i)
            require(task.files[i].origin != InputOrigin::ExchangeOutput ||
                task.input_sha256.count(static_cast<uint32_t>(i)), "selected Exchange input lacks digest");
    } else task.input_sha256 = task.broadcast_inputs;
}
RemoteTask normalize_remote_snapshot(RemoteTask task, std::optional<size_t> *bytes) {
    auto normalized = task_snapshot_detail::normalize(task.spec);
    task.spec = std::move(normalized.spec);
    normalize_remote_envelope(task);
    if (bytes) *bytes = normalized.text_bytes;
    return task;
}
} // namespace
RemoteTask make_remote_task_snapshot(RemoteTask task) {
    return normalize_remote_snapshot(std::move(task), nullptr);
}
CheckedRemoteTaskSnapshot CheckedRemoteTaskSnapshot::prepare(RemoteTask task) {
    std::optional<size_t> bytes;
    auto normalized = normalize_remote_snapshot(std::move(task), &bytes);
    return CheckedRemoteTaskSnapshot(std::move(normalized), bytes);
}
const std::shared_ptr<const RemoteTask> &CheckedRemoteTaskSnapshot::task() const {
    require(bool(task_), "empty checked RemoteTask snapshot");
    return task_;
}
RemoteAttemptSnapshot CheckedRemoteTaskSnapshot::bind_attempt(uint32_t attempt, std::string registration, AttemptLogContext context) const {
    auto bound = *task();
    bound.spec.identity.attempt_id = attempt;
    bound.registration = std::move(registration); bound.log_context = std::move(context);
    return RemoteAttemptSnapshot(std::move(bound), text_bytes_, task_->spec.identity.attempt_id);
}
std::shared_ptr<const RemoteTask> RemoteAttemptSnapshot::finish() && {
    if (!text_bytes_ || std::locale() != std::locale::classic()) return std::make_shared<const RemoteTask>(make_remote_task_snapshot(std::move(task_)));
    task_snapshot_detail::validate_attempt(task_.spec, *text_bytes_, original_attempt_);
    validate_remote_envelope(task_);
    return std::make_shared<const RemoteTask>(std::move(task_));
}

const char *task_failure_category_name(TaskFailureCategory category) {
    switch(category) {
    case TaskFailureCategory::Execution: return "execution";
    case TaskFailureCategory::Fetch: return "fetch";
    case TaskFailureCategory::Infrastructure: return "infrastructure";
    }
    throw std::invalid_argument("invalid task failure category");
}
const char *engine_error_phase_name(EngineErrorPhase phase) {
    switch(phase) {
    case EngineErrorPhase::Prepare: return "prepare";
    case EngineErrorPhase::Pending: return "pending";
    case EngineErrorPhase::Execute: return "execute";
    case EngineErrorPhase::Fetch: return "fetch";
    }
    throw std::invalid_argument("invalid engine error phase");
}
void validate_task_failure(const TaskFailure &failure) {
    switch(failure.category) {
    case TaskFailureCategory::Execution:
    case TaskFailureCategory::Infrastructure:
        require(!failure.input && !failure.shuffle,"non-fetch failure carries input identity");break;
    case TaskFailureCategory::Fetch:
        require(failure.input && *failure.input<10000,"fetch failure requires input identity");break;
    default: throw std::invalid_argument("invalid task failure category");
    }
    if (failure.shuffle) {
        const auto &block = *failure.shuffle;
        require(failure.category == TaskFailureCategory::Fetch && block.snapshot.size() == 64 &&
            block.snapshot.find_first_not_of("0123456789abcdef") == std::string::npos && valid_key(block.incarnation),
            "invalid shared Shuffle failure identity");
        (void)remote_task_key(block.producer);
    }
    if(failure.engine) {
        require(failure.category==TaskFailureCategory::Execution,"non-execution failure carries engine diagnostic");
        require(!failure.engine->engine.empty() && !failure.engine->version.empty(),"engine diagnostic lacks identity");
        engine_error_phase_name(failure.engine->phase);
    }
}
void validate_remote_status(const RemoteStatus &status) {
    const bool failed=status.state=="failed" || status.state=="fetch_failed" || status.state=="lost";
    require(failed || status.state=="queued" || status.state=="running" || status.state=="succeeded" ||
        status.state=="cancelled","invalid task state");
    require(bool(status.failure)==failed,"task failure/state mismatch");
    require(status.state=="cancelled" || status.cancellation_reason.empty(),"non-cancelled status carries cancellation reason");
    if(failed) {
        validate_task_failure(*status.failure);
        const auto expected=status.state=="failed" ? TaskFailureCategory::Execution :
            status.state=="fetch_failed" ? TaskFailureCategory::Fetch : TaskFailureCategory::Infrastructure;
        require(status.failure->category==expected,"task failure category/state mismatch");
    }
    require(!status.result || status.state=="succeeded","non-successful status carries result");
    require(status.state!="succeeded" || bool(status.result),"successful status lacks result");
}

} // namespace lemo
