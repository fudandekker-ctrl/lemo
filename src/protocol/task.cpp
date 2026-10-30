#include "cspark/protocol/task.hpp"
#include "cspark/storage/uri.hpp"
#include "cspark/storage/immutable_file.hpp"

#include <charconv>
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>
#include <tuple>

namespace cspark {
namespace fs = std::filesystem;
namespace {
constexpr uint64_t max_entries = 10000;

void require(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error("task protocol: " + message);
}

void field(std::istream &in, const char *name) {
    std::string actual;
    require(bool(in >> actual) && actual == name, std::string("expected field ") + name);
}

uint64_t number(std::istream &in, uint64_t maximum = std::numeric_limits<uint64_t>::max()) {
    std::string token;
    require(bool(in >> token), "missing integer");
    uint64_t value = 0;
    auto parsed = std::from_chars(token.data(), token.data() + token.size(), value);
    require(parsed.ec == std::errc{} && parsed.ptr == token.data() + token.size() && value <= maximum,
            "invalid integer " + token);
    return value;
}

std::string quoted(std::istream &in) {
    in >> std::ws;
    require(in.peek() == '"', "expected quoted string");
    std::string value;
    require(bool(in >> std::quoted(value)) && value.find('\0') == std::string::npos, "invalid string");
    return value;
}

void end(std::istream &in) {
    in >> std::ws;
    require(in.eof(), "unexpected trailing data");
}

std::string operation_name(TaskOperation operation) {
    switch (operation) {
    case TaskOperation::PartialSum: return "partial_sum";
    case TaskOperation::FinalSum: return "final_sum";
    case TaskOperation::PartitionRows: return "partition_rows";
    case TaskOperation::InnerJoin: return "inner_join";
    case TaskOperation::ScanProject: return "scan_project";
    case TaskOperation::HashProject: return "hash_project";
    case TaskOperation::JoinProject: return "join_project";
    case TaskOperation::WriteTable: return "write_table";
    case TaskOperation::BroadcastRows: return "broadcast_rows";
    case TaskOperation::LocalPlan: return "local_plan";
    }
    throw std::runtime_error("unsupported task operation");
}

TaskOperation operation(std::istream &in) {
    field(in, "operation");
    std::string name;
    in >> name;
    if (name == "local_plan") return TaskOperation::LocalPlan;
    if (name == "partial_sum") return TaskOperation::PartialSum;
    if (name == "final_sum") return TaskOperation::FinalSum;
    if (name == "partition_rows") return TaskOperation::PartitionRows;
    if (name == "inner_join") return TaskOperation::InnerJoin;
    if (name == "scan_project") return TaskOperation::ScanProject;
    if (name == "join_project") return TaskOperation::JoinProject;
    if (name == "write_table") return TaskOperation::WriteTable;
    if (name == "broadcast_rows") return TaskOperation::BroadcastRows;
    if (name == "hash_project") return TaskOperation::HashProject;
    throw std::runtime_error("task protocol: unsupported operation " + name);
}

void check_path(const fs::path &path) {
    require(path.is_absolute() && path == path.lexically_normal() && !path.filename().empty() &&
            path.string().find('\0') == std::string::npos, "expected normalized absolute file/directory path");
}

void check_identity(const TaskIdentity &id) {
    require(!id.query_id.empty() && id.query_id.find('\0') == std::string::npos, "invalid query identity");
}

void check_spec(const TaskSpec &spec) {
    check_identity(spec.identity);
    operation_name(spec.operation);
    if (spec.native_fragment) {
        require(spec.operation == TaskOperation::LocalPlan && !spec.local_plan && spec.legacy.empty(),
            "native fragment conflicts with other computation");
        validate_native_task_fragment(*spec.native_fragment);
        check_path(spec.output_directory);
        require(spec.inputs.size() <= max_entries && spec.input_ports.size() == spec.native_fragment->sources.size(),
            "native fragment input count mismatch");
        require(spec.output_ports.size() == 1 && spec.output_ports[0].port == 0, "native fragment requires one output port");
        const auto &output = spec.output_ports[0];
        require(output.partition == 0, "native output partition must be zero");
        if (output.layout == OutputLayout::Single)
            require(output.buckets == 1 && !output.key_field, "invalid native Single output");
        else {
            require(spec.native_fragment->format_version >= 2 && (output.layout == OutputLayout::Hash || (output.layout==OutputLayout::Range && spec.native_fragment->range && spec.native_fragment->range->role==NativeRangeRole::Route && output.buckets==spec.native_fragment->range->buckets)) &&
                output.buckets && output.buckets <= 4096, "unsupported native Hash output");
            require(std::any_of(spec.native_fragment->output_schema.begin(), spec.native_fragment->output_schema.end(),
                [&](const auto &f) { return f.id == output.key_field; }), "invalid native Hash key");
        }
        if(spec.native_fragment->range){const auto &range=*spec.native_fragment->range;
            if(range.role==NativeRangeRole::Route)require(output.layout==OutputLayout::Range && output.buckets==range.buckets && output.key_field==spec.native_fragment->output_schema[range.bucket_column].id,"native Range Route output layout");
            else require(output.layout==OutputLayout::Single,"native Range Sort/Bounds output layout");}
        if(spec.table_output) {
            const auto &table=*spec.table_output;validate_schema(table.schema);
            require(table.port==output.port && output.layout==OutputLayout::Single &&
                table.schema.size()==spec.native_fragment->output_schema.size(),"invalid native table output layout/width");
            for(size_t i=0;i<table.schema.size();++i)
                require(table.schema[i].id<=INT32_MAX && table.schema[i].type==spec.native_fragment->output_schema[i].type,
                    "native table output target type/field ID mismatch");
        }
        std::set<uint32_t> ports, indices;
        for (const auto &port : spec.input_ports) {
            require(ports.insert(port.port).second && !port.inputs.empty(), "invalid native input port");
            require(std::any_of(spec.native_fragment->sources.begin(), spec.native_fragment->sources.end(),
                [&](const auto &source) { return source.port == port.port; }), "unknown native input port");
            for (auto index : port.inputs) {
                require(index < spec.inputs.size() && indices.insert(index).second, "native input coverage/overlap");
                const auto &input = spec.inputs[index];
                if(input.range)require(!input.empty && input.range->begin<input.range->end && input.range->end<=uint64_t(INT64_MAX),
                    "invalid native file range");
                if (!input.uri.empty()) {
                    validate_object_uri(input.uri);
                    require(input.path.empty() && !input.bytes && !input.empty, "invalid native object input");
                    continue;
                }
                if (input.empty) require(port.inputs.size() == 1 && input.path.empty() && !input.bytes, "invalid native empty input");
                else check_path(input.path);
            }
        }
        require(indices.size() == spec.inputs.size(), "unassigned native input");
        return;
    }
    require(!spec.table_output || spec.operation == TaskOperation::LocalPlan, "table intent requires a fragment");
    check_path(spec.output_directory);
    require((!spec.inputs.empty() || (spec.operation==TaskOperation::LocalPlan && spec.local_plan && spec.local_plan->version>=35 && spec.local_plan->inputs.empty())) && spec.inputs.size() <= max_entries, "invalid input count");
    for (const auto &input : spec.inputs) if (input.range)
        require(spec.operation == TaskOperation::LocalPlan && !input.empty && input.range->begin < input.range->end &&
            input.range->end <= uint64_t(INT64_MAX), "invalid Parquet read range");
    if (spec.operation == TaskOperation::LocalPlan) {
        require(spec.local_plan.has_value() && spec.legacy.empty(), "typed task carries legacy computation");
        validate_local_plan(*spec.local_plan);
        require(spec.input_ports.size() == spec.local_plan->inputs.size() &&
            !spec.output_ports.empty() && spec.output_ports.size() <= spec.local_plan->outputs.size(), "port count differs from local plan");
        std::set<uint32_t> ports, indices;
        for (const auto &port : spec.input_ports) {
            require(ports.insert(port.port).second && !port.inputs.empty(), "invalid input port");
            require(std::any_of(spec.local_plan->inputs.begin(), spec.local_plan->inputs.end(),
                [&](const auto &p) { return p.id == port.port; }), "unknown input port");
            for (auto index : port.inputs) {
                require(index < spec.inputs.size() && indices.insert(index).second, "input coverage/overlap");
                const auto &input = spec.inputs[index];
                if (input.empty) require(port.inputs.size() == 1 && input.path.empty() && input.uri.empty() && !input.bytes, "invalid empty port");
                else if (!input.uri.empty()) {
                    validate_object_uri(input.uri);
                    require(input.path.empty() && !input.bytes, "invalid object input");
                } else check_path(input.path);
            }
        }
        require(indices.size() == spec.inputs.size(), "unassigned task input"); ports.clear();
        uint64_t total = 0;
        for (const auto &port : spec.output_ports) {
            require(ports.insert(port.port).second, "duplicate output port");
            auto output = std::find_if(spec.local_plan->outputs.begin(), spec.local_plan->outputs.end(), [&](const auto &p) { return p.id == port.port; });
            require(output != spec.local_plan->outputs.end(), "unknown output port");
            require(port.buckets > 0 && port.buckets <= max_entries && port.partition < port.buckets, "invalid output layout");
            require(port.layout!=OutputLayout::Range || spec.local_plan->version>=39,"range output requires LocalPlan v39");
            if (partitioned_output(port.layout)) {
                const auto node = std::find_if(spec.local_plan->nodes.begin(), spec.local_plan->nodes.end(), [&](const auto &n) { return n.id == output->node; });
                require(port.partition == 0 && std::any_of(node->schema.begin(), node->schema.end(), [&](const auto &f) { return f.id == port.key_field && (port.layout!=OutputLayout::Range || (f.type==DataType{} && !f.nullable)); }), "invalid hash output key");
                total += port.buckets;
            } else { require(port.layout == OutputLayout::Single && !port.key_field, "invalid single output layout"); ++total; }
        }
        for (const auto &output : spec.local_plan->outputs)
            require(!output.required || ports.count(output.id), "missing required output contract");
        if (spec.table_output) {
            const auto &table = *spec.table_output;
            validate_schema(table.schema);
            require(spec.output_ports.size() == 1 && spec.output_ports[0].port == table.port &&
                spec.output_ports[0].layout == OutputLayout::Single, "invalid table output layout");
            const auto output = std::find_if(spec.local_plan->outputs.begin(),spec.local_plan->outputs.end(),
                [&](const auto &port) { return port.id == table.port; });
            const auto node = std::find_if(spec.local_plan->nodes.begin(),spec.local_plan->nodes.end(),
                [&](const auto &node) { return node.id == output->node; });
            require(node->schema.size() == table.schema.size(), "table output width mismatch");
            for (size_t i = 0; i < table.schema.size(); ++i) {
                const auto &field = table.schema[i], &computed = node->schema[i];
                require(field.id <= INT32_MAX && field.id == computed.id && field.name == computed.name &&
                    field.type == computed.type, "table output field mismatch");
            }
        }
        require(total <= max_entries, "too many output blocks"); return;
    }
    require(!spec.local_plan && spec.input_ports.empty() && spec.output_ports.empty(), "typed fields on legacy task");
    require(!spec.legacy.local_sql.empty() && spec.legacy.local_sql.find('\0') == std::string::npos, "invalid local SQL");
    require(spec.legacy.partition_count > 0 && spec.legacy.partition_count <= max_entries &&
            spec.legacy.output_partition < spec.legacy.partition_count, "invalid partition rule");
    require(joins_inputs(spec.operation) ?
            spec.legacy.left_input_count > 0 && spec.legacy.left_input_count < spec.inputs.size() : spec.legacy.left_input_count == 0,
            "invalid left/right input boundary");
    require(spec.operation != TaskOperation::BroadcastRows || spec.legacy.output_partition == 0, "broadcast output must use partition zero");
    if (explicit_schema(spec.operation)) {
        validate_schema(spec.legacy.input_schema); validate_schema(spec.legacy.output_schema);
    } else require(spec.legacy.input_schema.empty() && spec.legacy.output_schema.empty(), "schema fields on legacy operation");
    if (spec.operation == TaskOperation::WriteTable)
        for (const auto &column : spec.legacy.output_schema) require(column.id <= INT32_MAX, "table field ID exceeds signed int");
    if (spec.operation == TaskOperation::JoinProject) validate_schema(spec.legacy.right_input_schema);
    else require(spec.legacy.right_input_schema.empty(), "right schema on single-input operation");
    if (spec.operation == TaskOperation::HashProject) find_column(spec.legacy.output_schema, spec.legacy.partition_key);
    else require(spec.legacy.partition_key.empty(), "partition key on non-hash operation");
    std::set<fs::path> paths;
    std::set<std::string> uris;
    for (const auto &input : spec.inputs) {
        if (input.empty) {
            require(spec.inputs.size() == 1 && input.path.empty() && input.uri.empty() && input.bytes == 0 &&
                    (spec.operation == TaskOperation::ScanProject || spec.operation == TaskOperation::HashProject || spec.operation == TaskOperation::WriteTable || spec.operation == TaskOperation::BroadcastRows), "invalid empty source");
            continue;
        }
        if (!input.uri.empty()) {
            validate_object_uri(input.uri);
            require(explicit_schema(spec.operation) && input.path.empty() && input.bytes == 0 && uris.insert(input.uri).second,
                    "invalid or duplicate object input");
            continue;
        }
        check_path(input.path);
        require(paths.insert(input.path).second, "duplicate input file");
    }
}

void schema(std::ostream &out, const char *name, const Schema &columns) {
    out << name << ' ' << columns.size() << '\n';
    for (const auto &column : columns)
        out << "column " << column.id << ' ' << std::quoted(column.name) << ' ' << static_cast<unsigned>(column.type.kind)
            << ' ' << column.type.precision << ' ' << column.type.scale << ' ' << column.nullable << '\n';
}
Schema schema(std::istream &in, const char *name) {
    field(in, name);
    const auto count = number(in, max_entries);
    Schema columns;
    for (uint64_t i = 0; i < count; ++i) {
        field(in, "column");
        const auto id = static_cast<uint32_t>(number(in, UINT32_MAX));
        const auto column_name = quoted(in);
        const auto kind = static_cast<TypeKind>(number(in, static_cast<uint32_t>(TypeKind::Last)));
        const auto precision = static_cast<uint32_t>(number(in, 38));
        const auto scale = static_cast<uint32_t>(number(in, 38));
        const bool nullable = number(in, 1);
        columns.push_back({id, column_name, {kind, precision, scale}, nullable});
    }
    validate_schema(columns);
    return columns;
}

std::string hex_payload(const std::string &payload) {
    constexpr char digits[] = "0123456789abcdef";
    std::string result; result.reserve(payload.size() * 2);
    for (unsigned char byte : payload) { result += digits[byte >> 4]; result += digits[byte & 15]; }
    return result;
}
std::string unhex_payload(const std::string &payload) {
    require(!payload.empty() && payload.size() <= 2 * 1024 * 1024 && payload.size() % 2 == 0, "native payload hex size");
    const auto digit = [](char c) -> unsigned {
        require((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'), "invalid native payload hex");
        return c <= '9' ? c - '0' : c - 'a' + 10;
    };
    std::string result; result.reserve(payload.size()/2);
    for (size_t i = 0; i < payload.size(); i += 2) result += char((digit(payload[i]) << 4) | digit(payload[i+1]));
    return result;
}
void native_fragment(std::ostream &out, const NativeTaskFragment &fragment) {
    out << "native_fragment " << fragment.format_version << ' ' << std::quoted(fragment.engine_version) << ' '
        << std::quoted(fragment.build_id) << ' ' << std::quoted(hex_payload(fragment.payload)) << '\n';
    out << "native_sources " << fragment.sources.size() << '\n';
    for (const auto &source : fragment.sources) {
        out << "native_source " << source.port << ' ' << std::quoted(source.identity) << '\n';
        schema(out, "native_schema", source.schema);
    }
    schema(out, "native_output", fragment.output_schema);
    if (fragment.format_version >= 2) {
        out << "native_partition " << unsigned(fragment.partitioning.scope) << ' ' << fragment.partitioning.keys.size() << '\n';
        for (const auto &key : fragment.partitioning.keys) out << "native_key " << key.port << ' ' << key.field << '\n';
    }
    if(fragment.format_version==8 || fragment.format_version==9)out<<"native_window "<<fragment.window<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==13)out<<"native_window_ranges "<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==14)out<<"native_values "<<fragment.values<<' '<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==15)out<<"native_subqueries "<<fragment.subqueries<<' '<<fragment.values<<' '<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==16)out<<"native_generators "<<fragment.generators<<' '<<fragment.subqueries<<' '<<fragment.values<<' '<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==17 || fragment.format_version==18)out<<"native_join_keys "<<fragment.join_keys<<' '<<(fragment.partitioning.broadcast?fragment.partitioning.broadcast->build_port:0)<<' '<<(fragment.partitioning.broadcast?fragment.partitioning.broadcast->probe_port:0)<<' '<<fragment.generators<<' '<<fragment.subqueries<<' '<<fragment.values<<' '<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.range){const auto &range=*fragment.range;out<<"native_range "<<unsigned(range.role)<<' '<<range.buckets<<' '<<range.data_port<<' '<<range.bounds_port<<' '<<range.bucket_column<<' '<<range.keys.size()<<'\n';
        for(const auto &key:range.keys)out<<"native_order_key "<<key.column_index<<' '<<key.descending<<' '<<key.nulls_first<<'\n';}
    if(fragment.format_version==12)out<<"native_window_values "<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==11)out<<"native_set_operations "<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==10)out<<"native_any_join "<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==9)out<<"native_window_frames "<<fragment.window_frames<<'\n';
    if(fragment.format_version==6 || fragment.format_version==7)out<<"native_composition "<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==5) {
        const auto &topn=*fragment.topn;
        out<<"native_topn "<<unsigned(topn.role)<<' '<<topn.limit<<' '<<topn.offset<<' '<<fragment.state_codec<<' '<<topn.keys.size()<<'\n';
        for(const auto &key:topn.keys)out<<"native_order_key "<<key.column_index<<' '<<key.descending<<' '<<key.nulls_first<<'\n';
    }
}
NativeTaskFragment native_fragment(std::istream &in) {
    NativeTaskFragment result;
    field(in, "native_fragment"); result.format_version = number(in, UINT32_MAX);
    result.engine_version = quoted(in); result.build_id = quoted(in); result.payload = unhex_payload(quoted(in));
    field(in, "native_sources"); const auto count = number(in, 128);
    for (uint64_t i = 0; i < count; ++i) {
        field(in, "native_source"); NativeTaskSource source; source.port = number(in, UINT32_MAX);
        source.identity = quoted(in); source.schema = schema(in, "native_schema"); result.sources.push_back(std::move(source));
    }
    result.output_schema = schema(in, "native_output");
    if (result.format_version >= 2) {
        field(in, "native_partition"); result.partitioning.scope = static_cast<NativePartitionScope>(number(in, result.format_version>=19?11:result.format_version>=18?9:result.format_version>=17?8:result.format_version>=8?7:result.format_version>=7?6:result.format_version>=4?5:result.format_version==3?4:3));
        const auto keys = number(in, 2);
        for (uint64_t i = 0; i < keys; ++i) {
            field(in, "native_key"); const auto port = number(in, UINT32_MAX), column = number(in, UINT32_MAX);
            result.partitioning.keys.push_back({static_cast<uint32_t>(port), static_cast<uint32_t>(column)});
        }
    }
    if(result.format_version==8 || result.format_version==9){field(in,"native_window");result.window=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==13){field(in,"native_window_ranges");result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==14){field(in,"native_values");result.values=number(in,1);result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==15){field(in,"native_subqueries");result.subqueries=number(in,1);result.values=number(in,1);result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==16){field(in,"native_generators");result.generators=number(in,1);result.subqueries=number(in,1);result.values=number(in,1);result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==17 || result.format_version==18){field(in,"native_join_keys");result.join_keys=number(in,1);const auto build=number(in,UINT32_MAX),probe=number(in,UINT32_MAX);if(build || probe)result.partitioning.broadcast=NativeBroadcastJoin{static_cast<uint32_t>(build),static_cast<uint32_t>(probe)};result.generators=number(in,1);result.subqueries=number(in,1);result.values=number(in,1);result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==19){NativeRangeContract range;field(in,"native_range");range.role=static_cast<NativeRangeRole>(number(in,2));range.buckets=number(in,10000);range.data_port=number(in,128);range.bounds_port=number(in,128);range.bucket_column=number(in,UINT32_MAX);const auto count=number(in,10000);
        for(uint64_t i=0;i<count;++i){field(in,"native_order_key");const auto column=number(in,UINT32_MAX);const bool descending=number(in,1),nulls_first=number(in,1);range.keys.push_back({static_cast<uint32_t>(column),descending,nulls_first});}result.range=std::move(range);}
    if(result.format_version==12){field(in,"native_window_values");result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==11){field(in,"native_set_operations");result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==10){field(in,"native_any_join");result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==9){field(in,"native_window_frames");result.window_frames=number(in,1);}
    if(result.format_version==6 || result.format_version==7){field(in,"native_composition");result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==5) {
        NativeTopNContract topn;field(in,"native_topn");topn.role=static_cast<NativeTopNRole>(number(in,1));
        topn.limit=number(in,INT64_MAX);topn.offset=number(in,INT64_MAX);result.state_codec=number(in,1);
        const auto count=number(in,10000);
        for(uint64_t i=0;i<count;++i){field(in,"native_order_key");const auto column=number(in,UINT32_MAX);
            const bool descending=number(in,1),nulls_first=number(in,1);topn.keys.push_back({static_cast<uint32_t>(column),descending,nulls_first});}
        result.topn=std::move(topn);
    }
    validate_native_task_fragment(result);
    return result;
}

void identity(std::ostream &out, const TaskIdentity &id) {
    out << "query " << std::quoted(id.query_id) << "\nstage " << id.stage_id << "\ntask " << id.task_id
        << "\nattempt " << id.attempt_id << '\n';
}

TaskIdentity identity(std::istream &in) {
    TaskIdentity id;
    field(in, "query"); id.query_id = quoted(in);
    field(in, "stage"); id.stage_id = number(in, UINT32_MAX);
    field(in, "task"); id.task_id = number(in, UINT32_MAX);
    field(in, "attempt"); id.attempt_id = number(in, UINT32_MAX);
    check_identity(id);
    return id;
}

template <class Writer>
void write_new(const fs::path &path, Writer writer) {
    require(!fs::exists(path), "refusing to overwrite " + path.string());
    const fs::path temporary = path.string() + ".tmp";
    require(!fs::exists(temporary), "temporary protocol file already exists");
    std::ofstream out(temporary, std::ios::binary);
    require(bool(out), "cannot create " + temporary.string());
    writer(out);
    out.close();
    require(bool(out), "cannot finish " + temporary.string());
    fs::rename(temporary, path);
}

std::string read_text(const fs::path &path) {
    std::ifstream in(path, std::ios::binary);
    require(bool(in), "cannot read " + path.string());
    std::ostringstream text;
    text << in.rdbuf();
    require(!in.bad(), "cannot finish reading " + path.string());
    return text.str();
}

} // namespace

bool operator==(const TaskIdentity &a, const TaskIdentity &b) {
    return std::tie(a.query_id, a.stage_id, a.task_id, a.attempt_id) ==
           std::tie(b.query_id, b.stage_id, b.task_id, b.attempt_id);
}

std::string task_name(const TaskIdentity &id) {
    return "stage-" + std::to_string(id.stage_id) + "-task-" + std::to_string(id.task_id) +
           "-attempt-" + std::to_string(id.attempt_id);
}

bool partitions_output(TaskOperation operation) {
    return operation == TaskOperation::PartialSum || operation == TaskOperation::PartitionRows || operation == TaskOperation::HashProject;
}

bool explicit_schema(TaskOperation operation) {
    return operation == TaskOperation::ScanProject || operation == TaskOperation::HashProject || operation == TaskOperation::JoinProject || operation == TaskOperation::WriteTable || operation == TaskOperation::BroadcastRows;
}

bool joins_inputs(TaskOperation operation) {
    return operation == TaskOperation::InnerJoin || operation == TaskOperation::JoinProject;
}

void validate_task_spec(const TaskSpec &spec) { check_spec(spec); }
void validate_native_task_fragment(const NativeTaskFragment &fragment) {
    require((fragment.format_version == 1 || fragment.format_version == 2 || fragment.format_version == 3 || fragment.format_version == 4 || fragment.format_version == 5 || fragment.format_version == 6 || fragment.format_version == 7 || fragment.format_version == 8 || fragment.format_version == 9 || fragment.format_version == 10 || fragment.format_version == 11 || fragment.format_version == 12 || fragment.format_version == 13 || fragment.format_version == 14 || fragment.format_version == 15 || fragment.format_version == 16 || fragment.format_version == 17 || fragment.format_version == 18 || fragment.format_version == 19) && fragment.engine_version == "v2.0.0" &&
        fragment.build_id == native_fragment_build_id, "unsupported native fragment format/engine/build");
    require(!fragment.payload.empty() && fragment.payload.size() <= 1024 * 1024, "native fragment payload limit");
    require(fragment.sources.size() <= 128, "native source count limit");
    validate_schema(fragment.output_schema);
    std::set<uint32_t> ports;
    for (const auto &source : fragment.sources) {
        require(source.port && source.port <= 128 && ports.insert(source.port).second && !source.identity.empty() && source.identity.size() <= 4096 &&
            source.identity.find('\0') == std::string::npos, "invalid native source contract");
        validate_schema(source.schema);
    }
    require((fragment.format_version==5)==bool(fragment.topn),"native Top-N requires format 5");
    require(fragment.format_version==5 || fragment.format_version==6 || fragment.format_version>=8 || !fragment.state_codec,"explicit native state codec requires format 5, 6, 8 or 9");
    require(fragment.format_version>=8 || (fragment.format_version==6 || fragment.format_version==7)==fragment.composition,"native composition requires format 6 or 7");
    require(fragment.format_version!=6 || (fragment.partitioning.scope==NativePartitionScope::Single && fragment.partitioning.keys.empty() && !fragment.topn),"native format 6 requires complete Single domain");
    require(fragment.format_version!=7 || (fragment.partitioning.scope==NativePartitionScope::HashDistinct && !fragment.state_codec && !fragment.topn),"native format 7 requires distributed DISTINCT domain");
    require(fragment.partitioning.scope!=NativePartitionScope::HashDistinct || fragment.format_version==7,"HashDistinct requires format 7");
    require(fragment.format_version>=10 || (fragment.format_version>=8)==fragment.window,"native window requires format 8 or 9");
    require(fragment.partitioning.scope!=NativePartitionScope::HashWindow || fragment.format_version>=8,"HashWindow requires format 8");
    require(fragment.format_version>=10 || (fragment.format_version==9)==fragment.window_frames,"native window frames require format 9");
    require(fragment.format_version>=11 || (fragment.format_version==10)==fragment.any_join,"native ANY Join requires format 10");
    require(fragment.format_version>=12 || (fragment.format_version==11)==fragment.set_operations,"native set operations require format 11");
    require(fragment.format_version>=13 || (fragment.format_version==12)==fragment.window_values,"native window values require format 12");
    require(fragment.format_version>=14 || (fragment.format_version==13)==fragment.window_ranges,"native RANGE offsets require format 13");
    require(fragment.format_version>=15 || (fragment.format_version==14)==fragment.values,"native VALUES require format 14");
    require(fragment.format_version>=16 || (fragment.format_version==15)==fragment.subqueries,"native subquery feature requires format15");
    require(fragment.format_version>=17 || (fragment.format_version==16)==fragment.generators,"native generator feature requires format16");
    require((fragment.format_version==17 || fragment.format_version==18)==fragment.join_keys,"native Join feature requires format17 or 18");
    if(fragment.generators)require(fragment.partitioning.scope==NativePartitionScope::Single && !fragment.topn,"generators require complete Single domain");
    if(fragment.subqueries)require(fragment.partitioning.scope==NativePartitionScope::Single && !fragment.topn,"subqueries require complete Single domain");
    if(fragment.values)require(fragment.partitioning.scope==NativePartitionScope::Single && !fragment.topn,"VALUES require complete Single domain");
    if(fragment.window_ranges) {
        require(fragment.window && fragment.window_frames && !fragment.topn,"RANGE offsets require window/frame graph without Top-N metadata");
        require(fragment.partitioning.scope==NativePartitionScope::Single ||
            (fragment.partitioning.scope==NativePartitionScope::HashWindow && !fragment.composition && !fragment.state_codec &&
                !fragment.any_join && !fragment.set_operations),"RANGE offsets require complete Single or HashWindow domain");
        require(!fragment.set_operations || (fragment.composition && fragment.partitioning.scope==NativePartitionScope::Single),
            "RANGE set operations require complete Single composition domain");
        require(!fragment.any_join || fragment.partitioning.scope==NativePartitionScope::Single,
            "RANGE ANY Join requires complete Single domain");
    }
    if(fragment.format_version==12) {
        require(fragment.window && !fragment.topn,"extended window values require window graph without Top-N metadata");
        require(!fragment.window_frames || fragment.window,"window frames require window graph");
        require(fragment.partitioning.scope==NativePartitionScope::Single ||
            (fragment.partitioning.scope==NativePartitionScope::HashWindow && !fragment.composition && !fragment.state_codec &&
                !fragment.any_join && !fragment.set_operations),"window values require complete Single or HashWindow domain");
        require(!fragment.set_operations || (fragment.composition && fragment.partitioning.scope==NativePartitionScope::Single),
            "window set operations require complete Single composition domain");
        require(!fragment.any_join || fragment.partitioning.scope==NativePartitionScope::Single,
            "window ANY Join requires complete Single domain");
    }
    if(fragment.format_version==11) {
        require(fragment.composition && fragment.partitioning.scope==NativePartitionScope::Single && fragment.partitioning.keys.empty() && !fragment.topn,
            "native set operations require complete Single composition domain");
        require(!fragment.window_frames || fragment.window,"window frames require window graph");
    }
    if(fragment.format_version==10) {
        require(fragment.partitioning.scope==NativePartitionScope::Single && fragment.partitioning.keys.empty() && !fragment.topn,
            "native ANY Join requires complete Single domain");
        require(!fragment.window_frames || fragment.window,"window frames require window graph");
    }
    if(fragment.format_version==8 || fragment.format_version==9) {
        require(!fragment.topn,"window graph cannot carry Top-N candidate metadata");
        require(fragment.partitioning.scope==NativePartitionScope::Single ||
            (fragment.partitioning.scope==NativePartitionScope::HashWindow && !fragment.composition && !fragment.state_codec),
            "window graph requires complete Single or HashWindow domain");
    }
    if(fragment.topn) {
        const auto &topn=*fragment.topn;
        require(topn.role==NativeTopNRole::Local || topn.role==NativeTopNRole::Global,"unknown native Top-N role");
        require(topn.limit>0 && topn.limit<=INT64_MAX && topn.offset<=INT64_MAX && topn.limit<=uint64_t(INT64_MAX)-topn.offset &&
            !topn.keys.empty() && topn.keys.size()<=10000,"native Top-N bounds/keys");
        require(topn.role==NativeTopNRole::Global ? fragment.partitioning.scope==NativePartitionScope::Single && fragment.sources.size()==1 :
            topn.offset==0 && (fragment.partitioning.scope==NativePartitionScope::RowLocal || fragment.partitioning.scope==NativePartitionScope::HashJoin ||
                fragment.partitioning.scope==NativePartitionScope::HashAggregate || fragment.partitioning.scope==NativePartitionScope::HashJoinAggregate),"native Top-N base scope");
        const auto &candidate=topn.role==NativeTopNRole::Local?fragment.output_schema:fragment.sources[0].schema;
        for(const auto &key:topn.keys)require(key.column_index<candidate.size(),"native Top-N ordering column");
    }
    require((fragment.format_version==19)==bool(fragment.range),"native Range requires format19");
    if(fragment.range){const auto &range=*fragment.range;const bool route=range.role==NativeRangeRole::Route,bounds_role=range.role==NativeRangeRole::Bounds;
        require((route || range.role==NativeRangeRole::Sort || bounds_role) && fragment.partitioning.scope==(route?NativePartitionScope::RangeRoute:bounds_role?NativePartitionScope::Single:NativePartitionScope::RangeSort) && fragment.partitioning.keys.empty() && !fragment.partitioning.broadcast,"native Range scope/role mismatch");
        require(!fragment.topn && !fragment.join_keys && !fragment.generators && !fragment.subqueries && !fragment.values && !fragment.window_ranges && !fragment.window_values && !fragment.set_operations && !fragment.any_join && !fragment.window && !fragment.window_frames && !fragment.composition && !fragment.state_codec,"native Range requires clean graph");
        require(range.buckets && range.buckets<=4096 && range.data_port && range.data_port!=range.bounds_port && fragment.sources.size()==(route?2u:1u) && !range.keys.empty() && range.keys.size()<=10000,"native Range dimensions");
        const auto data=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==range.data_port;});require(data!=fragment.sources.end(),"native Range data source missing");
        for(const auto &key:range.keys)require(key.column_index<data->schema.size(),"native Range key column");
        if(!bounds_role){const auto &bucket_schema=route?fragment.output_schema:data->schema;require(range.bucket_column<bucket_schema.size() && range.bucket_column+1==bucket_schema.size() && bucket_schema[range.bucket_column].type==DataType{} && !bucket_schema[range.bucket_column].nullable,"native Range bucket column");}
        else require(range.keys.size()==1 && !range.bucket_column && fragment.output_schema.size()==2 && fragment.output_schema[0].type==data->schema[range.keys[0].column_index].type && fragment.output_schema[1].type==fragment.output_schema[0].type,"native Range Bounds output");
        if(route){const auto bounds=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==range.bounds_port;});require(range.bounds_port && bounds!=fragment.sources.end() && bounds->schema.size()==2 && bounds->schema[0].type==data->schema[range.keys[0].column_index].type && bounds->schema[1].type==bounds->schema[0].type,"native Range bounds schema");}
        else require(!range.bounds_port,"native Range Sort has bounds source");
    }
    const auto &partition = fragment.partitioning;
    require(partition.scope == NativePartitionScope::Single || partition.scope == NativePartitionScope::RowLocal ||
        partition.scope == NativePartitionScope::HashJoin || partition.scope == NativePartitionScope::HashAggregate || partition.scope == NativePartitionScope::PartialAggregate || partition.scope == NativePartitionScope::HashJoinAggregate || partition.scope == NativePartitionScope::HashDistinct || partition.scope == NativePartitionScope::HashWindow || partition.scope == NativePartitionScope::BroadcastJoin || partition.scope == NativePartitionScope::SkewJoin || partition.scope == NativePartitionScope::RangeRoute || partition.scope == NativePartitionScope::RangeSort, "unknown native partition scope");
    require((fragment.format_version==18)==(partition.scope==NativePartitionScope::SkewJoin),"native Skew Join requires format18");
    if(partition.scope==NativePartitionScope::SkewJoin)require(fragment.join_keys && !fragment.topn && !fragment.state_codec && !fragment.composition && !fragment.window && !fragment.window_frames && !fragment.window_values && !fragment.window_ranges && !fragment.any_join && !fragment.set_operations && !fragment.values && !fragment.subqueries && !fragment.generators,"native Skew Join requires clean ordinary Inner graph");
    require((partition.scope==NativePartitionScope::BroadcastJoin)==bool(partition.broadcast),"native Broadcast identity/scope mismatch");
    if(partition.broadcast) {
        require(fragment.format_version==17 && fragment.join_keys && !fragment.topn && fragment.sources.size()==2 &&
            partition.broadcast->build_port && partition.broadcast->probe_port && partition.broadcast->build_port!=partition.broadcast->probe_port,
            "invalid native Broadcast Join identity");
        for(const auto port:{partition.broadcast->build_port,partition.broadcast->probe_port})
            require(std::any_of(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==port;}),"native Broadcast source missing");
    }
    require(fragment.format_version >= 2 || (partition.scope == NativePartitionScope::Single && partition.keys.empty()),
        "native partition contract requires format 2");
    require(partition.scope!=NativePartitionScope::PartialAggregate || fragment.format_version==3,"partial state requires format 3");
    require(fragment.format_version>=17 || fragment.format_version==5 || (fragment.format_version==4)==(partition.scope==NativePartitionScope::HashJoinAggregate), "Join aggregate requires format 4");
    require(partition.scope == NativePartitionScope::PartialAggregate ?
        ((partition.keys.size()==2 && fragment.sources.size()==2) || (partition.keys.empty() && fragment.sources.size()==1)) : (partition.scope == NativePartitionScope::HashJoin || partition.scope == NativePartitionScope::HashJoinAggregate || partition.scope == NativePartitionScope::BroadcastJoin || partition.scope == NativePartitionScope::SkewJoin) ? partition.keys.size() == 2 && fragment.sources.size() == 2 :
        ((partition.scope == NativePartitionScope::HashAggregate || partition.scope == NativePartitionScope::HashDistinct || partition.scope == NativePartitionScope::HashWindow) ? partition.keys.size() == 1 && fragment.sources.size() == 1 : partition.keys.empty()), "native partition key count");
    if (partition.scope == NativePartitionScope::RowLocal) require(fragment.sources.size() == 1, "row-local source count");
    std::set<uint32_t> key_ports;
    std::optional<DataType> key_type;
    for (const auto &key : partition.keys) {
        const auto source = std::find_if(fragment.sources.begin(), fragment.sources.end(), [&](const auto &s) { return s.port == key.port; });
        require(source != fragment.sources.end() && key_ports.insert(key.port).second, "native partition source");
        const auto field = std::find_if(source->schema.begin(), source->schema.end(), [&](const auto &f) { return f.id == key.field; });
        require(field != source->schema.end(), "native partition field");
        const auto kind = field->type.kind;
        require(partition.scope == NativePartitionScope::HashAggregate || partition.scope == NativePartitionScope::HashDistinct || partition.scope == NativePartitionScope::HashWindow || fragment.join_keys || kind == TypeKind::BigInt || kind == TypeKind::Integer || kind == TypeKind::SmallInt || kind == TypeKind::TinyInt ||
            kind == TypeKind::UBigInt || kind == TypeKind::UInteger || kind == TypeKind::USmallInt || kind == TypeKind::UTinyInt,
            "native partition key type");
        require(!key_type || *key_type == field->type, "native partition key type mismatch"); key_type = field->type;
    }
}
uint32_t native_task_protocol(const NativeTaskFragment &fragment) {
    return fragment.format_version==19?28:fragment.format_version==18?27:fragment.format_version==17?26:fragment.format_version==16?24:fragment.format_version==15?22:fragment.format_version==14?21:fragment.format_version==13?20:fragment.format_version==12?19:fragment.format_version==11?18:fragment.format_version==10?16:fragment.format_version==9?15:fragment.format_version==8?14:fragment.format_version==7?13:fragment.format_version==6?12:fragment.format_version==5?11:fragment.format_version==4?10:fragment.format_version==3?9:fragment.partitioning.scope==NativePartitionScope::HashAggregate?8:fragment.format_version==2?7:6;
}
std::string encode_native_task_fragment(const NativeTaskFragment &fragment) {
    validate_native_task_fragment(fragment); std::ostringstream out; native_fragment(out, fragment); return out.str();
}
NativeTaskFragment decode_native_task_fragment(const std::string &text) {
    require(text.size() <= 3 * 1024 * 1024 && text.find('\0') == std::string::npos, "native envelope limit/NUL");
    std::istringstream in(text); auto result = native_fragment(in); end(in); return result;
}

uint32_t required_task_protocol(const TaskSpec &spec) {
    if(spec.native_fragment) {
        uint32_t required=native_task_protocol(*spec.native_fragment);
        if(spec.table_output)required=std::max(23u,required);
        if(std::any_of(spec.inputs.begin(),spec.inputs.end(),[](const auto &input){return bool(input.range);}))required=std::max(25u,required);
        const bool objects=std::any_of(spec.inputs.begin(),spec.inputs.end(),[](const auto &input){return !input.uri.empty();});
        return objects?std::max(17u,required):required;
    }
    if(spec.operation!=TaskOperation::LocalPlan)return 1;
    if(std::any_of(spec.output_ports.begin(),spec.output_ports.end(),[](const auto &port){return port.layout==OutputLayout::Range;}))return 5;
    if(spec.table_output)return 4;
    return std::any_of(spec.inputs.begin(),spec.inputs.end(),[](const auto &input){return input.range.has_value();})?3:2;
}
bool task_protocol_compatible(const TaskSpec &spec, uint32_t advertised_protocol) {
    return !spec.native_fragment || advertised_protocol >= required_task_protocol(spec);
}
std::string encode_task_spec(const TaskSpec &spec) {
    check_spec(spec);
    std::ostringstream out;
    {
        if (spec.operation == TaskOperation::LocalPlan) {
            const bool range_shuffle=std::any_of(spec.output_ports.begin(),spec.output_ports.end(),[](const auto &p){return p.layout==OutputLayout::Range;});
            const bool ranged = range_shuffle || spec.table_output.has_value() || std::any_of(spec.inputs.begin(), spec.inputs.end(), [](const auto &i) { return i.range.has_value(); });
            out << "CSPARK_TASK " << required_task_protocol(spec) << '\n'; identity(out, spec.identity);
            out << "operation local_plan\n";
            if(range_shuffle || spec.native_fragment)out << "table_output " << bool(spec.table_output) << '\n';
            if (spec.table_output) {
                out << ((range_shuffle || spec.native_fragment)?"table_port ":"table_output ") << spec.table_output->port << '\n';
                schema(out,"table_schema",spec.table_output->schema);
            }
            out << "output_directory " << std::quoted(spec.output_directory.string()) << '\n';
            if (spec.native_fragment) native_fragment(out, *spec.native_fragment);
            else out << "local_plan " << std::quoted(encode_local_plan(*spec.local_plan)) << '\n';
            out << "input_ports " << spec.input_ports.size() << '\n';
            for (const auto &port : spec.input_ports) {
                out << "port " << port.port << ' ' << port.inputs.size();
                for (auto index : port.inputs) out << ' ' << index;
                out << '\n';
            }
            out << "output_ports " << spec.output_ports.size() << '\n';
            for (const auto &port : spec.output_ports) out << "port " << port.port << ' ' << unsigned(port.layout)
                << ' ' << port.buckets << ' ' << port.partition << ' ' << port.key_field << '\n';
            out << "inputs " << spec.inputs.size() << '\n';
            for (const auto &input : spec.inputs) {
                if (input.empty) out << "empty\n";
                else if (input.uri.empty()) out << "input " << std::quoted(input.path.string()) << ' ' << input.bytes << '\n';
                else out << "object " << std::quoted(input.uri) << '\n';
                if (ranged || spec.native_fragment) {
                    out << "range " << input.range.has_value();
                    if (input.range) out << ' ' << input.range->begin << ' ' << input.range->end;
                    out << '\n';
                }
            }
            return out.str();
        }
        out << "CSPARK_TASK 1\n";
        identity(out, spec.identity);
        out << "operation " << operation_name(spec.operation) << "\nsql " << std::quoted(spec.legacy.local_sql)
            << "\noutput_directory " << std::quoted(spec.output_directory.string())
            << "\npartition_rule " << (spec.operation == TaskOperation::HashProject ? "duckdb_hash_2_0_0" : "user_id_modulo_null_zero")
            << "\npartition_count " << spec.legacy.partition_count
            << "\noutput_partition " << spec.legacy.output_partition << '\n';
        if (joins_inputs(spec.operation)) out << "left_input_count " << spec.legacy.left_input_count << '\n';
        if (explicit_schema(spec.operation)) {
            schema(out, "input_schema", spec.legacy.input_schema); schema(out, "output_schema", spec.legacy.output_schema);
        }
        if (spec.operation == TaskOperation::JoinProject) schema(out, "right_input_schema", spec.legacy.right_input_schema);
        if (spec.operation == TaskOperation::HashProject) out << "partition_key " << std::quoted(spec.legacy.partition_key) << '\n';
        out << "inputs " << spec.inputs.size() << '\n';
        for (const auto &input : spec.inputs) {
            if (input.empty) out << "empty\n";
            else if (input.uri.empty()) out << "input " << std::quoted(input.path.string()) << ' ' << input.bytes << '\n';
            else out << "object " << std::quoted(input.uri) << '\n';
        }
    }
    return out.str();
}

TaskSpec decode_task_spec(const std::string &text) {
    require(!text.empty() && text.size() <= 16 * 1024 * 1024 && text.find('\0') == std::string::npos, "task payload limit/NUL");
    std::istringstream in(text);
    field(in, "CSPARK_TASK"); const auto version = number(in, 28); require(version >= 1, "unsupported task version");
    TaskSpec spec;
    spec.identity = identity(in);
    spec.operation = operation(in);
    require((version >= 2) == (spec.operation == TaskOperation::LocalPlan), "task version/operation mismatch");
    if (version >= 2) {
        bool table_intent=version==4;
        if(version>=5){field(in,"table_output");table_intent=number(in,1);}
        if (table_intent) {
            field(in,version>=5?"table_port":"table_output"); TableOutput table; table.port = number(in,UINT32_MAX);
            table.schema = schema(in,"table_schema"); spec.table_output = std::move(table);
        }
        field(in, "output_directory"); spec.output_directory = quoted(in);
        if (version >= 6) { spec.native_fragment = native_fragment(in);
            require(version==25 || version==23 || version==17 || spec.native_fragment->format_version == (version==28?19u:version==27?18u:version==26?17u:version==24?16u:version==22?15u:version==21?14u:version==20?13u:version==19?12u:version==18?11u:version==16?10u:version==15?9u:version==14?8u:version==13?7u:version==12?6u:version==11?5u:version==10?4u:version==9?3u:version >= 7 ? 2u : 1u), "native Task version mismatch");
            require(version==25 || version==23 || version==17 || version==native_task_protocol(*spec.native_fragment), "native aggregate Task version mismatch"); }
        else { field(in, "local_plan"); spec.local_plan = decode_local_plan(quoted(in)); }
        field(in, "input_ports"); auto count = number(in, max_entries);
        uint64_t total = 0;
        for (uint64_t i = 0; i < count; ++i) {
            field(in, "port"); TaskInputPort port; port.port = number(in, UINT32_MAX);
            auto size = number(in, max_entries); total += size; require(total <= max_entries, "input index limit");
            for (uint64_t j = 0; j < size; ++j) port.inputs.push_back(number(in, UINT32_MAX));
            spec.input_ports.push_back(std::move(port));
        }
        field(in, "output_ports"); count = number(in, max_entries);
        for (uint64_t i = 0; i < count; ++i) {
            field(in, "port"); TaskOutputPort port; port.port = number(in, UINT32_MAX);
            port.layout = static_cast<OutputLayout>(number(in, version>=5?2:1)); port.buckets = number(in, max_entries);
            port.partition = number(in, UINT32_MAX); port.key_field = number(in, UINT32_MAX);
            spec.output_ports.push_back(port);
        }
    } else {
    field(in, "sql"); spec.legacy.local_sql = quoted(in);
    field(in, "output_directory"); spec.output_directory = quoted(in);
    field(in, "partition_rule");
    field(in, spec.operation == TaskOperation::HashProject ? "duckdb_hash_2_0_0" : "user_id_modulo_null_zero");
    field(in, "partition_count"); spec.legacy.partition_count = number(in, max_entries);
    field(in, "output_partition"); spec.legacy.output_partition = number(in, UINT32_MAX);
    if (joins_inputs(spec.operation)) {
        field(in, "left_input_count"); spec.legacy.left_input_count = number(in, max_entries);
    }
    if (explicit_schema(spec.operation)) {
        spec.legacy.input_schema = schema(in, "input_schema"); spec.legacy.output_schema = schema(in, "output_schema");
    }
    if (spec.operation == TaskOperation::JoinProject) spec.legacy.right_input_schema = schema(in, "right_input_schema");
    if (spec.operation == TaskOperation::HashProject) { field(in, "partition_key"); spec.legacy.partition_key = quoted(in); }
    }
    field(in, "inputs"); const auto count = number(in, max_entries);
    for (uint64_t i = 0; i < count; ++i) {
        std::string kind; in >> kind;
        if (kind == "empty") spec.inputs.push_back({{}, 0, {}, true});
        else if (kind == "object") spec.inputs.push_back({{}, 0, quoted(in)});
        else {
            require(kind == "input", "unknown input kind");
            auto path = quoted(in);
            spec.inputs.push_back({path, number(in)});
        }
        if (version >= 3) {
            field(in, "range");
            if (number(in, 1)) {
                const auto begin = number(in, INT64_MAX), end = number(in, INT64_MAX);
                spec.inputs.back().range = ParquetReadRange{begin, end};
            }
        }
    }
    end(in);
    check_spec(spec);
    if(spec.native_fragment)require(version==required_task_protocol(spec),"native input Task version mismatch");
    return spec;
}

std::string encode_result_manifest(const ResultManifest &manifest) {
    check_identity(manifest.identity);
    require(!manifest.outputs.empty() && manifest.outputs.size() <= max_entries, "invalid output count");
    require(!manifest.table_output || manifest.operation == TaskOperation::LocalPlan, "table result requires a fragment");
    std::ostringstream out;
    {
        out << "CSPARK_RESULT " << (manifest.table_output ? 3 : (manifest.operation == TaskOperation::LocalPlan ? 2 : 1)) << "\n";
        identity(out, manifest.identity);
        out << "operation " << operation_name(manifest.operation) << '\n';
        if (manifest.table_output) out << "table_output 1\n";
        out << "status succeeded\noutputs " << manifest.outputs.size() << '\n';
        for (const auto &output : manifest.outputs) {
            check_path(output.path);
            require(manifest.operation == TaskOperation::LocalPlan || output.port == 0, "port on legacy result");
            out << "output ";
            if (manifest.operation == TaskOperation::LocalPlan) out << output.port << ' ';
            out << output.partition << ' ' << std::quoted(output.path.string()) << ' '
                << output.rows << ' ' << output.bytes << '\n';
        }
    }
    return out.str();
}

ResultManifest decode_result_manifest(const std::string &text) {
    require(!text.empty() && text.size() <= 8 * 1024 * 1024 && text.find('\0') == std::string::npos, "result payload limit/NUL");
    std::istringstream in(text);
    field(in, "CSPARK_RESULT"); auto version = number(in, 3); require(version >= 1, "unsupported result version");
    ResultManifest manifest;
    manifest.identity = identity(in);
    manifest.operation = operation(in);
    require((version >= 2) == (manifest.operation == TaskOperation::LocalPlan), "result version/operation mismatch");
    if (version >= 3) { field(in,"table_output"); require(number(in,1) == 1,"missing table result intent"); manifest.table_output = true; }
    field(in, "status"); field(in, "succeeded");
    field(in, "outputs"); const auto count = number(in, max_entries);
    require(count > 0, "empty result manifest");
    for (uint64_t i = 0; i < count; ++i) {
        field(in, "output");
        const auto port = version >= 2 ? number(in, UINT32_MAX) : 0;
        const auto partition = number(in, UINT32_MAX);
        auto path = quoted(in);
        const auto rows = number(in);
        const auto bytes = number(in);
        check_path(path);
        manifest.outputs.push_back({static_cast<uint32_t>(partition), path, rows, bytes, static_cast<uint32_t>(port)});
    }
    end(in);
    return manifest;
}

void write_task_spec(const fs::path &path, const TaskSpec &spec) {
    auto text = encode_task_spec(spec);
    write_new(path, [&](std::ostream &out) { out << text; });
}

TaskSpec read_task_spec(const fs::path &path) { return decode_task_spec(read_text(path)); }

void write_result_manifest(const fs::path &path, const ResultManifest &manifest) {
    auto text = encode_result_manifest(manifest);
    write_new(path, [&](std::ostream &out) { out << text; });
}

ResultManifest read_result_manifest(const fs::path &path) { return decode_result_manifest(read_text(path)); }

std::vector<ResultManifest> read_table_outputs(const fs::path &directory, const Schema &expected_schema) {
    check_path(directory); validate_schema(expected_schema);
    size_t metadata_bytes = 0;
    const auto bounded_text = [&](const fs::path &path, const FileFingerprint *expected = nullptr) {
        const auto size = fs::file_size(path);
        require(size > 0 && size <= 8388608 && size <= 67108864 - metadata_bytes, "table handoff metadata limit exceeded");
        metadata_bytes += size;
        const auto before = fingerprint_local_file(path); // Reject symlink/nonregular metadata.
        require(before.bytes == size, "table handoff metadata changed");
        require(!expected || (before.bytes == expected->bytes && before.sha256 == expected->sha256),
            "table handoff manifest fingerprint mismatch");
        std::ifstream input(path, std::ios::binary);
        std::string value(size, '\0'); input.read(value.data(), static_cast<std::streamsize>(size));
        require(input.gcount() == static_cast<std::streamsize>(size) && input.peek() == EOF, "table handoff metadata changed");
        const auto after = fingerprint_local_file(path);
        require(after.bytes == before.bytes && after.sha256 == before.sha256, "table handoff metadata changed");
        return value;
    };
    std::istringstream input(bounded_text(directory / "selected.txt"));
    field(input, "CSPARK_TABLE_OUTPUTS");
    require(number(input) == 2, "unsupported table handoff version");
    field(input, "query"); const auto query = quoted(input); require(!query.empty(), "empty handoff query");
    field(input, "schema"); require(quoted(input) == describe_schema(expected_schema), "table handoff schema mismatch");
    field(input, "tasks"); const auto count = number(input, max_entries); require(count > 0, "empty table handoff");
    std::set<uint32_t> tasks;
    std::vector<ResultManifest> selected;
    for (uint64_t i = 0; i < count; ++i) {
        field(input, "task"); const auto name = quoted(input);
        require(!name.empty() && fs::path(name).filename() == fs::path(name) && name != "." && name != "..", "invalid handoff manifest name");
        const auto bytes = number(input); const auto digest = quoted(input);
        require(digest.size() == 64 && digest.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid handoff fingerprint");
        const FileFingerprint manifest_fingerprint{number(input, 8388608), quoted(input)};
        require(manifest_fingerprint.bytes > 0 && manifest_fingerprint.sha256.size() == 64 &&
            manifest_fingerprint.sha256.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid manifest fingerprint");
        auto manifest = decode_result_manifest(bounded_text(directory / name, &manifest_fingerprint));
        require(manifest.identity.query_id == query && is_table_output(manifest) && manifest.outputs.size() == 1,
            "table handoff identity/operation mismatch");
        require(name == task_name(manifest.identity) + ".manifest" && tasks.insert(manifest.identity.task_id).second &&
            (selected.empty() || selected.front().identity.stage_id == manifest.identity.stage_id), "duplicate or inconsistent table task");
        const auto &file = manifest.outputs.front();
        require(file.path == directory / (task_name(manifest.identity) + ".parquet") && file.partition < max_entries && file.bytes == bytes,
            "table handoff output path/size mismatch");
        const auto fingerprint = fingerprint_local_file(file.path);
        require(fingerprint.bytes == bytes && fingerprint.sha256 == digest, "table handoff data fingerprint mismatch");
        selected.push_back(std::move(manifest));
    }
    end(input);
    return selected;
}

std::string output_suffix(TaskOperation operation, uint32_t port, uint32_t partition) {
    return (operation == TaskOperation::LocalPlan ? "-port-" + std::to_string(port) : "") +
        "-part-" + std::to_string(partition);
}
std::string output_file_name(TaskOperation operation, uint32_t port, uint32_t partition) {
    return output_suffix(operation, port, partition).substr(1) + ".parquet";
}
void validate_result_layout(const TaskSpec &spec, const ResultManifest &result) {
    check_spec(spec);
    require(result.table_output == spec.table_output.has_value(), "result output intent mismatch");
    require(result.identity == spec.identity && result.operation == spec.operation, "result identity/operation mismatch");
    std::set<std::pair<uint32_t, uint32_t>> expected;
    if (spec.operation == TaskOperation::LocalPlan) {
        for (const auto &port : spec.output_ports) {
            const auto count = partitioned_output(port.layout) ? port.buckets : 1;
            for (uint32_t i = 0; i < count; ++i) expected.insert({port.port, partitioned_output(port.layout) ? i : port.partition});
        }
    } else {
        const auto count = partitions_output(spec.operation) ? spec.legacy.partition_count : 1;
        for (uint32_t i = 0; i < count; ++i) expected.insert({0, partitions_output(spec.operation) ? i : spec.legacy.output_partition});
    }
    require(result.outputs.size() == expected.size(), "incomplete result ports/partitions");
    std::set<fs::path> paths;
    for (const auto &output : result.outputs) require(expected.erase({output.port, output.partition}) == 1 &&
        paths.insert(output.path).second, "unexpected/duplicate result port/partition/file");
    require(expected.empty(), "missing result output");
}

ResultManifest accept_result(const TaskSpec &spec) {
    check_spec(spec);
    auto result = read_result_manifest(spec.output_directory / "manifest.txt");
    require(result.identity == spec.identity && result.operation == spec.operation, "result identity/operation mismatch");
    validate_result_layout(spec, result);
    for (const auto &output : result.outputs) {
        require(output.path.parent_path() == spec.output_directory, "result file outside task output directory");
        require(fs::is_regular_file(output.path) && fs::file_size(output.path) == output.bytes, "missing or resized result file");
    }
    return result;
}

std::vector<TaskInput> select_partition(const std::vector<ResultManifest> &selected, uint32_t partition) {
    require(!selected.empty(), "no selected producer results");
    std::set<std::pair<uint32_t, uint32_t>> producers;
    const auto &query = selected.front().identity.query_id;
    const auto stage = selected.front().identity.stage_id;
    std::vector<TaskInput> inputs;
    for (const auto &result : selected) {
        require(result.identity.query_id == query && result.identity.stage_id == stage &&
                result.operation == TaskOperation::PartialSum,
                "incompatible producer result");
        require(producers.insert({result.identity.stage_id, result.identity.task_id}).second,
                "multiple attempts selected for one producer");
        size_t matches = 0;
        for (const auto &file : result.outputs) {
            if (file.partition == partition) {
                inputs.push_back({file.path, file.bytes});
                ++matches;
            }
        }
        require(matches == 1, "missing/duplicate selected partition");
    }
    return inputs;
}
} // namespace cspark
