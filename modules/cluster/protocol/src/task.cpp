#include "task_replay.hpp"
#include "lemo/protocol/detail/task_binding_validation.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/storage/immutable_file.hpp"

#include <charconv>
#include <cmath>
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <iterator>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>
#include <tuple>

namespace lemo {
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

void check_operation(std::istream &in) {
    field(in, "operation"); field(in, "local_plan");
}

void check_path(const fs::path &path) {
    require(path.is_absolute() && path == path.lexically_normal() && !path.filename().empty() &&
            path.string().find('\0') == std::string::npos, "expected normalized absolute file/directory path");
}

void check_identity(const TaskIdentity &id) {
    require(!id.query_id.empty() && id.query_id.find('\0') == std::string::npos, "invalid query identity");
}

void check_spec(const TaskSpec &spec, const NativeTaskFragment *validated = nullptr) {
    const auto *fragment = task_native_fragment(spec);
    check_identity(spec.identity);
    require(fragment != nullptr, "native task fragment required");
    if (!spec.computation_base && (!validated || !same_native_task_fragment(*validated,*fragment)))
        validate_native_task_fragment(*fragment);
    require(bool(spec.range_partition)==bool(fragment->range_input), "Range input requires its actual Task Partition");
    if(spec.range_partition)require(*spec.range_partition<fragment->range_input->partitions && !spec.table_output &&
        !spec.sparse_shuffle,"invalid Range input Task binding");
    require(bool(spec.collection_partition)==bool(fragment->collection_partitions),
        "parallel collection requires its actual Task Partition");
    require(bool(spec.input_partition)==(is_native_range_sample(*fragment) || is_native_range_map(*fragment)),
        "Range sampling requires its actual input RDD Partition");
    if(spec.input_partition && is_native_range_sample(*fragment)) require(*spec.input_partition<(spec.computation_base && spec.computation_base->range_sample() ?
        spec.computation_base->range_sample()->partitions:decode_native_range_sample(*fragment).sample.partitions) &&
        !spec.table_output && (!spec.sparse_shuffle || is_native_range_general(*fragment)) &&
        (is_native_range_general(*fragment) || is_native_range_external(*fragment) || (spec.inputs.empty() && spec.input_ports.empty())),
        "invalid Range sampling Task binding");
    if(spec.input_partition && is_native_range_map(*fragment)) require(*spec.input_partition<(spec.computation_base && spec.computation_base->range_map() ?
        spec.computation_base->range_map()->input_partitions:decode_native_range_map(*fragment).map.input_partitions) &&
        !spec.table_output && (is_native_range_general(*fragment) || is_native_range_external(*fragment) || (spec.inputs.empty() && spec.input_ports.empty())),"invalid Range map Task binding");
    if(spec.collection_partition) require(*spec.collection_partition<fragment->collection_partitions &&
        !spec.table_output && !spec.sparse_shuffle, "invalid parallel collection Task binding");
    check_path(spec.output_directory);
    std::optional<NativeTaskRegion> owned_region;
    const auto *cached_region = spec.computation_base ? spec.computation_base->region().get() : nullptr;
    if (is_native_region(*fragment) && !cached_region) owned_region = decode_native_region(*fragment);
    const NativeTaskRegion empty_region;
    const auto &region = cached_region ? *cached_region : (owned_region ? *owned_region : empty_region);
    require(!is_native_sample(*fragment), "Sample requires its partition-bound Region");
    require(fragment->format_version != 101, "MERGE target ID requires its partition-bound Region");
    task_binding_detail::validate(*fragment,region,spec,require,spec.computation_base && spec.computation_base->range_map()?&*spec.computation_base->range_map():nullptr);
    const auto protocol = spec.computation_base ? spec.computation_base->required_protocol() : native_task_protocol(*fragment);
    if (is_terminal_skew_join_task_protocol(protocol))
        require(!spec.table_output && spec.output_ports.size()==1 && spec.output_ports.front().layout==OutputLayout::Single &&
            std::all_of(spec.inputs.begin(),spec.inputs.end(),[](const auto &input) { return input.parquet_read_schema.empty(); }),
            "terminal Skew Join requires an isolated Result Task");
    if (protocol == 109) require(!spec.table_output, "Sample Task table writes are not qualified");
    if (protocol == ordered_join_wide_payload_protocol || protocol == replicate_rows_wide_multiplier_protocol ||
        protocol == composite_broadcast_lineage_protocol)
        require(!spec.table_output &&
            std::none_of(spec.output_ports.begin(), spec.output_ports.end(),
                [](const auto &output) { return output.layout == OutputLayout::RoundRobin; }) &&
            std::all_of(spec.inputs.begin(), spec.inputs.end(),
                [](const auto &input) { return input.parquet_read_schema.empty(); }),
            "wide native input requires ordinary read and output bindings");
    if (protocol == ordered_mark_join_protocol || protocol == ordered_outer_join_lineage_protocol || protocol == ordered_inner_join_lineage_protocol || protocol == 86 || protocol == 88 || protocol == 90 || protocol == 93 || protocol == 104 || protocol == 105 || protocol == 106) {
        const bool internal_insert = (protocol == 86 || protocol == ordered_inner_join_lineage_protocol) &&
            spec.table_output && spec.table_output->destination.empty() && spec.table_output->upload_registry.empty() &&
            !spec.table_output->partition_source() && !spec.table_output->count_matched_rows;
        require((!spec.table_output || internal_insert) && std::all_of(spec.inputs.begin(),spec.inputs.end(),
            [](const auto &input) { return input.parquet_read_schema.empty(); }),
            "ordered Join/Expand does not support table or mapped-read wrappers");
    }
    if (protocol == 83)
        require(!spec.table_output && std::all_of(spec.inputs.begin(),spec.inputs.end(),
            [](const auto &input) { return input.parquet_read_schema.empty(); }),
            "source-free empty computation does not support table or mapped-read wrappers");
    // These are actual staging locations and byte declarations. Plan validation
    // has no such fields and never fabricates paths to satisfy this contract.
    size_t read_fields=0;
    for(const auto &input:spec.inputs) {
        require(input.parquet_read_schema.size()<=100000-read_fields,"read schema budget exceeded");read_fields+=input.parquet_read_schema.size();
        if(!input.parquet_read_schema.empty()){validate_schema(input.parquet_read_schema);require(input.parquet_read_schema.size()<=1000,"read schema too wide");}
        if(!input.uri.empty()) require(input.path.empty() && !input.bytes,"invalid native object input");
        else if(input.empty) require(input.path.empty() && !input.bytes,"invalid native empty input");
        else check_path(input.path);
    }
}

template<class Writer> void schema(Writer &out, const char *name, const Schema &columns) {
    out << name << ' ' << columns.size() << '\n';
    for (const auto &column : columns)
        out << "column " << column.id << ' ' << wire_quoted(column.name) << ' ' << static_cast<unsigned>(column.type.kind)
            << ' ' << column.type.precision << ' ' << column.type.scale << storage_type_suffix(column.type) << ' ' << column.nullable << '\n';
}
Schema schema(std::istream &in, const char *name) {
    field(in, name);
    const auto count = number(in, max_entries);
    Schema columns;
    for (uint64_t i = 0; i < count; ++i) {
        field(in, "column");
        const auto id = static_cast<uint32_t>(number(in, UINT32_MAX));
        const auto column_name = quoted(in);
        const auto kind = static_cast<TypeKind>(number(in, static_cast<uint32_t>(TypeKind::InternalList)));
        const auto precision = static_cast<uint32_t>(number(in, 38));
        const auto scale = static_cast<uint32_t>(number(in, 38));
        DataType type{kind, precision, scale};
        read_storage_type_suffix(in, type);
        const bool nullable = number(in, 1);
        columns.push_back({id, column_name, std::move(type), nullable});
    }
    validate_storage_schema(columns);
    return columns;
}

std::string unhex_payload(const std::string &payload, uint32_t format) {
    require(!payload.empty() && payload.size() <= 2 * native_fragment_payload_limit(format) && payload.size() % 2 == 0, "native payload hex size");
    const auto digit = [](char c) -> unsigned {
        require((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'), "invalid native payload hex");
        return c <= '9' ? c - '0' : c - 'a' + 10;
    };
    std::string result; result.reserve(payload.size()/2);
    for (size_t i = 0; i < payload.size(); i += 2) result += char((digit(payload[i]) << 4) | digit(payload[i+1]));
    return result;
}
template<class Writer> void native_fragment(Writer &out, const NativeTaskFragment &fragment) {
    out << "native_fragment " << fragment.format_version << ' ' << wire_quoted(fragment.engine_version) << ' '
        << wire_quoted(fragment.build_id) << ' ' << wire_quoted_hex(fragment.payload) << '\n';
    out << "native_sources " << fragment.sources.size() << '\n';
    for (const auto &source : fragment.sources) {
        out << "native_source " << source.port << ' ' << wire_quoted(source.identity) << '\n';
        schema(out, "native_schema", source.schema);
    }
    schema(out, "native_output", fragment.output_schema);
    if(is_native_sample(fragment))out << "native_sample_codec " << fragment.state_codec << '\n';
    if (fragment.format_version >= 2) {
        out << "native_partition " << unsigned(fragment.partitioning.scope) << ' ' << fragment.partitioning.keys.size() << '\n';
        for (const auto &key : fragment.partitioning.keys) out << "native_key " << key.port << ' ' << key.field << '\n';
    }
    if((fragment.format_version==69 || fragment.format_version==71 || fragment.format_version==75 || fragment.format_version==79 || fragment.format_version==81))out<<"native_range_input "<<fragment.range_input->start<<' '<<fragment.range_input->end<<' '
        <<fragment.range_input->step<<' '<<fragment.range_input->partitions<<'\n';
    if((fragment.format_version==68 || fragment.format_version==70 || fragment.format_version==74 || fragment.format_version==78 || fragment.format_version==80))out<<"native_collection_partitions "<<fragment.collection_partitions<<'\n';
    if(fragment.format_version==8 || fragment.format_version==9)out<<"native_window "<<fragment.window<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==13)out<<"native_window_ranges "<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==14)out<<"native_values "<<fragment.values<<' '<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==15)out<<"native_subqueries "<<fragment.subqueries<<' '<<fragment.values<<' '<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==16)out<<"native_generators "<<fragment.generators<<' '<<fragment.subqueries<<' '<<fragment.values<<' '<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(is_hash_partition_pair_format(fragment.format_version) || fragment.format_version==53)out<<"native_partition_pairs "<<fragment.partition_pairs<<'\n';
    if((is_ordered_join_format(fragment.format_version) || fragment.format_version==100 || fragment.format_version==101 || fragment.format_version==94 || fragment.format_version==95 || fragment.format_version==96) || fragment.format_version==67 || fragment.format_version==66 || fragment.format_version==64 || fragment.format_version==17 || fragment.format_version==20 || fragment.format_version==34 || fragment.format_version==35 || fragment.format_version==53 || (fragment.format_version==54 || fragment.format_version==56) || fragment.format_version==63 || fragment.format_version==62 || fragment.format_version==61 || fragment.format_version==60 || fragment.format_version==59 || fragment.format_version==58 || fragment.format_version==57 || fragment.format_version==55 || fragment.format_version==37 || fragment.format_version==38 || fragment.format_version==39 || fragment.format_version==40 || fragment.format_version==41 || fragment.format_version==42 || fragment.format_version==43 || fragment.format_version==44 || fragment.format_version==47 || fragment.format_version==48 || fragment.format_version==49 || fragment.format_version==50 || fragment.format_version==51 || fragment.format_version==21 || fragment.format_version==22 || fragment.format_version==23 || fragment.format_version==24 || fragment.format_version==25 || fragment.format_version==89 || fragment.format_version==97 || fragment.format_version==28 || fragment.format_version==29 || fragment.format_version==30)out<<"native_join_keys "<<fragment.join_keys<<' '<<(fragment.partitioning.broadcast?fragment.partitioning.broadcast->build_port:0)<<' '<<(fragment.partitioning.broadcast?fragment.partitioning.broadcast->probe_port:0)<<' '<<fragment.generators<<' '<<fragment.subqueries<<' '<<fragment.values<<' '<<fragment.window_ranges<<' '<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if (fragment.format_version == 22 || fragment.format_version==37 || fragment.format_version==38 || (fragment.offset && fragment.offset->role==NativeOffsetRole::Apply) || (fragment.rank && fragment.rank->role==NativeRankRole::Apply)) {
        out << "native_map " << fragment.partitioning.probe_port << ' ' << fragment.partitioning.build_ports.size() << '\n';
        for (auto port : fragment.partitioning.build_ports) out << "native_build " << port << '\n';
    }
    if(has_ordered_join_lineage(fragment.format_version) || fragment.format_version==97 || fragment.format_version==66 || fragment.format_version==63 || fragment.format_version==62 || fragment.format_version==61 || fragment.format_version==60 || fragment.format_version==21 || fragment.format_version==28 || fragment.format_version==50 || (fragment.format_version==54 || fragment.format_version==56)) {
        out<<"native_lineage "<<fragment.output_lineage.size()<<'\n';
        for(const auto &lineage:fragment.output_lineage)
            out<<"native_retained "<<lineage.output<<' '<<lineage.source.port<<' '<<lineage.source.field<<'\n';
    }
    require((fragment.format_version==52 || fragment.format_version==85 || fragment.format_version==87 || fragment.format_version==91) ? fragment.range && fragment.range->sampled : !fragment.range || !fragment.range->sampled,"sampled Range requires format52");
    if(fragment.range){const auto &range=*fragment.range;out<<"native_range "<<unsigned(range.role)<<' '<<range.buckets<<' '<<range.data_port<<' '<<range.bounds_port<<' '<<range.bucket_column<<' '<<range.keys.size()<<'\n';
        for(const auto &key:range.keys)out<<"native_order_key "<<key.column_index<<' '<<key.descending<<' '<<key.nulls_first<<'\n';if(fragment.format_version==33 || fragment.format_version==45 || fragment.format_version==52)out<<"native_range_type "<<wire_quoted(range.key_type_identity)<<'\n'<<"native_range_codec "<<fragment.state_codec<<'\n';}
    if(fragment.format_version==12)out<<"native_window_values "<<fragment.window_values<<' '<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==11)out<<"native_set_operations "<<fragment.set_operations<<' '<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==10)out<<"native_any_join "<<fragment.any_join<<' '<<fragment.window<<' '<<fragment.window_frames<<' '<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if(fragment.format_version==9)out<<"native_window_frames "<<fragment.window_frames<<'\n';
    if(fragment.format_version==6 || fragment.format_version==7 || fragment.format_version==36)out<<"native_composition "<<fragment.composition<<' '<<fragment.state_codec<<'\n';
    if((fragment.format_version==5 || fragment.format_version==32)) {
        const auto &topn=*fragment.topn;
        out<<"native_topn "<<unsigned(topn.role)<<' '<<topn.limit<<' '<<topn.offset<<' '<<fragment.state_codec<<' '<<topn.keys.size()<<'\n';
        for(const auto &key:topn.keys)out<<"native_order_key "<<key.column_index<<' '<<key.descending<<' '<<key.nulls_first<<'\n';
    }
    if(fragment.format_version==45) {
        out<<"native_range_output_keys "<<fragment.range->output_keys.size()<<'\n';
        for(const auto &key:fragment.range->output_keys)out<<"native_order_key "<<key.column_index<<' '<<key.descending<<' '<<key.nulls_first<<'\n';
    }
    if(fragment.rank) {
        const auto &r=*fragment.rank;
        out<<"native_rank "<<unsigned(r.role)<<' '<<r.data_port<<' '<<r.metadata_port<<' '<<r.data_columns<<' '<<r.keys.size()<<' '<<r.functions.size()<<'\n';
        for(size_t i=0;i<r.keys.size();++i)out<<"native_rank_key "<<r.keys[i].column_index<<' '<<r.keys[i].descending<<' '<<r.keys[i].nulls_first<<' '<<wire_quoted(r.key_types[i])<<'\n';
        for(const auto &f:r.functions)out<<"native_rank_function "<<unsigned(f.kind)<<' '<<f.tiles<<'\n';
    }
    if (fragment.offset) {
        const auto &offset = *fragment.offset;
        out << "native_offset " << unsigned(offset.role) << ' ' << offset.offset << ' ' << offset.data_port << ' ' << offset.metadata_port << ' ' << offset.keys.size() << '\n';
        for (size_t i = 0; i < offset.keys.size(); ++i) {
            const auto &key = offset.keys[i];
            out << "native_offset_key " << key.column_index << ' ' << key.descending << ' ' << key.nulls_first << ' ' << wire_quoted(offset.key_types[i]) << '\n';
        }
    }

    if (!fragment.metrics.empty()) {
        out << "native_metrics " << fragment.metrics.size() << '\n';
        for (const auto &metric : fragment.metrics) {
            out << "native_metric " << metric.binding.accumulator << ' ' << metric.path.size();
            for (auto child : metric.path) out << ' ' << child;
            const auto &definition = metric.binding.definition;
            out << ' ' << wire_quoted(definition.identity) << ' ' << wire_quoted(definition.update)
                << ' ' << wire_quoted(definition.merge) << ' ' << wire_quoted(definition.result) << ' ' << definition.input_columns << '\n';
        }
    }

}
NativeTaskFragment native_fragment(std::istream &in) {
    NativeTaskFragment result;
    field(in, "native_fragment"); result.format_version = number(in, UINT32_MAX);
    require(result.format_version != 18, "retired native skew fragment format18");
    result.engine_version = quoted(in); result.build_id = quoted(in); result.payload = unhex_payload(quoted(in),result.format_version);
    field(in, "native_sources"); const auto count = number(in, 128);
    for (uint64_t i = 0; i < count; ++i) {
        field(in, "native_source"); NativeTaskSource source; source.port = number(in, UINT32_MAX);
        source.identity = quoted(in); source.schema = schema(in, "native_schema"); result.sources.push_back(std::move(source));
    }
    result.output_schema = schema(in, "native_output");
    if(is_native_sample(result)){field(in,"native_sample_codec");result.state_codec=number(in,1);}
    if (result.format_version >= 2) {
        field(in, "native_partition"); result.partitioning.scope = static_cast<NativePartitionScope>(number(in, result.format_version>=46?19:result.format_version>=31?18:result.format_version>=30?17:result.format_version>=25?16:result.format_version>=24?15:result.format_version>=23?14:result.format_version>=22?13:result.format_version>=20?12:result.format_version>=19?18:result.format_version>=17?8:result.format_version>=8?7:result.format_version>=7?6:result.format_version>=4?5:result.format_version==3?4:3));
        const auto keys = number(in, max_entries);
        for (uint64_t i = 0; i < keys; ++i) {
            field(in, "native_key"); const auto port = number(in, UINT32_MAX), column = number(in, UINT32_MAX);
            result.partitioning.keys.push_back({static_cast<uint32_t>(port), static_cast<uint32_t>(column)});
        }
    }
    if((result.format_version==69 || result.format_version==71 || result.format_version==75 || result.format_version==79 || result.format_version==81)) {
        field(in,"native_range_input");NativeRangeInputContract range;
        require(bool(in>>range.start>>range.end>>range.step),"invalid signed Range input parameter");
        range.partitions=number(in,10000);result.range_input=range;result.generators=true;
    }
    if((result.format_version==68 || result.format_version==70 || result.format_version==74 || result.format_version==78 || result.format_version==80)){field(in,"native_collection_partitions");result.collection_partitions=number(in,10000);}
    if(result.format_version==8 || result.format_version==9){field(in,"native_window");result.window=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==13){field(in,"native_window_ranges");result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==14){field(in,"native_values");result.values=number(in,1);result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==15){field(in,"native_subqueries");result.subqueries=number(in,1);result.values=number(in,1);result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==16){field(in,"native_generators");result.generators=number(in,1);result.subqueries=number(in,1);result.values=number(in,1);result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(is_hash_partition_pair_format(result.format_version) || result.format_version==53){field(in,"native_partition_pairs");result.partition_pairs=number(in,1);}
    if((is_ordered_join_format(result.format_version) || result.format_version==100 || result.format_version==101 || result.format_version==94 || result.format_version==95 || result.format_version==96) || result.format_version==67 || result.format_version==66 || result.format_version==64 || result.format_version==17 || result.format_version==20 || result.format_version==34 || result.format_version==35 || result.format_version==53 || (result.format_version==54 || result.format_version==56) || result.format_version==63 || result.format_version==62 || result.format_version==61 || result.format_version==60 || result.format_version==59 || result.format_version==58 || result.format_version==57 || result.format_version==55 || result.format_version==37 || result.format_version==38 || result.format_version==39 || result.format_version==40 || result.format_version==41 || result.format_version==42 || result.format_version==43 || result.format_version==44 || result.format_version==47 || result.format_version==48 || result.format_version==49 || result.format_version==50 || result.format_version==51 || result.format_version==21 || result.format_version==22 || result.format_version==23 || result.format_version==24 || result.format_version==25 || result.format_version==89 || result.format_version==97 || result.format_version==28 || result.format_version==29 || result.format_version==30){field(in,"native_join_keys");result.join_keys=number(in,1);const auto build=number(in,UINT32_MAX),probe=number(in,UINT32_MAX);if(build || probe)result.partitioning.broadcast=NativeBroadcastJoin{static_cast<uint32_t>(build),static_cast<uint32_t>(probe)};result.generators=number(in,1);result.subqueries=number(in,1);result.values=number(in,1);result.window_ranges=number(in,1);result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==19 || result.format_version==33 || result.format_version==45 || result.format_version==52 || result.format_version==85 || result.format_version==87 || result.format_version==91){NativeRangeContract range;field(in,"native_range");range.role=static_cast<NativeRangeRole>(number(in,4));range.buckets=number(in,10000);range.data_port=number(in,128);range.bounds_port=number(in,128);range.bucket_column=number(in,UINT32_MAX);const auto count=number(in,10000);
        for(uint64_t i=0;i<count;++i){field(in,"native_order_key");const auto column=number(in,UINT32_MAX);const bool descending=number(in,1),nulls_first=number(in,1);range.keys.push_back({static_cast<uint32_t>(column),descending,nulls_first});}range.sampled=result.format_version==52 || result.format_version==85 || result.format_version==87 || result.format_version==91;result.range=std::move(range);if(result.format_version==33 || result.format_version==45 || result.format_version==52){field(in,"native_range_type");result.range->key_type_identity=quoted(in);field(in,"native_range_codec");result.state_codec=number(in,1);}}
    if(result.format_version==12){field(in,"native_window_values");result.window_values=number(in,1);result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==11){field(in,"native_set_operations");result.set_operations=number(in,1);result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==10){field(in,"native_any_join");result.any_join=number(in,1);result.window=number(in,1);result.window_frames=number(in,1);result.composition=number(in,1);result.state_codec=number(in,1);}
    if(result.format_version==9){field(in,"native_window_frames");result.window_frames=number(in,1);}
    if(result.format_version==6 || result.format_version==7 || result.format_version==36){field(in,"native_composition");result.composition=number(in,1);result.state_codec=number(in,1);}
    if((result.format_version==5 || result.format_version==32)) {
        NativeTopNContract topn;field(in,"native_topn");topn.role=static_cast<NativeTopNRole>(number(in,1));
        topn.limit=number(in,INT64_MAX);topn.offset=number(in,INT64_MAX);result.state_codec=number(in,1);
        const auto count=number(in,10000);
        for(uint64_t i=0;i<count;++i){field(in,"native_order_key");const auto column=number(in,UINT32_MAX);
            const bool descending=number(in,1),nulls_first=number(in,1);topn.keys.push_back({static_cast<uint32_t>(column),descending,nulls_first});}
        result.topn=std::move(topn);
    }
    if (result.format_version == 22 || result.format_version==37 || result.format_version==38 || ((result.format_version==43 || result.format_version==44 || result.format_version==47 || result.format_version==48) && result.partitioning.scope==NativePartitionScope::MapPipeline)) {
        field(in, "native_map"); result.partitioning.probe_port = number(in, UINT32_MAX);
        const auto count = number(in, 127);
        for (uint64_t i = 0; i < count; ++i) { field(in, "native_build"); result.partitioning.build_ports.push_back(number(in, UINT32_MAX)); }
    }
    if(has_ordered_join_lineage(result.format_version) || result.format_version==97 || result.format_version==66 || result.format_version==63 || result.format_version==62 || result.format_version==61 || result.format_version==60 || result.format_version==21 || result.format_version==28 || result.format_version==50 || (result.format_version==54 || result.format_version==56)) {
        field(in,"native_lineage");const auto count=number(in,10000);
        for(uint64_t i=0;i<count;++i) {
            field(in,"native_retained");const auto output=number(in,UINT32_MAX),port=number(in,128),source=number(in,UINT32_MAX);
            result.output_lineage.push_back({static_cast<uint32_t>(output),{static_cast<uint32_t>(port),static_cast<uint32_t>(source)}});
        }
    }
    if(result.format_version==45) {
        field(in,"native_range_output_keys");const auto count=number(in,10000);
        for(uint64_t i=0;i<count;++i) {field(in,"native_order_key");const auto column=number(in,UINT32_MAX);
            const bool descending=number(in,1),nulls_first=number(in,1);
            result.range->output_keys.push_back({static_cast<uint32_t>(column),descending,nulls_first});}
    }
    if(result.format_version==47 || result.format_version==48) {
        NativeRankContract r;field(in,"native_rank");r.role=static_cast<NativeRankRole>(number(in,3));
        r.data_port=number(in,128);r.metadata_port=number(in,128);r.data_columns=number(in,9996);
        const auto keys=number(in,10000), functions=number(in,10000);
        for(size_t i=0;i<keys;++i){field(in,"native_rank_key");NativeTopNKey key;key.column_index=number(in,9999);key.descending=number(in,1);key.nulls_first=number(in,1);r.keys.push_back(key);r.key_types.push_back(quoted(in));}
        for(size_t i=0;i<functions;++i){field(in,"native_rank_function");NativeRankFunction f;f.kind=static_cast<NativeRankKind>(number(in,5));f.tiles=number(in,INT64_MAX);r.functions.push_back(f);}
        result.rank=std::move(r);
    }
    if (result.format_version==43 || result.format_version==44) {
        NativeOffsetContract offset; field(in,"native_offset"); offset.role=static_cast<NativeOffsetRole>(number(in,2));
        offset.offset=number(in,INT64_MAX); offset.data_port=number(in,128); offset.metadata_port=number(in,128);
        const auto count=number(in,10000);
        for (uint64_t i=0;i<count;++i) {
            field(in,"native_offset_key"); const auto column=number(in,UINT32_MAX);
            const bool descending=number(in,1), nulls_first=number(in,1);
            offset.keys.push_back({static_cast<uint32_t>(column),descending,nulls_first}); offset.key_types.push_back(quoted(in));
        }
        result.offset=std::move(offset);
    }

    in >> std::ws;
    const auto tail = in.tellg(); std::string tag;
    if (in >> tag && tag == "native_metrics") {
        const auto count = number(in, 64);
        for (uint64_t i = 0; i < count; ++i) {
            field(in, "native_metric"); NativeMetricsMarker metric;
            metric.binding.accumulator = static_cast<int64_t>(number(in, INT64_MAX));
            const auto depth = number(in, 256);
            for (uint64_t j = 0; j < depth; ++j) metric.path.push_back(number(in, 128));
            metric.binding.definition = {quoted(in), quoted(in), quoted(in), quoted(in)};
            metric.binding.definition.input_columns = number(in, 10000);
            result.metrics.push_back(std::move(metric));
        }
    } else { in.clear(); if (tail != std::streampos(-1)) in.seekg(tail); }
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

void validate_task_spec(const TaskSpec &spec) { check_spec(spec); }
void TaskSpecValidator::validate(const TaskSpec &spec) {
    check_spec(spec,fragment_ ? &*fragment_ : nullptr);
    if (spec.computation_base) { fragment_.reset(); return; }
    if (!fragment_ || !same_native_task_fragment(*fragment_,*spec.native_fragment))
        fragment_ = *spec.native_fragment;
}
static void validate_native_fragment_impl(const NativeTaskFragment &fragment, bool inspect_region) {
    if (is_native_sample(fragment)) {
        const auto program = decode_native_sample(fragment);
        require(same_native_task_fragment(make_native_sample(program.input, program.sample), fragment),
            "Sample envelope changed its input schema or capabilities");
        return;
    }
    if (is_native_tail(fragment)) {
        const auto program = decode_native_tail(fragment);
        require(same_native_task_fragment(make_native_tail(program.input, program.limit, program.final), fragment),
            "Tail envelope has mixed capabilities or a changed schema");
        return;
    }
    if(is_native_range_map(fragment)) {
        const auto program=decode_native_range_map(fragment);
        require(same_native_task_fragment(make_native_range_map(program.input,program.map,is_native_range_general(fragment)),fragment),
            "Range map envelope has mixed capabilities or a changed schema");
        return;
    }
    if (is_native_range_sample(fragment)) {
        const auto program = decode_native_range_sample(fragment);
        auto expected = make_native_range_sample(program.input, program.sample,is_native_range_general(fragment));
        require(same_native_task_fragment(expected, fragment), "Range sample envelope has mixed capabilities or a changed schema");
        return;
    }
    require(((fragment.format_version==69 || fragment.format_version==71 || fragment.format_version==75 || fragment.format_version==79 || fragment.format_version==81))==bool(fragment.range_input),"Range input capability requires format69");
    if(fragment.range_input) {
        const auto &range=*fragment.range_input;
        require(range.partitions>1 && range.partitions<=10000 && range.step!=0 && range.start!=range.end &&
            ((range.start<range.end)==(range.step>0)) && fragment.generators && !fragment.collection_partitions &&
            fragment.sources.empty() && fragment.partitioning.scope==NativePartitionScope::RowLocal &&
            fragment.partitioning.keys.empty() && !fragment.partitioning.broadcast && !fragment.partitioning.probe_port &&
            fragment.partitioning.build_ports.empty() && !fragment.state_codec && !fragment.topn && !fragment.composition &&
            !fragment.window && !fragment.window_frames && !fragment.any_join && !fragment.set_operations &&
            !fragment.window_values && !fragment.subqueries && !fragment.values && !fragment.window_ranges &&
            !fragment.partition_pairs && !fragment.join_keys && !fragment.range && fragment.output_lineage.empty() &&
            !fragment.offset && !fragment.rank,"Range input requires an isolated nonempty native definition");
    }
    require(((fragment.format_version==68 || fragment.format_version==70 || fragment.format_version==74 || fragment.format_version==78 || fragment.format_version==80))==bool(fragment.collection_partitions),
        "parallel collection capability requires format68");
    if(fragment.collection_partitions) require(fragment.collection_partitions>1 && fragment.collection_partitions<=10000 &&
        fragment.partitioning.scope==NativePartitionScope::RowLocal && fragment.sources.empty() &&
        fragment.partitioning.keys.empty() && !fragment.partitioning.broadcast && !fragment.partitioning.probe_port &&
        fragment.partitioning.build_ports.empty() && !fragment.state_codec && !fragment.topn && !fragment.composition &&
        !fragment.window && !fragment.window_frames && !fragment.any_join && !fragment.set_operations &&
        !fragment.window_values && !fragment.subqueries && !fragment.values && !fragment.window_ranges &&
        !fragment.generators && !fragment.partition_pairs && !fragment.join_keys && !fragment.range &&
        fragment.output_lineage.empty() && !fragment.offset && !fragment.rank, "parallel collection mixed capabilities");
    if(is_ordered_join_format(fragment.format_version)) require(fragment.partitioning.scope==NativePartitionScope::HashJoin &&
        fragment.sources.size()==2 && fragment.partitioning.keys.size()>=2 && fragment.partitioning.keys.size()%2==0 &&
        fragment.join_keys && (!fragment.state_codec || fragment.format_version == 72 ||
            fragment.format_version == ordered_left_join_lineage_format || ordered_join_wide_payload_format(fragment.format_version)) &&
        !fragment.composition && !fragment.window && !fragment.window_frames &&
        !fragment.window_values && !fragment.window_ranges && !fragment.any_join && !fragment.set_operations &&
        !fragment.values && fragment.subqueries==(fragment.format_version==ordered_mark_join_format) && !fragment.generators && !fragment.topn && !fragment.range &&
        (fragment.partition_pairs==(fragment.format_version==ordered_inner_skew_join_format)) && !fragment.partitioning.broadcast &&
        has_ordered_join_lineage(fragment.format_version)==!fragment.output_lineage.empty() &&
        !fragment.offset && !fragment.rank,"ordered Join mixed capabilities");
    if(fragment.format_version==95 || fragment.format_version==96) {
        require(fragment.sources.size()==1 && !fragment.output_schema.empty() &&
            fragment.partitioning.scope==NativePartitionScope::Single && fragment.partitioning.keys.empty() &&
            !fragment.partitioning.broadcast && !fragment.partitioning.probe_port && fragment.partitioning.build_ports.empty() &&
            !fragment.state_codec && !fragment.composition && !fragment.any_join && !fragment.set_operations &&
            !fragment.values && !fragment.generators && !fragment.subqueries && !fragment.join_keys &&
            !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank && !fragment.range_input &&
            !fragment.collection_partitions && !fragment.partition_pairs && fragment.output_lineage.empty() &&
            fragment.window==(fragment.format_version==95) && !fragment.window_values && !fragment.window_ranges &&
            (!fragment.window_frames || fragment.window),"Full BNLJ phase requires an exact complete Single role without mixed capabilities");
    }
    if (fragment.format_version == 82 || fragment.format_version == 94) {
        require(fragment.sources.size() == 1 && !fragment.output_schema.empty() &&
            fragment.partitioning.scope == NativePartitionScope::RowLocal && fragment.partitioning.keys.empty() &&
            !fragment.partitioning.broadcast && !fragment.partitioning.probe_port && fragment.partitioning.build_ports.empty() &&
            (!fragment.state_codec || fragment.format_version == 94) && !fragment.composition && !fragment.window && !fragment.window_frames &&
            !fragment.window_values && !fragment.window_ranges && !fragment.any_join && !fragment.set_operations &&
            !fragment.values && (fragment.generators == (fragment.format_version == 94)) && !fragment.subqueries && !fragment.join_keys &&
            !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank && !fragment.range_input &&
            !fragment.collection_partitions && !fragment.partition_pairs && fragment.output_lineage.empty(),
            "Expand requires one source, fresh row-local outputs and no mixed capabilities");
    }
    if (fragment.format_version == 100) {
        const auto scope = fragment.partitioning.scope;
        const bool complete = (scope == NativePartitionScope::Single && fragment.partitioning.keys.empty()) ||
            (scope == NativePartitionScope::HashWindow && fragment.partitioning.keys.size() == 1);
        require(fragment.sources.size() == 1 && !fragment.output_schema.empty() &&
            (fragment.window ? complete : scope == NativePartitionScope::RowLocal && fragment.partitioning.keys.empty()) &&
            !fragment.partitioning.broadcast && !fragment.partitioning.probe_port && fragment.partitioning.build_ports.empty() &&
            !fragment.state_codec && !fragment.composition && !fragment.window_ranges &&
            (!fragment.window_frames || fragment.window) && (!fragment.window_values || fragment.window) &&
            !fragment.any_join && !fragment.set_operations && !fragment.values && !fragment.generators &&
            !fragment.subqueries && !fragment.join_keys && !fragment.topn && !fragment.range && !fragment.offset &&
            !fragment.rank && !fragment.range_input && !fragment.collection_partitions && !fragment.partition_pairs &&
            fragment.output_lineage.empty(), "MERGE fragment requires one source and a qualified action or cardinality domain");
    }
    if (fragment.format_version == 101) {
        require(fragment.sources.size() == 1 && !fragment.output_schema.empty() &&
            fragment.output_schema.front().type.kind == TypeKind::BigInt && !fragment.output_schema.front().nullable &&
            fragment.partitioning == NativePartitionContract{NativePartitionScope::RowLocal, {}} &&
            fragment.window && !fragment.window_ranges && !fragment.window_values &&
            !fragment.state_codec && !fragment.composition && !fragment.any_join && !fragment.set_operations &&
            !fragment.values && !fragment.generators && !fragment.subqueries && !fragment.join_keys &&
            !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank && !fragment.range_input &&
            !fragment.collection_partitions && !fragment.partition_pairs && fragment.output_lineage.empty() &&
            fragment.metrics.empty(), "MERGE target ID requires one partition-local numbering input");
    }
    const bool seeded_generator=fragment.format_version==41 || fragment.format_version==42;
    const bool partitioned_subquery=fragment.format_version==37 || fragment.format_version==38;
    require((is_outer_skew_join_format(fragment.format_version) || is_ordered_join_format(fragment.format_version) || fragment.format_version == 100 || fragment.format_version == 101 || fragment.format_version == 97 || fragment.format_version == 95 || fragment.format_version == 96 || fragment.format_version == 94 || fragment.format_version == 92 || fragment.format_version == 93 || fragment.format_version == 89 || fragment.format_version == 82 || fragment.format_version == 80 || fragment.format_version == 81 || fragment.format_version == 78 || fragment.format_version == 79 || fragment.format_version == 76 || fragment.format_version == 77 || fragment.format_version == 74 || fragment.format_version == 75 || fragment.format_version == 72 || fragment.format_version == 65 || fragment.format_version == 71 || fragment.format_version == 70 || fragment.format_version == 69 || fragment.format_version == 68 || fragment.format_version == 67 || fragment.format_version == 66 || fragment.format_version == 64 || fragment.format_version == 1 || fragment.format_version == 2 || fragment.format_version == 3 || fragment.format_version == 4 || fragment.format_version == 5 || fragment.format_version == 6 || fragment.format_version == 7 || fragment.format_version == 8 || fragment.format_version == 9 || fragment.format_version == 10 || fragment.format_version == 11 || fragment.format_version == 12 || fragment.format_version == 13 || fragment.format_version == 14 || fragment.format_version == 15 || fragment.format_version == 16 || fragment.format_version == 17 || fragment.format_version == 19 || fragment.format_version == 20 || fragment.format_version == 21 || fragment.format_version == 22 || fragment.format_version == 23 || fragment.format_version == 24 || fragment.format_version == 25 || fragment.format_version == 26 || fragment.format_version == 27 || fragment.format_version == 28 || fragment.format_version == 29 || fragment.format_version == 30 || fragment.format_version == 32 || fragment.format_version == 33 || fragment.format_version == 34 || fragment.format_version == 35 || fragment.format_version == 36 || fragment.format_version == 37 || fragment.format_version == 38 || fragment.format_version == 39 || fragment.format_version == 40 || fragment.format_version == 41 || fragment.format_version == 42 || fragment.format_version == 43 || fragment.format_version == 44 || fragment.format_version == 45 || fragment.format_version == 46 || fragment.format_version==47 || fragment.format_version==48 || fragment.format_version==49 || fragment.format_version==50 || fragment.format_version==51 || fragment.format_version==52 || fragment.format_version==53 || fragment.format_version==54 || fragment.format_version==63 || fragment.format_version==62 || fragment.format_version==61 || fragment.format_version==60 || fragment.format_version==59 || fragment.format_version==58 || fragment.format_version==57 || fragment.format_version==55 || fragment.format_version==56) && fragment.engine_version == "v2.0.0" &&
        fragment.build_id == native_fragment_build_id, "unsupported native fragment format/engine/build");
    require((is_hash_partition_pair_format(fragment.format_version) || fragment.format_version==53)==fragment.partition_pairs,"partition pair capability requires a recognized Join format");
    if(fragment.format_version==ordered_inner_skew_join_format) require(fragment.partitioning.keys.size()==2,
        "ordered Skew Join requires one pair of Hash keys");
    else if(is_hash_partition_pair_format(fragment.format_version))require(fragment.partitioning.scope==NativePartitionScope::HashJoin && fragment.sources.size()==2 && !fragment.join_keys &&
        !fragment.state_codec && !fragment.composition && !fragment.window && !fragment.window_frames && !fragment.window_values && !fragment.window_ranges && !fragment.topn && !fragment.range && !fragment.any_join &&
        !fragment.set_operations && !fragment.values && !fragment.subqueries && !fragment.generators,"partition pairs require clean Hash Join");
    if(fragment.format_version==53) require(fragment.partitioning.scope==NativePartitionScope::PartitionedNestedLoopJoin &&
        fragment.partitioning.keys.empty() && fragment.partitioning.broadcast && fragment.sources.size()==2 &&
        fragment.output_lineage.empty(),"Cartesian requires isolated binary Join roles");
    if(seeded_generator) require(fragment.generators && fragment.partitioning.scope==NativePartitionScope::RowLocal &&
        fragment.sources.size()==1 && fragment.partitioning.keys.empty() && !fragment.partitioning.broadcast &&
        fragment.state_codec==(fragment.format_version==42) && fragment.output_lineage.empty() && !fragment.topn && !fragment.range &&
        !fragment.subqueries && !fragment.values && !fragment.composition && !fragment.window && !fragment.window_frames &&
        !fragment.window_ranges && !fragment.window_values && !fragment.any_join && !fragment.set_operations && !fragment.join_keys,
        "partitioned Generator mixed capabilities");
    if(fragment.format_version==39 || fragment.format_version==40 || fragment.format_version==67)
        require(fragment.partitioning.scope==NativePartitionScope::RowLocal && fragment.sources.size()==1 &&
            fragment.partitioning.keys.empty() && !fragment.partitioning.broadcast && fragment.output_lineage.empty() &&
            (fragment.format_version==67 || fragment.state_codec==(fragment.format_version==40)) && !fragment.composition && !fragment.window &&
            !fragment.window_frames && !fragment.window_values && !fragment.window_ranges && !fragment.any_join &&
            !fragment.set_operations && !fragment.values && !fragment.subqueries && !fragment.generators &&
            !fragment.join_keys && !fragment.topn && !fragment.range, "local Order/Limit pipeline mixed capabilities");
    if(fragment.format_version==66)
        require(fragment.partitioning.scope==NativePartitionScope::RowLocal && fragment.sources.size()==1 &&
            fragment.partitioning.keys.empty() && !fragment.partitioning.broadcast && !fragment.output_lineage.empty() &&
            !fragment.composition && !fragment.window && !fragment.window_frames && !fragment.window_values &&
            !fragment.window_ranges && !fragment.any_join && !fragment.set_operations && !fragment.values &&
            !fragment.subqueries && !fragment.generators && !fragment.join_keys && !fragment.topn && !fragment.range &&
            !fragment.offset && !fragment.rank && !fragment.partitioning.probe_port && fragment.partitioning.build_ports.empty(),
            "local Sort lineage requires isolated single-source row-local proof");
    if(fragment.format_version==32) require(fragment.topn && fragment.topn->role==NativeTopNRole::Local &&
        fragment.state_codec && fragment.partitioning.scope==NativePartitionScope::RowLocal && fragment.sources.size()==1 &&
        !fragment.composition && !fragment.window && !fragment.window_frames && !fragment.window_values && !fragment.window_ranges &&
        !fragment.any_join && !fragment.set_operations && !fragment.generators && !fragment.values && !fragment.subqueries &&
        !fragment.join_keys && !fragment.range && fragment.output_lineage.empty(),"format32 requires local codec TopN");
    if(fragment.format_version==46) require(fragment.partitioning.scope==NativePartitionScope::PartialGroups &&
        fragment.sources.size()==1 && fragment.partitioning.keys.empty() && !fragment.state_codec &&
        !fragment.composition && !fragment.window && !fragment.window_frames && !fragment.window_values && !fragment.window_ranges &&
        !fragment.any_join && !fragment.set_operations && !fragment.generators && !fragment.values &&
        !fragment.subqueries && !fragment.join_keys && !fragment.topn && !fragment.range && fragment.output_lineage.empty(),
        "format46 requires local grouping domain");
    require((fragment.format_version==46 || ((fragment.format_version==54 || fragment.format_version==56 || fragment.format_version==62) && fragment.partitioning.scope==NativePartitionScope::PartialGroups))==(fragment.partitioning.scope==NativePartitionScope::PartialGroups),
        "PartialGroups requires format46");
    if(fragment.format_version==30) require(fragment.composition &&
        ((fragment.partitioning.scope==NativePartitionScope::HashSet && fragment.set_operations) ||
         (fragment.partitioning.scope==NativePartitionScope::HashDistinct && !fragment.set_operations && fragment.state_codec)) &&
        !fragment.window && !fragment.window_frames && !fragment.window_values && !fragment.window_ranges &&
        !fragment.any_join && !fragment.values && !fragment.subqueries && !fragment.generators && !fragment.join_keys &&
        !fragment.topn && !fragment.range && fragment.output_lineage.empty(),"format30 requires a proven distributed set domain");
    if(fragment.format_version==29) require(fragment.window && fragment.state_codec &&
        fragment.partitioning.scope==NativePartitionScope::HashWindow && !fragment.composition &&
        !fragment.any_join && !fragment.set_operations && !fragment.values && !fragment.subqueries &&
        !fragment.generators && !fragment.join_keys && !fragment.topn && !fragment.range &&
        fragment.output_lineage.empty(), "format29 requires a codec-bearing HashWindow");
    if(fragment.format_version==55) require(fragment.window && fragment.sources.size()==1 &&
        fragment.partitioning.scope==NativePartitionScope::HashWindow && fragment.partitioning.keys.size()>1 && fragment.partitioning.keys.size()<=max_entries &&
        !fragment.composition && !fragment.any_join && !fragment.set_operations && !fragment.subqueries && !fragment.values &&
        !fragment.generators && !fragment.join_keys && !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank &&
        fragment.output_lineage.empty(),"composite Window requires isolated native tuple proof");
    if(fragment.format_version==56) require(fragment.partitioning.scope==NativePartitionScope::PartialAggregate && fragment.state_codec,
        "partial aggregate lineage requires native state output");
    if(fragment.format_version==57 || fragment.format_version==58) require(fragment.sources.size()==1 && fragment.partitioning.scope==NativePartitionScope::HashDistinct &&
        fragment.partitioning.keys.size()>1 && fragment.partitioning.keys.size()<=max_entries && fragment.composition && !fragment.window && !fragment.join_keys &&
        !fragment.any_join && !fragment.set_operations && !fragment.values && !fragment.subqueries && !fragment.generators &&
        !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank && !fragment.window_frames &&
        !fragment.window_values && !fragment.window_ranges && fragment.output_lineage.empty(),
        "composite Distinct mixed capability/key tuple shape");
    const bool composite_set=fragment.format_version==59 || (fragment.format_version==63 && fragment.partitioning.scope==NativePartitionScope::HashSet && fragment.partitioning.keys.size()>2);
    if(composite_set) require(fragment.sources.size()==2 && fragment.partitioning.scope==NativePartitionScope::HashSet &&
        fragment.partitioning.keys.size()>2 && fragment.partitioning.keys.size()<=max_entries && fragment.partitioning.keys.size()%2==0 &&
        fragment.composition && fragment.set_operations && !fragment.window && !fragment.join_keys && !fragment.any_join &&
        !fragment.values && !fragment.subqueries && !fragment.generators && !fragment.topn && !fragment.range &&
        !fragment.offset && !fragment.rank && !fragment.window_frames && !fragment.window_values && !fragment.window_ranges &&
        (fragment.format_version==63 || fragment.output_lineage.empty()),"composite Set mixed capability/key tuple shape");
    if(fragment.format_version==63) require(fragment.composition && !fragment.output_lineage.empty() &&
        !fragment.partitioning.keys.empty() && fragment.partitioning.keys.size()<=max_entries &&
        ((fragment.partitioning.scope==NativePartitionScope::HashDistinct && fragment.sources.size()==1 && !fragment.set_operations) ||
         (fragment.partitioning.scope==NativePartitionScope::HashSet && fragment.sources.size()==2 && fragment.set_operations &&
          fragment.partitioning.keys.size()>=2 && fragment.partitioning.keys.size()%2==0 &&
          std::all_of(fragment.output_lineage.begin(),fragment.output_lineage.end(),[&](const auto &lineage) {
              return lineage.source.port==fragment.partitioning.keys.front().port;
          }))) && !fragment.window && !fragment.join_keys && !fragment.any_join && !fragment.values && !fragment.subqueries &&
        !fragment.generators && !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank &&
        !fragment.window_frames && !fragment.window_values && !fragment.window_ranges,"dedup lineage requires ordinary DISTINCT or left-valued Set");
    if(fragment.format_version==62) require(fragment.sources.size()==1 &&
        (fragment.partitioning.scope==NativePartitionScope::HashAggregate || fragment.partitioning.scope==NativePartitionScope::PartialAggregate ||
         fragment.partitioning.scope==NativePartitionScope::PartialGroups) && fragment.partitioning.keys.size()>1 &&
        fragment.partitioning.keys.size()<=max_entries && !fragment.output_lineage.empty() &&
        (fragment.partitioning.scope!=NativePartitionScope::PartialAggregate || fragment.state_codec) &&
        !fragment.window && !fragment.composition && !fragment.join_keys && !fragment.any_join && !fragment.set_operations &&
        !fragment.values && !fragment.subqueries && !fragment.generators && !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank &&
        !fragment.window_frames && !fragment.window_values && !fragment.window_ranges &&
        std::all_of(fragment.output_lineage.begin(),fragment.output_lineage.end(),[&](const auto &lineage) {
            return std::find(fragment.partitioning.keys.begin(),fragment.partitioning.keys.end(),lineage.source)!=fragment.partitioning.keys.end();
        }),"aggregate tuple lineage requires a complete ordinary grouping domain");
    if(fragment.format_version==61) require(fragment.window && fragment.sources.size()==1 &&
        fragment.partitioning.scope==NativePartitionScope::HashWindow && !fragment.partitioning.keys.empty() &&
        fragment.partitioning.keys.size()<=max_entries && !fragment.composition && !fragment.any_join &&
        !fragment.set_operations && !fragment.subqueries && !fragment.values && !fragment.generators &&
        !fragment.join_keys && !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank &&
        !fragment.output_lineage.empty(),"Window lineage requires an isolated keyed Window");
    const bool inherited_join=fragment.format_version==60;
    const bool composite_join=(is_ordered_join_format(fragment.format_version)) || fragment.format_version==51 || inherited_join;
    if(inherited_join) require(fragment.partitioning.scope==NativePartitionScope::HashJoin ||
        (fragment.partitioning.scope==NativePartitionScope::BroadcastJoin && !fragment.output_lineage.empty()),
        "composite inherited domain requires Hash Join or a visible Broadcast stream key");
    if(composite_join) require(fragment.sources.size()==2 && ((is_ordered_join_format(fragment.format_version))?fragment.partitioning.keys.size()>=2:fragment.partitioning.keys.size()>2) && fragment.partitioning.keys.size()<=max_entries &&
        fragment.partitioning.keys.size()%2==0 &&
        (fragment.partitioning.scope==NativePartitionScope::HashJoin || fragment.partitioning.scope==NativePartitionScope::BroadcastJoin) &&
        fragment.join_keys && (inherited_join || has_ordered_join_lineage(fragment.format_version) || fragment.output_lineage.empty()) && !fragment.composition && !fragment.window &&
        !fragment.any_join && !fragment.set_operations && !fragment.values && fragment.subqueries==(fragment.format_version==ordered_mark_join_format) && !fragment.generators &&
        !fragment.topn && !fragment.range && !fragment.window_frames && !fragment.window_values && !fragment.window_ranges,
        "composite Join mixed capability/key tuple shape");
    require(fragment.output_lineage.size()<=10000 && (inherited_join ||
        (has_ordered_join_lineage(fragment.format_version) || fragment.format_version==97 || fragment.format_version==66 || fragment.format_version==63 || fragment.format_version==62 || fragment.format_version==61 || fragment.format_version==21 || fragment.format_version==28 || fragment.format_version==50 || fragment.format_version==54 || fragment.format_version==56)==!fragment.output_lineage.empty()),
        "native lineage requires an explicit proof capability");
    if(has_ordered_join_lineage(fragment.format_version) || fragment.format_version==97 || fragment.format_version==66 || fragment.format_version==63 || fragment.format_version==62 || fragment.format_version==61 || fragment.format_version==60 || fragment.format_version==21 || fragment.format_version==28 || fragment.format_version==50 || (fragment.format_version==54 || fragment.format_version==56)) {
        require((fragment.format_version==97 && fragment.partitioning.scope==NativePartitionScope::PartialWindow) || (fragment.format_version==63 && (fragment.partitioning.scope==NativePartitionScope::HashDistinct || fragment.partitioning.scope==NativePartitionScope::HashSet)) || (fragment.format_version==61 && fragment.partitioning.scope==NativePartitionScope::HashWindow) || fragment.partitioning.scope==NativePartitionScope::RowLocal || fragment.partitioning.scope==NativePartitionScope::HashJoin ||
            fragment.partitioning.scope==NativePartitionScope::BroadcastJoin ||
            ((fragment.format_version==54 || fragment.format_version==56 || fragment.format_version==62) && (fragment.partitioning.scope==NativePartitionScope::HashAggregate ||
             fragment.partitioning.scope==NativePartitionScope::PartialAggregate || fragment.partitioning.scope==NativePartitionScope::PartialGroups)),
            "native lineage scope");
        if((fragment.format_version==54 || fragment.format_version==56)) require(fragment.sources.size()==1 &&
            ((fragment.partitioning.scope==NativePartitionScope::HashAggregate && fragment.partitioning.keys.size()==1) ||
             ((fragment.partitioning.scope==NativePartitionScope::PartialAggregate || fragment.partitioning.scope==NativePartitionScope::PartialGroups) && fragment.partitioning.keys.empty())) &&
            std::all_of(fragment.output_lineage.begin(),fragment.output_lineage.end(),[&](const auto &lineage) {
                return fragment.partitioning.scope!=NativePartitionScope::HashAggregate || lineage.source==fragment.partitioning.keys.front();
            }),"aggregate lineage requires one ordinary grouping key");
        require(has_ordered_join_lineage(fragment.format_version) || fragment.format_version==97 || fragment.format_version==66 || fragment.format_version==63 || fragment.format_version==62 || fragment.format_version==61 || inherited_join || fragment.format_version==50 || (fragment.format_version==54 || fragment.format_version==56) || fragment.state_codec==(fragment.format_version==28),"codec lineage requires format28; format21 remains codec-free");
        require((fragment.format_version==63 || !fragment.composition) && (!fragment.window || fragment.format_version==61 || fragment.format_version==97) && !fragment.any_join && (fragment.format_version==63 || !fragment.set_operations) &&
            !fragment.values && !fragment.subqueries && !fragment.generators && !fragment.topn && !fragment.range &&
            (fragment.format_version==61 || fragment.format_version==97 || (!fragment.window_frames && !fragment.window_values && !fragment.window_ranges)),"native lineage mixed graph");
        std::set<uint32_t> outputs;
        for(const auto &lineage:fragment.output_lineage) {
            if (has_ordered_join_lineage(fragment.format_version)) {
                const auto &keys = fragment.partitioning.keys;
                const auto middle = keys.begin() + keys.size() / 2;
                const auto first = fragment.format_version == ordered_right_join_lineage_format ? middle : keys.begin();
                const auto last = fragment.format_version == ordered_left_join_lineage_format ? middle : keys.end();
                require(std::find(first, last, lineage.source) != last,
                    "ordered Join lineage must retain a routing key from a preserved side");
            }
            if (fragment.partitioning.scope==NativePartitionScope::BroadcastJoin)
                require(fragment.partitioning.broadcast &&
                    lineage.source.port==fragment.partitioning.broadcast->probe_port,
                    "broadcast lineage must retain the probe side");
            const auto source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &s){return s.port==lineage.source.port;});
            require(source!=fragment.sources.end(),"native lineage source missing");
            const auto input=std::find_if(source->schema.begin(),source->schema.end(),[&](const auto &f){return f.id==lineage.source.field;});
            const auto output=std::find_if(fragment.output_schema.begin(),fragment.output_schema.end(),[&](const auto &f){return f.id==lineage.output;});
            require(input!=source->schema.end() && output!=fragment.output_schema.end() && input->type==output->type &&
                outputs.insert(lineage.output).second,"native lineage field/type mismatch");
        }
    }
    const auto payload_limit = native_fragment_payload_limit(fragment.format_version);
    if (fragment.payload.empty() || fragment.payload.size() > payload_limit) {
        require(false, "native fragment payload limit (format " + std::to_string(fragment.format_version) +
            ", scope " + std::to_string(static_cast<unsigned>(fragment.partitioning.scope)) +
            ", bytes " + std::to_string(fragment.payload.size()) + ", limit " + std::to_string(payload_limit) + ")");
    }
    require(fragment.sources.size() <= 128, "native source count limit");
    validate_storage_schema(fragment.output_schema);
    std::set<uint32_t> ports;
    for (const auto &source : fragment.sources) {
        require(source.port && source.port <= 128 && ports.insert(source.port).second && !source.identity.empty() && source.identity.size() <= 4096 &&
            source.identity.find('\0') == std::string::npos, "invalid native source contract");
        validate_storage_schema(source.schema);
    }
    if(fragment.format_version==49)require(fragment.state_codec && fragment.window &&
        (fragment.partitioning.scope==NativePartitionScope::Single || fragment.partitioning.scope==NativePartitionScope::HashWindow) &&
        fragment.sources.size()==1 && !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank &&
        !fragment.composition && !fragment.window_ranges && !fragment.any_join &&
        !fragment.set_operations && !fragment.values && !fragment.subqueries && !fragment.generators && !fragment.join_keys &&
        fragment.output_lineage.empty(),"state Window mixed capability/complete input");
    require((fragment.format_version==47 || fragment.format_version==48)==bool(fragment.rank),"GlobalRank requires versioned capability");
    if(fragment.rank) {
        const auto &r=*fragment.rank;const bool apply=r.role==NativeRankRole::Apply, prefix=r.role==NativeRankRole::Prefix, local=r.role==NativeRankRole::Local;
        require(unsigned(r.role)<=3 && r.data_columns && r.data_columns<=9996 && r.data_port && ports.count(r.data_port) && r.data_port!=r.metadata_port && (apply?(r.metadata_port && ports.count(r.metadata_port)):!r.metadata_port) && fragment.sources.size()==(apply?2u:1u),"GlobalRank source/role dimensions");
        require(!r.functions.empty() && r.functions.size()<=10000-r.data_columns && r.keys.size()==r.key_types.size() && r.keys.size()<=10000 && (!prefix || r.keys.empty()),"GlobalRank function/key dimensions");
        for(const auto &f:r.functions)require(unsigned(f.kind)<=5 && (f.kind==NativeRankKind::Ntile?(f.tiles && f.tiles<=uint64_t(INT64_MAX)):!f.tiles),"GlobalRank invalid function/tiles");
        for(size_t i=0;i<r.keys.size();++i)require(r.keys[i].column_index<r.data_columns && !r.key_types[i].empty() && r.key_types[i].size()<=1024*1024,"GlobalRank key type proof");
        require(fragment.partitioning.scope==(apply?NativePartitionScope::MapPipeline:prefix?NativePartitionScope::Single:NativePartitionScope::RowLocal) && fragment.partitioning.keys.empty() && !fragment.partitioning.broadcast && (!apply || (fragment.partitioning.probe_port==r.data_port && fragment.partitioning.build_ports==std::vector<uint32_t>{r.metadata_port})),"GlobalRank phase distribution");
        require(!fragment.offset && !fragment.range && !fragment.topn && !fragment.join_keys && fragment.output_lineage.empty() && !fragment.generators && !fragment.values && !fragment.subqueries && !fragment.composition && !fragment.any_join && !fragment.set_operations && !fragment.window_values && !fragment.window_ranges && fragment.window==(local || prefix) && fragment.state_codec==(fragment.format_version==48),"GlobalRank mixed capability");
        const auto meta=[&](const Schema &schema,size_t size){require(schema.size()==size,"GlobalRank metadata width");for(const auto &f:schema)require(f.type==DataType{} && !f.nullable,"GlobalRank metadata type");};
        for(const auto &source:fragment.sources) {
            if(source.port==r.metadata_port)meta(source.schema,4);
            else if(prefix)meta(source.schema,3);
            else require(source.schema.size()==r.data_columns+(local?0:4),"GlobalRank data width");
        }
        if(prefix)meta(fragment.output_schema,4);
        else if(r.role==NativeRankRole::Count)meta(fragment.output_schema,3);
        else require(fragment.output_schema.size()==r.data_columns+(apply?r.functions.size():4),"GlobalRank output width");
        const auto helpers=[&](const Schema &schema){for(size_t i=r.data_columns;i<r.data_columns+4;++i)require(schema.at(i).type==DataType{} && !schema.at(i).nullable,"GlobalRank helper type/nullability");};
        if(!prefix) {
            const auto data=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &v){return v.port==r.data_port;});
            if(!local)helpers(data->schema);
            if(local)helpers(fragment.output_schema);
            if(local || apply)for(size_t i=0;i<r.data_columns;++i)require(fragment.output_schema[i].type==data->schema[i].type && fragment.output_schema[i].nullable==data->schema[i].nullable,"GlobalRank retained data signature");
            if(apply)for(size_t i=0;i<r.functions.size();++i)require(fragment.output_schema[r.data_columns+i].type==((r.functions[i].kind==NativeRankKind::PercentRank || r.functions[i].kind==NativeRankKind::CumeDist)?DataType{TypeKind::Double}:DataType{}),"GlobalRank result type");
        }
    }
    const bool offset_format = fragment.format_version==43 || fragment.format_version==44;
    require(offset_format == bool(fragment.offset), "Offset requires its versioned capability");
    if (fragment.offset) {
        const auto &offset = *fragment.offset; const bool apply=offset.role==NativeOffsetRole::Apply;
        const bool prefix=offset.role==NativeOffsetRole::Prefix;
        require((apply || prefix || offset.role==NativeOffsetRole::Count) && offset.offset<=uint64_t(INT64_MAX) &&
            offset.data_port && offset.data_port!=offset.metadata_port && ports.count(offset.data_port) &&
            (apply ? offset.metadata_port && ports.count(offset.metadata_port) : !offset.metadata_port) &&
            fragment.sources.size()==(apply?2u:1u), "Offset source/phase dimensions");
        require(fragment.partitioning.scope==(apply?NativePartitionScope::MapPipeline:prefix?NativePartitionScope::Single:NativePartitionScope::RowLocal) &&
            fragment.partitioning.keys.empty() && !fragment.partitioning.broadcast &&
            (!apply || (fragment.partitioning.probe_port==offset.data_port && fragment.partitioning.build_ports==std::vector<uint32_t>{offset.metadata_port})), "Offset row/metadata domains");
        require(!fragment.topn && !fragment.range && !fragment.join_keys && fragment.output_lineage.empty() &&
            !fragment.generators && !fragment.subqueries && !fragment.values && !fragment.composition && !fragment.any_join &&
            !fragment.set_operations && !fragment.window_ranges && !fragment.window_values &&
            fragment.window==prefix && !fragment.window_frames && fragment.state_codec==(fragment.format_version==44), "Offset mixed graph capability");
        require(offset.keys.size()<=10000 && offset.key_types.size()==offset.keys.size() && (apply || offset.keys.empty()), "Offset sort dimensions");
        const auto metadata_schema = [&](const Schema &schema) {
            require(schema.size()==2 && schema[0].type==DataType{} && schema[1].type==DataType{} &&
                !schema[0].nullable && !schema[1].nullable, "Offset metadata schema");
        };
        if (!apply) metadata_schema(fragment.output_schema);
        for (const auto &source:fragment.sources) {
            if ((prefix && source.port==offset.data_port) || (apply && source.port==offset.metadata_port)) metadata_schema(source.schema);
            if (source.port==offset.data_port) for(size_t i=0;i<offset.keys.size();++i)
                require(offset.keys[i].column_index<source.schema.size() && !offset.key_types[i].empty() && offset.key_types[i].size()<=1024*1024,
                    "Offset sort field/type proof");
        }
    }
    if (is_native_region(fragment)) {
        require(fragment.partitioning == NativePartitionContract{} && !fragment.state_codec &&
            !fragment.topn && !fragment.range && fragment.output_lineage.empty() &&
            !fragment.composition && !fragment.window && !fragment.window_frames &&
            !fragment.window_values && !fragment.window_ranges && !fragment.any_join &&
            !fragment.set_operations && !fragment.values && !fragment.subqueries &&
            !fragment.generators && !fragment.join_keys, "region envelope has operator flags");
        if (inspect_region) (void)decode_native_region(fragment);
        return;
    }
    require((fragment.format_version==5 || fragment.format_version==32)==bool(fragment.topn),"native Top-N requires format 5");
    require(fragment.format_version==5 || fragment.format_version==6 || fragment.format_version>=8 || !fragment.state_codec,"explicit native state codec requires format 5, 6, 8 or 9");
    require(fragment.format_version>=8 || (fragment.format_version==6 || fragment.format_version==7)==fragment.composition,"native composition requires format 6 or 7");
    require(fragment.format_version!=6 || (fragment.partitioning.scope==NativePartitionScope::Single && fragment.partitioning.keys.empty() && !fragment.topn),"native format 6 requires complete Single domain");
    require(fragment.format_version!=36 || (fragment.partitioning.scope==NativePartitionScope::HashDistinct && fragment.partitioning.keys.size()==1 && fragment.composition && !fragment.topn && !fragment.window && !fragment.any_join && !fragment.set_operations && !fragment.values && !fragment.subqueries && !fragment.generators && !fragment.join_keys && !fragment.range),"partitioned DISTINCT ON requires clean HashDistinct selection");
    require(fragment.format_version!=7 || (fragment.partitioning.scope==NativePartitionScope::HashDistinct && !fragment.state_codec && !fragment.topn),"native format 7 requires distributed DISTINCT domain");
    require(fragment.partitioning.scope!=NativePartitionScope::HashDistinct || fragment.format_version==7 || fragment.format_version==30 || fragment.format_version==36 || fragment.format_version==57 || fragment.format_version==58 || fragment.format_version==63,"HashDistinct requires format 7");
    require(fragment.format_version>=10 || (fragment.format_version>=8)==fragment.window,"native window requires format 8 or 9");
    require(fragment.partitioning.scope!=NativePartitionScope::HashSet || (fragment.format_version==30 || fragment.format_version==59 || fragment.format_version==63),"HashSet requires format30");
    require(fragment.partitioning.scope!=NativePartitionScope::HashWindow || fragment.format_version>=8,"HashWindow requires format 8");
    require(fragment.format_version>=10 || (fragment.format_version==9)==fragment.window_frames,"native window frames require format 9");
    require(fragment.format_version>=11 || (fragment.format_version==10)==fragment.any_join,"native ANY Join requires format 10");
    require(fragment.format_version>=12 || (fragment.format_version==11)==fragment.set_operations,"native set operations require format 11");
    require(fragment.format_version>=13 || (fragment.format_version==12)==fragment.window_values,"native window values require format 12");
    require(fragment.format_version>=14 || (fragment.format_version==13)==fragment.window_ranges,"native RANGE offsets require format 13");
    require(fragment.format_version>=15 || (fragment.format_version==14)==fragment.values,"native VALUES require format 14");
    require(fragment.format_version>=16 || (fragment.format_version==15)==fragment.subqueries,"native subquery feature requires format15");
    require(fragment.format_version>=17 || (fragment.format_version==16)==fragment.generators,"native generator feature requires format16");
    require((is_ordered_join_format(fragment.format_version)) || fragment.format_version==22 || fragment.format_version==21 || fragment.format_version==28 || fragment.format_version==50 || (fragment.format_version==54 || fragment.format_version==56) || fragment.format_version==51 || fragment.format_version==60 || (fragment.format_version==17)==fragment.join_keys,"native Join feature requires format17");
    if(fragment.generators)require((fragment.format_version==94 || fragment.range_input || seeded_generator || partitioned_subquery || fragment.partitioning.scope==NativePartitionScope::Single) && !fragment.topn,"generators require complete Single domain");
    if(fragment.subqueries)require((fragment.format_version==ordered_mark_join_format || partitioned_subquery || fragment.partitioning.scope==NativePartitionScope::Single) && !fragment.topn,"subqueries require complete Single domain");
    if(fragment.values)require((partitioned_subquery || fragment.partitioning.scope==NativePartitionScope::Single) && !fragment.topn,"VALUES require complete Single domain");
    if(fragment.window_ranges) {
        require(fragment.window && fragment.window_frames && !fragment.topn,"RANGE offsets require window/frame graph without Top-N metadata");
        require(partitioned_subquery || fragment.partitioning.scope==NativePartitionScope::Single ||
            (fragment.partitioning.scope==NativePartitionScope::HashWindow && !fragment.composition && (!fragment.state_codec || fragment.format_version==29 || fragment.format_version==55 || fragment.format_version==61) &&
                !fragment.any_join && !fragment.set_operations),"RANGE offsets require complete Single or HashWindow domain");
        require(!fragment.set_operations || (fragment.composition && (partitioned_subquery || fragment.partitioning.scope==NativePartitionScope::Single)),
            "RANGE set operations require complete Single composition domain");
        require(partitioned_subquery || !fragment.any_join || fragment.partitioning.scope==NativePartitionScope::Single,
            "RANGE ANY Join requires complete Single domain");
    }
    if(fragment.format_version==12) {
        require(fragment.window && !fragment.topn,"extended window values require window graph without Top-N metadata");
        require(!fragment.window_frames || fragment.window,"window frames require window graph");
        require(partitioned_subquery || fragment.partitioning.scope==NativePartitionScope::Single ||
            (fragment.partitioning.scope==NativePartitionScope::HashWindow && !fragment.composition && (!fragment.state_codec || fragment.format_version==29 || fragment.format_version==55 || fragment.format_version==61) &&
                !fragment.any_join && !fragment.set_operations),"window values require complete Single or HashWindow domain");
        require(!fragment.set_operations || (fragment.composition && (partitioned_subquery || fragment.partitioning.scope==NativePartitionScope::Single)),
            "window set operations require complete Single composition domain");
        require(partitioned_subquery || !fragment.any_join || fragment.partitioning.scope==NativePartitionScope::Single,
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
        require(partitioned_subquery || fragment.partitioning.scope==NativePartitionScope::Single ||
            (fragment.partitioning.scope==NativePartitionScope::HashWindow && !fragment.composition && (!fragment.state_codec || fragment.format_version==29 || fragment.format_version==55 || fragment.format_version==61)),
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
    require((fragment.format_version==52 || fragment.format_version==85 || fragment.format_version==87 || fragment.format_version==91) ? fragment.range && fragment.range->sampled : !fragment.range || !fragment.range->sampled,"sampled Range requires format52");
    require((fragment.format_version==19 || fragment.format_version==33 || fragment.format_version==45 || fragment.format_version==52)==bool(fragment.range),"native Range requires format19");
    if(fragment.range){const auto &range=*fragment.range;const bool route=range.role==NativeRangeRole::Route,local=range.role==NativeRangeRole::LocalBounds,merged=range.role==NativeRangeRole::MergedBounds,bounds_role=range.role==NativeRangeRole::Bounds || local || merged;
        require((route || range.role==NativeRangeRole::Sort || bounds_role) && fragment.partitioning.scope==(route?NativePartitionScope::RangeRoute:local?NativePartitionScope::RangePartialBounds:bounds_role?NativePartitionScope::Single:NativePartitionScope::RangeSort) && fragment.partitioning.keys.empty() && !fragment.partitioning.broadcast,"native Range scope/role mismatch");
        require(!fragment.topn && !fragment.join_keys && !fragment.generators && !fragment.subqueries && !fragment.values && !fragment.window_ranges && !fragment.window_values && !fragment.set_operations && !fragment.any_join && !fragment.window && !fragment.window_frames && !fragment.composition && (!fragment.state_codec || fragment.format_version==33 || fragment.format_version==45 || fragment.format_version==52),"native Range requires clean graph");
        require((fragment.format_version==33 || fragment.format_version==45 || fragment.format_version==52) ? !range.key_type_identity.empty() && range.key_type_identity.size()<=1024*1024 :
            range.key_type_identity.empty() && range.keys.size()==1,"native Range requires a versioned computational type proof");
        require(range.buckets && range.buckets<=4096 && range.data_port && range.data_port!=range.bounds_port && fragment.sources.size()==(route?2u:1u) && !range.keys.empty() && range.keys.size()<=10000,"native Range dimensions");
        const auto data=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==range.data_port;});require(data!=fragment.sources.end(),"native Range data source missing");
        for(const auto &key:range.keys)require(key.column_index<data->schema.size(),"native Range key column");
        if(!bounds_role){const auto &bucket_schema=route?fragment.output_schema:data->schema;require(range.bucket_column<bucket_schema.size() && range.bucket_column+1==bucket_schema.size() && bucket_schema[range.bucket_column].type==DataType{} && !bucket_schema[range.bucket_column].nullable,"native Range bucket column");}
        else if(!range.sampled)require(range.keys.size()==1 && (!merged || (range.keys[0].column_index==0 && data->schema.size()==2 && data->schema[0].type==data->schema[1].type)) && !range.bucket_column && fragment.output_schema.size()==2 && fragment.output_schema[0].type==data->schema[range.keys[0].column_index].type && fragment.output_schema[1].type==fragment.output_schema[0].type,"native Range Bounds output");
        if(range.sampled) {
            require(range.buckets>1 && range.role!=NativeRangeRole::Sort && range.role!=NativeRangeRole::Bounds &&
                fragment.output_schema.size()==(route?range.bucket_column+1:2),"sampled Range phase/schema");
            const auto sample_schema=[](const Schema &schema) {
                return schema.size()==2 && schema[0].type==DataType{TypeKind::Blob} && schema[1].type==DataType{TypeKind::Double};
            };
            const auto bounds_schema=[&](const Schema &schema) {
                if(schema.size()!=2 || schema[1].type!=DataType{} || schema[0].type.kind!=TypeKind::InternalStruct)return false;
                const auto &type=schema[0].type;
                if(type.children.size()!=range.buckets-1 || type.child_names.size()!=type.children.size())return false;
                for(size_t i=0;i<type.children.size();++i)if(type.children[i]!=DataType{TypeKind::Blob} ||
                    type.child_names[i]!="b"+std::to_string(i+1))return false;
                return true;
            };
            if(local)require(!range.bucket_column && !range.bounds_port && sample_schema(fragment.output_schema),"sampled Range local summary types");
            if(merged)require(!range.bucket_column && !range.bounds_port &&
                range.keys==std::vector<NativeTopNKey>{{0,false,false}} && sample_schema(data->schema) &&
                bounds_schema(fragment.output_schema) && fragment.state_codec,"sampled Range final summary types");
            if(route) {
                const auto bounds=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==range.bounds_port;});
                require(bounds!=fragment.sources.end() && bounds_schema(bounds->schema) && fragment.state_codec,"sampled Range bounds source");
            }
        }
        require((fragment.format_version==45)==!range.output_keys.empty(),"Range output identity requires format45");
        if(fragment.format_version==45) {
            require(range.role==NativeRangeRole::Sort && range.output_keys.size()==range.keys.size(),"Range output order dimensions");
            for(size_t i=0;i<range.output_keys.size();++i)require(range.output_keys[i].column_index<fragment.output_schema.size() &&
                range.output_keys[i].descending==range.keys[i].descending && range.output_keys[i].nulls_first==range.keys[i].nulls_first,
                "Range output field/order flags");
        }
        if(route && !range.sampled){const auto bounds=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==range.bounds_port;});require(range.bounds_port && bounds!=fragment.sources.end() && bounds->schema.size()==2 && bounds->schema[0].type==data->schema[range.keys[0].column_index].type && bounds->schema[1].type==bounds->schema[0].type,"native Range bounds schema");}
        else if(!route) require(!range.bounds_port,"native Range Sort has bounds source");
    }
    const auto &partition = fragment.partitioning;
    require(partition.scope == NativePartitionScope::Single || partition.scope==NativePartitionScope::RangePartialBounds || partition.scope == NativePartitionScope::RowLocal ||
        partition.scope == NativePartitionScope::HashJoin || partition.scope == NativePartitionScope::HashAggregate || partition.scope == NativePartitionScope::PartialAggregate || partition.scope == NativePartitionScope::HashJoinAggregate || partition.scope == NativePartitionScope::HashDistinct || partition.scope == NativePartitionScope::HashWindow || partition.scope == NativePartitionScope::BroadcastJoin || partition.scope == NativePartitionScope::RangeRoute || partition.scope == NativePartitionScope::RangeSort || partition.scope == NativePartitionScope::PartitionedNestedLoopJoin || partition.scope == NativePartitionScope::MapPipeline || partition.scope == NativePartitionScope::UnionLocal || partition.scope == NativePartitionScope::GroupedUnionLocal || partition.scope == NativePartitionScope::PartialWindow || partition.scope == NativePartitionScope::HashSet || partition.scope==NativePartitionScope::PartialGroups, "unknown native partition scope");
    require((fragment.format_version==25 || fragment.format_version==89 || fragment.format_version==97)==(partition.scope==NativePartitionScope::PartialWindow),"Partial Window requires format25/89/97");
    if(partition.scope==NativePartitionScope::PartialWindow)
        require(fragment.window && fragment.sources.size()==1 &&
            (fragment.format_version==97 || (fragment.format_version==89 ? partition.keys.size()==1 : partition.keys.empty())) && !fragment.state_codec &&
            !fragment.composition && !fragment.topn && !fragment.range && !fragment.join_keys && !fragment.values &&
            !fragment.subqueries && !fragment.generators && !fragment.window_values && !fragment.window_ranges &&
            !fragment.any_join && !fragment.set_operations,"Partial Window mixed capability");
    if(fragment.format_version==89 || fragment.format_version==97)
        require(!fragment.output_schema.empty() && !partition.broadcast &&
            !partition.probe_port && partition.build_ports.empty() && !fragment.partition_pairs &&
            (fragment.format_version==97 ? fragment.output_lineage.size()==fragment.output_schema.size() : fragment.output_lineage.empty()) &&
            !fragment.offset && !fragment.rank && !fragment.range_input &&
            !fragment.collection_partitions, "ordered Window candidate mixed capability");
    require((fragment.format_version == 23) == (partition.scope == NativePartitionScope::UnionLocal), "Union local requires format23");
    require((fragment.format_version == 24) == (partition.scope == NativePartitionScope::GroupedUnionLocal), "Grouped Union requires format24");
    if (partition.scope == NativePartitionScope::UnionLocal || partition.scope == NativePartitionScope::GroupedUnionLocal)
        require(fragment.composition && fragment.sources.size() >= 2 && !fragment.window &&
            !fragment.any_join && !fragment.set_operations && !fragment.window_values && !fragment.window_frames &&
            !fragment.window_ranges && !fragment.values && !fragment.subqueries && !fragment.generators &&
            !fragment.join_keys && !fragment.topn && !fragment.range && fragment.output_lineage.empty(), "Union local mixed capability: composition="+std::to_string(fragment.composition)+
            " sources="+std::to_string(fragment.sources.size())+" state_codec="+std::to_string(fragment.state_codec)+
            " window="+std::to_string(fragment.window)+" any_join="+std::to_string(fragment.any_join)+
            " set_operations="+std::to_string(fragment.set_operations)+" window_values="+std::to_string(fragment.window_values)+
            " window_frames="+std::to_string(fragment.window_frames)+" window_ranges="+std::to_string(fragment.window_ranges)+
            " values="+std::to_string(fragment.values)+" subqueries="+std::to_string(fragment.subqueries)+
            " generators="+std::to_string(fragment.generators)+" join_keys="+std::to_string(bool(fragment.join_keys))+
            " topn="+std::to_string(bool(fragment.topn))+" range="+std::to_string(bool(fragment.range))+
            " output_lineage="+std::to_string(fragment.output_lineage.size()));
    require((fragment.format_version == 22 || partitioned_subquery || (fragment.offset && fragment.offset->role==NativeOffsetRole::Apply) || (fragment.rank && fragment.rank->role==NativeRankRole::Apply)) == (partition.scope == NativePartitionScope::MapPipeline),
        "Map pipeline requires format22");
    if (fragment.format_version == 22) {
        require(fragment.join_keys && !fragment.topn && !fragment.range &&
            !fragment.composition && !fragment.window && !fragment.any_join && !fragment.set_operations &&
            !fragment.values && !fragment.subqueries && !fragment.generators && !fragment.window_frames &&
            !fragment.window_values && !fragment.window_ranges && !partition.broadcast && partition.keys.empty(),
            "Map pipeline mixed capability");
    }
    if(partitioned_subquery)require(!fragment.join_keys && !fragment.topn && !fragment.range &&
        !partition.broadcast && partition.keys.empty() && fragment.output_lineage.empty() &&
        fragment.state_codec==(fragment.format_version==38),"partitioned subquery requires isolated row-domain capability");
    if(partition.scope==NativePartitionScope::MapPipeline) {
        std::set<uint32_t> ports(partition.build_ports.begin(), partition.build_ports.end());
        require(partition.probe_port && !ports.empty() && ports.size() == partition.build_ports.size() &&
            ports.insert(partition.probe_port).second && ports.size() == fragment.sources.size(), "Map pipeline role count");
        for (const auto &source : fragment.sources) require(ports.count(source.port), "Map pipeline source role missing");
    } else require(!partition.probe_port && partition.build_ports.empty(), "Map roles require pipeline scope");
    require((fragment.format_version==64 || fragment.format_version==20 || fragment.format_version==34 || fragment.format_version==35 || fragment.format_version==53)==(partition.scope==NativePartitionScope::PartitionedNestedLoopJoin), "non-equi Join requires format20");
    if(fragment.format_version==64 || fragment.format_version==20 || fragment.format_version==34 || fragment.format_version==35 || fragment.format_version==53)require(!fragment.join_keys && !fragment.topn && !fragment.range && !fragment.generators && !fragment.subqueries && !fragment.values && !fragment.window_ranges && !fragment.window_values && !fragment.set_operations && (!fragment.any_join || fragment.format_version==64 || fragment.format_version==34 || fragment.format_version==35 || fragment.format_version==53) && !fragment.window && !fragment.window_frames && !fragment.composition && (fragment.format_version==64 || fragment.format_version==53 || fragment.state_codec==(fragment.format_version==35)), "non-equi Join requires clean graph");
    require((partition.scope==NativePartitionScope::BroadcastJoin || partition.scope==NativePartitionScope::PartitionedNestedLoopJoin)==bool(partition.broadcast),"native Broadcast identity/scope mismatch");
    if(partition.broadcast) {
        require((((fragment.format_version==17 || fragment.format_version==21 || fragment.format_version==28 || fragment.format_version==50 || (fragment.format_version==54 || fragment.format_version==56) || fragment.format_version==51 || fragment.format_version==60) && fragment.join_keys) || fragment.format_version==64 || fragment.format_version==20 || fragment.format_version==34 || fragment.format_version==35 || fragment.format_version==53) && !fragment.topn && fragment.sources.size()==2 &&
            partition.broadcast->build_port && partition.broadcast->probe_port && partition.broadcast->build_port!=partition.broadcast->probe_port,
            "invalid native Broadcast Join identity");
        for(const auto port:{partition.broadcast->build_port,partition.broadcast->probe_port})
            require(std::any_of(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==port;}),"native Broadcast source missing");
    }
    require(fragment.format_version >= 2 || (partition.scope == NativePartitionScope::Single && partition.keys.empty()),
        "native partition contract requires format 2");
    require(partition.scope!=NativePartitionScope::PartialAggregate || fragment.format_version==3 || fragment.format_version==56 || fragment.format_version==62,"partial state requires format 3");
    require(fragment.format_version>=17 || fragment.format_version==5 || (fragment.format_version==4)==(partition.scope==NativePartitionScope::HashJoinAggregate), "Join aggregate requires format 4");
    require(fragment.format_version==97 ? fragment.sources.size()==1 && partition.keys.size()<=max_entries :
        fragment.format_version==89 ? partition.keys.size()==1 && fragment.sources.size()==1 :
        (composite_join || composite_set || fragment.format_version==62) ? true : partition.scope == NativePartitionScope::PartialAggregate ?
        ((partition.keys.size()==2 && fragment.sources.size()==2) || (partition.keys.empty() && fragment.sources.size()==1)) : (partition.scope == NativePartitionScope::HashJoin || partition.scope == NativePartitionScope::HashJoinAggregate || partition.scope == NativePartitionScope::BroadcastJoin || partition.scope == NativePartitionScope::HashSet) ? partition.keys.size() == 2 && fragment.sources.size() == 2 :
        (partition.scope == NativePartitionScope::HashAggregate ? !partition.keys.empty() && partition.keys.size() <= max_entries && fragment.sources.size() == 1 :
        ((partition.scope == NativePartitionScope::HashDistinct || partition.scope == NativePartitionScope::HashWindow) ? ((fragment.format_version==61 || fragment.format_version==63)?!partition.keys.empty():(fragment.format_version==55 || fragment.format_version==57 || fragment.format_version==58)?partition.keys.size()>1:partition.keys.size()==1) && fragment.sources.size() == 1 : partition.keys.empty())), "native partition key count");
    // Source-free RowLocal requires native restore to re-prove an intrinsic
    // empty tree or a format68 standalone collection with Task Partition binding.
    if (partition.scope == NativePartitionScope::RowLocal) require(fragment.sources.size() <= 1, "row-local source count");
    std::set<uint32_t> distinct_ports;
    std::optional<DataType> key_type;
    for (const auto &key : partition.keys) {
        const auto source = std::find_if(fragment.sources.begin(), fragment.sources.end(), [&](const auto &s) { return s.port == key.port; });
        require(source != fragment.sources.end() &&
            (composite_join || fragment.format_version==97 || fragment.format_version==63 || fragment.format_version==62 || fragment.format_version==61 || fragment.format_version==60 || fragment.format_version==59 || fragment.format_version==58 || fragment.format_version==57 || fragment.format_version==55 || partition.scope == NativePartitionScope::HashAggregate || distinct_ports.insert(key.port).second), "native partition source");
        const auto field = std::find_if(source->schema.begin(), source->schema.end(), [&](const auto &f) { return f.id == key.field; });
        require(field != source->schema.end(), "native partition field");
        const auto kind = field->type.kind;
        require(fragment.format_version==89 || fragment.format_version==97 || fragment.format_version==62 || partition.scope == NativePartitionScope::HashAggregate || partition.scope == NativePartitionScope::HashDistinct || partition.scope == NativePartitionScope::HashWindow || partition.scope == NativePartitionScope::HashSet || fragment.join_keys || kind == TypeKind::BigInt || kind == TypeKind::Integer || kind == TypeKind::SmallInt || kind == TypeKind::TinyInt ||
            kind == TypeKind::UBigInt || kind == TypeKind::UInteger || kind == TypeKind::USmallInt || kind == TypeKind::UTinyInt,
            "native partition key type");
        if (fragment.format_version!=97 && fragment.format_version!=62 && !composite_join && !composite_set && partition.scope != NativePartitionScope::HashAggregate && partition.scope != NativePartitionScope::HashDistinct && partition.scope != NativePartitionScope::HashWindow) {
            require(!key_type || *key_type == field->type, "native partition key type mismatch"); key_type = field->type;
        }
    }
    if(composite_join || composite_set) {
        const auto width=partition.keys.size()/2;
        const auto left_port=partition.keys.front().port,right_port=partition.keys[width].port;
        require(left_port!=right_port,"composite Join tuple sides overlap");
        const auto type=[&](const NativeHashKey &key)->const DataType & {
            const auto source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source){return source.port==key.port;});
            const auto field=std::find_if(source->schema.begin(),source->schema.end(),[&](const auto &field){return field.id==key.field;});
            return field->type;
        };
        for(size_t i=0;i<width;++i) require(partition.keys[i].port==left_port && partition.keys[width+i].port==right_port &&
            type(partition.keys[i])==type(partition.keys[width+i]),composite_set?"composite Set tuple position/type mismatch":"composite Join tuple position/type mismatch");
    }
}
void validate_native_task_fragment(const NativeTaskFragment &fragment) {
    require(fragment.metrics.size() <= 64, "too many native metric markers");
    std::set<std::vector<uint32_t>> paths;
    size_t metric_bytes = 0;
    for (const auto &metric : fragment.metrics) {
        require(metric.binding.accumulator >= 0 && metric.path.size() <= 256 && paths.insert(metric.path).second,
            "invalid or duplicate native metric marker");
        const auto &definition = metric.binding.definition;
        metric_bytes += definition.update.size() + definition.merge.size() + definition.result.size();
        require(metric_bytes <= 2 * 1024 * 1024, "native metric definition budget");
        validate_metrics_aggregation_definition(definition);
    }
    validate_native_fragment_impl(fragment, true);
}
bool is_native_region(const NativeTaskFragment &fragment) { return fragment.format_version == 26; }
static bool region_v4_only_format(uint32_t format) {
    return (format > 67 && format <= 83 && !is_ordered_join_format(format) && format != 82) ||
        format == 89 || format == 97 || format == 98 || format == 101;
}
static void validate_region_child_format(uint32_t version, uint32_t format) {
    const bool ordered_join = is_ordered_join_format(format) && format!=ordered_inner_skew_join_format;
    const bool supported = format <= 67 || ordered_join || format == 82 || format == 88 || format == 94 || format == 95 || format == 96 || format == 100 ||
        (version == 4 && region_v4_only_format(format));
    if (!supported)
        require(false,"unsupported region computation format " + std::to_string(format) +
            " in Region V" + std::to_string(version));
    require(format>=1 && format!=26 && format!=43 && format!=44 && format!=47 && format!=48,"nested region is forbidden");
}

static void validate_region_graph(const NativeTaskRegion &region, const std::vector<NativeTaskSource> &sources,
    const Schema &output) {
    require(!region.nodes.empty() && region.nodes.size()<=128, "region computation count");
    require(!region.outputs.empty(), "region requires explicit outputs");
    require(region.version == 3 || region.version == 4, "unsupported Region version");
    const bool v4 = region.version == 4;
    std::set<uint32_t> used, external, identities;
    for (size_t i=0; i<region.nodes.size(); ++i) {
        require(!is_native_range_sample(region.nodes[i].fragment) && !is_native_range_map(region.nodes[i].fragment),
            "Range input transformations require a standalone computation");
        const auto &node=region.nodes[i];
        validate_region_child_format(region.version, node.fragment.format_version);
        const auto partitions = node.fragment.format_version == 101 ? 10000u :
            is_native_sample(node.fragment) ? decode_native_sample(node.fragment).sample.partitions :
            node.fragment.range_input ? node.fragment.range_input->partitions : node.fragment.collection_partitions;
        require(v4 || !partitions, "partitioned recipe requires Region V4");
        require(bool(node.partition_id) == bool(partitions) && (!node.partition_id || *node.partition_id < partitions),
            "region recipe has a missing or foreign Partition");
        require(v4 || (!node.partition_id && !node.computation_identity), "Region V3 has V4 node fields");
        require(!node.partition_id || node.computation_identity, "region partition recipe has no original computation domain");
        require(node.fragment.format_version != 101 || (node.inputs.size() == 1 && node.inputs.front().nodes.empty()),
            "MERGE target ID requires one native input occurrence");
        require(!is_native_sample(node.fragment) || (!node.shared && node.inputs.size() == 1),
            "Sample requires one private complete input");
        require(node.identity && identities.insert(node.identity).second, "region computation identity missing or repeated");
        require(!is_native_region(node.fragment) && !node.fragment.offset && !node.fragment.rank, "nested region is forbidden");
        require(node.inputs.size()==node.fragment.sources.size() && node.inputs.size()<=128, "region node input count");
        std::set<uint32_t> ports;
        for (const auto &input:node.inputs) {
            require(input.port<=128 && input.node<=i && input.external<=128 && input.nodes.size()<=128 &&
                unsigned(bool(input.node)) + unsigned(bool(input.external)) + unsigned(!input.nodes.empty()) == 1 &&
                (v4 || input.nodes.empty()) && ports.insert(input.port).second,
                "region input needs one distinct internal or external binding");
            const auto source=std::find_if(node.fragment.sources.begin(),node.fragment.sources.end(),
                [&](const auto &s){return s.port==input.port;});
            require(source!=node.fragment.sources.end(), "region input port missing");
            if (input.node || !input.nodes.empty()) {
                const auto bind = [&](uint32_t id) {
                    require(id && id <= i, "region internal reference is not topological");
                    require(region.nodes.at(id-1).fragment.output_schema==source->schema, "region internal schema differs");
                    require(used.insert(id).second || region.nodes.at(id-1).shared,
                        "region cannot duplicate an internal evaluation without native sharing");
                };
                if (input.node) bind(input.node); else for (auto id : input.nodes) bind(id);
            } else {
                const auto found=std::find_if(sources.begin(),sources.end(),[&](const auto &s){return s.port==input.external;});
                require(found!=sources.end() && found->schema==source->schema && found->identity==source->identity &&
                    external.insert(input.external).second, "region external input differs or repeats");
            }
        }
    }
    require(region.outputs.size()<=128, "region output limit");
    {
        std::set<uint32_t> ports, roots;
        for (const auto &out:region.outputs) {
            require(out.port<=127 && out.node && out.node<=region.nodes.size() && ports.insert(out.port).second &&
                roots.insert(out.node).second, "duplicate/invalid region output");
            require(used.insert(out.node).second || region.nodes.at(out.node-1).shared,
                "region output repeats a computation without native sharing");
        }
        require(region.outputs.front().port==0, "region requires output zero first");
    }
    require(used.size()==region.nodes.size() && external.size()==sources.size(), "region has unreachable computations or inputs");
    const auto root=region.outputs.front().node;
    require(region.nodes.at(root-1).fragment.output_schema==output, "region envelope differs from root output");
}
NativeTaskRegion decode_native_region(const NativeTaskFragment &fragment) {
    require(is_native_region(fragment), "not a native execution region");
    std::istringstream in(fragment.payload);
    field(in,"LEMO_REGION");const auto version=number(in,4);require(version==3 || version==4,"retired Region version; V3 or V4 required");
    const auto count=number(in,128);require(count,"region requires a computation");
    NativeTaskRegion result; result.version = version;
    for (uint32_t n=1;n<=count;++n) {
        field(in,"node");NativeExecutionRegionNode node;node.identity=number(in,UINT32_MAX);
        node.shared=bool(number(in,1));
        if (version == 4) {
            const bool bound = number(in,1); const auto partition = number(in,9999);
            if (bound) node.partition_id = partition; else require(!partition, "unbound region recipe has a Partition");
            node.computation_identity = number(in,UINT32_MAX);
        }
        const auto encoded=quoted(in);
        std::istringstream header(encoded);field(header,"native_fragment");const auto format=number(header,ordered_right_join_lineage_format);
        validate_region_child_format(version, format);
        node.fragment=decode_native_task_fragment(encoded);
        field(in,"inputs");const auto inputs=number(in,128);
        for(uint32_t i=0;i<inputs;++i) {
            NativeExecutionRegionInput input;input.port=number(in,128);input.node=number(in,n-1);input.external=number(in,128);
            const auto grouped=number(in,1),group=number(in,UINT32_MAX);
            if(grouped)input.read_group=group;else require(!group,"region ungrouped input has a group");
            if (version == 4) {
                const auto parents=number(in,128);
                for (uint32_t p=0;p<parents;++p) input.nodes.push_back(number(in,n-1));
            }
            node.inputs.push_back(input);
        }
        result.nodes.push_back(std::move(node));
    }
    {
        field(in,"outputs");const auto outputs=number(in,128);require(outputs,"region requires outputs");
        for(uint32_t i=0;i<outputs;++i) {const auto port=number(in,127),node=number(in,count);result.outputs.push_back({static_cast<uint32_t>(port),static_cast<uint32_t>(node)});}
    }
    end(in);validate_region_graph(result,fragment.sources,fragment.output_schema);return result;
}
NativeTaskFragment native_output_fragment(const NativeTaskFragment &fragment, uint32_t port) {
    if (!is_native_region(fragment)) { require(!port,"unknown native output port"); return fragment; }
    const auto region=decode_native_region(fragment);
    const auto found=std::find_if(region.outputs.begin(),region.outputs.end(),[&](const auto &out){return out.port==port;});
    require(found!=region.outputs.end(),"unknown native region output port");
    return region.nodes.at(found->node-1).fragment;
}

static uint32_t native_protocol_impl(const NativeTaskFragment &fragment, const NativeTaskRegion *region) {
    if (fragment.state_codec && ordered_join_wide_payload_format(fragment.format_version))
        return ordered_join_wide_payload_protocol;
    if(fragment.format_version==101)return 112;
    if(fragment.format_version==100)return 111;
    if(fragment.format_version==ordered_inner_skew_join_format)return ordered_inner_skew_join_task_protocol;
    if(is_outer_skew_join_format(fragment.format_version))return outer_skew_join_task_protocol;
    if(fragment.format_version==ordered_mark_join_format)return ordered_mark_join_protocol;
    if(fragment.format_version==ordered_inner_join_lineage_format)return ordered_inner_join_lineage_protocol;
    if(has_ordered_join_lineage(fragment.format_version))return ordered_outer_join_lineage_protocol;
    if(is_native_sample(fragment))return 109;
    if(fragment.format_version==97)return 107;
    if(fragment.format_version==95 || fragment.format_version==96)return 106;
    if(fragment.format_version==94)return fragment.state_codec ? replicate_rows_wide_multiplier_protocol : 105;
    if(fragment.format_version==92 || fragment.format_version==93)return 104;
    if(fragment.format_version==90)return 101;
    if(fragment.format_version==91)return 102;
    if(fragment.format_version==89)return 100;
    if(is_native_tail(fragment))return 98;
    if(fragment.format_version==87)return 97;
    if(fragment.format_version==86)return 96;
    if(is_native_range_map(fragment))return 95;
    if(is_native_range_sample(fragment))return 94;
    if(fragment.format_version==82)return 93;
    if(fragment.format_version==80 || fragment.format_version==81)return 92;
    if(fragment.format_version==78 || fragment.format_version==79)return 91;
    if(fragment.format_version==76 || fragment.format_version==77)return 90;
    if(fragment.format_version==74 || fragment.format_version==75)return 89;
    if(fragment.format_version==72)return 88;
    if(fragment.format_version==70 || fragment.format_version==71)return 87;
    if(fragment.format_version==65)return 86;
    if(fragment.range_input)return 85;
    if(fragment.collection_partitions)return 84;
    if (!is_native_region(fragment) && fragment.partitioning.scope == NativePartitionScope::RowLocal &&
        fragment.sources.empty()) return 83;
    if(fragment.format_version==67)return 83;
    if(fragment.format_version==66)return 82;
    if(fragment.format_version==45)return 55;
    if(fragment.format_version==47)return 58;
    if(fragment.format_version==48)return 59;
    if(fragment.format_version==64)return 76;
    if(fragment.format_version==63)return 74;
    if(fragment.format_version==62)return 73;
    if(fragment.format_version==61)return 72;
    if(fragment.format_version==60)
        return fragment.partitioning.scope==NativePartitionScope::BroadcastJoin ? composite_broadcast_lineage_protocol : 71;
    if(fragment.format_version==59)return 70;
    if(fragment.format_version==58)return 69;
    if(fragment.format_version==57)return 68;
    if(fragment.format_version==56)return 67;
    if(fragment.format_version==55)return 66;
    if(fragment.format_version==54)return 65;
    if(fragment.format_version==53)return 64;
    if(fragment.format_version==52)return 63;
    if(fragment.format_version==51)return 62;
    if(fragment.format_version==50)return 61;
    if(fragment.format_version==49)return 60;
    if(fragment.format_version==44)return 54;
    if(fragment.format_version==43)return 53;
    if(fragment.format_version==42)return 52;
    if(fragment.format_version==41)return 51;
    if(fragment.format_version==40)return 50;
    if(fragment.format_version==39)return 49;
    if(fragment.format_version==38)return 48;
    if(fragment.format_version==37)return 47;
    if(fragment.format_version==36)return 46;
    if(fragment.format_version==35)return 45;
    if(fragment.format_version==34)return 44;
    if(fragment.format_version==33)return 43;
    if(fragment.format_version==32)return 42;
    if(fragment.format_version==46)return 56;

    const auto nested = [](const Schema &schema) {
        return std::any_of(schema.begin(), schema.end(), [](const auto &field) { return internal_storage_type(field.type); });
    };
    const bool nested_storage = nested(fragment.output_schema) || std::any_of(fragment.sources.begin(), fragment.sources.end(),
        [&](const auto &source) { return nested(source.schema); });
    if (is_native_region(fragment)) {
        uint32_t required = nested_storage ? 41 : 36;
        const auto decoded = region ? NativeTaskRegion{} : decode_native_region(fragment);
        const auto &program = region ? *region : decoded;
        if (program.version == 4) required = 99;
        for (const auto &node : program.nodes)
            required = std::max(required, native_task_protocol(node.fragment));
        return required;
    }
    if (nested_storage) return 41;
    if(fragment.format_version==30)return 40;
    if(fragment.format_version==29)return 39;
    if(fragment.format_version==28)return 38;
    if(fragment.partition_pairs)return 37;
    if(fragment.format_version==25)return 35;
    if (fragment.partitioning.scope == NativePartitionScope::HashAggregate && fragment.partitioning.keys.size() > 1) return 34;
    return fragment.format_version==24?33:fragment.format_version==23?32:fragment.format_version==22?31:fragment.format_version==21?30:fragment.format_version==20?29:fragment.format_version==19?28:fragment.format_version==17?26:fragment.format_version==16?24:fragment.format_version==15?22:fragment.format_version==14?21:fragment.format_version==13?20:fragment.format_version==12?19:fragment.format_version==11?18:fragment.format_version==10?16:fragment.format_version==9?15:fragment.format_version==8?14:fragment.format_version==7?13:fragment.format_version==6?12:fragment.format_version==5?11:fragment.format_version==4?10:fragment.format_version==3?9:fragment.partitioning.scope==NativePartitionScope::HashAggregate?8:fragment.format_version==2?7:6;
}
std::string encode_native_task_fragment(const NativeTaskFragment &fragment) {
    validate_native_task_fragment(fragment); std::ostringstream out; native_fragment(out, fragment); return out.str();
}
bool is_native_range_external(const NativeTaskFragment &fragment) { return fragment.format_version==86 || fragment.format_version==87; }
bool is_native_range_general(const NativeTaskFragment &fragment) { return fragment.format_version==90 || fragment.format_version==91; }
bool is_native_sample(const NativeTaskFragment &fragment) { return fragment.format_version == 98; }
NativeTaskFragment make_native_sample(const NativeTaskFragment &input, const NativeSampleSpec &sample) {
    require(!is_native_sample(input) && !is_native_region(input) && !is_native_tail(input) &&
        !is_native_range_sample(input) && !is_native_range_map(input), "Sample requires one ordinary native input body");
    validate_native_task_fragment(input);
    require(input.sources.size() == 1 && input.partitioning.scope == NativePartitionScope::RowLocal &&
        !input.range_input && !input.collection_partitions && !input.offset && !input.rank &&
        !input.range && !input.topn && input.output_lineage.empty() && input.metrics.empty(), "Sample input has another partition capability");
    require(std::isfinite(sample.fraction) && sample.fraction >= 0 && sample.fraction <= 1 &&
        sample.seed >= 0 && sample.partitions <= 10000 &&
        uint64_t(sample.seed) <= uint64_t(INT64_MAX) - (sample.partitions ? sample.partitions - 1 : 0),
        "Sample requires finite probability and nonnegative nonoverflowing partition seeds");
    std::ostringstream out; out << "bernoulli_sample_v1 " << std::setprecision(17) << sample.fraction << ' '
        << sample.seed << ' ' << sample.partitions << '\n' << std::quoted(encode_native_task_fragment(input));
    NativeTaskFragment result; result.format_version = 98; result.engine_version = input.engine_version;
    result.build_id = input.build_id; result.payload = out.str(); result.sources = input.sources;
    result.output_schema = input.output_schema; result.state_codec = input.state_codec;
    result.partitioning.scope = NativePartitionScope::RowLocal;
    require(result.payload.size() <= native_fragment_payload_limit(98), "Sample payload budget");
    return result;
}
NativeSampleProgram decode_native_sample(const NativeTaskFragment &fragment) {
    require(is_native_sample(fragment) && fragment.payload.size() <= native_fragment_payload_limit(98), "invalid Sample envelope");
    std::istringstream in(fragment.payload); field(in, "bernoulli_sample_v1"); NativeSampleSpec spec;
    require(bool(in >> spec.fraction >> spec.seed), "invalid Sample controls"); spec.partitions = number(in, 10000);
    auto input = decode_native_task_fragment(quoted(in)); std::string extra; require(!(in >> extra), "trailing Sample payload");
    return {spec, std::move(input)};
}
bool is_native_range_sample(const NativeTaskFragment &fragment) { return fragment.format_version==84 || fragment.format_version==86 || fragment.format_version==90; }
NativeTaskFragment make_native_range_sample(const NativeTaskFragment &input, const NativeRangeSampleSpec &sample, bool general) {
    require(!is_native_range_sample(input) && !is_native_range_map(input) && (general || (!is_native_region(input) && !is_native_tail(input))), "nested Range sample/region input is not supported");
    validate_native_task_fragment(input);
    require(native_task_protocol(input)!=composite_broadcast_lineage_protocol,
        "Range sample envelope cannot carry composite Broadcast lineage capability");
    if(general && is_native_region(input)) {
        const auto region=decode_native_region(input);
        require(region.outputs.size()==1 && region.outputs.front().port==0,
            "general Range action requires one actual child output");
    }
    require(general || (input.sources.size()<=1 && !input.range && !input.offset && !input.rank && !input.topn &&
        (input.sources.empty() || input.partitioning.scope==NativePartitionScope::RowLocal)),
        "Range sampling requires its standalone or single fixed-source input computation");
    require(sample.partitions<=10000 && !sample.keys.empty() && sample.keys.size()<=10000 &&
        std::isfinite(sample.fraction) && sample.fraction>=0 && sample.fraction<=1 &&
        (sample.resample ? sample.fraction>0 && sample.sample_size==0 : sample.sample_size>0 &&
         sample.sample_size<=(sample.partitions?3000000U:uint32_t(INT32_MAX)) && sample.fraction==0),
        "Range sample dimensions/fraction");
    if(input.collection_partitions) require(input.collection_partitions==sample.partitions,"Range sample collection domain differs");
    else if(input.range_input) require(input.range_input->partitions==sample.partitions,"Range sample Range domain differs");
    else require(general || !input.sources.empty() || sample.partitions<=1,"parallel Range sample requires its actual input recipe");
    for(const auto &key:sample.keys) require(key.column_index<input.output_schema.size() &&
        !internal_storage_type(input.output_schema[key.column_index].type),"Range sample key requires a scalar input slot");
    std::ostringstream payload;
    payload<<"spark_range_sample_v1 "<<sample.resample<<' '<<sample.partitions<<' '<<sample.sample_size<<' '<<sample.seed<<' '
        <<std::setprecision(17)<<sample.fraction<<' '<<sample.keys.size()<<'\n';
    for(const auto &key:sample.keys)payload<<key.column_index<<' '<<key.descending<<' '<<key.nulls_first<<'\n';
    payload<<std::quoted(encode_native_task_fragment(input));
    NativeTaskFragment result;result.format_version=general?90:(input.sources.empty()?84:86);result.sources=input.sources;result.engine_version=input.engine_version;result.build_id=input.build_id;
    result.payload=payload.str();
    require(result.payload.size()<=native_fragment_payload_limit(result.format_version),"Range sample computation payload limit");
    result.output_schema={{1,"__spark_partition",{TypeKind::Integer},false},
        {2,"__spark_key",{TypeKind::Blob},false},{3,"__spark_count",{TypeKind::BigInt},false}};
    result.partitioning.scope=NativePartitionScope::RowLocal;
    return result;
}
NativeRangeSampleProgram decode_native_range_sample(const NativeTaskFragment &fragment) {
    require(is_native_range_sample(fragment) && fragment.payload.size()<=native_fragment_payload_limit(fragment.format_version),"invalid Range sample envelope");
    std::istringstream in(fragment.payload);field(in,"spark_range_sample_v1");
    NativeRangeSampleProgram result;auto &sample=result.sample;
    sample.resample=number(in,1);sample.partitions=number(in,10000);sample.sample_size=number(in,INT32_MAX);
    require(bool(in>>sample.seed>>sample.fraction),"missing Range sample seed/fraction");
    const auto count=number(in,10000);
    for(uint64_t i=0;i<count;++i) {
        const auto column=number(in,UINT32_MAX);const bool descending=number(in,1),nulls_first=number(in,1);
        sample.keys.push_back({uint32_t(column),descending,nulls_first});
    }
    const auto encoded=quoted(in);end(in);
    // Reject nested envelopes before recursively decoding any payload.
    std::istringstream header(encoded);field(header,"native_fragment");const auto version=number(header,UINT32_MAX);
    require(version!=84 && version!=85 && version!=86 && version!=87 && version!=90 && version!=91 &&
        (is_native_range_general(fragment) || (version!=88 && version!=26)),"nested Range sample/region input is not supported");
    result.input=decode_native_task_fragment(encoded);
    return result;
}
bool is_native_tail(const NativeTaskFragment &fragment) { return fragment.format_version == 88; }
bool native_fragment_requires_input_order(const NativeTaskFragment &fragment) {
    if(is_native_sample(fragment))return true;
    if (is_native_tail(fragment)) return true;
    if (is_native_range_general(fragment)) {
        const auto input=is_native_range_sample(fragment)?decode_native_range_sample(fragment).input:
            decode_native_range_map(fragment).input;
        return native_fragment_requires_input_order(input);
    }
    if (is_native_region(fragment)) {
        for (const auto &node : decode_native_region(fragment).nodes) {
            for (const auto &input : node.inputs) if (!input.nodes.empty()) return true;
            if (native_fragment_requires_input_order(node.fragment)) return true;
        }
    }
    return false;
}
NativeTaskFragment make_native_tail(const NativeTaskFragment &input, uint64_t limit, bool final) {
    require(!is_native_tail(input) && !is_native_region(input) && !is_native_range_map(input) &&
        !is_native_range_sample(input), "nested Tail transform is not supported");
    validate_native_task_fragment(input);
    require(limit <= uint64_t(INT32_MAX) && input.sources.size() == 1 &&
        input.partitioning.scope == NativePartitionScope::RowLocal && !input.collection_partitions &&
        !input.range_input && input.output_schema == input.sources.front().schema &&
        !input.state_codec && !input.topn && !input.window && !input.composition && !input.range &&
        !input.rank && !input.offset, "Tail requires its complete one-input row-local storage layout");
    std::ostringstream payload;
    payload << "spark_tail_v1 " << limit << ' ' << final << '\n' << std::quoted(encode_native_task_fragment(input));
    NativeTaskFragment result;
    result.format_version = 88; result.engine_version = input.engine_version; result.build_id = input.build_id;
    result.payload = payload.str(); result.sources = input.sources; result.output_schema = input.output_schema;
    result.partitioning.scope = final ? NativePartitionScope::Single : NativePartitionScope::RowLocal;
    require(result.payload.size() <= native_fragment_payload_limit(88), "Tail computation payload limit");
    return result;
}
NativeTailProgram decode_native_tail(const NativeTaskFragment &fragment) {
    require(is_native_tail(fragment) && fragment.payload.size() <= native_fragment_payload_limit(88), "invalid Tail envelope");
    std::istringstream in(fragment.payload); field(in, "spark_tail_v1");
    NativeTailProgram result; result.limit = number(in, INT32_MAX); result.final = number(in, 1);
    const auto encoded = quoted(in); end(in);
    std::istringstream header(encoded); field(header, "native_fragment"); const auto version = number(header, UINT32_MAX);
    require(version != 88 && version != 84 && version != 85 && version != 86 && version != 87 && version != 26, "nested Tail transform is not supported");
    result.input = decode_native_task_fragment(encoded); return result;
}
bool is_native_range_map(const NativeTaskFragment &fragment) { return fragment.format_version==85 || fragment.format_version==87 || fragment.format_version==91; }
NativeTaskFragment make_native_range_map(const NativeTaskFragment &input,const NativeRangeMapSpec &map, bool general) {
    require(!is_native_range_sample(input) && !is_native_range_map(input) && (general || (!is_native_region(input) && !is_native_tail(input))),"nested Range map input is not supported");
    validate_native_task_fragment(input);
    require(native_task_protocol(input)!=composite_broadcast_lineage_protocol,
        "Range map envelope cannot carry composite Broadcast lineage capability");
    if(general && is_native_region(input)) {
        const auto region=decode_native_region(input);
        require(region.outputs.size()==1 && region.outputs.front().port==0,
            "general Range action requires one actual child output");
    }
    require((general || (input.sources.size()<=1 && !input.range && !input.offset && !input.rank && !input.topn &&
        (input.sources.empty() || input.partitioning.scope==NativePartitionScope::RowLocal))) &&
        map.input_partitions<=10000 && map.buckets>0 && map.buckets<=4096 &&
        map.bounds.size()==size_t(map.buckets-1) && !map.keys.empty() && map.keys.size()<=10000,
        "Range map input/boundary dimensions");
    if(input.collection_partitions)require(input.collection_partitions==map.input_partitions,"Range map collection domain differs");
    else if(input.range_input)require(input.range_input->partitions==map.input_partitions,"Range map Range domain differs");
    else require(general || !input.sources.empty() || map.input_partitions<=1,"parallel Range map requires its actual input recipe");
    for(size_t i=1;i<map.bounds.size();++i)require(map.bounds[i-1]<map.bounds[i],"Range map boundaries must be strictly increasing");
    for(const auto &key:map.keys)require(key.column_index<input.output_schema.size() &&
        !internal_storage_type(input.output_schema[key.column_index].type),"Range map requires scalar input ordering slots");
    std::ostringstream payload;payload<<"spark_range_map_v1 "<<map.input_partitions<<' '<<map.buckets<<' '<<map.keys.size()<<'\n';
    for(const auto &key:map.keys)payload<<key.column_index<<' '<<key.descending<<' '<<key.nulls_first<<'\n';
    for(const auto &bound:map.bounds)payload<<std::quoted(bound)<<'\n';
    payload<<std::quoted(encode_native_task_fragment(input));
    NativeTaskFragment result;result.format_version=general?91:(input.sources.empty()?85:87);result.sources=input.sources;result.engine_version=input.engine_version;result.build_id=input.build_id;
    result.payload=payload.str();require(result.payload.size()<=native_fragment_payload_limit(result.format_version),"Range map computation payload limit");
    result.output_schema=input.output_schema;result.partitioning.scope=NativePartitionScope::RangeRoute;
    NativeRangeContract range;range.role=NativeRangeRole::Route;range.sampled=true;range.buckets=map.buckets;
    range.bucket_column=uint32_t(input.output_schema.size());range.keys=map.keys;result.range=std::move(range);
    return result;
}
NativeRangeMapProgram decode_native_range_map(const NativeTaskFragment &fragment) {
    require(is_native_range_map(fragment) && fragment.payload.size()<=native_fragment_payload_limit(fragment.format_version),"invalid Range map envelope");
    std::istringstream in(fragment.payload);field(in,"spark_range_map_v1");NativeRangeMapProgram result;auto &map=result.map;
    map.input_partitions=number(in,10000);map.buckets=number(in,4096);const auto keys=number(in,10000);
    require(map.buckets>0,"Range map requires a real reducer domain");
    for(uint64_t i=0;i<keys;++i) {
        const auto column=number(in,UINT32_MAX);const bool descending=number(in,1),nulls_first=number(in,1);
        map.keys.push_back({uint32_t(column),descending,nulls_first});
    }
    for(uint32_t i=1;i<map.buckets;++i) {
        // Native order keys are BLOB metadata. Unlike identifiers/paths they
        // legitimately contain NUL; the enclosing bounded payload is hex on
        // the text wire and bytes on protobuf. Preserve every key byte here.
        std::string bound;require(bool(in>>std::quoted(bound)),"missing Range boundary bytes");
        map.bounds.push_back(std::move(bound));
    }
    const auto encoded=quoted(in);end(in);
    std::istringstream header(encoded);field(header,"native_fragment");const auto version=number(header,UINT32_MAX);
    require(version!=84 && version!=85 && version!=86 && version!=87 && version!=90 && version!=91 &&
        (is_native_range_general(fragment) || (version!=88 && version!=26)),"nested Range map input is not supported");
    result.input=decode_native_task_fragment(encoded);return result;
}
uint32_t native_task_protocol(const NativeTaskFragment &fragment) {
    const auto ordinary=native_protocol_impl(fragment, nullptr);
    return task_metrics_bindings(fragment).empty()?ordinary:std::max(103u,ordinary);
}
WireSize native_task_fragment_wire_size(const NativeTaskFragment &fragment) {
    WireSizeCounter counter;
    native_fragment(counter, fragment);
    return counter.size();
}
NativeTaskFragment decode_native_task_fragment(const std::string &text) {
    require(text.size() <= 11 * 1024 * 1024 && text.find('\0') == std::string::npos, "native envelope limit/NUL");
    std::istringstream header(text);field(header,"native_fragment");const auto format=number(header,UINT32_MAX);
    require(text.size() <= ((format==85 || format==87 || format==91)?11u:(format==84 || format==86 || format==88 || format==90)?7u:format==52?5u:3u)*1024u*1024u,"native envelope limit/NUL");
    std::istringstream in(text); auto result = native_fragment(in); end(in); return result;
}

const NativeTaskFragment *task_native_fragment(const TaskSpec &spec) {
    require(!spec.native_fragment || !spec.computation_base, "ambiguous task computation");
    if (spec.computation_base) return &spec.computation_base->fragment();
    return spec.native_fragment ? &*spec.native_fragment : nullptr;
}
bool task_has_metrics(const TaskSpec &spec) {
    const auto *fragment = task_native_fragment(spec);
    return fragment && (spec.computation_base ? !spec.computation_base->metrics().empty() : !task_metrics_bindings(*fragment).empty());
}
namespace {
std::vector<TaskMetricExpectation> metric_expectations(const std::vector<TaskMetricsBinding> &bindings) {
    std::vector<TaskMetricExpectation> result;
    for (const auto &binding : bindings)
        result.push_back({binding.accumulator, binding.definition.identity,
            decode_native_task_fragment(binding.definition.update).output_schema.empty()});
    return result;
}
}
std::shared_ptr<const TaskComputationBase> make_task_computation_base(const NativeTaskFragment &fragment) {
    validate_native_fragment_impl(fragment, false);
    auto region = is_native_region(fragment) ?
        std::make_shared<const NativeTaskRegion>(decode_native_region(fragment)) : nullptr;
    std::ostringstream out; native_fragment(out, fragment);
    auto encoded = out.str();
    require(encoded.size() <= 16 * 1024 * 1024 && encoded.find('\0') == std::string::npos, "task base payload limit/NUL");
    const auto ordinary_protocol=native_protocol_impl(fragment, region.get());
    auto metrics = task_metrics_bindings(fragment);
    auto expectations = metric_expectations(metrics);
    const auto protocol = metrics.empty()?ordinary_protocol:std::max(103u,ordinary_protocol);
    std::vector<std::shared_ptr<const TaskComputationBase>> children;
    if(region)for(const auto &node:region->nodes)children.push_back(make_task_computation_base(node.fragment));
    if(is_native_sample(fragment))children.push_back(make_task_computation_base(decode_native_sample(fragment).input));
    std::optional<NativeRangeSampleSpec> sample;std::optional<NativeRangeMapSpec> map;
    if(is_native_range_sample(fragment)) {auto program=decode_native_range_sample(fragment);sample=std::move(program.sample);children.push_back(make_task_computation_base(program.input));}
    if(is_native_range_map(fragment)) {auto program=decode_native_range_map(fragment);map=std::move(program.map);children.push_back(make_task_computation_base(program.input));}
    return std::shared_ptr<const TaskComputationBase>(new const TaskComputationBase(fragment, std::move(encoded), protocol, std::move(region), std::move(children),std::move(sample),std::move(map),std::move(metrics),std::move(expectations)));
}

std::shared_ptr<const TaskComputationBase> make_native_region_base(NativeTaskRegion region,
    std::vector<NativeTaskSource> sources, std::vector<std::shared_ptr<const TaskComputationBase>> children) {
    require(!region.nodes.empty() && region.nodes.size()<=128, "region computation count");
    require(!region.outputs.empty(), "new native region requires explicit outputs");
    const auto root=region.outputs.front().node;
    require(root && root<=region.nodes.size(), "region root missing");
    NativeTaskFragment fragment;fragment.format_version=26;fragment.engine_version="v2.0.0";
    fragment.build_id=native_fragment_build_id;fragment.sources=std::move(sources);
    fragment.output_schema=region.nodes.at(root-1).fragment.output_schema;
    for (const auto &node : region.nodes) {
        if (node.partition_id || node.computation_identity || region_v4_only_format(node.fragment.format_version))
            region.version = 4;
        for (const auto &input : node.inputs) if (!input.nodes.empty()) region.version = 4;
    }
    validate_region_graph(region,fragment.sources,fragment.output_schema);
    if(children.empty()) for(const auto &node:region.nodes) children.push_back(make_task_computation_base(node.fragment));
    require(children.size()==region.nodes.size(), "region checked computation count");
    std::ostringstream out;out<<"LEMO_REGION "<<region.version<<' '<<region.nodes.size()<<'\n';
    uint32_t protocol=region.version==4?99:36;
    for(size_t i=0;i<region.nodes.size();++i) {
        const auto &node=region.nodes[i];const auto &child=children[i];
        require(child && same_native_task_fragment(child->fragment(),node.fragment), "region checked computation differs");
        protocol=std::max(protocol,child->required_protocol());
        out<<"node "<<node.identity<<' '<<node.shared<<' ';
        if (region.version == 4) out<<bool(node.partition_id)<<' '<<node.partition_id.value_or(0)<<' '<<node.computation_identity<<' ';
        out<<std::quoted(child->encoded_fragment())<<'\n';
        out<<"inputs "<<node.inputs.size()<<'\n';
        for(const auto &in:node.inputs) {
            out<<in.port<<' '<<in.node<<' '<<in.external<<' '<<bool(in.read_group)<<' '<<in.read_group.value_or(0);
            if (region.version == 4) { out<<' '<<in.nodes.size(); for(auto id:in.nodes)out<<' '<<id; }
            out<<'\n';
        }
    }
    out<<"outputs "<<region.outputs.size()<<'\n';
    for(const auto &v:region.outputs)out<<v.port<<' '<<v.node<<'\n';
    fragment.payload = out.str();
    if (fragment.payload.size() > native_fragment_payload_limit(fragment.format_version)) {
        std::string components;
        for (size_t i = 0; i < std::min<size_t>(children.size(), 16); ++i) {
            if (i != 0) components += ", ";
            components += std::to_string(children[i]->fragment().format_version) + ":" +
                std::to_string(children[i]->encoded_fragment().size());
        }
        if (children.size() > 16) components += ", ...";
        require(false, "native fragment payload limit (format 26, bytes " +
            std::to_string(fragment.payload.size()) + ", limit " +
            std::to_string(native_fragment_payload_limit(fragment.format_version)) +
            ", child formats and encoded sizes [" + components + "])");
    }
    validate_native_fragment_impl(fragment,false);
    std::ostringstream encoded;native_fragment(encoded,fragment);
    auto wire=encoded.str();require(wire.size()<=16*1024*1024 && wire.find('\0')==std::string::npos,"task base payload limit/NUL");
    std::vector<TaskMetricsBinding> metrics;
    std::vector<TaskMetricExpectation> expectations;
    for (const auto &child : children) {
        metrics.insert(metrics.end(),child->metrics().begin(),child->metrics().end());
        expectations.insert(expectations.end(),child->metric_expectations().begin(),child->metric_expectations().end());
    }
    require(metrics.size()<=64,"native Task metric binding limit");
    auto parsed=std::make_shared<const NativeTaskRegion>(std::move(region));
    return std::shared_ptr<const TaskComputationBase>(new const TaskComputationBase(std::move(fragment),std::move(wire),protocol,std::move(parsed),std::move(children),{},{},std::move(metrics),std::move(expectations)));
}

static uint32_t ordinary_task_protocol(const TaskSpec &spec) {
    const auto *fragment = task_native_fragment(spec);
    const auto protocol = spec.computation_base ? spec.computation_base->required_protocol() :
        (fragment ? native_task_protocol(*fragment) : 0u);
    if (std::any_of(spec.output_ports.begin(), spec.output_ports.end(),
            [](const auto &port) { return port.key_fields.size()>1; })) return std::max(34u,protocol);
    if(fragment) {
        uint32_t required=protocol;
        if(spec.table_output)required=std::max(23u,required);
        if(std::any_of(spec.inputs.begin(),spec.inputs.end(),[](const auto &input){return bool(input.range);}))required=std::max(25u,required);
        const bool objects=std::any_of(spec.inputs.begin(),spec.inputs.end(),[](const auto &input){return !input.uri.empty();});
        return objects?std::max(17u,required):required;
    }
    throw std::invalid_argument("native task fragment required");
}
static uint32_t base_task_protocol(const TaskSpec &spec) {
    const auto *fragment=task_native_fragment(spec);
    const auto protocol=spec.computation_base ? spec.computation_base->required_protocol() :
        (fragment?native_task_protocol(*fragment):0);
    if (is_terminal_skew_join_task_protocol(protocol) || protocol == ordered_outer_join_lineage_protocol ||
        protocol == ordered_join_wide_payload_protocol || protocol == replicate_rows_wide_multiplier_protocol ||
        protocol == composite_broadcast_lineage_protocol || protocol == 103) return protocol;
    if(protocol==86 || protocol==88 || protocol==90 || protocol==93 || (protocol==104 || protocol==105 || protocol==106 || protocol==107 || protocol==109 || protocol==ordered_inner_join_lineage_protocol || protocol==111 || protocol==112 || protocol==ordered_mark_join_protocol))return protocol;
    if (spec.table_output && !spec.table_output->upload_registry.empty())
        return spec.table_output->identity_partition_source ? 79 : 81;
    if (spec.table_output && spec.table_output->count_matched_rows) return 80;
    if(spec.table_output && spec.table_output->identity_partition_source)return 78;
    if(std::any_of(spec.inputs.begin(),spec.inputs.end(),[](const auto &input){return !input.parquet_read_schema.empty();}))
        return fragment && (is_native_range_external(*fragment) || is_native_range_general(*fragment))?std::max(77u,protocol):77;
    if(spec.table_output && !spec.table_output->destination.empty())return 76;
    if(spec.result_port)return std::max(75u,ordinary_task_protocol(spec));
    if(spec.sparse_shuffle || std::any_of(spec.input_ports.begin(),spec.input_ports.end(),[&](const auto &port) {
        return port.inputs.size()>1 && std::any_of(port.inputs.begin(),port.inputs.end(),[&](auto i){return i<spec.inputs.size() && spec.inputs[i].empty;});
    }))return std::max(57u,ordinary_task_protocol(spec));
    return ordinary_task_protocol(spec);
}
namespace {
bool list_storage_type(const DataType &type) {
    if (type.kind == TypeKind::InternalList) return true;
    return std::any_of(type.children.begin(), type.children.end(), list_storage_type);
}
bool list_storage_schema(const Schema &schema) {
    return std::any_of(schema.begin(), schema.end(), [](const auto &field) { return list_storage_type(field.type); });
}
bool list_storage_task(const TaskSpec &spec) {
    const auto *fragment = task_native_fragment(spec);
    return fragment && (list_storage_schema(fragment->output_schema) ||
        std::any_of(fragment->sources.begin(), fragment->sources.end(), [](const auto &source) { return list_storage_schema(source.schema); }));
}
bool round_robin_task(const TaskSpec &spec) {
    return std::any_of(spec.output_ports.begin(), spec.output_ports.end(), [](const auto &port) {
        return port.layout == OutputLayout::RoundRobin;
    });
}
uint32_t task_protocol_without_round_robin(const TaskSpec &spec) {
    const auto base = base_task_protocol(spec);
    return list_storage_task(spec) ? std::max(108u, base) : base;
}
}
uint32_t required_task_protocol(const TaskSpec &spec) {
    const auto base = task_protocol_without_round_robin(spec);
    if (base == composite_broadcast_lineage_protocol) return base;
    if (spec.table_output && spec.table_output->partition_spec) {
        const auto count = spec.table_output->partition_spec->additional_fields.size();
        if (count > 1) return counted_partition_spec_task_protocol;
        return count ? multi_field_partition_task_protocol : fixed_partition_spec_task_protocol;
    }
    if (!round_robin_task(spec)) return base;
    return base == ordered_outer_join_lineage_protocol ? ordered_outer_join_round_robin_protocol : round_robin_task_protocol;
}
bool task_protocol_compatible(const TaskSpec &spec, uint32_t advertised_protocol) {
    const auto *fragment = task_native_fragment(spec);
    return fragment && advertised_protocol >= required_task_protocol(spec);
}
namespace {
void result_task_prefix(std::ostream &out,uint32_t port) {
    out << "LEMO_TASK 75\nresult_port " << port << "\nordinary_task\n";
}
std::string encode_task_spec_impl(const TaskSpec &spec, bool include_computation,
    const std::function<void(std::ostringstream &,const std::string &)> &computation = {}) {
    check_spec(spec);
    if (spec.table_output && spec.table_output->partition_spec) {
        const auto &partition = *spec.table_output->partition_spec;
        auto ordinary = spec;
        ordinary.table_output->identity_partition_source = partition.source_id;
        ordinary.table_output->partition_spec.reset();
        std::ostringstream out;
        out << "LEMO_TASK " << required_task_protocol(spec) << "\npartition_spec "
            << partition.spec_id << ' ' << partition.source_id << ' ' << partition.field_id
            << ' ' << std::quoted(partition.name) << ' ' << std::quoted(partition.transform) << '\n';
        if (partition.additional_fields.size() > 1)
            out << "additional_partition_fields " << partition.additional_fields.size() << '\n';
        for (const auto &extra : partition.additional_fields)
            out << "partition_field " << extra.source_id << ' ' << extra.field_id << ' '
                << std::quoted(extra.name) << ' ' << std::quoted(extra.transform) << '\n';
        out << "ordinary_task\n" << encode_task_spec_impl(ordinary, include_computation, computation);
        return out.str();
    }
    if (const auto fragment = task_native_fragment(spec); fragment && task_has_metrics(spec)) {
        auto ordinary = spec; ordinary.computation_base.reset(); ordinary.native_fragment = strip_task_metrics(*fragment);
        std::ostringstream wrapped; wrapped << "LEMO_TASK 103\nmetrics_definition " << std::quoted(encode_native_task_fragment(*fragment))
            << "\nordinary_task\n" << encode_task_spec_impl(ordinary, true);
        return wrapped.str();
    }
    if(spec.table_output && !spec.table_output->upload_registry.empty()) {
        auto ordinary=spec;ordinary.table_output->upload_registry.clear();
        std::ostringstream wrapped;
        wrapped << "LEMO_TASK " << (spec.table_output->identity_partition_source ? 79 : 81) << "\nupload_registry "
                << std::quoted(spec.table_output->upload_registry) << "\nordinary_task\n"
                << encode_task_spec_impl(ordinary, include_computation, computation);
        return wrapped.str();
    }
    if (spec.table_output && spec.table_output->count_matched_rows) {
        auto ordinary = spec;
        ordinary.table_output->count_matched_rows = false;
        // The nested form carries the full computation signature. Restore
        // the physical table schema after decoding the wrapper.
        auto marker = task_native_fragment(spec)->output_schema.back();
        marker.id = 1;
        while (std::any_of(ordinary.table_output->schema.begin(),ordinary.table_output->schema.end(),
            [&](const auto &field) { return field.id == marker.id; })) ++marker.id;
        while (std::any_of(ordinary.table_output->schema.begin(),ordinary.table_output->schema.end(),
            [&](const auto &field) { return field.name == marker.name; })) marker.name += "_";
        ordinary.table_output->schema.push_back(std::move(marker));
        return "LEMO_TASK 80\nordinary_task\n" + encode_task_spec_impl(ordinary,include_computation,computation);
    }
    if(spec.table_output && spec.table_output->identity_partition_source) {
        auto ordinary=spec;
        ordinary.table_output->identity_partition_source=0;
        std::ostringstream wrapped;
        wrapped<<"LEMO_TASK 78\npartition_source "<<spec.table_output->identity_partition_source<<"\nordinary_task\n"
               <<encode_task_spec_impl(ordinary,include_computation,computation);
        return wrapped.str();
    }
    if(std::any_of(spec.inputs.begin(),spec.inputs.end(),[](const auto &input){return !input.parquet_read_schema.empty();})) {
        auto ordinary=spec;std::ostringstream wrapped;wrapped<<"LEMO_TASK 77\nread_schemas "<<spec.inputs.size()<<'\n';
        for(auto &input:ordinary.inputs){wrapped<<"mapped "<<!input.parquet_read_schema.empty()<<'\n';if(!input.parquet_read_schema.empty())schema(wrapped,"read_schema",input.parquet_read_schema);input.parquet_read_schema.clear();}
        wrapped<<"ordinary_task\n"<<encode_task_spec_impl(ordinary,include_computation);return wrapped.str();
    }
    if(spec.table_output && !spec.table_output->destination.empty()) {
        auto ordinary=spec; ordinary.table_output->destination.clear();
        std::ostringstream wrapped;
        wrapped << "LEMO_TASK 76\ntable_destination " << std::quoted(spec.table_output->destination) << "\nordinary_task\n"
                << encode_task_spec_impl(ordinary,include_computation);
        return wrapped.str();
    }
    if(spec.result_port) {
        auto ordinary=spec;ordinary.result_port.reset();
        std::ostringstream wrapped;
        result_task_prefix(wrapped,*spec.result_port);
        wrapped << encode_task_spec_impl(ordinary,include_computation);
        return wrapped.str();
    }
    std::ostringstream out;
    out << "LEMO_TASK " << required_task_protocol(spec) << '\n';
    if (round_robin_task(spec))
        out << "round_robin_task_protocol " << task_protocol_without_round_robin(spec) << '\n';
    if (list_storage_task(spec)) out << "storage_task_protocol " << base_task_protocol(spec) << '\n';
    identity(out, spec.identity);
    out << "operation local_plan\n";
    out << "table_output " << bool(spec.table_output) << '\n';
    if (spec.table_output) {
        out << "table_port " << spec.table_output->port << '\n';
        schema(out,"table_schema",spec.table_output->schema);
    }
    if(base_task_protocol(spec)>=57) {
        out << "sparse_shuffle " << spec.sparse_shuffle << '\n';
        out << "computation_task_protocol " << ordinary_task_protocol(spec) << '\n';
    }
    if(spec.range_partition)out<<"range_partition "<<*spec.range_partition<<'\n';
    if(spec.collection_partition)out<<"collection_partition "<<*spec.collection_partition<<'\n';
    if(spec.input_partition)out<<"input_partition "<<*spec.input_partition<<'\n';
    out << "output_directory " << std::quoted(spec.output_directory.string()) << '\n';
    if (include_computation) {
        if (spec.computation_base) {
            if(computation)computation(out,spec.computation_base->encoded_fragment());
            else out << spec.computation_base->encoded_fragment();
        }
        else native_fragment(out, *task_native_fragment(spec));
    }

    out << "input_ports " << spec.input_ports.size() << '\n';
    for (const auto &port : spec.input_ports) {
        out << "port " << port.port << ' ' << port.inputs.size();
        for (auto index : port.inputs) out << ' ' << index;
        out << '\n';
    }
    out << "output_ports " << spec.output_ports.size() << '\n';
    for (const auto &port : spec.output_ports) {
        out << "port " << port.port << ' ' << unsigned(port.layout)
            << ' ' << port.buckets << ' ' << port.partition << ' ' << port.key_fields.size();
        for (auto key : port.key_fields) out << ' ' << key;
        out << '\n';
    }
    out << "inputs " << spec.inputs.size() << '\n';
    for (const auto &input : spec.inputs) {
        if(!input.parquet_read_schema.empty())validate_schema(input.parquet_read_schema);
        if (input.empty) out << "empty\n";
        else if (input.uri.empty()) out << "input " << std::quoted(input.path.string()) << ' ' << input.bytes << '\n';
        else out << "object " << std::quoted(input.uri) << '\n';
        out << "range " << input.range.has_value();
        if (input.range) out << ' ' << input.range->begin << ' ' << input.range->end;
        out << '\n';
    }
    return out.str();
}

TaskSpec decode_task_spec_impl(const std::string &text, std::shared_ptr<const TaskComputationBase> base) {
    const auto base_size = base ? base->encoded_fragment().size() : 0;
    require(base_size <= 16 * 1024 * 1024, "task base payload limit");
    require(!text.empty() && text.size() <= 16 * 1024 * 1024 - base_size && text.find('\0') == std::string::npos, "task payload limit/NUL");
    std::istringstream in(text);
    field(in, "LEMO_TASK"); const auto transport_version = number(in, current_task_protocol);
    auto wire_version = transport_version;
    if (wire_version == fixed_partition_spec_task_protocol || wire_version == multi_field_partition_task_protocol ||
        wire_version == counted_partition_spec_task_protocol) {
        field(in, "partition_spec");
        IcebergWritePartitionSpec partition;
        partition.spec_id = number(in, std::numeric_limits<int32_t>::max());
        partition.source_id = number(in, std::numeric_limits<int32_t>::max());
        partition.field_id = number(in, std::numeric_limits<int32_t>::max());
        partition.name = quoted(in);
        partition.transform = quoted(in);
        size_t additional = wire_version == multi_field_partition_task_protocol ? 1 : 0;
        if (wire_version == counted_partition_spec_task_protocol) {
            field(in, "additional_partition_fields");
            additional = number(in, max_entries - 1);
            require(additional > 1, "counted partition specification requires at least three fields");
        }
        for (size_t i = 0; i < additional; ++i) {
            field(in, "partition_field");
            IcebergWritePartitionField extra;
            extra.source_id = number(in, INT32_MAX);
            extra.field_id = number(in, INT32_MAX);
            extra.name = quoted(in);
            extra.transform = quoted(in);
            partition.additional_fields.push_back(std::move(extra));
        }
        field(in, "ordinary_task");
        in >> std::ws;
        const std::string ordinary{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
        std::istringstream header(ordinary);
        field(header, "LEMO_TASK");
        require(number(header, current_task_protocol) < fixed_partition_spec_task_protocol,
                "nested fixed partition specification");
        auto result = decode_task_spec_impl(ordinary, std::move(base));
        require(result.table_output && partition.source_id &&
                result.table_output->identity_partition_source == partition.source_id,
                "fixed partition specification changed the identity source");
        result.table_output->identity_partition_source = 0;
        result.table_output->partition_spec = std::move(partition);
        check_spec(result);
        return result;
    }
    if (wire_version == 103) {
        field(in, "metrics_definition"); const auto fragment = decode_native_task_fragment(quoted(in));
        require(!task_metrics_bindings(fragment).empty(), "Task103 requires native metric bindings");
        field(in, "ordinary_task"); in >> std::ws;
        const std::string ordinary{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
        std::istringstream header(ordinary); field(header, "LEMO_TASK"); require(number(header, current_task_protocol) != 103, "nested metric Task wrapper");
        auto result = decode_task_spec_impl(ordinary, {});
        require(same_native_task_fragment(*task_native_fragment(result), strip_task_metrics(fragment)), "metric Task changed its ordinary computation");
        result.native_fragment.reset(); result.computation_base.reset();
        if (base) { require(same_native_task_fragment(base->fragment(), fragment), "metric Task has a foreign checked base"); result.computation_base = std::move(base); }
        else result.native_fragment = fragment;
        check_spec(result); return result;
    }
    if (wire_version==80) {
        field(in,"ordinary_task"); in >> std::ws;
        const std::string ordinary{std::istreambuf_iterator<char>(in),std::istreambuf_iterator<char>()};
        std::istringstream header(ordinary);
        field(header, "LEMO_TASK");
        const auto nested = number(header, current_task_protocol);
        require(nested <= 77 || nested == 108 || nested == 111 || nested == 112, "unsupported UPDATE computation wrapper");
        auto spec=decode_task_spec_impl(ordinary,std::move(base));
        require(spec.table_output && !spec.table_output->schema.empty(), "missing UPDATE output contract");
        spec.table_output->schema.pop_back();
        spec.table_output->count_matched_rows=true;
        check_spec(spec);
        return spec;
    }
    if (wire_version == 79 || wire_version == 81) {
        field(in,"upload_registry");auto registry=quoted(in);
        field(in,"ordinary_task");in>>std::ws;
        const std::string ordinary{std::istreambuf_iterator<char>(in),std::istreambuf_iterator<char>()};
        std::istringstream header(ordinary);
        field(header, "LEMO_TASK");
        const auto nested = number(header, current_task_protocol);
        require(wire_version == 79 ? nested == 78 : (nested == 76 || nested == 77 || nested == 80 || nested == 108 || nested == 111 || nested == 112),
                "upload registry wrapped an incompatible Task");
        auto result=decode_task_spec_impl(ordinary,std::move(base));
        require(result.table_output && result.table_output->upload_registry.empty() && !registry.empty() &&
                bool(result.table_output->identity_partition_source) == (wire_version == 79),
                "invalid upload registry Task layout");
        result.table_output->upload_registry=std::move(registry);
        check_spec(result);return result;
    }
    if(wire_version==78) {
        field(in,"partition_source");const auto source=static_cast<uint32_t>(number(in,UINT32_MAX));
        field(in,"ordinary_task");in>>std::ws;
        const std::string ordinary{std::istreambuf_iterator<char>(in),std::istreambuf_iterator<char>()};
        std::istringstream header(ordinary);field(header,"LEMO_TASK");const auto nested=number(header,current_task_protocol);
        require(nested<=77 || nested==108 || nested==111 || nested==112,"unsupported partition-source computation wrapper");
        auto result=decode_task_spec_impl(ordinary,std::move(base));
        require(result.table_output && source,"partitioned task requires a table output and source");
        result.table_output->identity_partition_source=source;
        check_spec(result);return result;
    }
    if(wire_version==77) {
        field(in,"read_schemas");const auto count=number(in,10000);std::vector<Schema> mappings;
        for(size_t i=0;i<count;++i){field(in,"mapped");mappings.push_back(number(in,1)?schema(in,"read_schema"):Schema{});}
        field(in,"ordinary_task");in>>std::ws;const std::string ordinary{std::istreambuf_iterator<char>(in),std::istreambuf_iterator<char>()};
        std::istringstream header(ordinary);field(header,"LEMO_TASK");const auto nested=number(header,current_task_protocol);
        require(nested<=76 || nested==96 || nested==97 || nested==101 || nested==102 || nested==108 || nested==109 || nested==111 || nested==112 || nested==round_robin_task_protocol,"unsupported mapped-read computation wrapper");
        auto result=decode_task_spec_impl(ordinary,std::move(base));require(result.inputs.size()==count,"read schema count mismatch");
        for(size_t i=0;i<count;++i)result.inputs[i].parquet_read_schema=std::move(mappings[i]);
        const auto *fragment=task_native_fragment(result);
        require(std::any_of(result.inputs.begin(),result.inputs.end(),[](const auto &input){return !input.parquet_read_schema.empty();}) &&
            (base_task_protocol(result)==77 || (fragment && (is_native_range_external(*fragment) || is_native_range_general(*fragment)))),"empty or unsupported read wrapper");
        check_spec(result);return result;
    }
    in>>std::ws;
    if(wire_version==76 && in.peek()=='t') {
        field(in,"table_destination");auto destination=quoted(in);
        require(!destination.empty(),"missing table destination");field(in,"ordinary_task");in >> std::ws;
        const std::string ordinary{std::istreambuf_iterator<char>(in),std::istreambuf_iterator<char>()};
        std::istringstream header(ordinary);field(header,"LEMO_TASK");
        const auto inner=number(header,current_task_protocol);header>>std::ws;
        require((inner<=76 || inner==108 || inner==111 || inner==112) && inner!=75 && (inner!=76 || header.peek()=='q'),"nested table destination wrapper");
        auto result=decode_task_spec_impl(ordinary,std::move(base));
        require(bool(result.table_output),"table destination requires table intent");
        result.table_output->destination=destination;check_spec(result);return result;
    }
    if(wire_version==75) {
        field(in,"result_port");const auto port=static_cast<uint32_t>(number(in,UINT32_MAX));
        field(in,"ordinary_task");in >> std::ws;
        const std::string ordinary{std::istreambuf_iterator<char>(in),std::istreambuf_iterator<char>()};
        // A result wrapper contains exactly one ordinary task, never another wrapper.
        std::istringstream header(ordinary);field(header,"LEMO_TASK");const auto nested=number(header,current_task_protocol);
        require(nested!=75 && (nested<=76 || nested==82 || nested==83 || nested==84 || nested==85 || nested==86 || nested==87 || nested==88 || nested==89 || nested==90 || nested==91 || nested==92 || nested==93 || nested==94 || nested==95 || nested==96 || nested==97 || nested==98 || nested==99 || nested==100 || nested==101 || nested==102 || nested==104 || nested==105 || nested==106 || nested==107 || nested==109 || nested==ordered_inner_join_lineage_protocol || nested==111 || nested==112 || nested==ordered_mark_join_protocol || is_terminal_skew_join_task_protocol(nested) || nested==ordered_outer_join_lineage_protocol || nested==ordered_join_wide_payload_protocol || nested==replicate_rows_wide_multiplier_protocol || nested==ordered_outer_join_round_robin_protocol),"nested or unsupported result wrapper");
        auto result=decode_task_spec_impl(ordinary,std::move(base));
        result.result_port=port;check_spec(result);return result;
    }
    const bool round_robin = transport_version == round_robin_task_protocol ||
        transport_version == ordered_outer_join_round_robin_protocol;
    if (round_robin) {
        field(in, "round_robin_task_protocol");
        wire_version = number(in, transport_version - 1);
        require(transport_version != ordered_outer_join_round_robin_protocol ||
            wire_version == ordered_outer_join_lineage_protocol, "ordered outer Join RoundRobin capability mismatch");
    }
    const auto storage_version = wire_version;
    bool versioned_storage = false;
    if (storage_version == composite_broadcast_lineage_protocol || storage_version == 109 || storage_version == ordered_inner_join_lineage_protocol || storage_version == 111 || storage_version == 112 || storage_version == ordered_mark_join_protocol || is_terminal_skew_join_task_protocol(storage_version) || storage_version==ordered_outer_join_lineage_protocol || storage_version==ordered_join_wide_payload_protocol || storage_version==replicate_rows_wide_multiplier_protocol) {
        const auto position = in.tellg(); std::string tag;
        require(bool(in >> tag), "missing versioned Task header");
        versioned_storage = tag == "storage_task_protocol";
        in.clear(); in.seekg(position);
    }
    if (storage_version == 108 || versioned_storage) {
        field(in, "storage_task_protocol");
        wire_version = number(in, storage_version == 108 ? 109u : storage_version);
        require(!versioned_storage || wire_version == storage_version, "storage wrapper changed its computation capability");
        require(wire_version >= 6 && wire_version != 27 && wire_version != 75 && wire_version != 77 &&
            wire_version != 78 && wire_version != 79 && wire_version != 80 && wire_version != 81 && wire_version != 103,
            "nested storage Task requires an ordinary computation header");
    }
    auto version = wire_version; require(version >= 6 && version != 27, "retired task version; supported native fragment required");
    TaskSpec spec;
    spec.identity = identity(in);
    check_operation(in);
    {
        field(in,"table_output"); const bool table_intent=number(in,1);
        if (table_intent) {
            field(in,"table_port"); TableOutput table; table.port = number(in,UINT32_MAX);
            table.schema = schema(in,"table_schema"); spec.table_output = std::move(table);
        }
        if(wire_version>=57) {
            field(in,"sparse_shuffle");spec.sparse_shuffle=number(in,1);
            field(in,"computation_task_protocol");version=number(in,current_task_protocol);
            require(version>=6 && version!=27 && version!=75 && (version<=76 || version==82 || version==83 || version==84 || version==85 || version==86 || version==87 || version==88 || version==89 || version==90 || version==91 || version==92 || version==93 || version==94 || version==95 || version==96 || version==97 || version==98 || version==99 || version==100 || version==101 || version==102 || version==104 || version==105 || version==106 || version==107 || version==109 || version==ordered_inner_join_lineage_protocol || version==111 || version==112 || version==ordered_mark_join_protocol || is_terminal_skew_join_task_protocol(version) || version==ordered_outer_join_lineage_protocol || version==ordered_join_wide_payload_protocol || version==replicate_rows_wide_multiplier_protocol || version==composite_broadcast_lineage_protocol),"invalid wrapped Task protocol");
        }
        if(wire_version==87 || wire_version==89 || wire_version==91 || wire_version==92) {
            std::string partition;require(bool(in>>partition) &&
                (partition=="range_partition" || partition=="collection_partition"),"expected input Partition binding");
            const auto index=number(in,9999);
            if(partition=="range_partition")spec.range_partition=index;else spec.collection_partition=index;
        }
        if(wire_version==85){field(in,"range_partition");spec.range_partition=number(in,9999);}
        if(wire_version==84){field(in,"collection_partition");spec.collection_partition=number(in,9999);}
        if(wire_version==94 || wire_version==95 || wire_version==96 || wire_version==97 || wire_version==101 || wire_version==102){field(in,"input_partition");spec.input_partition=number(in,9999);}
        field(in, "output_directory"); spec.output_directory = quoted(in);
        if (base) spec.computation_base = std::move(base);
        else spec.native_fragment = native_fragment(in);
        const auto *fragment = task_native_fragment(spec);
        const auto computation_protocol = spec.computation_base ? spec.computation_base->required_protocol() :
            native_task_protocol(*fragment);
        require((version==112)==(computation_protocol==112) && (computation_protocol!=112 || wire_version==112),
            "MERGE target ID requires Task112");
        require((version==111)==(computation_protocol==111) && (computation_protocol!=111 || wire_version==111),
            "MERGE requires Task111");
        require((version == ordered_join_wide_payload_protocol) ==
                (computation_protocol == ordered_join_wide_payload_protocol) &&
            (computation_protocol != ordered_join_wide_payload_protocol || wire_version == ordered_join_wide_payload_protocol),
            "ordered Join wide payload requires its Task capability");
        require((version==ordered_inner_join_lineage_protocol)==(computation_protocol==ordered_inner_join_lineage_protocol) &&
            (computation_protocol!=ordered_inner_join_lineage_protocol || wire_version==ordered_inner_join_lineage_protocol),
            "ordered Inner Join lineage requires its Task capability");
        if (is_terminal_skew_join_task_protocol(version) || is_terminal_skew_join_task_protocol(computation_protocol))
            require(version==computation_protocol && wire_version==computation_protocol,
                "terminal Skew Join requires its Task capability");
        require((version==ordered_mark_join_protocol)==(computation_protocol==ordered_mark_join_protocol) &&
            (computation_protocol!=ordered_mark_join_protocol || wire_version==ordered_mark_join_protocol),
            "ordered MARK Join requires its Task capability");
        require((version==ordered_outer_join_lineage_protocol)==(computation_protocol==ordered_outer_join_lineage_protocol) &&
            (computation_protocol!=ordered_outer_join_lineage_protocol || wire_version==ordered_outer_join_lineage_protocol),
            "ordered outer Join lineage requires its Task capability");
        require((version==109)==(computation_protocol==109) && (computation_protocol!=109 || wire_version==109),
            "Sample requires Task109");
        require((version==107)==(computation_protocol==107) && (computation_protocol!=107 || wire_version==107),
            "general ordered WindowGroupLimit requires Task107");
        require((version==106)==(computation_protocol==106) && (computation_protocol!=106 || wire_version==106),
            "Full BNLJ complete phases require Task106");
        require((version == replicate_rows_wide_multiplier_protocol) ==
                (computation_protocol == replicate_rows_wide_multiplier_protocol) &&
            (computation_protocol != replicate_rows_wide_multiplier_protocol || wire_version == replicate_rows_wide_multiplier_protocol),
            "wide ReplicateRows multiplier requires its Task capability");
        require((version==105)==(computation_protocol==105) && (computation_protocol!=105 || wire_version==105),
            "set ReplicateRows requires Task105");
        require((version==104)==(computation_protocol==104) && (computation_protocol!=104 || wire_version==104),
            "RIGHT/FULL SMJ requires Task104");
        require((version==101)==(computation_protocol==101) && (computation_protocol!=101 || wire_version==101), "general Range sampling requires Task101");
        require((version==102)==(computation_protocol==102) && (computation_protocol!=102 || wire_version==102), "general Range mapping requires Task102");
        require((version==96)==(computation_protocol==96) && (computation_protocol!=96 || wire_version==96), "external Range sampling requires Task96");
        require((version==97)==(computation_protocol==97) && (computation_protocol!=97 || wire_version==97), "external Range mapping requires Task97");
        require((version==94)==(computation_protocol==94) && (computation_protocol!=94 || wire_version==94), "Range sampling requires Task94");
        require((version==100)==(computation_protocol==100) && (computation_protocol!=100 || wire_version==100),
            "ordered Window candidate requires Task100");
        require((version==99)==(computation_protocol==99) && (computation_protocol!=99 || wire_version==99), "Region V4 requires Task99");
        require((version==98)==(computation_protocol==98) && (computation_protocol!=98 || wire_version==98), "Tail requires Task98");
        require((version==95)==(computation_protocol==95) && (computation_protocol!=95 || wire_version==95), "Range mapping requires Task95");
        require((version==93)==(computation_protocol==93) && (computation_protocol!=93 || wire_version==93), "Expand requires Task93");
        require(fragment->format_version!=82 || version==93, "Expand fragment requires Task93");
        require((version==92)==(computation_protocol==92) && (computation_protocol!=92 || wire_version==92), "source local Sort requires Task92");
        require((version==91)==(computation_protocol==91) && (computation_protocol!=91 || wire_version==91), "source TopK requires Task91");
        require((version==89)==(computation_protocol==89) && (computation_protocol!=89 || wire_version==89), "partition Limit evaluator requires Task89");
        require((version==87)==(computation_protocol==87) && (computation_protocol!=87 || wire_version==87), "partition evaluator requires Task87");
        require((version==85)==(computation_protocol==85) && (computation_protocol!=85 || wire_version==85), "Range input requires Task85");
        require((version==84)==(computation_protocol==84) && (computation_protocol!=84 || wire_version==84), "parallel collection requires Task84");
        require((version == 83) == (computation_protocol == 83), "source-free empty computation requires Task83");
        require(computation_protocol != 83 || wire_version == 83, "empty computation wrapper requires Task83");
        require(!fragment->range || computation_protocol < 43 || version == computation_protocol, "distributed Range summaries require Task43");
        require(!is_native_region(*fragment) || version >= computation_protocol, "native region Task capability mismatch");
        require((version==55)==(fragment->format_version==45 || (is_native_region(*fragment) && computation_protocol==55)),"Range output Task version/capability mismatch");
        require(computation_protocol!=62 || wire_version==62,"composite Join wrapper requires Task62");
        require(fragment->format_version!=51 || version==62,"composite Join requires Task62");
        if(version==90) require(computation_protocol==90 && (fragment->format_version==76 || fragment->format_version==77 || is_native_region(*fragment)),
            "Task90 requires ordered Semi/Anti computation");
        require(computation_protocol!=90 || wire_version==90,"ordered existence wrapper requires Task90");
        require((fragment->format_version!=76 && fragment->format_version!=77) || version==90,"ordered existence requires Task90");
        if(version==88) require(computation_protocol==88 && (fragment->format_version==72 || is_native_region(*fragment)),
            "Task88 requires ordered LEFT Join computation");
        require(computation_protocol!=88 || wire_version==88,"ordered LEFT wrapper requires Task88");
        require(fragment->format_version!=72 || version==88,"ordered LEFT requires Task88");
        if(version==86) require(computation_protocol==86 && (fragment->format_version==65 || is_native_region(*fragment)),
            "Task86 requires ordered Join computation");
        require(computation_protocol!=86 || wire_version==86,"ordered Join wrapper requires Task86");
        require(fragment->format_version!=65 || version==86 || version==ordered_join_wide_payload_protocol,"ordered Join requires Task86");
        if(version==82) require(computation_protocol==82 && (fragment->format_version==66 || is_native_region(*fragment)),
            "Task82 requires local Sort lineage computation");
        require(computation_protocol!=82 || wire_version==82,"local Sort lineage wrapper requires Task82");
        require(fragment->format_version!=66 || version==82,"local Sort lineage requires Task82");
        if(version==76) require(computation_protocol==76 && (fragment->format_version==64 || is_native_region(*fragment)),"Task76 requires left-build Inner/Cross");
        require(computation_protocol!=76 || wire_version==76,"left-build Join wrapper requires Task76");
        require(fragment->format_version!=64 || version==76,"left-build Join requires Task76");
        if(version==74) require(computation_protocol==74 && (fragment->format_version==63 || is_native_region(*fragment)),"Task74 requires DISTINCT/Set output proof");
        require(computation_protocol!=74 || wire_version==74,"dedup output wrapper requires Task74");
        require(fragment->format_version!=63 || version==74,"dedup output requires Task74");
        if(version==73) require(computation_protocol==73 && (fragment->format_version==62 || is_native_region(*fragment)),"Task73 requires aggregate tuple output proof");
        require(computation_protocol!=73 || wire_version==73,"aggregate tuple wrapper requires Task73");
        require(fragment->format_version!=62 || version==73,"aggregate tuple requires Task73");
        if(version==72) require(computation_protocol==72 && (fragment->format_version==61 || is_native_region(*fragment)),"Task72 requires Window output proof");
        require(computation_protocol!=72 || wire_version==72,"Window lineage wrapper requires Task72");
        require(fragment->format_version!=61 || version==72,"Window lineage requires Task72");
        if(version==71) require(computation_protocol==71 && (fragment->format_version==60 || is_native_region(*fragment)),"Task71 requires inherited composite Hash Join domain");
        require(computation_protocol!=71 || wire_version==71,"composite inherited wrapper requires Task71");
        require((version==composite_broadcast_lineage_protocol)==(computation_protocol==composite_broadcast_lineage_protocol) &&
            (computation_protocol!=composite_broadcast_lineage_protocol || wire_version==composite_broadcast_lineage_protocol),
            "composite Broadcast lineage requires its Task capability");
        require(fragment->format_version!=60 || version==71 || version==composite_broadcast_lineage_protocol,
            "composite inherited Join requires its Task capability");
        if(version==70) require(computation_protocol==70 && (fragment->format_version==59 || is_native_region(*fragment)),"Task70 requires composite Set");
        require(computation_protocol!=70 || wire_version==70,"composite Set wrapper requires Task70");
        require(fragment->format_version!=59 || version==70,"composite Set requires Task70");
        if(version==69) require(computation_protocol==69 && (fragment->format_version==58 || is_native_region(*fragment)),"Task69 requires composite DISTINCT ON");
        require(computation_protocol!=69 || wire_version==69,"composite DISTINCT ON wrapper requires Task69");
        require(fragment->format_version!=58 || version==69,"composite DISTINCT ON requires Task69");
        if(version==68) require(computation_protocol==68 && (fragment->format_version==57 || is_native_region(*fragment)),"Task68 requires composite Distinct");
        require(computation_protocol!=68 || wire_version==68,"composite Distinct wrapper requires Task68");
        require(fragment->format_version!=57 || version==68,"composite Distinct requires Task68");
        if(version==67) require(computation_protocol==67 && (fragment->format_version==56 || is_native_region(*fragment)),"Task67 requires partial aggregate lineage");
        require(computation_protocol!=67 || wire_version==67,"partial aggregate lineage wrapper requires Task67");
        require(fragment->format_version!=56 || version==67,"partial aggregate lineage requires Task67");
        if(version==66) require(computation_protocol==66 && (fragment->format_version==55 || is_native_region(*fragment)),"Task66 requires composite Window");
        require(computation_protocol!=66 || wire_version==66,"composite Window wrapper requires Task66");
        require(fragment->format_version!=55 || version==66,"composite Window requires Task66");
        if(version==65) require(computation_protocol==65 && (fragment->format_version==54 || is_native_region(*fragment)),"Task65 requires aggregate output lineage");
        require(computation_protocol!=65 || wire_version==65,"aggregate lineage wrapper requires Task65");
        require(fragment->format_version!=54 || version==65,"aggregate lineage requires Task65");
        if(version==64) require(computation_protocol==64 && (fragment->format_version==53 || is_native_region(*fragment)),"Task64 requires Cartesian computation");
        require(computation_protocol!=64 || wire_version==64,"Cartesian wrapper requires Task64");
        require(fragment->format_version!=53 || version==64,"Cartesian requires Task64");
        if(version==63) require(computation_protocol==63 && (fragment->format_version==52 || is_native_region(*fragment)),"Task63 requires sampled Range computation");
        require(computation_protocol!=63 || wire_version==63,"sampled Range wrapper requires Task63");
        require(fragment->format_version!=52 || version==63,"sampled Range requires Task63");
        if(version==62) require(computation_protocol==62 && (fragment->format_version==51 || is_native_region(*fragment)),
            "composite Join/region Task capability mismatch");
        require(computation_protocol!=61 || wire_version==61,"preserved Join lineage wrapper requires Task61");
        require(fragment->format_version!=50 || version==61,"preserved Join lineage requires Task61");
        if(version==61) require(computation_protocol==61 && (fragment->format_version==50 || is_native_region(*fragment)),
            "preserved Join lineage/region Task capability mismatch");
        require(fragment->format_version!=49 || version==60,"state Window Task capability mismatch");
        if(version==60)require(computation_protocol==60 && (fragment->format_version==49 || is_native_region(*fragment)),
            "state Window/region Task capability mismatch");
        require((version==58 || version==59)==bool(fragment->rank),"GlobalRank Task version mismatch");
        require(!fragment->rank || version==native_task_protocol(*fragment),"GlobalRank Task capability mismatch");
        require((version==53 || version==54)==bool(fragment->offset),"Offset Task version/capability mismatch");
        require(!fragment->offset || version==native_task_protocol(*fragment),"Offset Task capability mismatch");
        require(fragment->format_version!=46 || version==56,"PartialGroups require Task56");
        require(fragment->format_version!=42 || version==52,"typed partitioned Generator requires Task52");
        require(fragment->format_version!=41 || version==51,"partitioned Generator requires Task51");
        require(fragment->format_version!=40 || version==50,"typed local pipeline requires Task50");
        require(fragment->format_version!=39 || version==49,"local pipeline requires Task49");
        require(fragment->format_version!=38 || version==48,"typed partitioned subquery requires Task48");
        require(fragment->format_version!=37 || version==47,"partitioned subquery requires Task47");
        require(fragment->format_version!=36 || version==46,"partitioned DISTINCT ON requires Task46");
        require(fragment->format_version!=35 || version==45,"typed nested-loop Join requires Task45");
        require(fragment->format_version!=34 || version==44,"extended nested-loop Join requires Task44");
        require(fragment->format_version != 23 || version == 32 || version == 34 || version == 41, "Union local requires Task32");
        require(fragment->format_version != 24 || version == 33 || version == 34 || version == 41, "Grouped Union requires Task33");
        require(fragment->format_version!=32 || version==42,"codec TopN requires Task42");
        require(fragment->format_version!=46 || version==56,"local grouping requires Task56");
        require(fragment->format_version!=30 || version==41 || version==40,"distributed sets require Task40");
        require(fragment->format_version!=29 || version==41 || version==39,"Codec Window requires Task39");
        require(fragment->format_version!=28 || version==41 || version==38,"Codec lineage requires Task38");
        require(fragment->format_version!=27 || version==37 || version==41 || version==38,"Partition pairs require Task37");
        require(fragment->format_version!=25 || version==35 || version==36 || version==37 || version==41 || version==38,"Partial Window requires Task35");
        const bool skip_legacy_version_mapping = version == 17 || version == 23 || version == 25 ||
            version == composite_broadcast_lineage_protocol || (version >= 34 && version <= 77) || version == 76 || version == 82 || version == 83 || version == 84 || version == 85 || version == 86 || version == 87 || version == 88 || version == 89 || version == 90 || version == 91 || version == 92 || version == 93 || version == 94 || version == 95 || version == 96 || version == 97 || version == 98 || version == 99 || version == 100 || version == 101 || version == 102 || version == 104 || version == 105 || version == 106 || version == 107 || version == 109 || version == ordered_inner_join_lineage_protocol || version == 111 || version == 112 || version == ordered_mark_join_protocol || is_terminal_skew_join_task_protocol(version) || version==ordered_outer_join_lineage_protocol || version==ordered_join_wide_payload_protocol || version==replicate_rows_wide_multiplier_protocol;
        require(skip_legacy_version_mapping || fragment->format_version == (version==33?24u:version==32?23u:version==31?22u:version==30?21u:version==29?20u:version==28?19u:version==26?17u:version==24?16u:version==22?15u:version==21?14u:version==20?13u:version==19?12u:version==18?11u:version==16?10u:version==15?9u:version==14?8u:version==13?7u:version==12?6u:version==11?5u:version==10?4u:version==9?3u:version >= 7 ? 2u : 1u), "native Task version mismatch");
        require(skip_legacy_version_mapping || version==computation_protocol, "native aggregate Task version mismatch");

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
            port.layout = static_cast<OutputLayout>(number(in, round_robin ? 3 : 2)); port.buckets = number(in, max_entries);
            port.partition = number(in, UINT32_MAX);
            const auto keys = number(in, max_entries);
            for (uint64_t k = 0; k < keys; ++k) port.key_fields.push_back(number(in, UINT32_MAX));
            spec.output_ports.push_back(port);
        }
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
        field(in, "range");
        if (number(in, 1)) {
            const auto begin = number(in, INT64_MAX), end = number(in, INT64_MAX);
            spec.inputs.back().range = ParquetReadRange{begin, end};
        }
    }
    end(in);
    check_spec(spec);
    require(version==ordinary_task_protocol(spec),"native input Task version mismatch");
    require(transport_version==required_task_protocol(spec) && storage_version==task_protocol_without_round_robin(spec),
        "native wrapper Task version mismatch");
    return spec;
}

} // namespace
TaskTextParts task_text_parts(const TaskSpec &spec) {
    if (spec.table_output && spec.table_output->partition_spec) {
        static const std::string empty;
        return {encode_task_spec(spec), {}, &empty};
    }

    // Metadata-bearing Tasks retain the complete canonical codec; the ordinary
    // computation-only replay sharing remains available for all other Tasks.
    if (const auto fragment=task_native_fragment(spec); fragment && task_has_metrics(spec)) {
        static const std::string empty;
        return {encode_task_spec(spec), {}, &empty};
    }

    if(spec.table_output && !spec.table_output->upload_registry.empty()) {
        check_spec(spec);
        auto ordinary=spec;ordinary.table_output->upload_registry.clear();
        auto parts=task_text_parts(ordinary);
        std::ostringstream prefix;
        prefix << "LEMO_TASK " << (spec.table_output->identity_partition_source ? 79 : 81) << "\nupload_registry "
               << std::quoted(spec.table_output->upload_registry) << "\nordinary_task\n" << parts.prefix;
        parts.prefix=prefix.str();return parts;
    }
    if (spec.table_output && spec.table_output->count_matched_rows) {
        auto ordinary = spec;
        ordinary.table_output->count_matched_rows = false;
        auto marker = task_native_fragment(spec)->output_schema.back();
        marker.id = 1;
        while (std::any_of(ordinary.table_output->schema.begin(),ordinary.table_output->schema.end(),
            [&](const auto &field) { return field.id == marker.id; })) ++marker.id;
        while (std::any_of(ordinary.table_output->schema.begin(),ordinary.table_output->schema.end(),
            [&](const auto &field) { return field.name == marker.name; })) marker.name += "_";
        ordinary.table_output->schema.push_back(std::move(marker));
        auto parts = task_text_parts(ordinary);
        parts.prefix = "LEMO_TASK 80\nordinary_task\n" + parts.prefix;
        return parts;
    }
    if(spec.table_output && spec.table_output->identity_partition_source) {
        check_spec(spec);
        auto ordinary=spec;ordinary.table_output->identity_partition_source=0;
        auto parts=task_text_parts(ordinary);
        parts.prefix="LEMO_TASK 78\npartition_source "+std::to_string(spec.table_output->identity_partition_source)+
            "\nordinary_task\n"+parts.prefix;
        return parts;
    }
    if(std::any_of(spec.inputs.begin(),spec.inputs.end(),[](const auto &input){return !input.parquet_read_schema.empty();})) {
        check_spec(spec);auto ordinary=spec;std::ostringstream prefix;
        prefix<<"LEMO_TASK 77\nread_schemas "<<spec.inputs.size()<<'\n';
        for(auto &input:ordinary.inputs){prefix<<"mapped "<<!input.parquet_read_schema.empty()<<'\n';if(!input.parquet_read_schema.empty())schema(prefix,"read_schema",input.parquet_read_schema);input.parquet_read_schema.clear();}
        auto parts=task_text_parts(ordinary);prefix<<"ordinary_task\n"<<parts.prefix;parts.prefix=prefix.str();return parts;
    }
    if(spec.table_output && !spec.table_output->destination.empty()) {
        check_spec(spec);auto ordinary=spec;ordinary.table_output->destination.clear();auto parts=task_text_parts(ordinary);
        std::ostringstream prefix;prefix<<"LEMO_TASK 76\ntable_destination "<<std::quoted(spec.table_output->destination)<<"\nordinary_task\n"<<parts.prefix;
        parts.prefix=prefix.str();return parts;
    }
    if(spec.result_port) {
        check_spec(spec);
        auto ordinary=spec;ordinary.result_port.reset();auto parts=task_text_parts(ordinary);
        std::ostringstream prefix;result_task_prefix(prefix,*spec.result_port);prefix<<parts.prefix;
        parts.prefix=prefix.str();return parts;
    }
    if(!spec.computation_base)throw std::invalid_argument("replay parts require checked computation");
    TaskTextParts parts;parts.computation=&spec.computation_base->encoded_fragment();
    parts.suffix=encode_task_spec_impl(spec,true,[&](auto &out,const auto &) {
        parts.prefix=out.str();out.str("");
    });
    return parts;
}
std::string encode_task_spec(const TaskSpec &spec) {
    return encode_task_spec_impl(spec, true);
}
TaskSpec decode_task_spec(const std::string &text) {
    return decode_task_spec_impl(text, {});
}
TaskSpec make_task_spec_snapshot(const TaskSpec &spec) {
    if (const auto fragment=task_native_fragment(spec); fragment && task_has_metrics(spec)) {
        auto result = decode_task_spec(encode_task_spec(spec));
        if (spec.computation_base) { result.native_fragment.reset(); result.computation_base = spec.computation_base; }
        check_spec(result); return result;
    }

    if (!spec.computation_base) return decode_task_spec(encode_task_spec(spec));
    // The private binding codec retains the public decoder's checks and total
    // byte budget; only the already checked, immutable computation is omitted.
    return decode_task_spec_impl(encode_task_spec_impl(spec, false), spec.computation_base);
}

void validate_parquet_parts(const std::vector<uint64_t> &parts, uint64_t bytes) {
    if (parts.empty()) return;
    require(parts.size() >= 2 && parts.size() <= max_entries, "invalid Parquet part count");
    for (const auto size : parts) {
        require(size >= 12 && size <= bytes, "invalid Parquet part size");
        bytes -= size;
    }
    require(bytes == 0, "Parquet parts do not cover the Shuffle payload");
}

std::string encode_result_manifest(const ResultManifest &manifest) {
    if (!manifest.metrics.empty()) {
        require(manifest.metrics.size() <= 64, "Task metric receipt count limit");
        auto ordinary = manifest; ordinary.metrics.clear();
        std::ostringstream encoded; encoded << "LEMO_METRICS_RESULT 1\nbase " << std::quoted(encode_result_manifest(ordinary))
            << "\nmetrics " << manifest.metrics.size() << '\n';
        for (const auto &metric : manifest.metrics) {
            require(metric.accumulator >= 0 && metric.definition.size() == 64 &&
                metric.definition.find_first_not_of("0123456789abcdef") == std::string::npos &&
                (metric.path.empty() ? !metric.bytes && metric.sha256.empty() : !metric.zero && metric.bytes && metric.sha256.size() == 64 &&
                    metric.sha256.find_first_not_of("0123456789abcdef") == std::string::npos),
                "invalid metric state receipt");
            encoded << "metric " << metric.accumulator << ' ' << std::quoted(metric.definition) << ' ' << metric.zero
                << ' ' << std::quoted(metric.path.string()) << ' ' << metric.bytes << ' ' << std::quoted(metric.sha256) << '\n';
        }
        return encoded.str();
    }

    check_identity(manifest.identity);
    require(!manifest.outputs.empty() && manifest.outputs.size() <= max_entries, "invalid output count");
    std::ostringstream out;
    {
        const auto multipart = std::any_of(manifest.outputs.begin(), manifest.outputs.end(),
            [](const auto &output) { return !output.parquet_parts.empty(); });
        const auto formatted = std::any_of(manifest.outputs.begin(), manifest.outputs.end(),
            [](const auto &output) { return output.format != ShuffleFormat::Parquet; });
        require(!(multipart || formatted) || !manifest.table_output, "invalid table output format");
        const bool counted = std::any_of(manifest.outputs.begin(), manifest.outputs.end(),
            [](const auto &output) { return output.matched_rows.has_value(); });
        require(!counted || (manifest.table_output && manifest.outputs.size() == 1 &&
            !manifest.outputs.front().uri.empty()), "invalid UPDATE result");
        out << "LEMO_RESULT " << (counted ? 7 : formatted ? 6 : multipart ? 5 : std::any_of(manifest.outputs.begin(), manifest.outputs.end(), [](const auto &f) { return !f.uri.empty(); }) ? 4 : manifest.table_output ? 3 : 2) << "\n";
        identity(out, manifest.identity);
        out << "operation local_plan\n";
        if (manifest.table_output) out << "table_output 1\n";
        out << "status succeeded\noutputs " << manifest.outputs.size() << '\n';
        for (const auto &output : manifest.outputs) {
            check_path(output.path);
            out << "output ";
            out << output.port << ' ';
            out << output.partition << ' ' << std::quoted(output.path.string()) << ' '
                << output.rows << ' ' << output.bytes;
            if(!output.uri.empty())out << ' ' << std::quoted(output.uri) << ' ' << std::quoted(output.sha256);
            validate_parquet_parts(output.parquet_parts, output.bytes);
            if (counted) out << ' ' << *output.matched_rows;
            if (formatted) out << ' ' << static_cast<unsigned>(output.format);
            if (multipart || formatted) {
                out << ' ' << output.parquet_parts.size();
                for (const auto size : output.parquet_parts) out << ' ' << size;
            }
            out << '\n';
        }
    }
    return out.str();
}

ResultManifest decode_result_manifest(const std::string &text) {
    require(!text.empty() && text.size() <= 8 * 1024 * 1024 && text.find('\0') == std::string::npos, "result payload limit/NUL");
    if (text.rfind("LEMO_METRICS_RESULT ", 0) == 0) {
        std::istringstream in(text); field(in, "LEMO_METRICS_RESULT"); require(number(in, 1) == 1, "metric result envelope version");
        field(in, "base"); auto base = quoted(in);
        require(base.rfind("LEMO_RESULT ", 0) == 0, "nested metric result envelope");
        auto result = decode_result_manifest(base); field(in, "metrics"); const auto count = number(in, 64);
        require(count > 0, "empty metric result envelope");
        for (uint64_t i = 0; i < count; ++i) {
            field(in, "metric"); TaskMetricStateFile metric; metric.accumulator = static_cast<int64_t>(number(in, INT64_MAX));
            metric.definition = quoted(in); metric.zero = number(in, 1); metric.path = quoted(in);
            metric.bytes = number(in); metric.sha256 = quoted(in); result.metrics.push_back(std::move(metric));
        }
        end(in); (void)encode_result_manifest(result); return result;
    }
    std::istringstream in(text);
    field(in, "LEMO_RESULT"); auto version = number(in, 7); require(version >= 2, "unsupported result version");
    ResultManifest manifest;
    manifest.identity = identity(in);
    check_operation(in);
    in >> std::ws;
    if (version == 3 || version == 7 || (version == 4 && in.peek() == 't')) {
        field(in, "table_output");
        require(number(in, 1) == 1, "missing table result intent");
        manifest.table_output = true;
    }
    field(in, "status"); field(in, "succeeded");
    field(in, "outputs"); const auto count = number(in, max_entries);
    require(count > 0, "empty result manifest");
    for (uint64_t i = 0; i < count; ++i) {
        field(in, "output");
        const auto port = number(in, UINT32_MAX);
        const auto partition = number(in, UINT32_MAX);
        auto path = quoted(in);
        const auto rows = number(in);
        const auto bytes = number(in);
        check_path(path);
        OutputFile output{static_cast<uint32_t>(partition), path, rows, bytes, static_cast<uint32_t>(port)};
        if(version==4 || version==7) {output.uri=quoted(in);output.sha256=quoted(in);}
        if (version==7) output.matched_rows=number(in);
        if (version == 6) output.format = static_cast<ShuffleFormat>(number(in, 1));
        if (version == 5 || version == 6) {
            const auto parts = number(in, max_entries);
            for (uint64_t part = 0; part < parts; ++part) output.parquet_parts.push_back(number(in));
            validate_parquet_parts(output.parquet_parts, bytes);
        }
        manifest.outputs.push_back(std::move(output));
    }
    end(in);
    return manifest;
}

void write_task_spec(const fs::path &path, const TaskSpec &spec) {
    auto text = encode_task_spec(spec);
    write_new(path, [&](std::ostream &out) { out << text; });
}


void write_result_manifest(const fs::path &path, const ResultManifest &manifest) {
    auto text = encode_result_manifest(manifest);
    write_new(path, [&](std::ostream &out) { out << text; });
}

ResultManifest read_result_manifest(const fs::path &path) { return decode_result_manifest(read_text(path)); }

std::string table_candidate_uri(const TableOutput &table, const TaskIdentity &id, uint32_t file_index) {
    require(!table.destination.empty() && table.destination.back()!='/',"invalid table destination");
    // The immutable operation directory is bound to exactly one Query by the TM.
    return table.destination + "/" + task_name(id) +
        (table.partition_source() ? "-file-" + std::to_string(file_index) : "") + ".parquet";
}
std::string output_suffix(uint32_t port, uint32_t partition) {
    return "-port-" + std::to_string(port) +
        "-part-" + std::to_string(partition);
}
std::string output_file_name(uint32_t port, uint32_t partition) {
    return output_suffix(port, partition).substr(1) + ".parquet";
}
void validate_result_layout(const TaskSpec &spec, const ResultManifest &result) {
    check_spec(spec);
    validate_result_receipt(spec,result);
}
void validate_result_receipt(const TaskSpec &spec, const ResultManifest &result) {
    std::vector<TaskMetricExpectation> owned_metrics;
    if (!spec.computation_base)
        if (const auto *fragment = task_native_fragment(spec)) owned_metrics = metric_expectations(task_metrics_bindings(*fragment));
    const auto &metrics = spec.computation_base ? spec.computation_base->metric_expectations() : owned_metrics;
    std::map<std::pair<int64_t, std::string>, std::pair<size_t, bool>> expected_metrics;
    for (const auto &binding : metrics) {
        auto &expected = expected_metrics[{binding.accumulator, binding.definition}];
        ++expected.first; expected.second = binding.empty_state;
    }
    require(result.metrics.size() <= 64, "Task metric receipt count limit");
    for (const auto &metric : result.metrics) {
        auto found = expected_metrics.find({metric.accumulator, metric.definition});
        require(found != expected_metrics.end() && found->second.first, "unknown or duplicate Task metric receipt");
        --found->second.first;
        const bool no_file = metric.path.empty() && !metric.bytes && metric.sha256.empty();
        require(metric.zero ? no_file : (no_file ? found->second.second : !metric.path.empty() && metric.bytes && metric.sha256.size() == 64 &&
            metric.sha256.find_first_not_of("0123456789abcdef") == std::string::npos),
            "invalid Task metric state file");
    }
    for (const auto &entry : expected_metrics) require(entry.second.first == 0, "missing Task metric completion receipt");

    require(result.table_output == spec.table_output.has_value(), "result output intent mismatch");
    require(result.identity == spec.identity, "result identity mismatch");
    for (const auto &file : result.outputs)
        require(file.matched_rows.has_value() == bool(spec.table_output && spec.table_output->count_matched_rows) &&
            (!file.matched_rows || *file.matched_rows <= file.rows), "invalid UPDATE match count");
    std::set<std::pair<uint32_t, uint32_t>> expected;
    for (const auto &port : spec.output_ports) {
        const auto count = partitioned_output(port.layout) ? port.buckets : 1;
        for (uint32_t i = 0; i < count; ++i) expected.insert({port.port, partitioned_output(port.layout) ? i : port.partition});
    }
    if (spec.table_output && spec.table_output->partition_source()) {
        require(!result.outputs.empty() && result.outputs.size() <= 10000,"invalid partitioned table output count");
        std::set<fs::path> paths;
        for (size_t index=0;index<result.outputs.size();++index) {
            const auto &file=result.outputs[index];
            require(file.port==spec.table_output->port && file.partition==index &&
                    paths.insert(file.path).second && file.uri==table_candidate_uri(*spec.table_output,spec.identity,file.partition) &&
                    file.bytes>0 && file.sha256.size()==64 && file.sha256.find_first_not_of("0123456789abcdef")==std::string::npos,
                    "invalid partitioned table candidate");
        }
        return;
    }
    require(result.outputs.size() == expected.size(), "incomplete result ports/partitions");
    std::set<fs::path> paths;
    for (const auto &output : result.outputs) require(expected.erase({output.port, output.partition}) == 1 &&
        paths.insert(output.path).second, "unexpected/duplicate result port/partition/file");
    require(expected.empty(), "missing result output");
    for(const auto &file:result.outputs) {
        const bool direct=spec.table_output && !spec.table_output->destination.empty();
        if(direct) require(file.uri==table_candidate_uri(*spec.table_output,spec.identity) && file.bytes>0 &&
            file.sha256.size()==64 && file.sha256.find_first_not_of("0123456789abcdef")==std::string::npos,"invalid closed table candidate");
        else require(file.uri.empty() && file.sha256.empty(),"unexpected table candidate");
    }
    for (const auto &output : result.outputs) {
        validate_parquet_parts(output.parquet_parts, output.bytes);
        if (output.format == ShuffleFormat::DuckDB)
            require(!result.table_output && output.rows && output.bytes && output.parquet_parts.empty(),
                "invalid native Shuffle output");
        if (output.parquet_parts.empty()) continue;
        require(!result.table_output && output.rows &&
            std::any_of(spec.output_ports.begin(), spec.output_ports.end(), [&](const auto &port) {
                return port.port == output.port && partitioned_output(port.layout) && port.buckets > 1;
            }), "multipart output requires a populated Shuffle bucket");
    }
}

bool empty_shuffle_output(const TaskSpec &spec,const OutputFile &output) {
    if(!spec.sparse_shuffle || spec.table_output || output.rows || output.bytes)return false;
    return std::any_of(spec.output_ports.begin(),spec.output_ports.end(),[&](const auto &port) {
        return port.port==output.port && partitioned_output(port.layout) && port.buckets>1;
    });
}
ResultManifest accept_result(const TaskSpec &spec) {
    check_spec(spec);
    auto result = read_result_manifest(spec.output_directory / "manifest.txt");
    require(result.identity == spec.identity, "result identity mismatch");
    validate_result_layout(spec, result);
    for (const auto &output : result.outputs) {
        require(output.path.parent_path() == spec.output_directory, "result file outside task output directory");
        if(empty_shuffle_output(spec,output)) {require(!fs::exists(output.path),"empty Shuffle block has a payload");continue;}
        require(fs::is_regular_file(output.path) && fs::file_size(output.path) == output.bytes, "missing or resized result file");
    }
    return result;
}

} // namespace lemo
