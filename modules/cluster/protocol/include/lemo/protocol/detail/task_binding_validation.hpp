#pragma once
#include "lemo/protocol/task.hpp"
#include "lemo/storage/uri.hpp"
#include <algorithm>
#include <set>

namespace lemo::task_binding_detail {
// Borrow only fields that have meaning before runtime paths and Attempt identity
// exist. Protocol rules have one owner; plan types never enter this module.
template<class Task, class Table> struct View {
    const decltype(std::declval<Task>().inputs) &inputs;
    const decltype(std::declval<Task>().input_ports) &input_ports;
    const decltype(std::declval<Task>().output_ports) &output_ports;
    const Table &table_output;
    std::optional<uint32_t> result_port = {};
};
template<class Task, class Table> auto view(const Task &task,const Table &table) {
    return View<Task,Table>{task.inputs,task.input_ports,task.output_ports,table,{}};
}
template<class Binding, class Require> void validate(const NativeTaskFragment &computation,
    const NativeTaskRegion &region,const Binding &spec,Require require,const NativeRangeMapSpec *range_map=nullptr) {
    constexpr uint64_t max_entries=10000;
    const auto *fragment=&computation;
    for (const auto &port : spec.output_ports)
        require(port.key_fields.size()<=max_entries &&
            (port.layout==OutputLayout::Hash ? !port.key_fields.empty() :
             port.layout==OutputLayout::Range ? port.key_fields.size()==1 : port.key_fields.empty()),
            "invalid output keys");
    require(spec.inputs.size() <= max_entries && spec.input_ports.size() == fragment->sources.size(),
        "native fragment input count mismatch");
    require(!spec.output_ports.empty() && spec.output_ports.size() <= 128, "native output count");
    std::set<uint32_t> output_ports;
    require(spec.output_ports.size() == (region.nodes.empty() ? 1 : region.outputs.size()), "native output coverage");
    if(fragment->offset || fragment->rank) { require(spec.output_ports.size()==1 && spec.output_ports[0].layout==OutputLayout::Single && !spec.table_output,"Offset output must be one materialization"); for(const auto &input:spec.inputs) require(!input.range,"Offset requires complete inputs"); }
    for (const auto &output : spec.output_ports) {
        require(output_ports.insert(output.port).second, "duplicate native output port");
        const NativeTaskFragment *leaf_ptr=fragment;
        if (!region.nodes.empty()) {
            const auto found=std::find_if(region.outputs.begin(),region.outputs.end(),
                [&](const auto &value){return value.port==output.port;});
            require(found!=region.outputs.end(),"unknown native output port");
            leaf_ptr=&region.nodes.at(found->node-1).fragment;
        } else require(!output.port,"unknown native output port");
        const auto &leaf=*leaf_ptr;
        require(output.partition == 0, "native output partition must be zero");
        if (output.layout == OutputLayout::Single)
            require(output.buckets == 1 && output.key_fields.empty(), "invalid native Single output");
        else {
            require(leaf.format_version >= 2 && (output.layout == OutputLayout::Hash ||
                (output.layout == OutputLayout::RoundRobin && spec.output_ports.size() == 1 &&
                 !spec.table_output && !spec.result_port && !leaf.range && !leaf.output_schema.empty() &&
                 output.buckets > 1 && std::all_of(leaf.output_schema.begin(),leaf.output_schema.end(),round_robin_field)) ||
                (output.layout == OutputLayout::Range && leaf.range && leaf.range->role == NativeRangeRole::Route &&
                 output.buckets == leaf.range->buckets)) && output.buckets && output.buckets <= 4096,
                "unsupported native partitioned output");
            for (auto id : output.key_fields) require(std::any_of(leaf.output_schema.begin(),leaf.output_schema.end(),
                [&](const auto &f) { return f.id == id; }), "invalid native Hash key");
        }
        if (leaf.range) {
            const auto &range = *leaf.range;
            if(is_native_range_map(leaf)) {
                std::optional<NativeRangeMapSpec> decoded;
                const auto *map=range_map;
                if(!map) {decoded=decode_native_range_map(leaf).map;map=&*decoded;}
                require(output.layout==OutputLayout::Range && output.buckets==map->buckets && output.key_fields.size()==1 &&
                    output.key_fields.front()==leaf.output_schema.at(map->keys.front().column_index).id,
                    "native Range map sidecar output layout");
            } else if (range.role == NativeRangeRole::Route) require(output.layout == OutputLayout::Range &&
                output.buckets == range.buckets && (output.key_fields.size()==1?output.key_fields.front():0) == leaf.output_schema[range.bucket_column].id,
                "native Range Route output layout");
            else require(output.layout == OutputLayout::Single, "native Range Sort/Bounds output layout");
        }
    }
    const auto &output = spec.output_ports.front();
    if(spec.result_port) {
        require(!spec.table_output,"query result cannot be a table output");
        require(std::any_of(spec.output_ports.begin(),spec.output_ports.end(),[&](const auto &port) {
            return port.port==*spec.result_port;
        }),"query result port is missing");
    }
    if(spec.table_output) {
        const auto &table=*spec.table_output;validate_schema(table.schema);
        if(!table.upload_registry.empty())
            require(table.destination.rfind("hdfs://",0)==0 &&
                    table.upload_registry.size()<=1024 && table.upload_registry.find('\0')==std::string::npos,
                    "invalid managed upload registry");
        if (table.partition_spec) {
            const auto &partition = *table.partition_spec;
            require(!table.identity_partition_source && !table.count_matched_rows &&
                    partition.spec_id <= INT32_MAX && partition.source_id && partition.source_id <= INT32_MAX &&
                    partition.field_id && partition.field_id <= INT32_MAX && !partition.name.empty() &&
                    partition.name.size() <= 1024 && partition.name.find('\0') == std::string::npos &&
                    (partition.transform == "identity" || partition.transform == "day"),
                    "invalid fixed table partition specification");
        }
        if(table.partition_source())
            require(!table.destination.empty() && std::any_of(table.schema.begin(),table.schema.end(),[&](const auto &field) {
                if (field.id != table.partition_source()) return false;
                if (table.partition_spec && table.partition_spec->transform == "day")
                    return field.type.kind == TypeKind::Timestamp || field.type.kind == TypeKind::TimestampTz;
                return (field.type.kind == TypeKind::BigInt || field.type.kind == TypeKind::Integer ||
                     field.type.kind == TypeKind::Date || field.type.kind == TypeKind::Varchar ||
                     field.type.kind == TypeKind::Boolean || field.type.kind == TypeKind::Decimal ||
                     field.type.kind == TypeKind::Float || field.type.kind == TypeKind::Double ||
                     field.type.kind == TypeKind::Blob || field.type.kind == TypeKind::Timestamp ||
                     field.type.kind == TypeKind::TimestampTz || field.type.kind == TypeKind::Time ||
                     field.type.kind == TypeKind::Uuid);
            }),"invalid table partition source");
        if(!table.destination.empty()) {
            require(table.destination.size()<=16384 && table.destination.find('\0')==std::string::npos &&
                table.destination.back()!='/',"invalid table destination");
            if(table.destination.rfind("hdfs://",0)==0)validate_object_uri(table.destination);
            else {
                const std::filesystem::path path(table.destination);
                require(path.is_absolute() && path.lexically_normal()==path &&
                    table.destination.find("://")==std::string::npos,"invalid local table destination");
            }
        }
        if (table.count_matched_rows)
            require(!table.partition_source() &&
                fragment->output_schema.size() == table.schema.size()+1 &&
                fragment->output_schema.back().type.kind == TypeKind::Boolean,
                "invalid UPDATE output marker");
        require(spec.output_ports.size()==1 && table.port==output.port && output.layout==OutputLayout::Single &&
            table.schema.size()+table.count_matched_rows==fragment->output_schema.size(),"invalid native table output layout/width");
        for(size_t i=0;i<table.schema.size();++i)
            require(table.schema[i].id<=INT32_MAX && table.schema[i].type==fragment->output_schema[i].type,
                "native table output target type/field ID mismatch");
    }
    std::set<uint32_t> ports, indices;
    for (const auto &port : spec.input_ports) {
        require(ports.insert(port.port).second && !port.inputs.empty(), "invalid native input port");
        require(std::any_of(fragment->sources.begin(), fragment->sources.end(),
            [&](const auto &source) { return source.port == port.port; }), "unknown native input port");
        const Schema *read_schema=nullptr;
        for (auto index : port.inputs) {
            require(index < spec.inputs.size() && indices.insert(index).second, "native input coverage/overlap");
            const auto &input = spec.inputs[index];
            if(read_schema)require(*read_schema==input.parquet_read_schema,"mixed file read contracts");
            else read_schema=&input.parquet_read_schema;
            if(!input.parquet_read_schema.empty())validate_schema(input.parquet_read_schema);
            if(input.range)require(!input.empty && input.range->begin<input.range->end && input.range->end<=uint64_t(INT64_MAX),
                "invalid native file range");
            if (!input.uri.empty()) {
                validate_object_uri(input.uri);
                require(!input.empty, "invalid native object input");
            }
        }
    }
    require(indices.size() == spec.inputs.size(), "unassigned native input");
}
} // namespace lemo::task_binding_detail
