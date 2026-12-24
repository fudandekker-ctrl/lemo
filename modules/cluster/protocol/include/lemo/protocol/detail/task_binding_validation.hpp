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
        if (table.preserve_input_file) {
            require(!table.destination.empty() && !table.storage_schema.empty() && !table.partition_source() &&
                !table.count_matched_rows && spec.inputs.size()==1 && !spec.inputs.front().empty &&
                !spec.inputs.front().range && spec.input_ports.size()==1 && spec.input_ports.front().inputs.size()==1 &&
                spec.input_ports.front().inputs.front()==0 && spec.output_ports.size()==1 &&
                spec.output_ports.front().layout==OutputLayout::Single,
                "preserved table output requires one complete unpartitioned source file");
        }
        if (!table.storage_schema.empty()) {
            validate_table_storage_schema(table.storage_schema);
            require(!table.destination.empty() && table.storage_schema.size()==table.schema.size(),
                "invalid table storage Schema width/destination");
            for (size_t i=0;i<table.schema.size();++i) {
                const auto &logical=table.schema[i];const auto &physical=table.storage_schema[i];
                require(logical.id==physical.id && logical.name==physical.name && logical.nullable==physical.nullable,
                    "table storage Schema field identity differs");
                bool compatible=scalar_storage_type(logical.type)==physical.type;
                switch(logical.type.kind) {
                case LogicalTypeId::TinyInt: case LogicalTypeId::SmallInt: case LogicalTypeId::UTinyInt: case LogicalTypeId::USmallInt:
                    compatible=compatible || physical.type==StorageType{StorageTypeId::Integer};break;
                case LogicalTypeId::UInteger: case LogicalTypeId::Time:
                    compatible=compatible || physical.type==StorageType{StorageTypeId::BigInt};break;
                case LogicalTypeId::UBigInt:
                    compatible=compatible || physical.type==StorageType{StorageTypeId::Decimal,20,0};break;
                default:break;
                }
                require(compatible,"unsupported table storage type adaptation");
            }
        }
        if(table.destination.rfind("s3://",0)==0)
            require(!table.upload_registry.empty(),"managed S3 output requires an upload registry");
        if(!table.upload_registry.empty())
            require((table.destination.rfind("hdfs://",0)==0 || table.destination.rfind("s3://",0)==0) &&
                    table.upload_registry.size()<=1024 && table.upload_registry.find('\0')==std::string::npos,
                    "invalid managed upload registry");
        const auto identity_partition_type = [](LogicalTypeId kind) {
            return kind == LogicalTypeId::BigInt || kind == LogicalTypeId::Integer ||
                     kind == LogicalTypeId::Date || kind == LogicalTypeId::Varchar ||
                     kind == LogicalTypeId::Boolean || kind == LogicalTypeId::Decimal ||
                     kind == LogicalTypeId::Float || kind == LogicalTypeId::Double ||
                     kind == LogicalTypeId::Blob || kind == LogicalTypeId::Timestamp ||
                     kind == LogicalTypeId::TimestampTz || kind == LogicalTypeId::Time ||
                     kind == LogicalTypeId::Uuid;
        };
        if (table.partition_spec) {
            const auto &partition = *table.partition_spec;
            require(!table.identity_partition_source && !table.count_matched_rows &&
                    partition.spec_id <= INT32_MAX && partition.source_id && partition.source_id <= INT32_MAX &&
                    partition.field_id && partition.field_id <= INT32_MAX && !partition.name.empty() &&
                    partition.name.size() <= 1024 && partition.name.find('\0') == std::string::npos &&
                    (partition.transform == "identity" || partition.transform == "day") &&
                    partition.additional_fields.size() < table.schema.size(),
                    "invalid fixed table partition specification");
            std::set<uint32_t> sources{partition.source_id};
            std::set<uint32_t> field_ids{partition.field_id};
            std::set<std::string_view> names{partition.name};
            for (const auto &extra : partition.additional_fields) {
                const auto source = std::find_if(table.schema.begin(), table.schema.end(),
                    [&](const auto &field) { return field.id == extra.source_id; });
                require(source != table.schema.end() && extra.source_id <= INT32_MAX &&
                    sources.insert(extra.source_id).second &&
                    extra.field_id && extra.field_id <= INT32_MAX && field_ids.insert(extra.field_id).second &&
                    !extra.name.empty() && extra.name.size() <= 1024 && names.insert(extra.name).second &&
                    extra.name.find('\0') == std::string::npos &&
                    ((extra.transform == "identity" && identity_partition_type(source->type.kind)) ||
                     (extra.transform == "day" && (source->type.kind == LogicalTypeId::Timestamp ||
                                                  source->type.kind == LogicalTypeId::TimestampTz))),
                    "invalid additional table partition field");
            }
        }
        if(table.partition_source())
            require(!table.destination.empty() && std::any_of(table.schema.begin(),table.schema.end(),[&](const auto &field) {
                if (field.id != table.partition_source()) return false;
                if (table.partition_spec && table.partition_spec->transform == "day")
                    return field.type.kind == LogicalTypeId::Timestamp || field.type.kind == LogicalTypeId::TimestampTz;
                return identity_partition_type(field.type.kind);
            }),"invalid table partition source");
        if(!table.destination.empty()) {
            require(table.destination.size()<=16384 && table.destination.find('\0')==std::string::npos &&
                table.destination.back()!='/',"invalid table destination");
            if(table.destination.rfind("hdfs://",0)==0 || table.destination.rfind("s3://",0)==0)validate_object_uri(table.destination);
            else {
                const std::filesystem::path path(table.destination);
                require(path.is_absolute() && path.lexically_normal()==path &&
                    table.destination.find("://")==std::string::npos,"invalid local table destination");
            }
        }
        if (table.count_matched_rows)
            require(!table.partition_source() &&
                fragment->output_schema.size() == table.schema.size()+1 &&
                fragment->output_schema.back().type.kind == StorageTypeId::Boolean,
                "invalid UPDATE output marker");
        require(spec.output_ports.size()==1 && table.port==output.port && output.layout==OutputLayout::Single &&
            table.schema.size()+table.count_matched_rows==fragment->output_schema.size(),"invalid native table output layout/width");
        for(size_t i=0;i<table.schema.size();++i)
            require(table.schema[i].id<=INT32_MAX && scalar_storage_type(table.schema[i].type)==fragment->output_schema[i].type,
                "native table output target type/field ID mismatch");
    }
    std::set<uint32_t> ports, indices;
    for (const auto &port : spec.input_ports) {
        require(ports.insert(port.port).second && !port.inputs.empty(), "invalid native input port");
        require(std::any_of(fragment->sources.begin(), fragment->sources.end(),
            [&](const auto &source) { return source.port == port.port; }), "unknown native input port");
        const StorageSchema *read_schema=nullptr;
        for (auto index : port.inputs) {
            require(index < spec.inputs.size() && indices.insert(index).second, "native input coverage/overlap");
            const auto &input = spec.inputs[index];
            if(read_schema)require(*read_schema==input.parquet_read_schema,"mixed file read contracts");
            else read_schema=&input.parquet_read_schema;
            if(!input.parquet_read_schema.empty())validate_table_storage_schema(input.parquet_read_schema);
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
