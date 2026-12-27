#include "lemo/common/wire_namespace.hpp"
#include <google/protobuf/unknown_field_set.h>
#include "lemo/protocol/worker_wire.hpp"
#include "lemo/common/fingerprint.hpp"
#include <stdexcept>
#include "lemo/common/wire_text.hpp"
#include <set>
#include <algorithm>
#include <array>
#include <mutex>
namespace lemo {
struct SharedBroadcastDescription::Impl {
    std::string query;
    uint32_t stage = 0;
    size_t input_count = 0;
    std::vector<uint32_t> indices;
    std::vector<TaskInput> inputs;
    std::vector<RemoteFile> files;
    std::vector<TaskInputPort> ports;
    std::vector<BroadcastObject> objects;
    std::map<uint32_t,std::string> digests, cache_digests;
    wire::BroadcastInputMetadata metadata;
    std::string id;
    size_t charge = 0;
    std::shared_ptr<void> lease;
};
bool SharedBroadcastDescription::covers(uint32_t index) const {
    return std::binary_search(impl_->indices.begin(),impl_->indices.end(),index);
}
size_t SharedBroadcastDescription::bytes() const {return impl_->charge;}
namespace {
bool same_file(const RemoteFile &a,const RemoteFile &b) {
    return a.owner.host==b.owner.host && a.owner.port==b.owner.port && a.key==b.key && a.bytes==b.bytes &&
        a.fallback.host==b.fallback.host && a.fallback.port==b.fallback.port && a.fallback_key==b.fallback_key && a.origin==b.origin;
}
bool same_input(const TaskInput &a,const TaskInput &b) {
    return a.path==b.path && a.bytes==b.bytes && a.uri==b.uri && a.empty==b.empty && a.range==b.range && a.parquet_read_schema==b.parquet_read_schema;
}
bool same_block(const BroadcastBlock &a,const BroadcastBlock &b) {
    return a.input==b.input && a.producer==b.producer && a.incarnation==b.incarnation && a.port==b.port && a.partition==b.partition;
}
bool same_object(const BroadcastObject &a,const BroadcastObject &b) {
    return a.id==b.id && a.version==b.version && a.port==b.port && a.schema==b.schema &&
        a.blocks.size()==b.blocks.size() && a.empty_blocks.size()==b.empty_blocks.size() &&
        std::equal(a.blocks.begin(),a.blocks.end(),b.blocks.begin(),same_block) &&
        std::equal(a.empty_blocks.begin(),a.empty_blocks.end(),b.empty_blocks.begin(),same_block);
}
}
namespace protobuf {
struct SharedBroadcastWireAccess {
    static const SharedBroadcastDescription::Impl &get(const SharedBroadcastDescription &value) {return *value.impl_;}
    static void check_shape(const RemoteTask &task,const SharedBroadcastDescription::Impl &value) {
        if(task.spec.identity.query_id!=value.query || task.spec.identity.stage_id!=value.stage ||
            task.spec.inputs.size()!=value.input_count || task.files.size()!=value.input_count)
            throw std::invalid_argument("shared Broadcast identity/shape mismatch");
        const auto *fragment=task_native_fragment(task.spec);
        if(!fragment)throw std::invalid_argument("shared Broadcast requires native schema");
        for(const auto &port:value.ports) {
            const auto matched=std::find_if(task.spec.input_ports.begin(),task.spec.input_ports.end(),[&](const auto &p){return p.port==port.port;});
            if(matched==task.spec.input_ports.end() || matched->inputs!=port.inputs)
                throw std::invalid_argument("shared Broadcast routing mismatch");
        }
        for(const auto &object:value.objects) {
            const auto matched=std::find_if(fragment->sources.begin(),fragment->sources.end(),[&](const auto &source){return source.port==object.port;});
            if(matched==fragment->sources.end() || matched->schema!=object.schema)
                throw std::invalid_argument("shared Broadcast schema mismatch");
        }
    }
    static void check(const RemoteTask &task,const SharedBroadcastDescription::Impl &value) {
        check_shape(task,value);
        if(task.broadcasts.size()!=value.objects.size() ||
            !std::equal(task.broadcasts.begin(),task.broadcasts.end(),value.objects.begin(),same_object))
            throw std::invalid_argument("shared Broadcast content mismatch");
        for(size_t i=0;i<value.indices.size();++i) {
            const auto index=value.indices[i];
            if(!same_input(task.spec.inputs[index],value.inputs[i]) || !same_file(task.files[index],value.files[i]))
                throw std::invalid_argument("shared Broadcast location/input mismatch");
            const auto check_digest=[&](const auto &actual,const auto &expected) {
                const auto a=actual.find(index),b=expected.find(index);
                if((a==actual.end())!=(b==expected.end()) || (a!=actual.end() && a->second!=b->second))
                    throw std::invalid_argument("shared Broadcast digest mismatch");
            };
            check_digest(task.input_sha256,value.digests);check_digest(task.broadcast_inputs,value.cache_digests);
        }
        for(const auto &entry:task.broadcast_inputs)if(!std::binary_search(value.indices.begin(),value.indices.end(),entry.first))
            throw std::invalid_argument("shared Broadcast unexpected cache input");
    }
};
}
std::shared_ptr<const SharedBroadcastDescription> make_shared_broadcast_description(const RemoteTask &task,std::shared_ptr<void> lease) {
    if(!task.broadcast_metadata_eligible || task.broadcasts.empty())return {};
    // The existing complete validation is the authority, including version and
    // producer proofs. The local cache never grants a weaker request domain.
    auto checked=make_remote_task_snapshot(task);
    auto binding=protobuf::definition_binding_to_wire(checked);
    auto metadata=protobuf::take_broadcast_metadata(binding);
    if(!metadata)return {};
    auto value=std::make_shared<SharedBroadcastDescription::Impl>();
    value->query=checked.spec.identity.query_id;value->stage=checked.spec.identity.stage_id;
    value->input_count=checked.spec.inputs.size();value->objects=checked.broadcasts;
    for(auto index:metadata->indices()) {
        value->indices.push_back(index);value->inputs.push_back(checked.spec.inputs.at(index));value->files.push_back(checked.files.at(index));
        if(auto found=checked.input_sha256.find(index);found!=checked.input_sha256.end())value->digests.emplace(*found);
        if(auto found=checked.broadcast_inputs.find(index);found!=checked.broadcast_inputs.end())value->cache_digests.emplace(*found);
    }
    for(const auto &object:checked.broadcasts)for(const auto &port:checked.spec.input_ports)if(port.port==object.port)value->ports.push_back(port);
    value->id=protobuf::broadcast_metadata_id(*metadata);value->metadata=std::move(*metadata);
    // Includes native + protobuf representations and container overhead. The
    // caller reserves a conservative upper bound before constructing this.
    value->charge=value->metadata.ByteSizeLong()*4+value->indices.size()*1024+4096;
    value->lease=std::move(lease);
    return std::shared_ptr<const SharedBroadcastDescription>(new SharedBroadcastDescription(std::move(value)));
}
void apply_shared_broadcast_description(RemoteTask &task,const std::shared_ptr<const SharedBroadcastDescription> &description) {
    if(!description)throw std::invalid_argument("missing shared Broadcast description");
    const auto &value=*description->impl_;protobuf::SharedBroadcastWireAccess::check_shape(task,value);
    if(!task.broadcasts.empty())throw std::invalid_argument("ambiguous shared Broadcast application");
    for(size_t i=0;i<value.indices.size();++i) {
        const auto index=value.indices[i];task.spec.inputs[index]=value.inputs[i];task.files[index]=value.files[i];
        task.input_sha256.erase(index);task.broadcast_inputs.erase(index);
    }
    task.input_sha256.insert(value.digests.begin(),value.digests.end());task.broadcast_inputs.insert(value.cache_digests.begin(),value.cache_digests.end());
    task.broadcasts=value.objects;task.broadcast_metadata_eligible=true;task.broadcast_description=description;
}
} // namespace lemo
namespace lemo::protobuf {
struct CheckedTaskDefinition::Impl {
    std::shared_ptr<const TaskComputationBase> computation;
    std::string encoded,query,registration;
    uint32_t stage=0;
    mutable std::mutex mutex;
    mutable std::weak_ptr<const std::string> replay;
    mutable bool building=false;
};
const std::shared_ptr<const TaskComputationBase> &CheckedTaskDefinition::computation() const {return impl_->computation;}
bool CheckedTaskDefinition::matches(const wire::NativeTaskFragment &value) const {return impl_->encoded==value.SerializeAsString();}
uint64_t CheckedTaskDefinition::bytes() const {
    return impl_->encoded.size()*64ULL+impl_->computation->encoded_fragment().size()*4ULL+4096;
}
std::shared_ptr<const CheckedTaskDefinition> make_checked_task_definition(const wire::NativeTaskFragment &value,
    const TaskIdentity &identity,const std::string &registration) {
    auto result=std::make_shared<CheckedTaskDefinition::Impl>();
    result->computation=definition_from_wire(value);result->encoded=value.SerializeAsString();
    result->query=identity.query_id;result->stage=identity.stage_id;result->registration=registration;
    return std::shared_ptr<const CheckedTaskDefinition>(new CheckedTaskDefinition(std::move(result)));
}
std::shared_ptr<const std::string> CheckedTaskDefinition::replay_computation(const RemoteTask &task,
    const std::function<std::shared_ptr<const std::string>()> &build) const {
    // Only this factory-owned immutable base proves the source bytes. Neither
    // definition_id nor a matching hash authorizes reuse for another base.
    if(task.spec.computation_base.get()!=impl_->computation.get() || task.registration!=impl_->registration ||
        task.spec.identity.query_id!=impl_->query || task.spec.identity.stage_id!=impl_->stage)return {};
    {
        std::unique_lock<std::mutex> lock(impl_->mutex,std::try_to_lock);
        if(!lock || impl_->building)return {};
        if(auto bytes=impl_->replay.lock())return bytes;
        impl_->building=true;
    }
    std::shared_ptr<const std::string> bytes;
    try {bytes=build();}
    catch(...) {std::lock_guard<std::mutex> lock(impl_->mutex);impl_->building=false;throw;}
    {std::lock_guard<std::mutex> lock(impl_->mutex);impl_->replay=bytes;impl_->building=false;}
    return bytes;
}
struct CheckedBroadcastMetadata::Impl {
    struct ReplaySlot {std::weak_ptr<const std::string> body;bool building=false;};
    std::string query, encoded, registration;
    mutable std::mutex replay_mutex;
    mutable std::vector<std::array<ReplaySlot,2>> replay;
    uint32_t stage=0;
    std::map<uint32_t,TaskInput> inputs;
    std::map<uint32_t,RemoteFile> files;
    std::vector<wire::TaskInputPort> ports;
    std::vector<BroadcastObject> objects;
    std::map<uint32_t,std::string> digests, cache_digests;
};
struct CheckedBroadcastWireAccess {
    static const auto &get(const CheckedBroadcastMetadata &value) {return *value.impl_;}
};
bool CheckedBroadcastMetadata::matches(const wire::BroadcastInputMetadata &value) const {
    // The fingerprint only selects an index; repeated inline values must match
    // the original protobuf representation exactly, including unknown fields.
    return impl_->encoded==value.SerializeAsString();
}
uint64_t CheckedBroadcastMetadata::bytes() const {
    return impl_->encoded.size()*64ULL+impl_->inputs.size()*2048ULL+4096+impl_->objects.size()*256+512;
}
CheckedBroadcastMetadata::ReplayBytes CheckedBroadcastMetadata::replay_body(const RemoteTask &task,
    size_t index,bool empty_counts,const std::function<ReplayBytes()> &build) const {
    // Identity is never a substitute for content. A copied or modified complete
    // request must still match every field of the source object's exact body.
    if(task.registration!=impl_->registration || task.spec.identity.query_id!=impl_->query ||
        task.spec.identity.stage_id!=impl_->stage || task.broadcasts.size()!=impl_->objects.size() ||
        index>=impl_->objects.size() || !same_object(task.broadcasts[index],impl_->objects[index]))return {};
    auto &slot=impl_->replay[index][empty_counts?1:0];
    {
        std::unique_lock<std::mutex> lock(impl_->replay_mutex,std::try_to_lock);
        if(!lock || slot.building)return {};
        if(auto body=slot.body.lock())return body;
        slot.building=true;
    }
    // Formatting and Worker/pool publication happen outside the memo lock.
    // Other control calls fall back; none waits behind a loader.
    ReplayBytes body;
    try {body=build();}
    catch(...) {
        std::lock_guard<std::mutex> lock(impl_->replay_mutex);slot.building=false;throw;
    }
    {
        std::lock_guard<std::mutex> lock(impl_->replay_mutex);
        slot.body=body;slot.building=false;
    }
    return body;
}
wire::TaskIdentity to_wire(const TaskIdentity &value) {
    wire::TaskIdentity result;
    result.set_query_id(value.query_id);
    result.set_stage_id(value.stage_id);
    result.set_task_id(value.task_id);
    result.set_attempt_id(value.attempt_id);
    return result;
}
TaskIdentity from_wire(const wire::TaskIdentity &value) {
    TaskIdentity decoded{};
    decoded.query_id = value.query_id();
    decoded.stage_id = value.stage_id();
    decoded.task_id = value.task_id();
    decoded.attempt_id = value.attempt_id();
    return decoded;
}
wire::ParquetReadRange to_wire(const ParquetReadRange &value) {
    wire::ParquetReadRange result;
    result.set_begin(value.begin);
    result.set_end(value.end);
    return result;
}
ParquetReadRange from_wire(const wire::ParquetReadRange &value) {
    ParquetReadRange decoded{};
    decoded.begin = value.begin();
    decoded.end = value.end();
    return decoded;
}
wire::TaskInput to_wire(const TaskInput &value) {
    wire::TaskInput result;
    result.set_path(value.path.string());
    result.set_bytes(value.bytes);
    result.set_uri(value.uri);
    result.set_empty(value.empty);
    for(const auto &field:value.parquet_read_schema)*result.add_parquet_read_schema()=protobuf::to_wire(field);
    if (value.range) *result.mutable_range() = to_wire(*value.range);
    return result;
}
TaskInput from_wire(const wire::TaskInput &value) {
    TaskInput decoded{};
    decoded.path = value.path();
    decoded.bytes = value.bytes();
    decoded.uri = value.uri();
    decoded.empty = value.empty();
    if(value.parquet_read_schema_size()>1000)throw std::invalid_argument("file read schema too wide");
    for(const auto &field:value.parquet_read_schema())decoded.parquet_read_schema.push_back(protobuf::storage_from_wire(field));
    if (value.has_range()) decoded.range = from_wire(value.range());
    return decoded;
}
wire::TaskInputPort to_wire(const TaskInputPort &value) {
    wire::TaskInputPort result;
    result.set_port(value.port);
    for (const auto &item : value.inputs) result.add_inputs(item);
    return result;
}
TaskInputPort from_wire(const wire::TaskInputPort &value) {
    TaskInputPort decoded{};
    decoded.port = value.port();
    for (const auto &item : value.inputs()) decoded.inputs.push_back(item);
    return decoded;
}
wire::TaskOutputPort to_wire(const TaskOutputPort &value) {
    wire::TaskOutputPort result;
    result.set_port(value.port);
    result.set_layout(static_cast<wire::OutputLayoutValue>(value.layout));
    result.set_buckets(value.buckets);
    result.set_partition(value.partition);
    for (auto key : value.key_fields) result.add_key_fields(key);
    return result;
}
TaskOutputPort from_wire(const wire::TaskOutputPort &value) {
    if (value.key_fields_size() > 10000) throw std::invalid_argument("Hash key budget exceeded");
    TaskOutputPort decoded{};
    decoded.port = value.port();
    if (!wire::OutputLayoutValue_IsValid(value.layout())) throw std::invalid_argument("invalid OutputLayout");
    decoded.layout = static_cast<OutputLayout>(value.layout());
    decoded.buckets = value.buckets();
    decoded.partition = value.partition();
    if(value.GetReflection()->GetUnknownFields(value).field_count())
        throw std::invalid_argument("unknown TaskOutputPort field");
    decoded.key_fields.assign(value.key_fields().begin(), value.key_fields().end());
    return decoded;
}
wire::TableOutput to_wire(const TableOutput &value) {
    wire::TableOutput result;
    result.set_port(value.port);
    result.set_destination(value.destination);
    result.set_identity_partition_source(value.identity_partition_source);
    result.set_upload_registry(value.upload_registry);
    result.set_count_matched_rows(value.count_matched_rows);
    result.set_preserve_input_file(value.preserve_input_file);
    if (value.partition_spec) {
        const auto &spec = *value.partition_spec;
        auto *out = result.mutable_partition_spec();
        out->set_spec_id(spec.spec_id);
        out->set_source_id(spec.source_id);
        out->set_field_id(spec.field_id);
        out->set_name(spec.name);
        out->set_transform(spec.transform);
        for (const auto &field : spec.additional_fields) {
            auto *extra = out->add_additional_fields();
            extra->set_source_id(field.source_id);
            extra->set_field_id(field.field_id);
            extra->set_name(field.name);
            extra->set_transform(field.transform);
        }
    }
    for (const auto &item : value.schema) *result.add_schema() = to_wire(item);
    for (const auto &field : value.storage_schema) *result.add_storage_schema() = to_wire(field);
    return result;
}
TableOutput from_wire(const wire::TableOutput &value) {
    TableOutput decoded{};
    decoded.port = value.port();
    decoded.destination = value.destination();
    decoded.identity_partition_source = value.identity_partition_source();
    decoded.upload_registry = value.upload_registry();
    decoded.count_matched_rows = value.count_matched_rows();
    decoded.preserve_input_file = value.preserve_input_file();
    if (value.has_partition_spec()) {
        const auto &spec = value.partition_spec();
        decoded.partition_spec = IcebergWritePartitionSpec{spec.spec_id(), spec.source_id(),
            spec.field_id(), spec.name(), spec.transform()};
        for (const auto &field : spec.additional_fields())
            decoded.partition_spec->additional_fields.push_back({field.source_id(), field.field_id(),
                field.name(), field.transform()});
    }
    for (const auto &item : value.schema()) decoded.schema.push_back(from_wire(item));
    for (const auto &field : value.storage_schema()) decoded.storage_schema.push_back(storage_from_wire(field));
    return decoded;
}
namespace {
void native_key_to_wire(const NativeTopNKey &key,wire::NativeTopNKey &out) {
    out.set_column_index(key.column_index);out.set_descending(key.descending);out.set_nulls_first(key.nulls_first);
}
NativeTopNKey native_key_from_wire(const wire::NativeTopNKey &key) {return {key.column_index(),key.descending(),key.nulls_first()};}
wire::NativeTaskFragment native_to_wire(const NativeTaskFragment &value, bool checked = false) {
    if (!checked) validate_native_task_fragment(value);
    wire::NativeTaskFragment out;
    if(value.range_input) {
        auto *range=out.mutable_range_input();range->set_start(value.range_input->start);range->set_end(value.range_input->end);
        range->set_step(value.range_input->step);range->set_partitions(value.range_input->partitions);
    }
    for (const auto &marker : value.metrics) {
        auto *item = out.add_metrics(); item->set_accumulator(marker.binding.accumulator);
        const auto &definition = marker.binding.definition;
        item->mutable_definition()->set_identity(definition.identity); item->mutable_definition()->set_update(definition.update);
        item->mutable_definition()->set_merge(definition.merge); item->mutable_definition()->set_result(definition.result);
        item->mutable_definition()->set_input_columns(definition.input_columns);
        for (auto child : marker.path) item->add_path(child);
    }
    out.set_collection_partitions(value.collection_partitions);
    out.set_format_version(value.format_version);out.set_engine_version(value.engine_version);out.set_build_id(value.build_id);out.set_payload(value.payload);
    for(const auto &source:value.sources){auto *item=out.add_sources();item->set_port(source.port);item->set_identity(source.identity);for(const auto &field:source.schema)*item->add_schema()=to_wire(field);}
    for(const auto &field:value.output_schema)*out.add_output_schema()=to_wire(field);
    auto *partition=out.mutable_partitioning();partition->set_scope(static_cast<wire::NativePartitionScopeValue>(value.partitioning.scope));
    for(const auto &key:value.partitioning.keys){auto *item=partition->add_keys();item->set_port(key.port);item->set_field(key.field);}
    if(value.partitioning.broadcast){auto *broadcast=partition->mutable_broadcast();broadcast->set_build_port(value.partitioning.broadcast->build_port);broadcast->set_probe_port(value.partitioning.broadcast->probe_port);}
    partition->set_probe_port(value.partitioning.probe_port);
    for (auto port : value.partitioning.build_ports) partition->add_build_ports(port);
    for(const auto &lineage:value.output_lineage){auto *item=out.add_output_lineage();item->set_output(lineage.output);item->mutable_source()->set_port(lineage.source.port);item->mutable_source()->set_field(lineage.source.field);}
    out.set_state_codec(value.state_codec);out.set_composition(value.composition);out.set_window(value.window);out.set_window_frames(value.window_frames);out.set_any_join(value.any_join);out.set_set_operations(value.set_operations);out.set_window_values(value.window_values);out.set_subqueries(value.subqueries);out.set_values(value.values);out.set_window_ranges(value.window_ranges);out.set_generators(value.generators);out.set_join_keys(value.join_keys);out.set_partition_pairs(value.partition_pairs);
    if(value.topn){auto *topn=out.mutable_topn();topn->set_role(static_cast<wire::NativeTopNRoleValue>(value.topn->role));topn->set_limit(value.topn->limit);topn->set_offset(value.topn->offset);for(const auto &key:value.topn->keys)native_key_to_wire(key,*topn->add_keys());}
    if(value.range){auto *range=out.mutable_range();range->set_role(static_cast<wire::NativeRangeRoleValue>(value.range->role));range->set_buckets(value.range->buckets);range->set_data_port(value.range->data_port);range->set_bounds_port(value.range->bounds_port);range->set_bucket_column(value.range->bucket_column);range->set_key_type_identity(value.range->key_type_identity);range->set_sampled(value.range->sampled);for(const auto &key:value.range->keys)native_key_to_wire(key,*range->add_keys());for(const auto &key:value.range->output_keys)native_key_to_wire(key,*range->add_output_keys());}
    if(value.rank) {
        auto *r=out.mutable_rank();r->set_role(unsigned(value.rank->role));r->set_data_port(value.rank->data_port);r->set_metadata_port(value.rank->metadata_port);r->set_data_columns(value.rank->data_columns);
        for(const auto &key:value.rank->keys)native_key_to_wire(key,*r->add_keys());for(const auto &t:value.rank->key_types)r->add_key_types(t);
        for(const auto &f:value.rank->functions){auto *v=r->add_functions();v->set_kind(unsigned(f.kind));v->set_tiles(f.tiles);}
    }
    if (value.offset) {
        auto *item = out.mutable_offset(); item->set_role(unsigned(value.offset->role));
        item->set_offset(value.offset->offset); item->set_data_port(value.offset->data_port);
        item->set_metadata_port(value.offset->metadata_port);
        for (const auto &key : value.offset->keys) native_key_to_wire(key,*item->add_keys());
        for (const auto &type : value.offset->key_types) item->add_key_types(type);
    }
    return out;
}
NativeTaskFragment native_fields_from_wire(const wire::NativeTaskFragment &value) {
    if(!value.has_partitioning() || !wire::NativePartitionScopeValue_IsValid(value.partitioning().scope()))throw std::invalid_argument("invalid native partition contract");
    if(value.sources_size()>128 || value.output_schema_size()>10000 || value.partitioning().keys_size()>10000 || value.partitioning().build_ports_size()>127 || value.payload().size()>native_fragment_payload_limit(value.format_version()) || (value.has_topn() && value.topn().keys_size()>10000) || (value.has_range() && (value.range().keys_size()>10000 || value.range().output_keys_size()>10000)))throw std::invalid_argument("native value budget exceeded");
    NativeTaskFragment out;
    if (value.metrics_size() > 64) throw std::invalid_argument("too many native metric markers");
    for (const auto &item : value.metrics()) {
        if (item.path_size() > 256) throw std::invalid_argument("native metric marker path limit");
        NativeMetricsMarker marker;
        marker.binding = {item.accumulator(), {item.definition().identity(), item.definition().update(), item.definition().merge(), item.definition().result(), item.definition().input_columns()}};
        marker.path.assign(item.path().begin(), item.path().end()); out.metrics.push_back(std::move(marker));
    }
    if(value.has_range_input())out.range_input=NativeRangeInputContract{value.range_input().start(),value.range_input().end(),value.range_input().step(),value.range_input().partitions()};
    out.collection_partitions=value.collection_partitions();out.format_version=value.format_version();out.engine_version=value.engine_version();out.build_id=value.build_id();out.payload=value.payload();
    for(const auto &source:value.sources()){if(source.schema_size()>10000)throw std::invalid_argument("native source schema budget exceeded");NativeTaskSource item;item.port=source.port();item.identity=source.identity();for(const auto &field:source.schema())item.schema.push_back(storage_from_wire(field));out.sources.push_back(std::move(item));}
    for(const auto &field:value.output_schema())out.output_schema.push_back(storage_from_wire(field));
    out.partitioning.scope=static_cast<NativePartitionScope>(value.partitioning().scope());for(const auto &key:value.partitioning().keys())out.partitioning.keys.push_back({key.port(),key.field()});
    out.partitioning.probe_port = value.partitioning().probe_port();
    for (auto port : value.partitioning().build_ports()) out.partitioning.build_ports.push_back(port);
    if(value.partitioning().has_broadcast())out.partitioning.broadcast=NativeBroadcastJoin{value.partitioning().broadcast().build_port(),value.partitioning().broadcast().probe_port()};
    for(const auto &lineage:value.output_lineage()){if(!lineage.has_source())throw std::invalid_argument("native lineage missing source");out.output_lineage.push_back({lineage.output(),{lineage.source().port(),lineage.source().field()}});}
    out.state_codec=value.state_codec();out.composition=value.composition();out.window=value.window();out.window_frames=value.window_frames();out.any_join=value.any_join();out.set_operations=value.set_operations();out.window_values=value.window_values();out.subqueries=value.subqueries();out.values=value.values();out.window_ranges=value.window_ranges();out.generators=value.generators();out.join_keys=value.join_keys();out.partition_pairs=value.partition_pairs();
    if(value.has_topn()){const auto &item=value.topn();if(!wire::NativeTopNRoleValue_IsValid(item.role()))throw std::invalid_argument("invalid native TopN role");NativeTopNContract topn;topn.role=static_cast<NativeTopNRole>(item.role());topn.limit=item.limit();topn.offset=item.offset();for(const auto &key:item.keys())topn.keys.push_back(native_key_from_wire(key));out.topn=std::move(topn);}
    if(value.has_range()){const auto &item=value.range();if(!wire::NativeRangeRoleValue_IsValid(item.role()))throw std::invalid_argument("invalid native Range role");NativeRangeContract range;range.role=static_cast<NativeRangeRole>(item.role());range.buckets=item.buckets();range.data_port=item.data_port();range.bounds_port=item.bounds_port();range.bucket_column=item.bucket_column();range.key_type_identity=item.key_type_identity();range.sampled=item.sampled();for(const auto &key:item.keys())range.keys.push_back(native_key_from_wire(key));for(const auto &key:item.output_keys())range.output_keys.push_back(native_key_from_wire(key));out.range=std::move(range);}
    if(value.has_rank()) {
        const auto &r=value.rank();if(r.role()>3 || r.keys_size()>10000 || r.key_types_size()>10000 || r.functions_size()>10000)throw std::invalid_argument("GlobalRank wire dimensions");
        NativeRankContract rank;rank.role=static_cast<NativeRankRole>(r.role());rank.data_port=r.data_port();rank.metadata_port=r.metadata_port();rank.data_columns=r.data_columns();
        for(const auto &key:r.keys())rank.keys.push_back(native_key_from_wire(key));for(const auto &t:r.key_types())rank.key_types.push_back(t);
        for(const auto &f:r.functions()){if(f.kind()>5)throw std::invalid_argument("GlobalRank wire function");rank.functions.push_back({static_cast<NativeRankKind>(f.kind()),f.tiles()});}out.rank=std::move(rank);
    }
    if (value.has_offset()) {
        const auto &item = value.offset();
        if (item.role() > 2 || item.keys_size() > 10000 || item.key_types_size() != item.keys_size())
            throw std::invalid_argument("invalid native Offset dimensions");
        NativeOffsetContract offset; offset.role = static_cast<NativeOffsetRole>(item.role());
        offset.offset = item.offset(); offset.data_port = item.data_port(); offset.metadata_port = item.metadata_port();
        for (const auto &key : item.keys()) offset.keys.push_back(native_key_from_wire(key));
        for (const auto &type : item.key_types()) offset.key_types.push_back(type);
        out.offset = std::move(offset);
    }
    return out;
}
}
wire::TaskSpec task_spec_to_wire(const TaskSpec &value, bool computation, const SharedBroadcastDescription *shared = nullptr) {
    wire::TaskSpec result;
    *result.mutable_identity() = to_wire(value.identity);
    result.set_operation(wire::TASKOPERATION_LOCALPLAN);
    for (size_t i=0;i<value.inputs.size();++i) {auto *input=result.add_inputs();if(!shared || !shared->covers(static_cast<uint32_t>(i)))*input=to_wire(value.inputs[i]);}
    result.set_output_directory(value.output_directory.string());
    result.set_sparse_shuffle(value.sparse_shuffle);
    if(value.result_port)result.set_result_port(*value.result_port);
    if(value.range_partition)result.set_range_partition(*value.range_partition);
    if(value.input_partition)result.set_input_partition(*value.input_partition);
    if(value.collection_partition)result.set_collection_partition(*value.collection_partition);
    for (const auto &item : value.input_ports) *result.add_input_ports() = to_wire(item);
    for (const auto &item : value.output_ports) *result.add_output_ports() = to_wire(item);
    if (value.table_output) *result.mutable_table_output() = to_wire(*value.table_output);
    if (const auto *fragment = computation ? task_native_fragment(value) : nullptr)
        *result.mutable_native_fragment() = native_to_wire(*fragment, bool(value.computation_base));
    return result;
}
TaskSpec task_spec_from_wire(const wire::TaskSpec &value, std::shared_ptr<const TaskComputationBase> base = {},
    const CheckedBroadcastMetadata *metadata = nullptr) {
    const auto &unknown = value.GetReflection()->GetUnknownFields(value);
    for (int i = 0; i < unknown.field_count(); ++i)
        if ((unknown.field(i).number() == 8 || unknown.field(i).number() == 5)) throw std::invalid_argument("retired task computation payload");
    TaskSpec decoded{};
    decoded.identity = from_wire(value.identity());
    if (value.operation() != wire::TASKOPERATION_LOCALPLAN) throw std::invalid_argument("invalid TaskOperation");
    for (int i=0;i<value.inputs_size();++i) {
        if(metadata) {
            const auto &inputs=CheckedBroadcastWireAccess::get(*metadata).inputs;
            const auto found=inputs.find(static_cast<uint32_t>(i));
            if(found!=inputs.end()) {decoded.inputs.push_back(found->second);continue;}
        }
        decoded.inputs.push_back(from_wire(value.inputs(i)));
    }
    decoded.output_directory = value.output_directory();
    decoded.sparse_shuffle = value.sparse_shuffle();
    if(value.has_result_port())decoded.result_port=value.result_port();
    if(value.has_range_partition())decoded.range_partition=value.range_partition();
    if(value.has_input_partition())decoded.input_partition=value.input_partition();
    if(value.has_collection_partition())decoded.collection_partition=value.collection_partition();
    for (const auto &item : value.input_ports()) decoded.input_ports.push_back(from_wire(item));
    for (const auto &item : value.output_ports()) decoded.output_ports.push_back(from_wire(item));
    if (value.has_table_output()) decoded.table_output = from_wire(value.table_output());
    if(base) {
        if(value.has_native_fragment())throw std::invalid_argument("ambiguous definition binding");
        decoded.computation_base=std::move(base);
    } else if (value.has_native_fragment()) {
        decoded.native_fragment = native_fields_from_wire(value.native_fragment());
        validate_native_task_fragment(*decoded.native_fragment);
    }
    validate_task_spec(decoded);
    return decoded;
}
wire::TaskSpec to_wire(const TaskSpec &value) {return task_spec_to_wire(value,true);}
TaskSpec from_wire(const wire::TaskSpec &value) {return task_spec_from_wire(value);}
std::string definition_id(const wire::NativeTaskFragment &value) {
    return fingerprint_bytes(std::string("lemo-task-definition-v1\n")+value.SerializeAsString()).sha256;
}
wire::NativeTaskFragment definition_to_wire(const TaskComputationBase &value) {return native_to_wire(value.fragment(),true);}
std::shared_ptr<const TaskComputationBase> definition_from_wire(const wire::NativeTaskFragment &value) {
    // The checked builder validates every field and owns the decoded children.
    return make_task_computation_base(native_fields_from_wire(value));
}
wire::OutputFile to_wire(const OutputFile &value) {
    wire::OutputFile result;
    result.set_partition(value.partition);
    result.set_path(value.path.string());
    result.set_rows(value.rows);
    result.set_bytes(value.bytes);
    result.set_uri(value.uri); result.set_sha256(value.sha256);
    result.set_port(value.port);
    for (const auto size : value.parquet_parts) result.add_parquet_parts(size);
    result.set_shuffle_format(static_cast<uint32_t>(value.format));
    if (value.matched_rows) result.set_matched_rows(*value.matched_rows);
    return result;
}
OutputFile from_wire(const wire::OutputFile &value) {
    OutputFile decoded{};
    decoded.partition = value.partition();
    decoded.path = value.path();
    decoded.rows = value.rows();
    decoded.bytes = value.bytes();
    decoded.uri = value.uri(); decoded.sha256 = value.sha256();
    decoded.port = value.port();
    if (value.parquet_parts_size() > 10000) throw std::invalid_argument("too many Parquet parts");
    decoded.parquet_parts.assign(value.parquet_parts().begin(), value.parquet_parts().end());
    validate_parquet_parts(decoded.parquet_parts, decoded.bytes);
    if (value.shuffle_format() > 1 || (value.shuffle_format() && !decoded.parquet_parts.empty()))
        throw std::invalid_argument("invalid Shuffle block format");
    decoded.format = static_cast<ShuffleFormat>(value.shuffle_format());
    if (value.has_matched_rows()) decoded.matched_rows = value.matched_rows();
    return decoded;
}
wire::ResultManifest to_wire(const ResultManifest &value) {
    wire::ResultManifest result;
    *result.mutable_identity() = to_wire(value.identity);
    result.set_operation(wire::TASKOPERATION_LOCALPLAN);
    for (const auto &item : value.outputs) *result.add_outputs() = to_wire(item);
    for (const auto &metric : value.metrics) {
        auto *item = result.add_metrics(); item->set_accumulator(metric.accumulator); item->set_definition(metric.definition);
        item->set_zero(metric.zero); item->set_path(metric.path.string()); item->set_bytes(metric.bytes); item->set_sha256(metric.sha256);
    }
    result.set_table_output(value.table_output);
    return result;
}
ResultManifest from_wire(const wire::ResultManifest &value) {
    ResultManifest decoded{};
    decoded.identity = from_wire(value.identity());
    if (value.operation() != wire::TASKOPERATION_LOCALPLAN) throw std::invalid_argument("invalid TaskOperation");
    for (const auto &item : value.outputs()) decoded.outputs.push_back(from_wire(item));
    if (value.metrics_size() > 64) throw std::invalid_argument("too many Task metric state files");
    for (const auto &metric : value.metrics())
        decoded.metrics.push_back({metric.accumulator(), metric.definition(), metric.zero(), metric.path(), metric.bytes(), metric.sha256()});
    decoded.table_output = value.table_output();
    return decoded;
}
wire::RemoteFile to_wire(const RemoteFile &value) {
    wire::RemoteFile result;
    *result.mutable_owner() = to_wire(value.owner);
    result.set_key(value.key);
    result.set_bytes(value.bytes);
    *result.mutable_fallback() = to_wire(value.fallback);
    result.set_fallback_key(value.fallback_key);
    result.set_origin(static_cast<wire::InputOriginValue>(value.origin));
    for (const auto size : value.parquet_parts) result.add_parquet_parts(size);
    result.set_shuffle_format(static_cast<uint32_t>(value.format));
    return result;
}
RemoteFile from_wire(const wire::RemoteFile &value) {
    RemoteFile decoded{};
    decoded.owner = from_wire(value.owner());
    decoded.key = value.key();
    decoded.bytes = value.bytes();
    decoded.fallback = from_wire(value.fallback());
    decoded.fallback_key = value.fallback_key();
    if (!wire::InputOriginValue_IsValid(value.origin())) throw std::invalid_argument("invalid InputOrigin");
    decoded.origin = static_cast<InputOrigin>(value.origin());
    if (value.parquet_parts_size() > 10000) throw std::invalid_argument("too many Parquet parts");
    decoded.parquet_parts.assign(value.parquet_parts().begin(), value.parquet_parts().end());
    validate_parquet_parts(decoded.parquet_parts, decoded.bytes);
    if (value.shuffle_format() > 1 || (value.shuffle_format() && !decoded.parquet_parts.empty()))
        throw std::invalid_argument("invalid Shuffle block format");
    decoded.format = static_cast<ShuffleFormat>(value.shuffle_format());
    return decoded;
}
wire::RemoteShuffleRead to_wire(const RemoteShuffleRead &value) {
    wire::RemoteShuffleRead result;
    result.set_input(value.input);
    result.set_snapshot(value.snapshot);
    result.set_stage(value.stage);
    result.set_port(value.port);
    result.set_exchange(value.exchange);
    result.set_map_begin(value.map_begin);
    result.set_map_end(value.map_end);
    result.set_bucket_begin(value.bucket_begin);
    result.set_bucket_end(value.bucket_end);
    result.set_broadcast(value.broadcast);
    *result.mutable_tracker() = to_wire(value.tracker);
    return result;
}
RemoteShuffleRead from_wire(const wire::RemoteShuffleRead &value) {
    RemoteShuffleRead result;
    result.input = value.input();
    result.snapshot = value.snapshot();
    result.stage = value.stage();
    result.port = value.port();
    result.exchange = value.exchange();
    result.map_begin = value.map_begin();
    result.map_end = value.map_end();
    result.bucket_begin = value.bucket_begin();
    result.bucket_end = value.bucket_end();
    result.broadcast = value.broadcast();
    result.tracker = from_wire(value.tracker());
    return result;
}
wire::ShuffleBlockIdentity to_wire(const ShuffleBlockIdentity &value) {
    wire::ShuffleBlockIdentity result;
    result.set_incarnation(value.incarnation);
    result.set_port(value.port);
    result.set_bucket(value.bucket);
    result.set_snapshot(value.snapshot);
    *result.mutable_producer() = to_wire(value.producer);
    return result;
}
ShuffleBlockIdentity from_wire(const wire::ShuffleBlockIdentity &value) {
    ShuffleBlockIdentity result;
    result.incarnation = value.incarnation();
    result.port = value.port();
    result.bucket = value.bucket();
    result.snapshot = value.snapshot();
    result.producer = from_wire(value.producer());
    return result;
}
wire::ShuffleBlockMetadata to_wire(const ShuffleBlockMetadata &value) {
    wire::ShuffleBlockMetadata result;
    result.set_sha256(value.sha256);
    result.set_empty(value.empty);
    *result.mutable_identity() = to_wire(value.identity);
    *result.mutable_file() = to_wire(value.file);
    return result;
}
ShuffleBlockMetadata from_wire(const wire::ShuffleBlockMetadata &value) {
    ShuffleBlockMetadata result;
    result.sha256 = value.sha256();
    result.empty = value.empty();
    result.identity = from_wire(value.identity());
    result.file = from_wire(value.file());
    return result;
}
wire::RemoteTask remote_to_wire(const RemoteTask &value, bool computation, const SharedBroadcastDescription *shared = nullptr) {
    validate_scan_key_domains(value.scan_keys,value.spec);
    wire::RemoteTask result;
    for (const auto &[index, check] : value.input_checks) {
        auto *entry = result.add_input_checks(); entry->set_input(index);
        *entry->mutable_tracker() = to_wire(check.tracker); *entry->mutable_block() = to_wire(check.block);
    }
    for (const auto &read : value.shuffle_reads) *result.add_shuffle_reads() = to_wire(read);
    if(!value.scan_keys.empty())result.set_scan_keys(encode_scan_key_domains(value.scan_keys));
    *result.mutable_spec() = task_spec_to_wire(value.spec,computation,shared);
    for (size_t i=0;i<value.files.size();++i) {auto *file=result.add_files();if(!shared || !shared->covers(static_cast<uint32_t>(i)))*file=to_wire(value.files[i]);}
    if (!value.log_context.request_id.empty() || value.log_context.stage_round || !value.log_context.master_session.empty()) {
        result.mutable_log_context()->set_request_id(value.log_context.request_id);
        result.mutable_log_context()->set_stage_round(value.log_context.stage_round);
        result.mutable_log_context()->set_master_session(value.log_context.master_session);
    }
    result.set_registration(value.registration);
    if(!shared)for(const auto &object:value.broadcasts) {
        auto *out=result.add_broadcasts();out->set_id(object.id);out->set_version(object.version);out->set_port(object.port);
        for(const auto &f:object.schema)*out->add_schema()=to_wire(f);
        for(const auto &b:object.blocks) {
            auto *block=out->add_blocks();block->set_input(b.input);*block->mutable_producer()=to_wire(b.producer);
            block->set_incarnation(b.incarnation);block->set_port(b.port);block->set_partition(b.partition);
        }
        for(const auto &b:object.empty_blocks) {
            auto *block=out->add_empty_blocks();block->set_input(b.input);*block->mutable_producer()=to_wire(b.producer);
            block->set_incarnation(b.incarnation);block->set_port(b.port);block->set_partition(b.partition);
        }
    }
    for (const auto &item : value.broadcast_inputs) if(!shared || !shared->covers(item.first)) { auto *entry = result.add_broadcast_inputs(); entry->set_index(item.first); entry->set_sha256(item.second); }
    for (const auto &item : value.input_sha256) if(!shared || !shared->covers(item.first)) { auto *entry = result.add_input_sha256(); entry->set_index(item.first); entry->set_sha256(item.second); }
    return result;
}
RemoteTask remote_from_wire(const wire::RemoteTask &value, std::shared_ptr<const TaskComputationBase> base = {},
    const CheckedBroadcastMetadata *metadata = nullptr) {
    RemoteTask decoded{};
    decoded.spec = task_spec_from_wire(value.spec(),std::move(base),metadata);
    if (value.input_checks_size() > 10000) throw std::invalid_argument("too many Shuffle checks");
    for (const auto &check : value.input_checks())
        if (!decoded.input_checks.emplace(check.input(),ShuffleOutputCheck{from_wire(check.tracker()),from_wire(check.block())}).second)
            throw std::invalid_argument("duplicate Shuffle check input");
    if (value.shuffle_reads_size() > 10000) throw std::invalid_argument("too many shared Shuffle reads");
    for (const auto &read : value.shuffle_reads()) decoded.shuffle_reads.push_back(from_wire(read));
    decoded.scan_keys=decode_scan_key_domains(value.scan_keys());
    validate_scan_key_domains(decoded.scan_keys,decoded.spec);
    for(int i=0;i<value.files_size();++i) {
        if(metadata) {
            const auto &files=CheckedBroadcastWireAccess::get(*metadata).files;
            const auto found=files.find(static_cast<uint32_t>(i));
            if(found!=files.end()) {decoded.files.push_back(found->second);continue;}
        }
        decoded.files.push_back(from_wire(value.files(i)));
    }
    // Malformed advisory text is ignored, never a reason to reject computation.
    if (value.has_log_context()) {
        if (wire_text::valid_key(value.log_context().request_id()))
            decoded.log_context.request_id = value.log_context().request_id();
        decoded.log_context.stage_round = value.log_context().stage_round();
        if(wire_text::valid_key(value.log_context().master_session()))
            decoded.log_context.master_session=value.log_context().master_session();
    }
    if(value.broadcasts_size()>128)throw std::invalid_argument("too many broadcast objects");
    for(const auto &object:value.broadcasts()) {
        if(object.schema_size()>10000 || object.blocks_size()+object.empty_blocks_size()>10000)throw std::invalid_argument("broadcast object budget exceeded");
        BroadcastObject out;out.id=object.id();out.version=object.version();out.port=object.port();
        for(const auto &f:object.schema())out.schema.push_back(storage_from_wire(f));
        for(const auto &b:object.blocks())out.blocks.push_back({b.input(),from_wire(b.producer()),b.incarnation(),b.port(),b.partition()});
        for(const auto &b:object.empty_blocks())out.empty_blocks.push_back({b.input(),from_wire(b.producer()),b.incarnation(),b.port(),b.partition()});
        decoded.broadcasts.push_back(std::move(out));
    }
    decoded.registration = value.registration();
    const auto &unknown = value.GetReflection()->GetUnknownFields(value);
    for (int i = 0; i < unknown.field_count(); ++i)
        if (unknown.field(i).number() == 3 || unknown.field(i).number() == 5)
            throw std::invalid_argument("retired remote write payload");
    for (const auto &item : value.broadcast_inputs()) if (!decoded.broadcast_inputs.emplace(item.index(), item.sha256()).second) throw std::invalid_argument("duplicate input digest");
    for (const auto &item : value.input_sha256()) if (!decoded.input_sha256.emplace(item.index(), item.sha256()).second) throw std::invalid_argument("duplicate input digest");
    if(metadata) {
        const auto &common=CheckedBroadcastWireAccess::get(*metadata);
        decoded.broadcasts=common.objects;
        decoded.input_sha256.insert(common.digests.begin(),common.digests.end());
        decoded.broadcast_inputs.insert(common.cache_digests.begin(),common.cache_digests.end());
    }
    return decoded;
}
std::string broadcast_metadata_id(const wire::BroadcastInputMetadata &value) {
    return fingerprint_bytes(std::string("lemo-broadcast-metadata-v1\n")+value.SerializeAsString()).sha256;
}
std::optional<wire::BroadcastInputMetadata> take_broadcast_metadata(wire::RemoteTask &task) {
    if(task.broadcasts().empty())return {};
    std::set<uint32_t> indices;
    wire::BroadcastInputMetadata metadata;auto *fields=metadata.mutable_fields();
    for(const auto &object:task.broadcasts()) {
        const wire::TaskInputPort *matched=nullptr;
        for(const auto &port:task.spec().input_ports())if(port.port()==object.port())matched=&port;
        if(!matched)return {};
        *fields->mutable_spec()->add_input_ports()=*matched;
        for(auto index:matched->inputs())indices.insert(index);
        *fields->add_broadcasts()=object;
    }
    for(auto index:indices) {
        if(index>=static_cast<uint32_t>(task.spec().inputs_size()) || index>=static_cast<uint32_t>(task.files_size()))
            throw std::invalid_argument("metadata input index out of range");
        metadata.add_indices(index);*fields->mutable_spec()->add_inputs()=task.spec().inputs(index);
        *fields->add_files()=task.files(index);
    }
    const auto extract=[&](auto *source,auto *target) {
        for(int i=0;i<source->size();)if(indices.count(source->Get(i).index())) {
            *target->Add()=source->Get(i);source->DeleteSubrange(i,1);
        }else ++i;
    };
    extract(task.mutable_input_sha256(),fields->mutable_input_sha256());
    extract(task.mutable_broadcast_inputs(),fields->mutable_broadcast_inputs());
    for(auto index:indices) {task.mutable_spec()->mutable_inputs(index)->Clear();task.mutable_files(index)->Clear();}
    task.clear_broadcasts();return metadata;
}
void restore_broadcast_metadata(wire::RemoteTask &task,const wire::BroadcastInputMetadata &metadata) {
    const auto &fields=metadata.fields();
    if(metadata.indices_size()!=fields.files_size() || metadata.indices_size()!=fields.spec().inputs_size() ||
        !task.broadcasts().empty())throw std::invalid_argument("invalid metadata binding shape");
    std::set<uint32_t> covered;uint32_t last=0;bool first=true;
    for(int i=0;i<metadata.indices_size();++i) {
        const auto index=metadata.indices(i);
        if((!first && index<=last) || index>=static_cast<uint32_t>(task.files_size()) ||
            index>=static_cast<uint32_t>(task.spec().inputs_size()) ||
            task.files(index).ByteSizeLong() || task.spec().inputs(index).ByteSizeLong())
            throw std::invalid_argument("ambiguous metadata input binding");
        first=false;last=index;covered.insert(index);
        *task.mutable_files(index)=fields.files(i);*task.mutable_spec()->mutable_inputs(index)=fields.spec().inputs(i);
    }
    const auto restore=[&](const auto &source,auto *target) {
        for(const auto &digest:source) {
            if(!covered.count(digest.index()))throw std::invalid_argument("metadata digest outside binding");
            for(const auto &old:*target)if(old.index()==digest.index())throw std::invalid_argument("ambiguous metadata digest");
            *target->Add()=digest;
        }
        std::sort(target->begin(),target->end(),[](const auto &a,const auto &b){return a.index()<b.index();});
    };
    restore(fields.input_sha256(),task.mutable_input_sha256());restore(fields.broadcast_inputs(),task.mutable_broadcast_inputs());
    *task.mutable_broadcasts()=fields.broadcasts();
    // Re-extraction checks exact ports, complete coverage, order, and rejects
    // extra envelope fields/unknown payloads before ordinary semantic validation.
    auto copy=task;auto extracted=take_broadcast_metadata(copy);
    if(!extracted || extracted->SerializeAsString()!=metadata.SerializeAsString())
        throw std::invalid_argument("metadata differs from complete Broadcast binding");
}

std::shared_ptr<const CheckedBroadcastMetadata> make_checked_broadcast_metadata(
    const wire::BroadcastInputMetadata &metadata,const wire::RemoteTask &partial,
    std::shared_ptr<const TaskComputationBase> base) {
    if(!base)throw std::invalid_argument("missing checked computation");
    auto binding=partial;
    restore_broadcast_metadata(binding,metadata);
    auto checked=make_remote_task_snapshot(definition_binding_from_wire(binding,std::move(base)));
    const auto encoded=metadata.SerializeAsString();
    auto value=std::make_shared<CheckedBroadcastMetadata::Impl>();
    value->query=checked.spec.identity.query_id;value->stage=checked.spec.identity.stage_id;
    value->encoded=encoded;value->objects=checked.broadcasts;
    value->registration=checked.registration;value->replay.resize(value->objects.size());
    for(auto index:metadata.indices()) {
        value->inputs.emplace(index,checked.spec.inputs.at(index));value->files.emplace(index,checked.files.at(index));
        if(auto found=checked.input_sha256.find(index);found!=checked.input_sha256.end())value->digests.emplace(*found);
        if(auto found=checked.broadcast_inputs.find(index);found!=checked.broadcast_inputs.end())value->cache_digests.emplace(*found);
    }
    for(const auto &port:metadata.fields().spec().input_ports())value->ports.push_back(port);
    return std::shared_ptr<const CheckedBroadcastMetadata>(new CheckedBroadcastMetadata(std::move(value)));
}
RemoteTask checked_broadcast_binding_from_wire(const wire::RemoteTask &binding,
    std::shared_ptr<const TaskComputationBase> base,const CheckedBroadcastMetadata &metadata) {
    const auto &common=CheckedBroadcastWireAccess::get(metadata);
    if(!base || binding.spec().has_native_fragment() || !binding.broadcasts().empty() ||
        binding.spec().identity().query_id()!=common.query || binding.spec().identity().stage_id()!=common.stage ||
        binding.files_size()!=binding.spec().inputs_size())
        throw std::invalid_argument("invalid checked Broadcast binding shape/identity");
    for(const auto &input:common.inputs) {
        const auto index=input.first;
        if(index>=static_cast<uint32_t>(binding.files_size()) || binding.files(index).ByteSizeLong() ||
            binding.spec().inputs(index).ByteSizeLong())
            throw std::invalid_argument("ambiguous checked Broadcast input binding");
    }
    for(const auto &digest:binding.input_sha256())if(common.inputs.count(digest.index()))
        throw std::invalid_argument("ambiguous checked Broadcast digest");
    for(const auto &digest:binding.broadcast_inputs())if(common.inputs.count(digest.index()))
        throw std::invalid_argument("ambiguous checked Broadcast cache digest");
    for(const auto &port:common.ports) {
        const wire::TaskInputPort *matched=nullptr;
        for(const auto &candidate:binding.spec().input_ports())if(candidate.port()==port.port()) {
            if(matched)throw std::invalid_argument("duplicate checked Broadcast port");matched=&candidate;
        }
        if(!matched || matched->SerializeAsString()!=port.SerializeAsString())
            throw std::invalid_argument("checked Broadcast routing differs");
    }
    // Every returned request is complete and receives the ordinary Task/Remote
    // checks. No caller receives an unchecked partial Task or skip-validation flag.
    return make_remote_task_snapshot(remote_from_wire(binding,std::move(base),&metadata));
}

wire::RemoteTask to_wire(const RemoteTask &value) {return remote_to_wire(value,true);}
RemoteTask from_wire(const wire::RemoteTask &value) {return remote_from_wire(value);}
wire::RemoteTask definition_binding_to_wire(const RemoteTask &value) {return remote_to_wire(value,false);}
wire::RemoteTask shared_broadcast_binding_to_wire(const RemoteTask &value) {
    if(!value.broadcast_description)throw std::invalid_argument("missing shared Broadcast description");
    SharedBroadcastWireAccess::check(value,SharedBroadcastWireAccess::get(*value.broadcast_description));
    return remote_to_wire(value,false,value.broadcast_description.get());
}
const wire::BroadcastInputMetadata &shared_broadcast_metadata(const SharedBroadcastDescription &value) {
    return SharedBroadcastWireAccess::get(value).metadata;
}
const std::string &shared_broadcast_metadata_id(const SharedBroadcastDescription &value) {
    return SharedBroadcastWireAccess::get(value).id;
}

RemoteTask definition_binding_from_wire(const wire::RemoteTask &value,std::shared_ptr<const TaskComputationBase> base) {
    if(!base)throw std::invalid_argument("missing checked definition");
    return remote_from_wire(value,std::move(base));
}
wire::RemoteStatus to_wire(const RemoteStatus &value) {
    validate_remote_status(value);
    wire::RemoteStatus result;
    result.set_state(value.state);result.set_executions(value.executions);
    if(value.result)*result.mutable_result()=to_wire(*value.result);
    result.set_observation_sequence(value.observation_sequence);
    result.set_cancellation_reason(value.cancellation_reason);
    if(value.failure) {
        const auto &failure=*value.failure;auto &out=*result.mutable_failure();
        if (failure.shuffle) *out.mutable_shuffle() = to_wire(*failure.shuffle);
        out.set_category(static_cast<wire::TaskFailure::Category>(failure.category));out.set_message(failure.message);
        if(failure.input)out.set_input(*failure.input);
        if(failure.engine) {
            const auto &engine=*failure.engine;auto &diagnostic=*out.mutable_engine();
            diagnostic.set_engine(engine.engine);diagnostic.set_version(engine.version);
            diagnostic.set_phase(static_cast<wire::EngineDiagnostic::Phase>(engine.phase));
            if(engine.code)diagnostic.set_code(*engine.code);
        }
    }
    return result;
}
RemoteStatus from_wire(const wire::RemoteStatus &value) {
    RemoteStatus decoded{};
    decoded.state=value.state();decoded.executions=value.executions();
    if(value.has_result())decoded.result=from_wire(value.result());
    decoded.observation_sequence=value.observation_sequence();decoded.cancellation_reason=value.cancellation_reason();
    if(value.has_failure()) {
        const auto &failure=value.failure();
        TaskFailure item{static_cast<TaskFailureCategory>(failure.category()),failure.message(),{}, {}};
        if(failure.has_input())item.input=failure.input();
        if(failure.has_shuffle())item.shuffle=from_wire(failure.shuffle());
        if(failure.has_engine()) {
            const auto &engine=failure.engine();
            item.engine=EngineDiagnostic{engine.engine(),engine.version(),static_cast<EngineErrorPhase>(engine.phase()),{}};
            if(engine.has_code())item.engine->code=engine.code();
        }
        decoded.failure=std::move(item);
    }
    validate_remote_status(decoded);
    return decoded;
}
wire::WorkerResourceConfig to_wire(const WorkerResourceConfig &value) {
    wire::WorkerResourceConfig result;
    result.set_mode(value.mode);
    result.set_slots(value.slots);
    result.set_threads(value.threads);
    result.set_memory_bytes(value.memory_bytes);
    if (value.max_temp_bytes) result.set_max_temp_bytes(*value.max_temp_bytes);
    result.set_process_partial(value.process_partial);
    return result;
}
WorkerResourceConfig from_wire(const wire::WorkerResourceConfig &value) {
    WorkerResourceConfig decoded{};
    decoded.mode = value.mode();
    decoded.slots = value.slots();
    decoded.threads = value.threads();
    decoded.memory_bytes = value.memory_bytes();
    if (value.has_max_temp_bytes()) decoded.max_temp_bytes = value.max_temp_bytes();
    decoded.process_partial = value.process_partial();
    validate_worker_resources(decoded);
    return decoded;
}
wire::WorkerResourceStatus to_wire(const WorkerResourceStatus &value) {
    wire::WorkerResourceStatus result;
    result.set_revision(value.revision);
    result.set_target_revision(value.target_revision);
    result.set_confirmed_revision(value.confirmed_revision);
    result.set_state(value.state);
    result.set_request_id(value.request_id);
    result.set_error(value.error);
    *result.mutable_effective() = to_wire(value.effective);
    *result.mutable_target() = to_wire(value.target);
    return result;
}
WorkerResourceStatus from_wire(const wire::WorkerResourceStatus &value) {
    WorkerResourceStatus decoded{};
    decoded.revision = value.revision();
    decoded.target_revision = value.target_revision();
    decoded.confirmed_revision = value.confirmed_revision();
    decoded.state = value.state();
    decoded.request_id = value.request_id();
    decoded.error = value.error();
    decoded.effective = from_wire(value.effective());
    decoded.target = from_wire(value.target());
    validate_worker_resource_status(decoded);
    return decoded;
}
wire::WorkerCapacity to_wire(const WorkerCapacity &value) {
    wire::WorkerCapacity result;
    result.set_slots(value.slots);
    result.set_running(value.running);
    result.set_queued(value.queued);
    return result;
}
WorkerCapacity from_wire(const wire::WorkerCapacity &value) {
    WorkerCapacity decoded{};
    decoded.slots = value.slots();
    decoded.running = value.running();
    decoded.queued = value.queued();
    return decoded;
}
wire::WorkerInventory to_wire(const WorkerInventory &value) {
    wire::WorkerInventory result;
    result.set_worker_id(value.worker_id);
    result.set_duckdb_version(value.duckdb_version);
    result.set_task_protocol(value.task_protocol);
    result.set_remote_protocol(value.remote_protocol);
    result.set_scan_preparation_protocol(value.scan_preparation_protocol);
    result.set_task_result_protocol(value.task_result_protocol);
    result.set_task_definition_protocol(value.task_definition_protocol);
    result.set_broadcast_metadata_protocol(value.broadcast_metadata_protocol);
    result.set_result_archive_protocol(value.result_archive_protocol);
    result.set_root_lock_identity(value.root_lock_identity);
    result.set_previous_incarnation(value.previous_incarnation);
    result.set_boot_sequence_id(value.boot_sequence_id);
    result.set_boot_generation(value.boot_generation);
    result.set_hash_semantics(value.hash_semantics);
    result.set_slots(value.slots);
    result.set_threads(value.threads);
    result.set_memory_bytes(value.memory_bytes);
    for (const auto &item : value.active_attempts) result.add_active_attempts(item);
    result.set_resource_revision(value.resource_revision);
    result.set_resource_ready(value.resource_ready);
    *result.mutable_resource_config() = to_wire(value.resource_config);
    result.set_result_root_sha256(value.result_root_sha256);
    result.set_result_lease_protocol(value.result_lease_protocol);
    result.set_task_status_protocol(value.task_status_protocol);
    result.set_snapshot_sequence(value.snapshot_sequence);
    result.set_registration_protocol(value.registration_protocol);
    result.set_installed_registration(value.installed_registration);
    result.set_registration_ready(value.registration_ready);
    result.set_retiring_attempts(value.retiring_attempts);
    return result;
}
WorkerInventory from_wire(const wire::WorkerInventory &value) {
    WorkerInventory decoded{};
    decoded.worker_id = value.worker_id();
    decoded.duckdb_version = value.duckdb_version();
    decoded.task_protocol = value.task_protocol();
    decoded.remote_protocol = value.remote_protocol();
    decoded.scan_preparation_protocol=value.scan_preparation_protocol();
    decoded.task_result_protocol=value.task_result_protocol();
    decoded.task_definition_protocol=value.task_definition_protocol();
    decoded.broadcast_metadata_protocol=value.broadcast_metadata_protocol();
    decoded.result_archive_protocol=value.result_archive_protocol();
    decoded.root_lock_identity=value.root_lock_identity();
    decoded.previous_incarnation=value.previous_incarnation();
    decoded.boot_sequence_id=value.boot_sequence_id();
    decoded.boot_generation=value.boot_generation();
    const auto hex = [](const std::string &text, size_t size) {
        return text.size() == size && text.find_first_not_of("0123456789abcdef") == text.npos;
    };
    if ((!decoded.root_lock_identity.empty() && !hex(decoded.root_lock_identity,64)) ||
        (!decoded.previous_incarnation.empty() &&
         (decoded.root_lock_identity.empty() || !hex(decoded.previous_incarnation,32))) ||
        (decoded.boot_sequence_id.empty() != (decoded.boot_generation == 0)) ||
        (decoded.boot_generation && (decoded.root_lock_identity.empty() || !hex(decoded.boot_sequence_id,32))))
        throw std::invalid_argument("invalid Worker root restart evidence");
    decoded.hash_semantics = value.hash_semantics();
    decoded.slots = value.slots();
    decoded.threads = value.threads();
    decoded.memory_bytes = value.memory_bytes();
    for (const auto &item : value.active_attempts()) decoded.active_attempts.push_back(item);
    decoded.resource_revision = value.resource_revision();
    decoded.resource_ready = value.resource_ready();
    decoded.resource_config = from_wire(value.resource_config());
    decoded.result_root_sha256 = value.result_root_sha256();
    if (!decoded.result_root_sha256.empty() && (decoded.result_root_sha256.size() != 64 ||
        decoded.result_root_sha256.find_first_not_of("0123456789abcdef") != std::string::npos))
        throw std::invalid_argument("invalid Worker result root digest");
    decoded.result_lease_protocol = value.result_lease_protocol();
    decoded.task_status_protocol = value.task_status_protocol();
    decoded.snapshot_sequence = value.snapshot_sequence();
    decoded.registration_protocol = value.registration_protocol();
    decoded.installed_registration = value.installed_registration();
    decoded.registration_ready = value.registration_ready();
    decoded.retiring_attempts = value.retiring_attempts();
    if (decoded.registration_protocol > 1 || (decoded.registration_protocol && !decoded.snapshot_sequence) ||
        decoded.retiring_attempts > 4096 ||
        (!decoded.installed_registration.empty() && !wire_text::valid_key(decoded.installed_registration)) ||
        (decoded.registration_ready && (decoded.installed_registration.empty() || decoded.retiring_attempts)))
        throw std::invalid_argument("invalid Worker registration readiness");
    if (!decoded.slots || decoded.slots>10000 || !decoded.threads || !decoded.memory_bytes ||
        decoded.active_attempts.size()>4096 || decoded.task_status_protocol>1 || decoded.task_result_protocol>1 || decoded.task_definition_protocol>1 || decoded.broadcast_metadata_protocol>1 || decoded.result_archive_protocol>1 ||
        (decoded.resource_revision && (decoded.resource_config.slots!=decoded.slots ||
        decoded.resource_config.threads!=decoded.threads || decoded.resource_config.memory_bytes!=decoded.memory_bytes)))
        throw std::invalid_argument("invalid/inconsistent Worker inventory");
    std::set<std::string> keys;
    for (const auto &key:decoded.active_attempts)
        if (!wire_text::valid_key(key) || !keys.insert(key).second)
            throw std::invalid_argument("invalid/duplicate active attempt");
    return decoded;
}
wire::TaskStatusUpdate to_wire(const TaskStatusUpdate &value) {
    wire::TaskStatusUpdate result;
    result.set_sequence(value.sequence);
    *result.mutable_identity() = to_wire(value.identity);
    result.set_state(value.state);
    result.set_trace_parent(value.trace_parent);
    return result;
}
TaskStatusUpdate from_wire(const wire::TaskStatusUpdate &value) {
    TaskStatusUpdate decoded{};
    decoded.sequence = value.sequence();
    decoded.identity = from_wire(value.identity());
    decoded.state = value.state();
    if (value.trace_parent().size()==55) decoded.trace_parent=value.trace_parent();
    return decoded;
}

} // namespace lemo::protobuf
