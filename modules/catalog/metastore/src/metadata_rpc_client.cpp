#include "metadata_client_operations.hpp"
namespace lemo {
std::string MetadataClient::lookup_write_receipt(const std::string &operation,const CancellationContext &cancelled) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).lookup_write_receipt(operation,cancelled);
}
std::string MetadataClient::schema_control(const std::string &request) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).schema_control(request);
}
MetadataRead MetadataClient::add_nullable_column(const MetadataAddColumn &value) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).add_nullable_column(value);
}
std::string MetadataClient::schema_change_status(const MetadataAddColumn &value) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).schema_change_status(value);
}
void MetadataClient::abort_schema_change(const MetadataAddColumn &value) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).abort_schema_change(value);
}
MetadataDropResult MetadataClient::drop_table(const MetadataTable &t,const std::string &op,
    const std::string &id,const std::string &metadata,const std::string &mode) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).drop_table(t,op,id,metadata,mode);
}
MetadataDropResult MetadataClient::drop_table_status(const std::string &op) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).drop_table_status(op);
}
MetadataRewriteOperation MetadataClient::rewrite_operation(const MetadataTable &table,
    const std::string &operation, bool resume, int timeout_ms) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).rewrite_operation(table,operation,resume,timeout_ms);
}
std::string MetadataClient::abort_unsealed_rewrite(const MetadataWrite &write, int timeout_ms) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).abort_unsealed_rewrite(write,timeout_ms);
}
MetadataRewritePreview MetadataClient::preview_rewrite(const MetadataTable &table, std::optional<int64_t> partition, int timeout_ms,
    uint32_t minimum_files, uint64_t target_bytes) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).preview_rewrite(table,partition,timeout_ms,minimum_files,target_bytes);
}
MetadataExpirationPreview MetadataClient::preview_expiration(const MetadataTable &table,int64_t older,int32_t retain) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).preview_expiration(table,older,retain);
}
MetadataMaintenance MetadataClient::expire_snapshots(const MetadataTable &table,const std::string &operation,
    const std::string &expected,int64_t older,int32_t retain,int32_t metadata) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).expire_snapshots(table,operation,expected,older,retain,metadata);
}
MetadataMaintenance MetadataClient::maintenance_status(const MetadataTable &table,const std::string &operation) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).maintenance_status(table,operation);
}
MetadataViewSnapshot MetadataClient::load_view(const MetadataTable &view) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).load_view(view);
}
MetadataViewSnapshot MetadataClient::load_current_view(const MetadataTable &view) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).load_current_view(view);
}
MetadataViewSnapshot MetadataClient::commit_view(const MetadataTable &view, const MetadataViewDefinition &definition,
        const std::optional<MetadataViewHead> &expected) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).commit_view(view,definition,expected);
}
MetadataRead MetadataClient::create(const MetadataTable &t,const std::string &op,const LogicalSchema &schema) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).create(t,op,schema);
}
std::optional<MetadataClient::NdvBatch> MetadataClient::lookup_ndv(const MetadataRead &read,
        const std::string &version, const std::vector<uint32_t> &fields, int timeout_ms,
        const CancellationContext &cancel, FileNdvBatch *files) {
    if (files) files->files.clear();
    cancel();
    if (fields.empty() || fields.size() > 64 || !read.selected_file_rows || timeout_ms <= 0)
        throw MetadataError(MetadataErrorCode::Validation, "invalid NDV lookup");
    wire::MetadataNdvLookup request;
    *request.mutable_input() = protobuf::to_wire(read);
    request.set_version(version);
    for (auto id : fields) request.add_fields(id);
    if (files) {
        if (read.files.empty() || read.files.size() > 64 ||
            std::find(fields.begin(), fields.end(), files->field) == fields.end())
            throw MetadataError(MetadataErrorCode::Validation, "invalid file NDV lookup");
        request.set_file_field(files->field);
    }
    if (request.ByteSizeLong() > 8 * 1024 * 1024)
        throw MetadataError(MetadataErrorCode::Validation, "NDV lookup exceeds request limit");
    metadata_client_detail::NativeRpc rpc;
    const auto result = metadata_client_detail::exchange<wire::MetadataNdvBatch>(
        rpc, endpoint_, request, &wire::Metadata::Stub::LookupNdv, timeout_ms, cancel);
    cancel();
    if (!result.current() && !result.columns_size() && !result.files_size()) return {};
    NdvBatch hits;
    for (const auto &column : result.columns()) {
        const auto id = column.field_id();
        if (!result.current() || !column.has_non_null() || !column.has_estimate() ||
            std::find(fields.begin(), fields.end(), id) == fields.end() ||
            column.non_null() > *read.selected_file_rows || column.estimate() > column.non_null() ||
            (column.non_null() == 0) != (column.estimate() == 0) ||
            !hits.emplace(id, metadata::NdvSample{*read.selected_file_rows, column.non_null(), column.estimate()}).second)
            throw MetadataError(MetadataErrorCode::IO, "invalid NDV lookup result");
    }
    if (files) {
        std::vector<FileNdv> checked;
        auto remaining = *read.selected_file_rows;
        if (!result.current() || size_t(result.files_size()) != read.files.size())
            throw MetadataError(MetadataErrorCode::IO, "incomplete file NDV response");
        for (const auto &file : result.files()) {
            if ((!file.hll_p10().empty() && (!file.has_estimate() || file.hll_p10().size() != 1024)) ||
                (file.unusable() && file.has_estimate()) ||
                !file.has_rows() || file.rows() > remaining || file.has_estimate() != file.has_non_null() ||
                file.non_null() > file.rows() || file.estimate() > file.non_null() ||
                (file.non_null() == 0) != (file.estimate() == 0))
                throw MetadataError(MetadataErrorCode::IO, "invalid file NDV result");
            remaining -= file.rows();
            checked.push_back({file.rows(), {}, file.unusable(), file.refill_hll_p10()});
            if (file.has_estimate())
                checked.back().sample = metadata::NdvSample{file.rows(), file.non_null(), file.estimate(), file.hll_p10()};
        }
        if (remaining) throw MetadataError(MetadataErrorCode::IO, "file NDV row total mismatch");
        files->files = std::move(checked);
    }
    return hits;
}

metadata::NdvDecision MetadataClient::plan_ndv(const MetadataRead &read, const std::string &version,
                                                const metadata::NdvPolicy &policy, const CancellationContext &cancel) {
    wire::MetadataNdvPlan q;
    *q.mutable_input() = protobuf::to_wire(read);
    q.set_version(version);
    q.set_enabled(policy.enabled);
    q.set_max_rows(policy.max_rows);
    q.set_max_files(policy.max_files);
    for (auto field : policy.key_fields) q.add_key_fields(field);
    for (auto field : policy.other_fields) q.add_other_fields(field);
    metadata_client_detail::NativeRpc rpc;
    const auto result = metadata_client_detail::exchange<wire::MetadataNdvDecision>(
        rpc, endpoint_, q, &wire::Metadata::Stub::PlanNdv, 300000, cancel);
    const auto requested = [&](const auto &fields) {
        return std::find(fields.begin(), fields.end(), result.field_id()) != fields.end();
    };
    if (result.reason() < wire::MetadataNdvDecision::DISABLED || result.reason() > wire::MetadataNdvDecision::COLLECT ||
        (result.reason() == wire::MetadataNdvDecision::COLLECT ?
            (!policy.enabled || !result.field_id() || (!requested(policy.key_fields) && !requested(policy.other_fields))) :
            result.field_id() != 0))
        throw MetadataError(MetadataErrorCode::IO, "invalid NDV decision");
    return {static_cast<metadata::NdvReason>(result.reason()), result.field_id()};
}

void MetadataClient::publish_file_ndv(const MetadataRead &read, const std::string &version, uint32_t field_id,
        uint32_t file_index, const metadata::NdvSample &sample, const CancellationContext &cancel) {
    cancel();
    wire::MetadataFileNdvPublication request;
    request.set_file_index(file_index);
    request.set_hll_p10(sample.hll_p10);
    auto &q = *request.mutable_sample();
    *q.mutable_input() = protobuf::to_wire(read);
    q.set_version(version);
    q.set_field_id(field_id);
    q.set_rows(sample.rows);
    q.set_non_null(sample.non_null);
    q.set_estimate(sample.estimate);
    metadata_client_detail::NativeRpc rpc;
    (void)metadata_client_detail::exchange<wire::Empty>(
        rpc, endpoint_, request, &wire::Metadata::Stub::PublishFileNdv, 300000, cancel);
}

void MetadataClient::publish_ndv(const MetadataRead &read, const std::string &version, uint32_t field_id,
                                 const metadata::NdvSample &sample, const CancellationContext &cancel) {
    wire::MetadataNdvPublication q;
    *q.mutable_input() = protobuf::to_wire(read);
    q.set_version(version);
    q.set_field_id(field_id);
    q.set_rows(sample.rows);
    q.set_non_null(sample.non_null);
    q.set_estimate(sample.estimate);
    metadata_client_detail::NativeRpc rpc;
    (void)metadata_client_detail::exchange<wire::Empty>(
        rpc, endpoint_, q, &wire::Metadata::Stub::PublishNdv, 300000, cancel);
}

MetadataRead MetadataClient::begin_read_transaction(const MetadataTable &t,const std::string &id,int64_t revision,const std::string &expected_id,
                                                    std::optional<MetadataIntegerEquality> equality, bool snapshot_only,
                                                    const CancellationContext &cancelled) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).begin_read_transaction(t,id,revision,expected_id,equality,snapshot_only,cancelled);
}
void MetadataClient::commit_read_transaction(const MetadataTable &t,const std::string &id,
                                             const CancellationContext &cancelled) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).commit_read_transaction(t,id,cancelled);
}
void MetadataClient::abort_read_transaction(const MetadataTable &t,const std::string &id) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).abort_read_transaction(t,id);
}
void MetadataClient::cancel_read_acquisition(const MetadataTable &t,const std::string &id,
                                             const CancellationContext &cancelled) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).cancel_read_acquisition(t,id,cancelled);
}
void MetadataClient::record_write_attempt(const MetadataWrite &write, const MetadataFile &file,
                                          const std::string &worker, bool closed, const std::string &previous_worker,
                                          int timeout_ms, const CancellationContext &cancelled) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).record_write_attempt(write,file,worker,closed,previous_worker,timeout_ms,cancelled);
}
void MetadataClient::bind_attempt_upload_inode(const std::string &root, const std::string &worker,
                                               const std::string &path, uint64_t file_id) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).bind_attempt_upload_inode(root,worker,path,file_id);
}
void MetadataClient::register_attempt_uploads(const std::string &root,const std::string &worker,
                                              const std::vector<MetadataFile> &files) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).register_attempt_uploads(root,worker,files);
}
void MetadataClient::record_partition_attempt(const MetadataWrite &write, const MetadataFile &root,
    const std::string &worker, const std::string &previous_worker, const std::vector<MetadataFile> &files,
    int timeout_ms, const CancellationContext &cancelled) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).record_partition_attempt(write,root,worker,previous_worker,files,timeout_ms,cancelled);
}
void MetadataClient::seal(const MetadataWrite &w,const std::vector<MetadataFile> &files) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).seal(w,files);
}
MetadataCatalogDescription MetadataClient::describe_catalog_v2(const std::string &name, const CancellationContext &cancelled) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).describe_catalog_v2(name,cancelled);
}
MetadataTableDescription MetadataClient::describe_layout(const MetadataTable &table,const std::string &metadata_uri) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).describe_layout(table,metadata_uri);
}
MetadataTableDescription MetadataClient::describe_table_v2(const MetadataTable &t,
    const CancellationContext &cancelled, int timeout_ms) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).describe_table_v2(t,cancelled,timeout_ms);
}
MetadataTableDescription MetadataClient::describe_table_version(const MetadataTable &table,const std::string &metadata_uri,
    const CancellationContext &cancelled) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).describe_table_version(table,metadata_uri,cancelled);
}
bool MetadataClient::table_exists(const MetadataTable &t) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).table_exists(t);
}
MetadataNamespace MetadataClient::describe_namespace(const std::string &catalog,const std::string &ns) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).describe_namespace(catalog,ns);
}
void MetadataClient::attach_catalog(const std::string &name,const std::string &connector,const std::string &root,const std::string &op) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).attach_catalog(name,connector,root,op);
}
void MetadataClient::detach_catalog(const std::string &name,const std::string &op) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).detach_catalog(name,op);
}
void MetadataClient::refresh_catalog(const std::string &name) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).refresh_catalog(name);
}
void MetadataClient::begin(const MetadataWrite &w) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).begin(w);
}
MetadataRead MetadataClient::commit(const MetadataWrite &w) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).commit(w);
}
std::string MetadataClient::status(const MetadataWrite &w) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).status(w);
}
void MetadataClient::abort(const MetadataWrite &w, int timeout_ms) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).abort(w,timeout_ms);
}
void MetadataClient::reclaim(const MetadataWrite &w) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).reclaim(w);
}
std::vector<MetadataCatalog> MetadataClient::list_catalogs() {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).list_catalogs();
}
std::vector<MetadataNamespace> MetadataClient::list_namespaces(const std::string &catalog) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).list_namespaces(catalog);
}
std::vector<MetadataTable> MetadataClient::list_tables(const std::string &catalog,const std::string &ns,int timeout_ms) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).list_tables(catalog,ns,timeout_ms);
}
std::vector<MetadataDataRewriteCheck> MetadataClient::list_data_rewrite_checks(const std::string &catalog,
    const std::string &ns, const std::string &after, uint32_t limit, int timeout_ms) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).list_data_rewrite_checks(catalog,ns,after,limit,timeout_ms);
}
uint64_t MetadataClient::count_data_rewrite_checks(const std::vector<MetadataTable> &scopes, int timeout_ms) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).count_data_rewrite_checks(scopes,timeout_ms);
}
void MetadataClient::finish_data_rewrite_check(const MetadataDataRewriteCheck &check, int timeout_ms) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).finish_data_rewrite_check(check,timeout_ms);
}
MetadataCatalog MetadataClient::describe_catalog(const std::string &name) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).describe_catalog(name);
}
MetadataTableInfo MetadataClient::describe_table(const MetadataTable &t,const CancellationContext &cancelled) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).describe_table(t,cancelled);
}
void MetadataClient::create_catalog(const std::string &name,const std::string &op) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).create_catalog(name,op);
}
void MetadataClient::rename_catalog(const std::string &name,const std::string &replacement,const std::string &op) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).rename_catalog(name,replacement,op);
}
void MetadataClient::drop_catalog(const std::string &name,const std::string &op) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).drop_catalog(name,op);
}
void MetadataClient::create_namespace(const std::string &name,const std::string &ns,const std::string &op,const MetadataProperties &props) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).create_namespace(name,ns,op,props);
}
void MetadataClient::replace_namespace_properties(const std::string &name,const std::string &ns,const std::string &op,const MetadataProperties &props) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).replace_namespace_properties(name,ns,op,props);
}
void MetadataClient::drop_namespace(const std::string &name,const std::string &ns,const std::string &op) {
    metadata_client_detail::NativeRpc rpc;
    return metadata_client_detail::Operations<metadata_client_detail::NativeRpc>(endpoint_,rpc).drop_namespace(name,ns,op);
}
} // namespace lemo
