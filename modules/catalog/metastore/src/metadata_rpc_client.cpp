#include <algorithm>
#include "lemo/common/wire_namespace.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "metadata_wire.hpp"
#include "lemo/transport/grpc.hpp"
#include <transport.grpc.pb.h>
namespace lemo {
namespace {
template<class Response,class Request,class Method>
Response exchange(const Endpoint &endpoint,const Request &request,Method method,
                  int timeout_ms = 300000, const CancellationContext &cancelled = {}) {
    try {return invoke_rpc<Response,wire::Metadata::Stub>(endpoint,timeout_ms,request,method,
                transport_detail::RpcClass::Control,cancelled);}
    catch(const RpcStatusError &e) {
        MetadataErrorCode code=MetadataErrorCode::Unknown;
        switch(e.status.error_code()) {
        case grpc::StatusCode::INVALID_ARGUMENT:code=MetadataErrorCode::Validation;break;
        case grpc::StatusCode::ALREADY_EXISTS:case grpc::StatusCode::ABORTED:code=MetadataErrorCode::Conflict;break;
        case grpc::StatusCode::NOT_FOUND:code=MetadataErrorCode::NotFound;break;
        case grpc::StatusCode::DATA_LOSS:code=MetadataErrorCode::IO;break;
        case grpc::StatusCode::UNIMPLEMENTED:code=MetadataErrorCode::Unsupported;break;
        case grpc::StatusCode::PERMISSION_DENIED:code=MetadataErrorCode::PermissionDenied;break;
        default:break;
        }
        throw MetadataError(code,e.what());
    }
}
wire::MetadataName name_request(const std::string &name) {wire::MetadataName q;q.set_name(name);return q;}
wire::MetadataNamespaceRequest namespace_request(const std::string &catalog,const std::string &ns) {wire::MetadataNamespaceRequest q;q.set_catalog(catalog);q.set_ns(ns);return q;}
void manage(const Endpoint &endpoint,const std::string &action,const std::string &op,const std::string &catalog,
    const std::string &ns={},const MetadataProperties &props={}) {
    if(action=="catalog-create" || action=="catalog-drop") {
        wire::MetadataCatalogOperation q;q.set_operation(op);q.set_catalog(catalog);
        auto method=action=="catalog-create"?&wire::Metadata::Stub::CreateCatalog:&wire::Metadata::Stub::DropCatalog;
        (void)exchange<wire::Empty>(endpoint,q,method);
    } else if(action=="catalog-rename") {
        wire::MetadataRenameRequest q;q.set_operation(op);q.set_catalog(catalog);q.set_replacement(ns);
        (void)exchange<wire::Empty>(endpoint,q,&wire::Metadata::Stub::RenameCatalog);
    } else if(action=="namespace-drop") {
        wire::MetadataNamespaceOperation q;q.set_operation(op);q.set_catalog(catalog);q.set_ns(ns);
        (void)exchange<wire::Empty>(endpoint,q,&wire::Metadata::Stub::DropNamespace);
    } else {
        wire::MetadataNamespaceProperties q;q.set_operation(op);q.set_catalog(catalog);q.set_ns(ns);
        for(const auto &item:props)(*q.mutable_properties())[item.first]=item.second;
        auto method=action=="namespace-create"?&wire::Metadata::Stub::CreateNamespace:&wire::Metadata::Stub::ReplaceNamespaceProperties;
        (void)exchange<wire::Empty>(endpoint,q,method);
    }
}
}

namespace {
wire::MetadataAddColumnRequest schema_request(const MetadataAddColumn &value) {
    wire::MetadataAddColumnRequest q;*q.mutable_table()=protobuf::to_wire(value.table);q.set_operation(value.operation);
    q.set_expected_table_id(value.table_id);q.set_expected_metadata(value.metadata);q.set_expected_schema_id(value.schema_id);
    q.set_column_name(value.name);*q.mutable_column_type()=protobuf::to_wire(value.type);return q;
}
}
std::string MetadataClient::lookup_write_receipt(const std::string &operation,const CancellationContext &cancelled) {
    wire::WriteReceiptRequest request;
    request.set_operation(operation);
    return exchange<wire::WriteReceiptResponse>(endpoint_, request,
        &wire::Metadata::Stub::LookupWriteReceipt, 5000,cancelled).SerializeAsString();
}
std::string MetadataClient::schema_control(const std::string &request) {
    wire::SchemaControlRequest q;if(request.size()>1024*1024 || !q.ParseFromString(request))throw std::invalid_argument("invalid Schema control request");
    return exchange<wire::SchemaControlResponse>(endpoint_,q,&wire::Metadata::Stub::SchemaControl).SerializeAsString();
}
MetadataRead MetadataClient::add_nullable_column(const MetadataAddColumn &value) {
    return protobuf::from_wire(exchange<wire::MetadataRead>(endpoint_,schema_request(value),&wire::Metadata::Stub::AddNullableColumn));
}
std::string MetadataClient::schema_change_status(const MetadataAddColumn &value) {
    return exchange<wire::Ack>(endpoint_,schema_request(value),&wire::Metadata::Stub::SchemaChangeStatus).state();
}
void MetadataClient::abort_schema_change(const MetadataAddColumn &value) {
    (void)exchange<wire::Ack>(endpoint_,schema_request(value),&wire::Metadata::Stub::AbortSchemaChange);
}
MetadataDropResult MetadataClient::drop_table(const MetadataTable &t,const std::string &op,
    const std::string &id,const std::string &metadata,const std::string &mode) {
    wire::MetadataDropRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_operation(op);
    q.set_expected_table_id(id);q.set_expected_metadata(metadata);q.set_mode(mode);
    auto r=exchange<wire::MetadataDropResult>(endpoint_,q,&wire::Metadata::Stub::DropTable);
    return {r.operation(),r.table_id(),r.metadata(),r.mode(),r.state(),r.error()};
}
MetadataDropResult MetadataClient::drop_table_status(const std::string &op) {
    wire::MetadataDropStatusRequest q;q.set_operation(op);
    auto r=exchange<wire::MetadataDropResult>(endpoint_,q,&wire::Metadata::Stub::DropTableStatus);
    return {r.operation(),r.table_id(),r.metadata(),r.mode(),r.state(),r.error()};
}
MetadataRewriteOperation MetadataClient::rewrite_operation(const MetadataTable &table,
    const std::string &operation, bool resume, int timeout_ms) {
    wire::MetadataRewriteOperationRequest request;
    *request.mutable_table() = protobuf::to_wire(table);
    request.set_operation(operation);
    const auto reply = exchange<wire::MetadataRewriteOperation>(endpoint_, request,
        resume ? &wire::Metadata::Stub::ResumeRewriteOperation : &wire::Metadata::Stub::GetRewriteOperation, timeout_ms);
    return {reply.state(),reply.conflict(),reply.receipt().table_id(),reply.receipt().metadata(),
        reply.receipt().rows(),reply.receipt().revision()};
}
std::string MetadataClient::abort_unsealed_rewrite(const MetadataWrite &write, int timeout_ms) {
    const auto request = protobuf::to_wire(write);
    return exchange<wire::Ack>(endpoint_,request,&wire::Metadata::Stub::AbortUnsealedRewrite,timeout_ms).state();
}
MetadataRewritePreview MetadataClient::preview_rewrite(const MetadataTable &table, std::optional<int64_t> partition, int timeout_ms,
    uint32_t minimum_files, uint64_t target_bytes) {
    wire::MetadataRewritePreviewRequest request;
    *request.mutable_table() = protobuf::to_wire(table);
    if (partition) request.set_partition(*partition);
    request.set_minimum_files(minimum_files);
    request.set_target_bytes(target_bytes);
    const auto reply = exchange<wire::MetadataRewritePreview>(endpoint_, request, &wire::Metadata::Stub::PreviewRewrite, timeout_ms);
    MetadataRewritePreview result{protobuf::from_wire(reply.base()), std::nullopt, {}};
    if (reply.has_partition()) result.partition = reply.partition();
    else if (partition == 0) result.partition = 0; // Older servers omit the default scalar.
    for (const auto &file : reply.files()) result.files.push_back({file.path(), file.bytes(), file.rows()});
    return result;
}
MetadataExpirationPreview MetadataClient::preview_expiration(const MetadataTable &table,int64_t older,int32_t retain) {
    wire::MetadataExpirationRequest q;*q.mutable_table()=protobuf::to_wire(table);q.set_older_than_ms(older);q.set_retain_last(retain);
    auto r=exchange<wire::MetadataExpirationPreview>(endpoint_,q,&wire::Metadata::Stub::PreviewExpiration);
    return {r.metadata(),{r.expired_snapshots().begin(),r.expired_snapshots().end()}};
}
MetadataMaintenance MetadataClient::expire_snapshots(const MetadataTable &table,const std::string &operation,
    const std::string &expected,int64_t older,int32_t retain,int32_t metadata) {
    wire::MetadataExpirationRequest q;*q.mutable_table()=protobuf::to_wire(table);q.set_operation(operation);
    q.set_expected_metadata(expected);q.set_older_than_ms(older);q.set_retain_last(retain);q.set_retain_metadata(metadata);
    auto r=exchange<wire::MetadataMaintenanceResult>(endpoint_,q,&wire::Metadata::Stub::ExpireSnapshots);
    return {r.state(),r.metadata(),r.error()};
}
MetadataMaintenance MetadataClient::maintenance_status(const MetadataTable &table,const std::string &operation) {
    wire::MetadataMaintenanceRequest q;*q.mutable_table()=protobuf::to_wire(table);q.set_operation(operation);
    auto r=exchange<wire::MetadataMaintenanceResult>(endpoint_,q,&wire::Metadata::Stub::MaintenanceStatus);
    return {r.state(),r.metadata(),r.error()};
}
namespace {
MetadataViewSnapshot view_snapshot(const wire::MetadataViewSnapshot &reply) {
    MetadataViewSnapshot result{{reply.view_id(), reply.metadata()}, reply.document(), {}};
    if (!reply.has_current()) return result;
    const auto &current = reply.current();
    auto &version = result.current.emplace();
    version.version_id = current.version_id();
    version.timestamp_ms = current.timestamp_ms();
    for (const auto &column : current.schema()) version.schema.push_back(protobuf::from_wire(column));
    for (const auto &[key, value] : current.properties()) version.properties.emplace(key, value);
    if (current.has_default_catalog()) version.default_catalog = current.default_catalog();
    version.default_namespace.assign(current.default_namespace().begin(), current.default_namespace().end());
    for (const auto &representation : current.representations())
        version.representations.push_back({representation.dialect(), representation.sql()});
    return result;
}
}
MetadataViewSnapshot MetadataClient::load_view(const MetadataTable &view) {
    const auto reply = exchange<wire::MetadataViewSnapshot>(endpoint_, protobuf::to_wire(view),
        &wire::Metadata::Stub::LoadView);
    return view_snapshot(reply);
}

MetadataViewSnapshot MetadataClient::load_current_view(const MetadataTable &view) {
    const auto reply = exchange<wire::MetadataViewSnapshot>(endpoint_, protobuf::to_wire(view),
        &wire::Metadata::Stub::LoadCurrentView);
    return view_snapshot(reply);
}

MetadataViewSnapshot MetadataClient::commit_view(const MetadataTable &view, const MetadataViewDefinition &definition,
        const std::optional<MetadataViewHead> &expected) {
    wire::MetadataViewCommit request;
    *request.mutable_view() = protobuf::to_wire(view);
    request.set_sql(definition.sql);
    request.set_dialect(definition.dialect);
    if (definition.default_catalog) request.set_default_catalog(*definition.default_catalog);
    for (const auto &part : definition.default_namespace) request.add_default_namespace(part);
    for (const auto &field : definition.schema) *request.add_schema() = protobuf::to_wire(field);
    for (const auto &[key, value] : definition.properties) (*request.mutable_properties())[key] = value;
    switch (definition.property_update) {
    case MetadataViewPropertyUpdate::Merge: break;
    case MetadataViewPropertyUpdate::Replace:
        request.set_property_update(wire::MetadataViewCommit::REPLACE);
        break;
    case MetadataViewPropertyUpdate::RefreshDefinition:
        request.set_property_update(wire::MetadataViewCommit::REFRESH_DEFINITION);
        break;
    }
    if (expected) {
        request.set_expected_view_id(expected->view_id);
        request.set_expected_metadata(expected->metadata);
    }
    const auto reply = exchange<wire::MetadataViewSnapshot>(endpoint_, request, &wire::Metadata::Stub::CommitViewDefinition);
    return view_snapshot(reply);
}

MetadataRead MetadataClient::create(const MetadataTable &t,const std::string &op,const Schema &schema) {
    wire::MetadataCreateRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_operation(op);for(const auto &f:schema)*q.add_schema()=protobuf::to_wire(f);
    auto r=exchange<wire::MetadataRead>(endpoint_,q,&wire::Metadata::Stub::CreateTable);return protobuf::from_wire(r);
}
MetadataRead MetadataClient::begin_read_transaction(const MetadataTable &t,const std::string &id,int64_t revision,const std::string &expected_id,
                                                    std::optional<MetadataIntegerEquality> equality, bool snapshot_only,
                                                    const CancellationContext &cancelled) {
    wire::MetadataBeginReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);q.set_revision(revision);
    if(!expected_id.empty())q.set_expected_table_id(expected_id);
    else {
        try {q.set_expected_table_id(describe_table(t,cancelled).table_id);}
        catch(const MetadataError &e) {if(e.code!=MetadataErrorCode::NotFound && e.code!=MetadataErrorCode::Unsupported)throw;q.set_expected_table_id("unresolved");}
    }
    if (equality) {
        q.mutable_integer_equality()->set_field_id(equality->field_id);
        q.mutable_integer_equality()->set_value(equality->value);
    }
    if (snapshot_only) q.set_snapshot_only(true);
    auto r=exchange<wire::MetadataRead>(endpoint_,q,&wire::Metadata::Stub::BeginReadTransaction,300000,cancelled);return protobuf::from_wire(r);
}
void MetadataClient::commit_read_transaction(const MetadataTable &t,const std::string &id,
                                             const CancellationContext &cancelled) {
    wire::MetadataReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);
    (void)exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::CommitReadTransaction,300000,cancelled);
}
void MetadataClient::abort_read_transaction(const MetadataTable &t,const std::string &id) {
    wire::MetadataReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);
    (void)exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::AbortReadTransaction);
}
void MetadataClient::cancel_read_acquisition(const MetadataTable &t,const std::string &id,
                                             const CancellationContext &cancelled) {
    wire::MetadataReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);
    (void)exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::CancelReadAcquisition,300000,cancelled);
}
namespace {
void require_compatible_write_file(const MetadataWrite &write, const MetadataFile &file) {
    if ((file.position_delete && !write.row_delta) || (write.row_delta && file.matched_rows))
        throw MetadataError(MetadataErrorCode::Validation, "file role does not match the Iceberg write intent");
}
}

void MetadataClient::record_write_attempt(const MetadataWrite &write, const MetadataFile &file,
                                          const std::string &worker, bool closed, const std::string &previous_worker,
                                          int timeout_ms, const CancellationContext &cancelled) {
    require_compatible_write_file(write, file);
    wire::MetadataWriteAttempt request;
    *request.mutable_write() = protobuf::to_wire(write);
    *request.mutable_file() = protobuf::to_wire(file);
    request.set_worker(worker);
    request.set_closed(closed);
    request.set_previous_worker(previous_worker);
    (void)exchange<wire::Empty>(endpoint_, request, &wire::Metadata::Stub::RecordWriteAttempt, timeout_ms, cancelled);
}
void MetadataClient::bind_attempt_upload_inode(const std::string &root, const std::string &worker,
                                               const std::string &path, uint64_t file_id) {
    wire::MetadataUploadInode request;
    request.set_root(root);
    request.set_worker(worker);
    request.set_path(path);
    request.set_file_id(file_id);
    (void)exchange<wire::Empty>(endpoint_,request,&wire::Metadata::Stub::BindAttemptUploadInode,3000);
}
void MetadataClient::register_attempt_uploads(const std::string &root,const std::string &worker,
                                              const std::vector<MetadataFile> &files) {
    wire::MetadataUploadIntent request;
    request.set_root(root);
    request.set_worker(worker);
    for (const auto &file : files) {
        if (file.position_delete)
            throw MetadataError(MetadataErrorCode::Validation, "upload intent does not carry a position delete role");
        *request.add_files() = protobuf::to_wire(file);
    }
    (void)exchange<wire::Empty>(endpoint_,request,&wire::Metadata::Stub::RegisterAttemptUploads,3000);
}
void MetadataClient::record_partition_attempt(const MetadataWrite &write, const MetadataFile &root,
    const std::string &worker, const std::string &previous_worker, const std::vector<MetadataFile> &files,
    int timeout_ms, const CancellationContext &cancelled) {
    require_compatible_write_file(write, root);
    for (const auto &file : files) require_compatible_write_file(write, file);
    wire::MetadataWriteAttempt request;
    *request.mutable_write()=protobuf::to_wire(write);
    *request.mutable_file()=protobuf::to_wire(root);
    request.set_worker(worker);
    request.set_previous_worker(previous_worker);
    request.set_partitioned(true);
    request.set_closed(!files.empty());
    for(const auto &file:files)*request.add_closed_files()=protobuf::to_wire(file);
    (void)exchange<wire::Empty>(endpoint_,request,&wire::Metadata::Stub::RecordWriteAttempt,timeout_ms,cancelled);
}
void MetadataClient::seal(const MetadataWrite &w,const std::vector<MetadataFile> &files) {
    for (const auto &file : files) require_compatible_write_file(w, file);
    (void)encode_metadata_seal_selection(files);
    wire::MetadataSealRequest request;
    *request.mutable_write() = protobuf::to_wire(w);
    for (const auto &file : files) *request.add_files() = protobuf::to_wire(file);
    if (request.ByteSizeLong() > metadata_seal_request_limit)
        throw MetadataError(MetadataErrorCode::Validation, "SealWrite request too large (limit 8 MiB)");
    (void)exchange<wire::Empty>(endpoint_,request,&wire::Metadata::Stub::SealWrite);
}
MetadataCatalogDescription MetadataClient::describe_catalog_v2(const std::string &name, const CancellationContext &cancelled) {
    auto q=name_request(name);
    auto r=exchange<wire::MetadataCatalogDescription>(endpoint_,q,&wire::Metadata::Stub::DescribeCatalog,300000,cancelled);return protobuf::from_wire(r);
}
MetadataTableDescription MetadataClient::describe_layout(const MetadataTable &table,const std::string &metadata_uri) {
    wire::MetadataLayoutRequest request;*request.mutable_table()=protobuf::to_wire(table);request.set_metadata_uri(metadata_uri);
    return protobuf::from_wire(exchange<wire::MetadataTableDescription>(endpoint_,request,&wire::Metadata::Stub::DescribeLayout));
}
MetadataTableDescription MetadataClient::describe_table_v2(const MetadataTable &t,
    const CancellationContext &cancelled, int timeout_ms) {
    auto q=protobuf::to_wire(t);
    auto r=exchange<wire::MetadataTableDescription>(endpoint_,q,&wire::Metadata::Stub::DescribeTable,timeout_ms,cancelled);return protobuf::from_wire(r);
}
MetadataTableDescription MetadataClient::describe_table_version(const MetadataTable &table,const std::string &metadata_uri,
    const CancellationContext &cancelled) {
    wire::MetadataDescribeVersionRequest request;*request.mutable_table()=protobuf::to_wire(table);request.set_metadata_uri(metadata_uri);
    return protobuf::from_wire(exchange<wire::MetadataTableDescription>(endpoint_,request,&wire::Metadata::Stub::DescribeTableVersion,300000,cancelled));
}
bool MetadataClient::table_exists(const MetadataTable &t) {
    auto q=protobuf::to_wire(t);
    auto r=exchange<wire::BoolResponse>(endpoint_,q,&wire::Metadata::Stub::TableExists);return r.value();
}
MetadataNamespace MetadataClient::describe_namespace(const std::string &catalog,const std::string &ns) {
    auto q=namespace_request(catalog,ns);
    auto r=exchange<wire::MetadataNamespace>(endpoint_,q,&wire::Metadata::Stub::DescribeNamespace);return protobuf::from_wire(r);
}
void MetadataClient::attach_catalog(const std::string &name,const std::string &connector,const std::string &root,const std::string &op) {
    wire::MetadataAttachmentRequest q;q.set_operation(op);q.set_name(name);q.set_connector(connector);q.set_root(root);
    auto r=exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::AttachCatalog);
}
void MetadataClient::detach_catalog(const std::string &name,const std::string &op) {
    wire::MetadataDetachRequest q;q.set_operation(op);q.set_name(name);
    auto r=exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::DetachCatalog);
}
void MetadataClient::refresh_catalog(const std::string &name) {
    auto q=name_request(name);
    auto r=exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::RefreshCatalog);
}
void MetadataClient::begin(const MetadataWrite &w) {
    auto q=protobuf::to_wire(w);
    auto r=exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::BeginWrite);
}
MetadataRead MetadataClient::commit(const MetadataWrite &w) {
    auto q=protobuf::to_wire(w);
    auto r=exchange<wire::MetadataRead>(endpoint_,q,&wire::Metadata::Stub::CommitWrite);return protobuf::from_wire(r);
}
std::string MetadataClient::status(const MetadataWrite &w) {
    auto q=protobuf::to_wire(w);
    auto r=exchange<wire::Ack>(endpoint_,q,&wire::Metadata::Stub::WriteStatus);return r.state();
}
void MetadataClient::abort(const MetadataWrite &w, int timeout_ms) {
    const auto request = protobuf::to_wire(w);
    const auto reply = exchange<wire::Ack>(endpoint_,request,&wire::Metadata::Stub::AbortWrite,timeout_ms);
    if (reply.state() != "aborted")
        throw MetadataError(MetadataErrorCode::Unknown, "write abort was not confirmed");
}
void MetadataClient::reclaim(const MetadataWrite &w) {
    auto q=protobuf::to_wire(w);
    auto r=exchange<wire::Ack>(endpoint_,q,&wire::Metadata::Stub::ReclaimWrite);
}
std::vector<MetadataCatalog> MetadataClient::list_catalogs() {
    wire::Empty q;
    const auto r=exchange<wire::CatalogsResponse>(endpoint_,q,&wire::Metadata::Stub::ListCatalogs);
    if(r.catalogs_size()>100000)throw MetadataError(MetadataErrorCode::Validation,"metadata list too large");
    std::vector<MetadataCatalog> result;for(const auto &item:r.catalogs())result.push_back(protobuf::from_wire(item));return result;
}
std::vector<MetadataNamespace> MetadataClient::list_namespaces(const std::string &catalog) {
    auto q=name_request(catalog);
    const auto r=exchange<wire::NamespacesResponse>(endpoint_,q,&wire::Metadata::Stub::ListNamespaces);
    if(r.namespaces_size()>100000)throw MetadataError(MetadataErrorCode::Validation,"metadata list too large");
    std::vector<MetadataNamespace> result;for(const auto &item:r.namespaces())result.push_back(protobuf::from_wire(item));return result;
}
std::vector<MetadataTable> MetadataClient::list_tables(const std::string &catalog,const std::string &ns,int timeout_ms) {
    auto q=namespace_request(catalog,ns);
    const auto r=exchange<wire::TablesResponse>(endpoint_,q,&wire::Metadata::Stub::ListTables,timeout_ms);
    if(r.tables_size()>100000)throw MetadataError(MetadataErrorCode::Validation,"metadata list too large");
    std::vector<MetadataTable> result;for(const auto &item:r.tables())result.push_back(protobuf::from_wire(item));return result;
}
std::vector<MetadataDataRewriteCheck> MetadataClient::list_data_rewrite_checks(const std::string &catalog,
    const std::string &ns, const std::string &after, uint32_t limit, int timeout_ms) {
    wire::MetadataDataRewriteChecksRequest request;
    request.set_catalog(catalog);
    request.set_ns(ns);
    request.set_after(after);
    request.set_limit(limit);
    const auto reply = exchange<wire::MetadataDataRewriteChecks>(endpoint_,request,
        &wire::Metadata::Stub::ListDataRewriteChecks,timeout_ms);
    if (static_cast<uint32_t>(reply.checks_size()) > limit)
        throw MetadataError(MetadataErrorCode::Validation,"metadata rewrite check page too large");
    std::vector<MetadataDataRewriteCheck> checks;
    for (const auto &check : reply.checks())
        checks.push_back({protobuf::from_wire(check.table()),check.table_id(),check.metadata()});
    return checks;
}
uint64_t MetadataClient::count_data_rewrite_checks(const std::vector<MetadataTable> &scopes, int timeout_ms) {
    uint64_t total = 0;
    for (size_t first = 0; first < scopes.size(); first += 128) {
        wire::MetadataDataRewriteCountRequest request;
        for (size_t index = first; index < std::min(first + 128,scopes.size()); ++index)
            *request.add_scopes() = protobuf::to_wire(scopes[index]);
        total += exchange<wire::MetadataDataRewriteCount>(endpoint_,request,
            &wire::Metadata::Stub::CountDataRewriteChecks,timeout_ms).tables();
    }
    return total;
}
void MetadataClient::finish_data_rewrite_check(const MetadataDataRewriteCheck &check, int timeout_ms) {
    wire::MetadataDataRewriteCheck request;
    *request.mutable_table() = protobuf::to_wire(check.table);
    request.set_table_id(check.table_id);
    request.set_metadata(check.metadata);
    (void)exchange<wire::Empty>(endpoint_,request,&wire::Metadata::Stub::FinishDataRewriteCheck,timeout_ms);
}
MetadataCatalog MetadataClient::describe_catalog(const std::string &name){return describe_catalog_v2(name).catalog;}
MetadataTableInfo MetadataClient::describe_table(const MetadataTable &t,const CancellationContext &cancelled){return describe_table_v2(t,cancelled).table;}
void MetadataClient::create_catalog(const std::string &name,const std::string &op){manage(endpoint_,"catalog-create",op,name);}
void MetadataClient::rename_catalog(const std::string &name,const std::string &replacement,const std::string &op){manage(endpoint_,"catalog-rename",op,name,replacement);}
void MetadataClient::drop_catalog(const std::string &name,const std::string &op){manage(endpoint_,"catalog-drop",op,name);}
void MetadataClient::create_namespace(const std::string &name,const std::string &ns,const std::string &op,const MetadataProperties &props){manage(endpoint_,"namespace-create",op,name,ns,props);}
void MetadataClient::replace_namespace_properties(const std::string &name,const std::string &ns,const std::string &op,const MetadataProperties &props){manage(endpoint_,"namespace-replace",op,name,ns,props);}
void MetadataClient::drop_namespace(const std::string &name,const std::string &ns,const std::string &op){manage(endpoint_,"namespace-drop",op,name,ns);}
} // namespace lemo
