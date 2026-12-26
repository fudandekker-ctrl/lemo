#pragma once
// Private shared MetadataClient logic; Rpc substitutes only the existing transport.
#include "lemo/catalog/metadata_client.hpp"
#include "metadata_wire.hpp"
#include "lemo/transport/grpc.hpp"
#include <transport.grpc.pb.h>
#include <algorithm>
namespace lemo::metadata_client_detail {

template<class Response,class Rpc,class Request,class Method>
Response exchange(Rpc &rpc,const Endpoint &endpoint,const Request &request,Method method,
                  int timeout_ms = 300000, const CancellationContext &cancelled = {}) {
    try {return rpc.template invoke<Response>(endpoint,timeout_ms,request,method,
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
inline wire::MetadataName name_request(const std::string &name) {wire::MetadataName q;q.set_name(name);return q;}
inline wire::MetadataNamespaceRequest namespace_request(const std::string &catalog,const std::string &ns) {wire::MetadataNamespaceRequest q;q.set_catalog(catalog);q.set_ns(ns);return q;}
template<class Rpc>
void manage(Rpc &rpc,const Endpoint &endpoint,const std::string &action,const std::string &op,const std::string &catalog,
    const std::string &ns={},const MetadataProperties &props={}) {
    if(action=="catalog-create" || action=="catalog-drop") {
        wire::MetadataCatalogOperation q;q.set_operation(op);q.set_catalog(catalog);
        auto method=action=="catalog-create"?&wire::Metadata::Stub::CreateCatalog:&wire::Metadata::Stub::DropCatalog;
        (void)exchange<wire::Empty>(rpc,endpoint,q,method);
    } else if(action=="catalog-rename") {
        wire::MetadataRenameRequest q;q.set_operation(op);q.set_catalog(catalog);q.set_replacement(ns);
        (void)exchange<wire::Empty>(rpc,endpoint,q,&wire::Metadata::Stub::RenameCatalog);
    } else if(action=="namespace-drop") {
        wire::MetadataNamespaceOperation q;q.set_operation(op);q.set_catalog(catalog);q.set_ns(ns);
        (void)exchange<wire::Empty>(rpc,endpoint,q,&wire::Metadata::Stub::DropNamespace);
    } else {
        wire::MetadataNamespaceProperties q;q.set_operation(op);q.set_catalog(catalog);q.set_ns(ns);
        for(const auto &item:props)(*q.mutable_properties())[item.first]=item.second;
        auto method=action=="namespace-create"?&wire::Metadata::Stub::CreateNamespace:&wire::Metadata::Stub::ReplaceNamespaceProperties;
        (void)exchange<wire::Empty>(rpc,endpoint,q,method);
    }
}

inline wire::MetadataAddColumnRequest schema_request(const MetadataAddColumn &value) {
    wire::MetadataAddColumnRequest q;*q.mutable_table()=protobuf::to_wire(value.table);q.set_operation(value.operation);
    q.set_expected_table_id(value.table_id);q.set_expected_metadata(value.metadata);q.set_expected_schema_id(value.schema_id);
    q.set_column_name(value.name);*q.mutable_column_type()=protobuf::to_wire(value.type);return q;
}

inline MetadataViewSnapshot view_snapshot(const wire::MetadataViewSnapshot &reply) {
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

inline void require_compatible_write_file(const MetadataWrite &write, const MetadataFile &file) {
    if ((file.position_delete && !write.row_delta) || (write.row_delta && file.matched_rows))
        throw MetadataError(MetadataErrorCode::Validation, "file role does not match the Iceberg write intent");
}

struct NativeRpc {
    template<class Response, class Request, class Method>
    Response invoke(const Endpoint &endpoint, int timeout, const Request &request, Method method,
                    transport_detail::RpcClass kind, const CancellationContext &cancelled) {
        return invoke_rpc<Response, wire::Metadata::Stub>(endpoint, timeout, request, method, kind, cancelled);
    }
};
template<class Rpc>
class Operations {
  public:
    MetadataViewSnapshot load_view(const MetadataTable &);
    MetadataViewSnapshot load_current_view(const MetadataTable &);
    MetadataViewSnapshot commit_view(const MetadataTable &, const MetadataViewDefinition &,
        const std::optional<MetadataViewHead> &expected = {});
    std::string lookup_write_receipt(const std::string &operation, const CancellationContext & = {});
    std::string schema_control(const std::string &request);
    MetadataRead add_nullable_column(const MetadataAddColumn &);
    std::string schema_change_status(const MetadataAddColumn &);
    void abort_schema_change(const MetadataAddColumn &);
    MetadataDropResult drop_table(const MetadataTable &, const std::string &operation,
        const std::string &expected_table_id, const std::string &expected_metadata, const std::string &mode);
    MetadataDropResult drop_table_status(const std::string &operation);
    MetadataRewriteOperation rewrite_operation(const MetadataTable &, const std::string &operation, bool resume = false,
        int timeout_ms = 300000);
    std::string abort_unsealed_rewrite(const MetadataWrite &, int timeout_ms);
    MetadataRewritePreview preview_rewrite(const MetadataTable &, std::optional<int64_t> partition, int timeout_ms = 300000,
        uint32_t minimum_files = 0, uint64_t target_bytes = 0);
    std::vector<MetadataDataRewriteCheck> list_data_rewrite_checks(const std::string &catalog,
        const std::string &ns, const std::string &after, uint32_t limit, int timeout_ms = 5000);
    uint64_t count_data_rewrite_checks(const std::vector<MetadataTable> &, int timeout_ms = 5000);
    void finish_data_rewrite_check(const MetadataDataRewriteCheck &, int timeout_ms = 5000);
    MetadataExpirationPreview preview_expiration(const MetadataTable &, int64_t older_than_ms, int32_t retain_last);
    MetadataMaintenance expire_snapshots(const MetadataTable &, const std::string &operation,
        const std::string &expected_metadata, int64_t older_than_ms, int32_t retain_last, int32_t retain_metadata = 2);
    MetadataMaintenance maintenance_status(const MetadataTable &, const std::string &operation);
    Operations(Endpoint endpoint, Rpc &rpc) : endpoint_(std::move(endpoint)), rpc_(rpc) {}
    MetadataCatalogDescription describe_catalog_v2(const std::string &, const CancellationContext & = {});
    MetadataTableDescription describe_table_v2(const MetadataTable &, const CancellationContext & = {},
        int timeout_ms = 300000);
    MetadataTableDescription describe_table_version(const MetadataTable &, const std::string &metadata_uri,
        const CancellationContext & = {});
    MetadataTableDescription describe_layout(const MetadataTable &,const std::string &metadata_uri);
    void attach_catalog(const std::string &name, const std::string &connector,
                        const std::string &warehouse, const std::string &operation);
    void detach_catalog(const std::string &name, const std::string &operation);
    void refresh_catalog(const std::string &name);
    std::vector<MetadataCatalog> list_catalogs();
    MetadataCatalog describe_catalog(const std::string &name);
    void create_catalog(const std::string &name, const std::string &operation);
    void rename_catalog(const std::string &name, const std::string &replacement, const std::string &operation);
    void drop_catalog(const std::string &name, const std::string &operation);
    std::vector<MetadataNamespace> list_namespaces(const std::string &catalog);
    MetadataNamespace describe_namespace(const std::string &catalog, const std::string &ns);
    void create_namespace(const std::string &catalog, const std::string &ns, const std::string &operation,
                          const MetadataProperties &properties = {});
    void replace_namespace_properties(const std::string &catalog, const std::string &ns,
                                      const std::string &operation, const MetadataProperties &properties);
    void drop_namespace(const std::string &catalog, const std::string &ns, const std::string &operation);
    std::vector<MetadataTable> list_tables(const std::string &catalog, const std::string &ns, int timeout_ms = 300000);
    MetadataTableInfo describe_table(const MetadataTable &, const CancellationContext & = {});
    bool table_exists(const MetadataTable &);
    MetadataRead create(const MetadataTable &, const std::string &operation, const LogicalSchema &);
    MetadataRead begin_read_transaction(const MetadataTable &, const std::string &transaction_id, int64_t revision = 0, const std::string &expected_table_id = {},
                                         std::optional<MetadataIntegerEquality> equality = {}, bool snapshot_only = false,
                                         const CancellationContext & = {});
    void commit_read_transaction(const MetadataTable &, const std::string &transaction_id,
                                 const CancellationContext & = {});
    void abort_read_transaction(const MetadataTable &, const std::string &transaction_id);
    void cancel_read_acquisition(const MetadataTable &, const std::string &transaction_id,
                                 const CancellationContext & = {});
    void begin(const MetadataWrite &);
    void record_write_attempt(const MetadataWrite &, const MetadataFile &, const std::string &worker, bool closed,
                              const std::string &previous_worker, int timeout_ms,
                              const CancellationContext &);
    void bind_attempt_upload_inode(const std::string &root, const std::string &worker,
                                   const std::string &path, uint64_t file_id);
    void register_attempt_uploads(const std::string &root,const std::string &worker,const std::vector<MetadataFile> &);
    void record_partition_attempt(const MetadataWrite &, const MetadataFile &root, const std::string &worker,
                                  const std::string &previous_worker, const std::vector<MetadataFile> &,
                                  int timeout_ms,const CancellationContext &);
    void seal(const MetadataWrite &, const std::vector<MetadataFile> &);
    // Write confirmation describes the committed version; files stay empty.
    // Only begin_read_transaction plans a fixed data-file set.
    MetadataRead commit(const MetadataWrite &);
    std::string status(const MetadataWrite &);
    void abort(const MetadataWrite &, int timeout_ms = 300000);
    void reclaim(const MetadataWrite &);

  private:
    Endpoint endpoint_;
    Rpc &rpc_;
};
template<class Rpc>
std::string Operations<Rpc>::lookup_write_receipt(const std::string &operation,const CancellationContext &cancelled) {
    wire::WriteReceiptRequest request;
    request.set_operation(operation);
    return exchange<wire::WriteReceiptResponse>(rpc_,endpoint_, request,
        &wire::Metadata::Stub::LookupWriteReceipt, 5000,cancelled).SerializeAsString();
}
template<class Rpc>
std::string Operations<Rpc>::schema_control(const std::string &request) {
    wire::SchemaControlRequest q;if(request.size()>1024*1024 || !q.ParseFromString(request))throw std::invalid_argument("invalid Schema control request");
    return exchange<wire::SchemaControlResponse>(rpc_,endpoint_,q,&wire::Metadata::Stub::SchemaControl).SerializeAsString();
}
template<class Rpc>
MetadataRead Operations<Rpc>::add_nullable_column(const MetadataAddColumn &value) {
    return protobuf::from_wire(exchange<wire::MetadataRead>(rpc_,endpoint_,schema_request(value),&wire::Metadata::Stub::AddNullableColumn));
}
template<class Rpc>
std::string Operations<Rpc>::schema_change_status(const MetadataAddColumn &value) {
    return exchange<wire::Ack>(rpc_,endpoint_,schema_request(value),&wire::Metadata::Stub::SchemaChangeStatus).state();
}
template<class Rpc>
void Operations<Rpc>::abort_schema_change(const MetadataAddColumn &value) {
    (void)exchange<wire::Ack>(rpc_,endpoint_,schema_request(value),&wire::Metadata::Stub::AbortSchemaChange);
}
template<class Rpc>
MetadataDropResult Operations<Rpc>::drop_table(const MetadataTable &t,const std::string &op,
    const std::string &id,const std::string &metadata,const std::string &mode) {
    wire::MetadataDropRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_operation(op);
    q.set_expected_table_id(id);q.set_expected_metadata(metadata);q.set_mode(mode);
    auto r=exchange<wire::MetadataDropResult>(rpc_,endpoint_,q,&wire::Metadata::Stub::DropTable);
    return {r.operation(),r.table_id(),r.metadata(),r.mode(),r.state(),r.error()};
}
template<class Rpc>
MetadataDropResult Operations<Rpc>::drop_table_status(const std::string &op) {
    wire::MetadataDropStatusRequest q;q.set_operation(op);
    auto r=exchange<wire::MetadataDropResult>(rpc_,endpoint_,q,&wire::Metadata::Stub::DropTableStatus);
    return {r.operation(),r.table_id(),r.metadata(),r.mode(),r.state(),r.error()};
}
template<class Rpc>
MetadataRewriteOperation Operations<Rpc>::rewrite_operation(const MetadataTable &table,
    const std::string &operation, bool resume, int timeout_ms) {
    wire::MetadataRewriteOperationRequest request;
    *request.mutable_table() = protobuf::to_wire(table);
    request.set_operation(operation);
    const auto reply = exchange<wire::MetadataRewriteOperation>(rpc_,endpoint_, request,
        resume ? &wire::Metadata::Stub::ResumeRewriteOperation : &wire::Metadata::Stub::GetRewriteOperation, timeout_ms);
    return {reply.state(),reply.conflict(),reply.receipt().table_id(),reply.receipt().metadata(),
        reply.receipt().rows(),reply.receipt().revision()};
}
template<class Rpc>
std::string Operations<Rpc>::abort_unsealed_rewrite(const MetadataWrite &write, int timeout_ms) {
    const auto request = protobuf::to_wire(write);
    return exchange<wire::Ack>(rpc_,endpoint_,request,&wire::Metadata::Stub::AbortUnsealedRewrite,timeout_ms).state();
}
template<class Rpc>
MetadataRewritePreview Operations<Rpc>::preview_rewrite(const MetadataTable &table, std::optional<int64_t> partition, int timeout_ms,
    uint32_t minimum_files, uint64_t target_bytes) {
    wire::MetadataRewritePreviewRequest request;
    *request.mutable_table() = protobuf::to_wire(table);
    if (partition) request.set_partition(*partition);
    request.set_minimum_files(minimum_files);
    request.set_target_bytes(target_bytes);
    const auto reply = exchange<wire::MetadataRewritePreview>(rpc_,endpoint_, request, &wire::Metadata::Stub::PreviewRewrite, timeout_ms);
    MetadataRewritePreview result{protobuf::from_wire(reply.base()), std::nullopt, {}};
    if (reply.has_partition()) result.partition = reply.partition();
    else if (partition == 0) result.partition = 0; // Older servers omit the default scalar.
    for (const auto &file : reply.files()) result.files.push_back({file.path(), file.bytes(), file.rows()});
    return result;
}
template<class Rpc>
MetadataExpirationPreview Operations<Rpc>::preview_expiration(const MetadataTable &table,int64_t older,int32_t retain) {
    wire::MetadataExpirationRequest q;*q.mutable_table()=protobuf::to_wire(table);q.set_older_than_ms(older);q.set_retain_last(retain);
    auto r=exchange<wire::MetadataExpirationPreview>(rpc_,endpoint_,q,&wire::Metadata::Stub::PreviewExpiration);
    return {r.metadata(),{r.expired_snapshots().begin(),r.expired_snapshots().end()}};
}
template<class Rpc>
MetadataMaintenance Operations<Rpc>::expire_snapshots(const MetadataTable &table,const std::string &operation,
    const std::string &expected,int64_t older,int32_t retain,int32_t metadata) {
    wire::MetadataExpirationRequest q;*q.mutable_table()=protobuf::to_wire(table);q.set_operation(operation);
    q.set_expected_metadata(expected);q.set_older_than_ms(older);q.set_retain_last(retain);q.set_retain_metadata(metadata);
    auto r=exchange<wire::MetadataMaintenanceResult>(rpc_,endpoint_,q,&wire::Metadata::Stub::ExpireSnapshots);
    return {r.state(),r.metadata(),r.error()};
}
template<class Rpc>
MetadataMaintenance Operations<Rpc>::maintenance_status(const MetadataTable &table,const std::string &operation) {
    wire::MetadataMaintenanceRequest q;*q.mutable_table()=protobuf::to_wire(table);q.set_operation(operation);
    auto r=exchange<wire::MetadataMaintenanceResult>(rpc_,endpoint_,q,&wire::Metadata::Stub::MaintenanceStatus);
    return {r.state(),r.metadata(),r.error()};
}
template<class Rpc>
MetadataViewSnapshot Operations<Rpc>::load_view(const MetadataTable &view) {
    const auto reply = exchange<wire::MetadataViewSnapshot>(rpc_,endpoint_, protobuf::to_wire(view),
        &wire::Metadata::Stub::LoadView);
    return view_snapshot(reply);
}
template<class Rpc>
MetadataViewSnapshot Operations<Rpc>::load_current_view(const MetadataTable &view) {
    const auto reply = exchange<wire::MetadataViewSnapshot>(rpc_,endpoint_, protobuf::to_wire(view),
        &wire::Metadata::Stub::LoadCurrentView);
    return view_snapshot(reply);
}
template<class Rpc>
MetadataViewSnapshot Operations<Rpc>::commit_view(const MetadataTable &view, const MetadataViewDefinition &definition,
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
    const auto reply = exchange<wire::MetadataViewSnapshot>(rpc_,endpoint_, request, &wire::Metadata::Stub::CommitViewDefinition);
    return view_snapshot(reply);
}
template<class Rpc>
MetadataRead Operations<Rpc>::create(const MetadataTable &t,const std::string &op,const LogicalSchema &schema) {
    wire::MetadataCreateRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_operation(op);for(const auto &f:schema)*q.add_schema()=protobuf::to_wire(f);
    auto r=exchange<wire::MetadataRead>(rpc_,endpoint_,q,&wire::Metadata::Stub::CreateTable);return protobuf::from_wire(r);
}
template<class Rpc>
MetadataRead Operations<Rpc>::begin_read_transaction(const MetadataTable &t,const std::string &id,int64_t revision,const std::string &expected_id,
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
    auto r=exchange<wire::MetadataRead>(rpc_,endpoint_,q,&wire::Metadata::Stub::BeginReadTransaction,300000,cancelled);
    return protobuf::read_acquisition(r);
}
template<class Rpc>
void Operations<Rpc>::commit_read_transaction(const MetadataTable &t,const std::string &id,
                                             const CancellationContext &cancelled) {
    wire::MetadataReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);
    (void)exchange<wire::Empty>(rpc_,endpoint_,q,&wire::Metadata::Stub::CommitReadTransaction,300000,cancelled);
}
template<class Rpc>
void Operations<Rpc>::abort_read_transaction(const MetadataTable &t,const std::string &id) {
    wire::MetadataReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);
    (void)exchange<wire::Empty>(rpc_,endpoint_,q,&wire::Metadata::Stub::AbortReadTransaction);
}
template<class Rpc>
void Operations<Rpc>::cancel_read_acquisition(const MetadataTable &t,const std::string &id,
                                             const CancellationContext &cancelled) {
    wire::MetadataReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);
    (void)exchange<wire::Empty>(rpc_,endpoint_,q,&wire::Metadata::Stub::CancelReadAcquisition,300000,cancelled);
}
template<class Rpc>
void Operations<Rpc>::record_write_attempt(const MetadataWrite &write, const MetadataFile &file,
                                          const std::string &worker, bool closed, const std::string &previous_worker,
                                          int timeout_ms, const CancellationContext &cancelled) {
    require_compatible_write_file(write, file);
    wire::MetadataWriteAttempt request;
    *request.mutable_write() = protobuf::to_wire(write);
    *request.mutable_file() = protobuf::to_wire(file);
    request.set_worker(worker);
    request.set_closed(closed);
    request.set_previous_worker(previous_worker);
    (void)exchange<wire::Empty>(rpc_,endpoint_, request, &wire::Metadata::Stub::RecordWriteAttempt, timeout_ms, cancelled);
}
template<class Rpc>
void Operations<Rpc>::bind_attempt_upload_inode(const std::string &root, const std::string &worker,
                                               const std::string &path, uint64_t file_id) {
    wire::MetadataUploadInode request;
    request.set_root(root);
    request.set_worker(worker);
    request.set_path(path);
    request.set_file_id(file_id);
    (void)exchange<wire::Empty>(rpc_,endpoint_,request,&wire::Metadata::Stub::BindAttemptUploadInode,
                                write_registration_timeout_ms(root, 3000));
}
template<class Rpc>
void Operations<Rpc>::register_attempt_uploads(const std::string &root,const std::string &worker,
                                              const std::vector<MetadataFile> &files) {
    wire::MetadataUploadIntent request;
    request.set_root(root);
    request.set_worker(worker);
    for (const auto &file : files) {
        if (file.position_delete)
            throw MetadataError(MetadataErrorCode::Validation, "upload intent does not carry a position delete role");
        *request.add_files() = protobuf::to_wire(file);
    }
    (void)exchange<wire::Empty>(rpc_,endpoint_,request,&wire::Metadata::Stub::RegisterAttemptUploads,
                                write_registration_timeout_ms(root, 3000));
}
template<class Rpc>
void Operations<Rpc>::record_partition_attempt(const MetadataWrite &write, const MetadataFile &root,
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
    (void)exchange<wire::Empty>(rpc_,endpoint_,request,&wire::Metadata::Stub::RecordWriteAttempt,timeout_ms,cancelled);
}
template<class Rpc>
void Operations<Rpc>::seal(const MetadataWrite &w,const std::vector<MetadataFile> &files) {
    for (const auto &file : files) require_compatible_write_file(w, file);
    (void)encode_metadata_seal_selection(files);
    wire::MetadataSealRequest request;
    *request.mutable_write() = protobuf::to_wire(w);
    for (const auto &file : files) *request.add_files() = protobuf::to_wire(file);
    if (request.ByteSizeLong() > metadata_seal_request_limit)
        throw MetadataError(MetadataErrorCode::Validation, "SealWrite request too large (limit 8 MiB)");
    (void)exchange<wire::Empty>(rpc_,endpoint_,request,&wire::Metadata::Stub::SealWrite);
}
template<class Rpc>
MetadataCatalogDescription Operations<Rpc>::describe_catalog_v2(const std::string &name, const CancellationContext &cancelled) {
    auto q=name_request(name);
    auto r=exchange<wire::MetadataCatalogDescription>(rpc_,endpoint_,q,&wire::Metadata::Stub::DescribeCatalog,300000,cancelled);return protobuf::from_wire(r);
}
template<class Rpc>
MetadataTableDescription Operations<Rpc>::describe_layout(const MetadataTable &table,const std::string &metadata_uri) {
    wire::MetadataLayoutRequest request;*request.mutable_table()=protobuf::to_wire(table);request.set_metadata_uri(metadata_uri);
    return protobuf::from_wire(exchange<wire::MetadataTableDescription>(rpc_,endpoint_,request,&wire::Metadata::Stub::DescribeLayout));
}
template<class Rpc>
MetadataTableDescription Operations<Rpc>::describe_table_v2(const MetadataTable &t,
    const CancellationContext &cancelled, int timeout_ms) {
    auto q=protobuf::to_wire(t);
    auto r=exchange<wire::MetadataTableDescription>(rpc_,endpoint_,q,&wire::Metadata::Stub::DescribeTable,timeout_ms,cancelled);return protobuf::from_wire(r);
}
template<class Rpc>
MetadataTableDescription Operations<Rpc>::describe_table_version(const MetadataTable &table,const std::string &metadata_uri,
    const CancellationContext &cancelled) {
    wire::MetadataDescribeVersionRequest request;*request.mutable_table()=protobuf::to_wire(table);request.set_metadata_uri(metadata_uri);
    return protobuf::from_wire(exchange<wire::MetadataTableDescription>(rpc_,endpoint_,request,&wire::Metadata::Stub::DescribeTableVersion,300000,cancelled));
}
template<class Rpc>
bool Operations<Rpc>::table_exists(const MetadataTable &t) {
    auto q=protobuf::to_wire(t);
    auto r=exchange<wire::BoolResponse>(rpc_,endpoint_,q,&wire::Metadata::Stub::TableExists);return r.value();
}
template<class Rpc>
MetadataNamespace Operations<Rpc>::describe_namespace(const std::string &catalog,const std::string &ns) {
    auto q=namespace_request(catalog,ns);
    auto r=exchange<wire::MetadataNamespace>(rpc_,endpoint_,q,&wire::Metadata::Stub::DescribeNamespace);return protobuf::from_wire(r);
}
template<class Rpc>
void Operations<Rpc>::attach_catalog(const std::string &name,const std::string &connector,const std::string &root,const std::string &op) {
    wire::MetadataAttachmentRequest q;q.set_operation(op);q.set_name(name);q.set_connector(connector);q.set_root(root);
    auto r=exchange<wire::Empty>(rpc_,endpoint_,q,&wire::Metadata::Stub::AttachCatalog);
}
template<class Rpc>
void Operations<Rpc>::detach_catalog(const std::string &name,const std::string &op) {
    wire::MetadataDetachRequest q;q.set_operation(op);q.set_name(name);
    auto r=exchange<wire::Empty>(rpc_,endpoint_,q,&wire::Metadata::Stub::DetachCatalog);
}
template<class Rpc>
void Operations<Rpc>::refresh_catalog(const std::string &name) {
    auto q=name_request(name);
    auto r=exchange<wire::Empty>(rpc_,endpoint_,q,&wire::Metadata::Stub::RefreshCatalog);
}
template<class Rpc>
void Operations<Rpc>::begin(const MetadataWrite &w) {
    auto q=protobuf::to_wire(w);
    auto r=exchange<wire::Empty>(rpc_,endpoint_,q,&wire::Metadata::Stub::BeginWrite);
}
template<class Rpc>
MetadataRead Operations<Rpc>::commit(const MetadataWrite &w) {
    auto q=protobuf::to_wire(w);
    auto r=exchange<wire::MetadataRead>(rpc_,endpoint_,q,&wire::Metadata::Stub::CommitWrite);return protobuf::from_wire(r);
}
template<class Rpc>
std::string Operations<Rpc>::status(const MetadataWrite &w) {
    auto q=protobuf::to_wire(w);
    auto r=exchange<wire::Ack>(rpc_,endpoint_,q,&wire::Metadata::Stub::WriteStatus);return r.state();
}
template<class Rpc>
void Operations<Rpc>::abort(const MetadataWrite &w, int timeout_ms) {
    const auto request = protobuf::to_wire(w);
    const auto reply = exchange<wire::Ack>(rpc_,endpoint_,request,&wire::Metadata::Stub::AbortWrite,timeout_ms);
    if (reply.state() != "aborted")
        throw MetadataError(MetadataErrorCode::Unknown, "write abort was not confirmed");
}
template<class Rpc>
void Operations<Rpc>::reclaim(const MetadataWrite &w) {
    auto q=protobuf::to_wire(w);
    auto r=exchange<wire::Ack>(rpc_,endpoint_,q,&wire::Metadata::Stub::ReclaimWrite);
}
template<class Rpc>
std::vector<MetadataCatalog> Operations<Rpc>::list_catalogs() {
    wire::Empty q;
    const auto r=exchange<wire::CatalogsResponse>(rpc_,endpoint_,q,&wire::Metadata::Stub::ListCatalogs);
    if(r.catalogs_size()>100000)throw MetadataError(MetadataErrorCode::Validation,"metadata list too large");
    std::vector<MetadataCatalog> result;for(const auto &item:r.catalogs())result.push_back(protobuf::from_wire(item));return result;
}
template<class Rpc>
std::vector<MetadataNamespace> Operations<Rpc>::list_namespaces(const std::string &catalog) {
    auto q=name_request(catalog);
    const auto r=exchange<wire::NamespacesResponse>(rpc_,endpoint_,q,&wire::Metadata::Stub::ListNamespaces);
    if(r.namespaces_size()>100000)throw MetadataError(MetadataErrorCode::Validation,"metadata list too large");
    std::vector<MetadataNamespace> result;for(const auto &item:r.namespaces())result.push_back(protobuf::from_wire(item));return result;
}
template<class Rpc>
std::vector<MetadataTable> Operations<Rpc>::list_tables(const std::string &catalog,const std::string &ns,int timeout_ms) {
    auto q=namespace_request(catalog,ns);
    const auto r=exchange<wire::TablesResponse>(rpc_,endpoint_,q,&wire::Metadata::Stub::ListTables,timeout_ms);
    if(r.tables_size()>100000)throw MetadataError(MetadataErrorCode::Validation,"metadata list too large");
    std::vector<MetadataTable> result;for(const auto &item:r.tables())result.push_back(protobuf::from_wire(item));return result;
}
template<class Rpc>
std::vector<MetadataDataRewriteCheck> Operations<Rpc>::list_data_rewrite_checks(const std::string &catalog,
    const std::string &ns, const std::string &after, uint32_t limit, int timeout_ms) {
    wire::MetadataDataRewriteChecksRequest request;
    request.set_catalog(catalog);
    request.set_ns(ns);
    request.set_after(after);
    request.set_limit(limit);
    const auto reply = exchange<wire::MetadataDataRewriteChecks>(rpc_,endpoint_,request,
        &wire::Metadata::Stub::ListDataRewriteChecks,timeout_ms);
    if (static_cast<uint32_t>(reply.checks_size()) > limit)
        throw MetadataError(MetadataErrorCode::Validation,"metadata rewrite check page too large");
    std::vector<MetadataDataRewriteCheck> checks;
    for (const auto &check : reply.checks())
        checks.push_back({protobuf::from_wire(check.table()),check.table_id(),check.metadata()});
    return checks;
}
template<class Rpc>
uint64_t Operations<Rpc>::count_data_rewrite_checks(const std::vector<MetadataTable> &scopes, int timeout_ms) {
    uint64_t total = 0;
    for (size_t first = 0; first < scopes.size(); first += 128) {
        wire::MetadataDataRewriteCountRequest request;
        for (size_t index = first; index < std::min(first + 128,scopes.size()); ++index)
            *request.add_scopes() = protobuf::to_wire(scopes[index]);
        total += exchange<wire::MetadataDataRewriteCount>(rpc_,endpoint_,request,
            &wire::Metadata::Stub::CountDataRewriteChecks,timeout_ms).tables();
    }
    return total;
}
template<class Rpc>
void Operations<Rpc>::finish_data_rewrite_check(const MetadataDataRewriteCheck &check, int timeout_ms) {
    wire::MetadataDataRewriteCheck request;
    *request.mutable_table() = protobuf::to_wire(check.table);
    request.set_table_id(check.table_id);
    request.set_metadata(check.metadata);
    (void)exchange<wire::Empty>(rpc_,endpoint_,request,&wire::Metadata::Stub::FinishDataRewriteCheck,timeout_ms);
}
template<class Rpc>
MetadataCatalog Operations<Rpc>::describe_catalog(const std::string &name) {return describe_catalog_v2(name).catalog;}
template<class Rpc>
MetadataTableInfo Operations<Rpc>::describe_table(const MetadataTable &t,const CancellationContext &cancelled) {return describe_table_v2(t,cancelled).table;}
template<class Rpc>
void Operations<Rpc>::create_catalog(const std::string &name,const std::string &op) {manage(rpc_,endpoint_,"catalog-create",op,name);}
template<class Rpc>
void Operations<Rpc>::rename_catalog(const std::string &name,const std::string &replacement,const std::string &op) {manage(rpc_,endpoint_,"catalog-rename",op,name,replacement);}
template<class Rpc>
void Operations<Rpc>::drop_catalog(const std::string &name,const std::string &op) {manage(rpc_,endpoint_,"catalog-drop",op,name);}
template<class Rpc>
void Operations<Rpc>::create_namespace(const std::string &name,const std::string &ns,const std::string &op,const MetadataProperties &props) {manage(rpc_,endpoint_,"namespace-create",op,name,ns,props);}
template<class Rpc>
void Operations<Rpc>::replace_namespace_properties(const std::string &name,const std::string &ns,const std::string &op,const MetadataProperties &props) {manage(rpc_,endpoint_,"namespace-replace",op,name,ns,props);}
template<class Rpc>
void Operations<Rpc>::drop_namespace(const std::string &name,const std::string &ns,const std::string &op) {manage(rpc_,endpoint_,"namespace-drop",op,name,ns);}
} // namespace lemo::metadata_client_detail
