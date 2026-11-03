#include "cspark/catalog/metadata_client.hpp"
#include "metadata_wire.hpp"
#include "cspark/transport/grpc.hpp"
#include <transport.grpc.pb.h>
namespace cspark {
namespace {
template<class Response,class Request,class Method>
Response exchange(const Endpoint &endpoint,const Request &request,Method method) {
    try {return invoke_rpc<Response,wire::Metadata::Stub>(endpoint,300000,request,method);}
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

MetadataRead MetadataClient::create(const MetadataTable &t,const std::string &op,const Schema &schema) {
    wire::MetadataCreateRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_operation(op);for(const auto &f:schema)*q.add_schema()=protobuf::to_wire(f);
    auto r=exchange<wire::MetadataRead>(endpoint_,q,&wire::Metadata::Stub::CreateTable);return protobuf::from_wire(r);
}
MetadataRead MetadataClient::begin_read_transaction(const MetadataTable &t,const std::string &id,int64_t revision) {
    wire::MetadataBeginReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);q.set_revision(revision);
    auto r=exchange<wire::MetadataRead>(endpoint_,q,&wire::Metadata::Stub::BeginReadTransaction);return protobuf::from_wire(r);
}
void MetadataClient::commit_read_transaction(const MetadataTable &t,const std::string &id) {
    wire::MetadataReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);
    (void)exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::CommitReadTransaction);
}
void MetadataClient::abort_read_transaction(const MetadataTable &t,const std::string &id) {
    wire::MetadataReadTransactionRequest q;*q.mutable_table()=protobuf::to_wire(t);q.set_transaction_id(id);
    (void)exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::AbortReadTransaction);
}
void MetadataClient::seal(const MetadataWrite &w,const std::vector<MetadataFile> &files) {
    wire::MetadataSealRequest q;*q.mutable_write()=protobuf::to_wire(w);for(const auto &f:files)*q.add_files()=protobuf::to_wire(f);
    auto r=exchange<wire::Empty>(endpoint_,q,&wire::Metadata::Stub::SealWrite);
}
MetadataCatalogDescription MetadataClient::describe_catalog_v2(const std::string &name) {
    auto q=name_request(name);
    auto r=exchange<wire::MetadataCatalogDescription>(endpoint_,q,&wire::Metadata::Stub::DescribeCatalog);return protobuf::from_wire(r);
}
MetadataTableDescription MetadataClient::describe_layout(const MetadataTable &table,const std::string &metadata_uri) {
    wire::MetadataLayoutRequest request;*request.mutable_table()=protobuf::to_wire(table);request.set_metadata_uri(metadata_uri);
    return protobuf::from_wire(exchange<wire::MetadataTableDescription>(endpoint_,request,&wire::Metadata::Stub::DescribeLayout));
}
MetadataTableDescription MetadataClient::describe_table_v2(const MetadataTable &t) {
    auto q=protobuf::to_wire(t);
    auto r=exchange<wire::MetadataTableDescription>(endpoint_,q,&wire::Metadata::Stub::DescribeTable);return protobuf::from_wire(r);
}
MetadataTableDescription MetadataClient::describe_table_version(const MetadataTable &table,const std::string &metadata_uri) {
    wire::MetadataDescribeVersionRequest request;*request.mutable_table()=protobuf::to_wire(table);request.set_metadata_uri(metadata_uri);
    return protobuf::from_wire(exchange<wire::MetadataTableDescription>(endpoint_,request,&wire::Metadata::Stub::DescribeTableVersion));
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
void MetadataClient::abort(const MetadataWrite &w) {
    auto q=protobuf::to_wire(w);
    auto r=exchange<wire::Ack>(endpoint_,q,&wire::Metadata::Stub::AbortWrite);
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
std::vector<MetadataTable> MetadataClient::list_tables(const std::string &catalog,const std::string &ns) {
    auto q=namespace_request(catalog,ns);
    const auto r=exchange<wire::TablesResponse>(endpoint_,q,&wire::Metadata::Stub::ListTables);
    if(r.tables_size()>100000)throw MetadataError(MetadataErrorCode::Validation,"metadata list too large");
    std::vector<MetadataTable> result;for(const auto &item:r.tables())result.push_back(protobuf::from_wire(item));return result;
}
MetadataCatalog MetadataClient::describe_catalog(const std::string &name){return describe_catalog_v2(name).catalog;}
MetadataTableInfo MetadataClient::describe_table(const MetadataTable &t){return describe_table_v2(t).table;}
void MetadataClient::create_catalog(const std::string &name,const std::string &op){manage(endpoint_,"catalog-create",op,name);}
void MetadataClient::rename_catalog(const std::string &name,const std::string &replacement,const std::string &op){manage(endpoint_,"catalog-rename",op,name,replacement);}
void MetadataClient::drop_catalog(const std::string &name,const std::string &op){manage(endpoint_,"catalog-drop",op,name);}
void MetadataClient::create_namespace(const std::string &name,const std::string &ns,const std::string &op,const MetadataProperties &props){manage(endpoint_,"namespace-create",op,name,ns,props);}
void MetadataClient::replace_namespace_properties(const std::string &name,const std::string &ns,const std::string &op,const MetadataProperties &props){manage(endpoint_,"namespace-replace",op,name,ns,props);}
void MetadataClient::drop_namespace(const std::string &name,const std::string &ns,const std::string &op){manage(endpoint_,"namespace-drop",op,name,ns);}
} // namespace cspark
