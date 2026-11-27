#include "catalog_wire.hpp"
#include "lemo/transport/value_wire.hpp"

namespace lemo::catalog_wire_detail {
wire::CatalogCommit convert(const CatalogCommit &v) {
    wire::CatalogCommit r;
    r.set_request_id(v.request_id);
    r.set_table_id(v.table_id);
    r.set_name(v.name);
    r.set_expected_revision(v.expected_revision);
    r.set_metadata_uri(v.metadata_uri);
    for(const auto &item:v.schema)*r.add_schema()=protobuf::to_wire(item);
    return r;
}
CatalogCommit convert(const wire::CatalogCommit &v) {
    CatalogCommit r;
    r.request_id=v.request_id();
    r.table_id=v.table_id();
    r.name=v.name();
    r.expected_revision=v.expected_revision();
    r.metadata_uri=v.metadata_uri();
    for(const auto &item:v.schema())r.schema.push_back(protobuf::from_wire(item));
    return r;
}
wire::CatalogSnapshot convert(const CatalogSnapshot &v) {
    wire::CatalogSnapshot r;
    r.set_table_id(v.table_id);
    r.set_name(v.name);
    r.set_revision(v.revision);
    r.set_metadata_uri(v.metadata_uri);
    for(const auto &item:v.schema)*r.add_schema()=protobuf::to_wire(item);
    return r;
}
CatalogSnapshot convert(const wire::CatalogSnapshot &v) {
    CatalogSnapshot r;
    r.table_id=v.table_id();
    r.name=v.name();
    r.revision=v.revision();
    r.metadata_uri=v.metadata_uri();
    for(const auto &item:v.schema())r.schema.push_back(protobuf::from_wire(item));
    return r;
}
wire::PublishedFile convert(const PublishedFile &v) {
    wire::PublishedFile r;
    r.set_uri(v.uri);
    r.set_bytes(v.bytes);
    r.set_sha256(v.sha256);
    return r;
}
PublishedFile convert(const wire::PublishedFile &v) {
    PublishedFile r;
    r.uri=v.uri();
    r.bytes=v.bytes();
    r.sha256=v.sha256();
    return r;
}
wire::ReferenceIndex convert(const ReferenceIndex &v) {
    wire::ReferenceIndex r;
    for(const auto &item:v.roots)r.add_roots(item);
    for(const auto &item:v.groups)*r.add_groups()=convert(item);
    return r;
}
ReferenceIndex convert(const wire::ReferenceIndex &v) {
    ReferenceIndex r;
    r.roots={v.roots().begin(),v.roots().end()};
    for(const auto &item:v.groups())r.groups.push_back(convert(item));
    return r;
}
wire::CatalogState state(std::optional<WriteState> value) {
    wire::CatalogState response;if(value)response.set_state(static_cast<wire::WriteStateValue>(*value));return response;
}
std::optional<WriteState> state(const wire::CatalogState &value) {
    if(!value.has_state())return {};
    if(!wire::WriteStateValue_IsValid(value.state()))throw std::invalid_argument("invalid write state");
    return static_cast<WriteState>(value.state());
}
WriteState present_state(const wire::CatalogState &value) {
    auto result=state(value);if(!result)throw std::invalid_argument("missing write state");return *result;
}
} // namespace lemo::catalog_wire_detail
