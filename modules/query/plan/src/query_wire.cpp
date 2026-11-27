#include "lemo/common/wire_namespace.hpp"
#include "lemo/plan/query_wire.hpp"
#include <stdexcept>
namespace lemo::protobuf {
wire::SourceSnapshot to_wire(const SourceSnapshot &value) {
    wire::SourceSnapshot result;
    result.set_table_id(value.table_id);
    result.set_catalog_revision(value.catalog_revision);
    result.set_metadata_uri(value.metadata_uri);
    result.set_snapshot_id(value.snapshot_id);
    return result;
}
SourceSnapshot from_wire(const wire::SourceSnapshot &value) {
    SourceSnapshot decoded{};
    decoded.table_id = value.table_id();
    decoded.catalog_revision = value.catalog_revision();
    decoded.metadata_uri = value.metadata_uri();
    decoded.snapshot_id = value.snapshot_id();
    return decoded;
}

wire::NativeQuery to_wire(const NativeQuery &value) {
    auto payload = encode_native_query(value);
    if (payload.size() > 512 * 1024) throw std::invalid_argument("native query exceeds RPC budget");
    wire::NativeQuery result; result.set_native_plan(std::move(payload)); return result;
}
NativeQuery from_wire(const wire::NativeQuery &value) {
    if (value.native_plan().size() > 512 * 1024) throw std::invalid_argument("native query exceeds RPC budget");
    return decode_native_query(value.native_plan());
}
wire::SourceBinding to_wire(const SourceBinding &value) {
    validate_source_binding(value);
    wire::SourceBinding result; result.set_source_name(value.source_name);
    for (const auto &field : value.source_schema) *result.add_source_schema() = to_wire(field);
    if (value.snapshot) *result.mutable_snapshot() = to_wire(*value.snapshot);
    return result;
}
SourceBinding from_wire(const wire::SourceBinding &value) {
    SourceBinding result; result.source_name = value.source_name();
    for (const auto &field : value.source_schema()) result.source_schema.push_back(from_wire(field));
    if (value.has_snapshot()) result.snapshot = from_wire(value.snapshot());
    validate_source_binding(result);
    return result;
}
} // namespace lemo::protobuf
