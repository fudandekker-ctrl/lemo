#include "lemo/common/wire_namespace.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/common/wire_text.hpp"
namespace lemo::protobuf {
using wire_text::require;
wire::ResultDescriptor to_wire(const ResultDescriptor &value) {
    value.limits.validate();
    const auto schema = value.schema;
    validate_schema(schema);
    require(wire_text::valid_key(value.token) && !value.schema.empty(),"invalid result descriptor");
    require(value.schema.size()<=10000,"result descriptor too wide");
    for(const auto &field:value.schema)require(field.name.size()<=16384,"result descriptor field name too long");
    wire::ResultDescriptor result; result.set_token(value.token);
    result.mutable_limits()->set_rows(value.limits.rows); result.mutable_limits()->set_bytes(value.limits.bytes);
    for (const auto &field : schema) *result.add_schema() = to_wire(field);
    require(result.ByteSizeLong()<=1024*1024,"result descriptor too large"); return result;
}
ResultDescriptor from_wire(const wire::ResultDescriptor &value) {
    ResultDescriptor result; result.token=value.token(); result.limits={value.limits().rows(),value.limits().bytes()};
    for (const auto &field : value.schema()) result.schema.push_back(from_wire(field));
    (void)to_wire(result);return result;
}
wire::ResultRow to_wire(const ResultRow &value) {
    wire::ResultRow row;
    for(const auto &cell:value) {auto *output=row.add_cells();if(cell)output->set_value(*cell);}
    return row;
}
wire::ResultBatch to_wire(const ResultBatch &value) {
    wire::ResultBatch result; result.set_sequence(value.sequence);result.set_columns(value.columns);result.set_end(value.end);
    for(const auto &row:value.rows)*result.add_rows()=to_wire(row);return result;
}
void validate_result_batch(const wire::ResultBatch &value,const ResultLimits &limits) {
    limits.validate();require(value.columns()>0 && value.columns()<=10000 && value.rows_size()<=static_cast<int>(limits.rows) &&
        value.ByteSizeLong()+32<=limits.bytes && (value.end() || value.rows_size()),"invalid result batch dimensions/bytes");
    for(const auto &row:value.rows())
        require(row.cells_size()==static_cast<int>(value.columns()),"result row width mismatch");
}
ResultBatch from_wire(const wire::ResultBatch &value,const ResultLimits &limits) {
    validate_result_batch(value,limits);
    ResultBatch batch;batch.sequence=value.sequence();batch.columns=value.columns();batch.end=value.end();
    for(const auto &row:value.rows()) {
        ResultRow cells;
        for(const auto &cell:row.cells())cells.push_back(cell.has_value()?ResultCell(cell.value()):std::nullopt);
        batch.rows.push_back(std::move(cells));
    }
    return batch;
}
wire::QueryStatus to_wire(const QueryStatus &v) {
    wire::QueryStatus r;r.set_id(v.id);r.set_state(v.state);r.set_phase(v.phase);r.set_sqlstate(v.sqlstate);r.set_message(v.message);return r;
}
QueryStatus from_wire(const wire::QueryStatus &v) {return {v.id(),v.state(),v.phase(),v.sqlstate(),v.message()};}
wire::WriteResult to_wire(const WriteResult &v) {
    wire::WriteResult r;r.set_operation(v.operation);r.set_table_id(v.table_id);r.set_metadata(v.metadata);r.set_rows(v.rows);r.set_revision(v.revision);return r;
}
WriteResult from_wire(const wire::WriteResult &v) {return {v.operation(),v.table_id(),v.metadata(),v.rows(),v.revision()};}
}
