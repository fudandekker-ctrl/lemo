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
        value.ByteSizeLong()+32<=limits.bytes && (value.end() || value.rows_size() || value.row_size()),"invalid result batch dimensions/bytes");
    if (value.row_size()) {
        require(!value.end() && !value.rows_size() && !value.row_fragment().empty() &&
                value.row_size() <= max_result_row_bytes && value.row_offset() < value.row_size() &&
                value.row_fragment().size() <= value.row_size() - value.row_offset(), "invalid result row fragment");
    } else {
        require(!value.row_offset() && value.row_fragment().empty(), "unexpected result row fragment");
    }
    for(const auto &row:value.rows())
        require(row.cells_size()==static_cast<int>(value.columns()),"result row width mismatch");
}
ResultBatch from_wire(const wire::ResultBatch &value,const ResultLimits &limits) {
    validate_result_batch(value,limits);
    require(!value.row_size(), "incomplete result row");
    ResultBatch batch;batch.sequence=value.sequence();batch.columns=value.columns();batch.end=value.end();
    for(const auto &row:value.rows()) {
        ResultRow cells;
        for(const auto &cell:row.cells())cells.push_back(cell.has_value()?ResultCell(cell.value()):std::nullopt);
        batch.rows.push_back(std::move(cells));
    }
    return batch;
}
std::optional<ResultBatch> ResultBatchDecoder::consume(const wire::ResultBatch &value,
                                                        const ResultLimits &limits, size_t columns) {
    require(!ended_ && next_ != UINT64_MAX && value.sequence() == next_ && value.columns() == columns,
            "result batch identity/schema mismatch");
    if (!value.row_size()) {
        require(!total_, "interrupted result row");
        auto batch = from_wire(value, limits);
        ended_ = batch.end;
        ++next_;
        return batch;
    }
    validate_result_batch(value, limits);
    require(value.row_offset() == row_.size() && (!total_ || total_ == value.row_size()),
            "result row fragment gap or size mismatch");
    total_ = value.row_size();
    row_.append(value.row_fragment());
    ++next_;
    if (row_.size() < total_) return {};
    wire::ResultRow decoded;
    require(decoded.ParseFromString(row_) && static_cast<size_t>(decoded.cells_size()) == columns,
            "invalid reassembled result row");
    std::string().swap(row_);
    total_ = 0;
    ResultBatch batch{value.sequence(), value.columns(), false, {}};
    auto &row = batch.rows.emplace_back();
    for (auto &cell : *decoded.mutable_cells())
        row.push_back(cell.has_value() ? ResultCell(std::move(*cell.mutable_value())) : std::nullopt);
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
