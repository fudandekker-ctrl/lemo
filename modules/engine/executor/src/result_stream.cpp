#include "lemo/executor/result_stream.hpp"
#include <duckdb.hpp>
#include <duckdb/main/http/http_transport_manager.hpp>
#include <duckdb/main/query_result_stream.hpp>
#include <duckdb/common/types/value.hpp>
#include <duckdb/common/types/timestamp.hpp>

namespace lemo {
struct ParquetResultStream::Impl {
    std::shared_ptr<DuckDBInstance> instance;
    duckdb_connection connection=nullptr;
    duckdb::unique_ptr<duckdb::QueryResultStream<>> result;
    duckdb::unique_ptr<duckdb::DataChunk> chunk;
    DuckDBSchema schema;
    std::string file;
    duckdb::idx_t position=0;
    bool end=false, initialized=false;
    std::shared_ptr<std::atomic<bool>> stopped=std::make_shared<std::atomic<bool>>(false);
    ~Impl() { chunk.reset();result.reset();duckdb_disconnect(&connection); }
};
ParquetResultStream::ParquetResultStream(std::shared_ptr<DuckDBInstance> instance,const std::string &file,LogicalSchema schema,
                                       ResultStreamStart start)
    : impl_(std::make_unique<Impl>()) {
    validate_schema(schema);if(!instance)throw std::invalid_argument("missing result database");
    impl_->instance=std::move(instance);impl_->schema=decode_duckdb_schema(schema);
    impl_->file=file;
    if(duckdb_connect(impl_->instance->database_,&impl_->connection)==DuckDBError)throw std::runtime_error("result connection failed");
    auto &native=*reinterpret_cast<duckdb::Connection *>(impl_->connection);
    duckdb::HTTPTransportManager::SetInterruptFlag(*native.context,impl_->stopped);
    if(start==ResultStreamStart::Immediate)initialize();
}
void ParquetResultStream::initialize() {
    if(impl_->stopped->load())throw Cancelled();
    if(impl_->initialized)return;
    auto &connection=*reinterpret_cast<duckdb::Connection *>(impl_->connection);
    auto handle=connection.Submit("SELECT * FROM read_parquet("+sql_string(impl_->file)+")");
    if(handle->HasError())throw std::runtime_error(handle->GetError());
    impl_->result=duckdb::make_uniq<duckdb::QueryResultStream<>>(std::move(handle));
    if(impl_->stopped->load())throw Cancelled();
    if(impl_->result->HasError())throw std::runtime_error(impl_->result->GetError());
    if(impl_->result->GetTypes().size()!=impl_->schema.size())throw std::runtime_error("result schema width changed");
    for(size_t i=0;i<impl_->schema.size();++i)
        if(!impl_->result->GetTypes()[i].EqualsIncludingCollation(impl_->schema[i].type) || impl_->result->GetNames()[i].GetIdentifierName()!=impl_->schema[i].name)
            throw std::runtime_error("result schema changed");
    impl_->initialized=true;
}
ParquetResultStream::~ParquetResultStream()=default;
std::optional<ResultRow> ParquetResultStream::next() {
    if(impl_->stopped->load())throw Cancelled();
    if(impl_->end)return {};
    initialize();
    if(!impl_->chunk || impl_->position==impl_->chunk->size()) {
        impl_->chunk=impl_->result->Fetch();impl_->position=0;
        if(impl_->stopped->load())throw Cancelled();
        if(!impl_->chunk || !impl_->chunk->size()) {
            if(impl_->result->HasError())throw std::runtime_error(impl_->result->GetError());
            impl_->end=true;return {};
        }
        // Inspect string lengths without constructing unbounded std::strings.
        for(size_t column=0;column<impl_->schema.size();++column) if(impl_->schema[column].type.id()==duckdb::LogicalTypeId::VARCHAR || impl_->schema[column].type.id()==duckdb::LogicalTypeId::BLOB) {
            duckdb::UnifiedVectorFormat format;
            impl_->chunk->data[column].ToUnifiedFormat(impl_->chunk->size(),format);
            const auto strings=duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
            for(duckdb::idx_t row=0;row<impl_->chunk->size();++row) {
                auto index=format.sel->get_index(row);
                if(format.validity.RowIsValid(index) && strings[index].GetSize()>(impl_->schema[column].type.id()==duckdb::LogicalTypeId::BLOB?(max_result_row_bytes-2)/2:max_result_row_bytes))
                    throw std::runtime_error("result cell exceeds transfer limit");
            }
        }
        validate_chunk(reinterpret_cast<duckdb_data_chunk>(impl_->chunk.get()),impl_->schema);
    }
    ResultRow row;row.reserve(impl_->schema.size());size_t row_bytes=0;
    for(size_t column=0;column<impl_->schema.size();++column) {
        auto value=impl_->chunk->GetValue(column,impl_->position);
        if(value.IsNull())row.push_back({});else {
            std::string text;
            if(impl_->schema[column].type.id()==duckdb::LogicalTypeId::BLOB){
                const auto &bytes=duckdb::StringValue::Get(value);static const char hex[]="0123456789abcdef";
                text="\\x";text.reserve(2+bytes.size()*2);
                for(unsigned char byte:bytes){text+=hex[byte>>4];text+=hex[byte&15];}
            }else {
                if(impl_->schema[column].type.id()==duckdb::LogicalTypeId::TIMESTAMP_TZ){
                    const auto utc=duckdb::timestamp_t(duckdb::TimestampTZValue::Get(value).value);
                    text=duckdb::Timestamp::ToString(utc);
                    if(utc.IsFinite())text+="+00";
                }else text=value.ToString();
                // DuckDB places (BC) after the date; PG accepts BC after the complete timestamp.
                if(impl_->schema[column].type.id()==duckdb::LogicalTypeId::TIMESTAMP || impl_->schema[column].type.id()==duckdb::LogicalTypeId::TIMESTAMP_TZ){
                    auto bc=text.find(" (BC)");
                    if(bc!=std::string::npos){text.erase(bc,5);text+=" BC";}
                }
            }
            row_bytes+=text.size();
            if(row_bytes>max_result_row_bytes)throw std::runtime_error("result row exceeds transfer limit");
            row.push_back(std::move(text));
        }
    }
    if(impl_->stopped->load())throw Cancelled();
    ++impl_->position;return row;
}
void ParquetResultStream::request_stop() {
    impl_->stopped->store(true);duckdb_interrupt(impl_->connection);
}
} // namespace lemo
