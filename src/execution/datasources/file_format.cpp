// FileFormat.scala, Apache Spark 4.0.1, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Licensed under Apache 2.0.
#include "lemo/execution/datasources/file_format.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"

namespace lemo::execution::datasources {
std::vector<catalyst::StructField> FileFormat::metadata_schema_fields() const {
    using Field = catalyst::FileSourceConstantMetadataStructField;
    return {
        Field::create(file_path, duckdb::LogicalType::VARCHAR, false),
        Field::create(file_name, duckdb::LogicalType::VARCHAR, false),
        Field::create(file_size, duckdb::LogicalType::BIGINT, false),
        Field::create(file_block_start, duckdb::LogicalType::BIGINT, false),
        Field::create(file_block_length, duckdb::LogicalType::BIGINT, false),
        Field::create(file_modification_time, duckdb::LogicalType::TIMESTAMP_TZ, false)
    };
}
PlanningBorrow<const catalyst::AttributeReference> FileFormat::create_file_metadata_col() const {
    auto fields = metadata_schema_fields();
    duckdb::child_list_t<duckdb::LogicalType> native_fields;
    for (auto &field : fields) {
        // Preserve user metadata and nested annotations; remove precisely the
        // four source internal marker keys on this field, not its descendants.
        field = catalyst::FileSourceMetadataAttribute::cleanup_file_source_metadata_information(std::move(field));
        native_fields.emplace_back(field.name, field.data_type);
    }
    auto type = duckdb::LogicalType::STRUCT(std::move(native_fields));
    auto annotations = catalyst::TypeAnnotations::struct_type(type, std::move(fields));
    return catalyst::FileSourceMetadataAttribute::create(metadata_name, std::move(type), false, std::move(annotations));
}
} // namespace lemo::execution::datasources
