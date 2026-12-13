#include "validated_files_operations.hpp"
namespace lemo::metadata {
std::optional<ValidatedFileSet> ValidatedFiles::load(const MetadataWrite &write, const std::vector<MetadataFile> &files,
    std::shared_ptr<iceberg::Schema> schema, const std::shared_ptr<iceberg::PartitionSpec> &spec) const {
    return validation_files_detail::Operations<Warehouse>(root_,warehouse_).load(write,files,std::move(schema),spec);
}
void ValidatedFiles::save(const MetadataWrite &write, const std::vector<MetadataFile> &files,
    const ValidatedFileSet &validated, std::shared_ptr<iceberg::Schema> schema,
    const std::shared_ptr<iceberg::PartitionSpec> &spec) const {
    validation_files_detail::Operations<Warehouse>(root_,warehouse_).save(write,files,validated,std::move(schema),spec);
}
void ValidatedFiles::remove(const MetadataWrite &write, const std::vector<MetadataFile> &files) const {
    validation_files_detail::Operations<Warehouse>(root_,warehouse_).remove(write,files);
}
} // namespace lemo::metadata
