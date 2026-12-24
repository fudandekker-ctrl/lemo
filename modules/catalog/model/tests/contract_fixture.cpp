#include "gtest_runner.hpp"
#include "lemo/catalog/metadata_model.hpp"
#include <sstream>
#include <type_traits>
namespace lemo { class MetadataClient; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::MetadataClient>::value, "Metadata values must not expose the RPC client");
static int run_contract_scenario() {
    using Command = lemo::IcebergRowWriteCommand;
    using Mode = lemo::IcebergRowWriteMode;
    using Isolation = lemo::IcebergRowWriteIsolation;
    const lemo::MetadataProperties properties{
        {"write.update.mode", "COPY-ON-WRITE"}, {"write.update.isolation-level", "Snapshot"},
        {"write.merge.mode", "Merge-On-Read"}, {"write.merge.isolation-level", "Serializable"}};
    const auto update = lemo::iceberg_row_write_settings(Command::Update, properties);
    const auto merge = lemo::iceberg_row_write_settings(Command::Merge, properties);
    const auto deletion = lemo::iceberg_row_write_settings(Command::Delete, properties);
    if (update.mode != Mode::CopyOnWrite || update.isolation != Isolation::Snapshot ||
        merge.mode != Mode::MergeOnRead || merge.isolation != Isolation::Serializable ||
        deletion.mode != Mode::CopyOnWrite || deletion.isolation != Isolation::Serializable) return 1;
    try {
        (void)lemo::iceberg_row_write_settings(Command::Merge, {{"write.merge.isolation-level", "unknown"}});
        return 1;
    } catch (const lemo::MetadataError &error) {
        if (error.code != lemo::MetadataErrorCode::Unsupported) return 1;
    }
    lemo::MetadataWrite write;
    write.table.name = "orders";
    write.base_metadata = "metadata/00001.metadata.json";
    write.schema = {{42, "id", {lemo::LogicalTypeId::BigInt}, false}};
    write.pg_receipt = true;
    write.row_delta = lemo::MetadataRowDelta{Command::Merge, 123};
    std::stringstream request;
    lemo::metadata_write(request, write);
    if (request.str().find("pg_receipt row_delta ") != 0) return 1;
    const auto decoded = lemo::metadata_write(request);
    if (!decoded.pg_receipt || !decoded.row_delta || decoded.row_delta->command != Command::Merge ||
        decoded.row_delta->base_snapshot != 123) return 1;
    lemo::MetadataFile data, deletion_file;
    data.path = "data/new.parquet";
    deletion_file.path = "data/deletes.parquet";
    deletion_file.position_delete = lemo::MetadataPositionDeleteFile{{"data/b.parquet", "data/a.parquet"}};
    std::istringstream files(lemo::encode_metadata_seal_selection({data, deletion_file}));
    const auto selected = lemo::metadata_files(files);
    if (selected.size() != 2 || selected[0].position_delete || !selected[1].position_delete ||
        selected[1].position_delete->referenced_data_files !=
            std::vector<std::string>{"data/a.parquet", "data/b.parquet"}) return 1;
    std::istringstream legacy(lemo::encode_metadata_seal_selection({data}));
    if (lemo::metadata_files(legacy).front().position_delete) return 1;
    const auto table = lemo::resolve_metadata_table("sales.orders");
    std::stringstream encoded;
    lemo::metadata_table(encoded, table);
    const auto restored = lemo::metadata_table(encoded);
    return restored.catalog != "local" || restored.ns != "sales" || restored.name != "orders";
}

TEST(ModuleContracts, metadata_model) {
    ASSERT_EQ(run_contract_scenario(), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
