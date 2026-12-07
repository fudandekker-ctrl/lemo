#include "lemo/catalog/metadata_model.hpp"
#include <sstream>
#include <type_traits>
namespace lemo { class MetadataClient; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::MetadataClient>::value, "Metadata values must not expose the RPC client");
int main() {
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
    const auto table = lemo::resolve_metadata_table("sales.orders");
    std::stringstream encoded;
    lemo::metadata_table(encoded, table);
    const auto restored = lemo::metadata_table(encoded);
    return restored.catalog != "local" || restored.ns != "sales" || restored.name != "orders";
}
