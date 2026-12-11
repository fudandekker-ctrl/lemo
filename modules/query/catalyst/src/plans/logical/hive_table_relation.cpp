// Spark 4.0.1 catalog/interface.scala:1079-1153, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/catalog_metadata_description.hpp"
#include "lemo/catalyst/plans/logical/set_operation_type_comparison.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <codecvt>
#include <locale>
namespace lemo::catalyst {
namespace {
void validate_columns(const PlanSchema &schema, const LogicalPlan::Attributes &columns) {
    if (schema.fields.size() != columns.size()) {
        throw std::invalid_argument("HiveTableRelation schema arity mismatch");
    }
    const auto names = [sensitive = sql::internal::SqlApiConf::get()->case_sensitive_analysis()](const std::string &a, const std::string &b) {
        if (sensitive || a == b) return a == b;
        const auto ascii = [](const std::string &value) {
            return std::all_of(value.begin(), value.end(), [](unsigned char c) { return c < 128; });
        };
        if (!ascii(a) || !ascii(b))
            throw UnsupportedMetadataOperation("Hive schema Unicode name matching requires a source-compatible resolver");
        return duckdb::Identifier(a) == duckdb::Identifier(b);
    };
    for (size_t i = 0; i < columns.size(); ++i) {
        if (!CurrentAccess::get().cast<const AttributeReference>(columns[i]) ||
                !names(schema.fields[i].name, columns[i]->name()) ||
                !set_operation_description::same_type(schema.fields[i].data_type, schema.fields[i].type_annotations,
                    columns[i]->data_type(), columns[i]->type_annotations(), names)) {
            throw std::invalid_argument("HiveTableRelation requires actual schema-typed AttributeReferences");
        }
    }
}
std::string truncated(const std::vector<std::string> &values, int32_t maximum) {
    std::string text = "[";
    const auto count = std::min(values.size(), diagnostic_field_count(maximum));
    for (size_t i = 0; i < count; ++i) {
        if (i) text += ", ";
        text += values[i];
    }
    if (count < values.size()) {
        if (count) text += ", ";
        text += "... " + std::to_string(values.size() - count) + " more fields";
    }
    return text + "]";
}
std::string columns_text(const LogicalPlan::Attributes &columns, int32_t maximum) {
    std::vector<std::string> values;
    // Hive metadata renders attribute values without the generic node prefix.
    for (const auto &column : columns) values.push_back(column->arg_string(maximum));
    return truncated(values, maximum);
}
std::string abbreviate_metadata(const std::string &value, int32_t maximum) {
    // Source commons-lang StringUtils.abbreviate counts UTF-16 code units.
    // A native UTF-8 diagnostic cannot preserve an isolated surrogate.
    std::wstring_convert<std::codecvt_utf8_utf16<char16_t>, char16_t> codec;
    auto text = codec.from_bytes(value);
    if (text.size() <= size_t(maximum)) return value;
    text.resize(size_t(maximum - 3));
    if (!text.empty() && text.back() >= 0xd800 && text.back() <= 0xdbff)
        throw UnsupportedMetadataOperation("Hive metadata abbreviation splits a UTF-16 surrogate");
    return codec.to_bytes(text) + "...";
}
}
HiveTableRelation::GCArgs HiveTableRelation::prepare(PlanningOwnerAccess &access, CatalogTable table,
        Attributes data, Attributes partitions, std::optional<Statistics> stats, Partitions pruned) {
    if (!table.identifier.database) {
        throw std::invalid_argument("HiveTableRelation requires a database-qualified table");
    }
    validate_columns(table.partition_schema(), partitions);
    validate_columns(table.data_schema(), data);
    return {capture_origin(), prepare_children(access, {}), {qualify_native(std::move(table)),
        FieldCodec<Attributes>::store(access, data), FieldCodec<Attributes>::store(access, partitions),
        FieldCodec<std::optional<Statistics>>::store(access, std::move(stats)),
        FieldCodec<Partitions>::store(access, std::move(pruned))}};
}
LogicalPlan::Attributes HiveTableRelation::output() const {
    auto result = data_cols();
    const auto partitions = partition_cols();
    result.insert(result.end(), partitions.begin(), partitions.end());
    return result;
}
Statistics HiveTableRelation::compute_stats(const StatisticsOptions &) const {
    auto conf = sql::internal::SQLConf::get();
    if (table_meta().stats) {
        return table_meta().stats->to_plan_stats(output(), conf->cbo_enabled() || conf->plan_stats_enabled());
    }
    if (auto stats = table_stats()) return *stats;
    throw CatalystInternalError("Table stats must be specified.", origin());
}
LogicalPlan::Ptr HiveTableRelation::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("HiveTableRelation is a logical leaf");
    auto access = CurrentAccess::get();
    return NodeFactory<HiveTableRelation>::make(access, table_meta(), data_cols(), partition_cols(),
        table_stats(), pruned_partitions());
}
LogicalPlan::Ptr HiveTableRelation::copy_with_expressions(Expressions expressions) const {
    const auto count = data_cols().size();
    if (expressions.size() != output().size()) {
        throw std::invalid_argument("HiveTableRelation output arity changed");
    }
    Attributes data, partitions;
    auto access = CurrentAccess::get();
    for (size_t i = 0; i < expressions.size(); ++i) {
        auto attribute = access.cast<const AttributeReference>(expressions[i]);
        if (!attribute) throw std::invalid_argument("HiveTableRelation output requires AttributeReferences");
        (i < count ? data : partitions).push_back(attribute);
    }
    return NodeFactory<HiveTableRelation>::make(access, table_meta(), std::move(data), std::move(partitions),
        table_stats(), pruned_partitions());
}
LogicalPlan::Ptr HiveTableRelation::new_instance() const {
    auto data = data_cols();
    auto partitions = partition_cols();
    for (auto &attribute : data) {
        attribute = CurrentAccess::get().cast<const Attribute>(
            CurrentAccess::get().cast<const AttributeReference>(attribute)->new_instance());
    }
    for (auto &attribute : partitions) {
        attribute = CurrentAccess::get().cast<const Attribute>(
            CurrentAccess::get().cast<const AttributeReference>(attribute)->new_instance());
    }
    auto access = CurrentAccess::get();
    return NodeFactory<HiveTableRelation>::make(access, table_meta(), std::move(data), std::move(partitions),
        table_stats(), pruned_partitions());
}
LogicalPlan::Ptr HiveTableRelation::do_canonicalize() const {
    auto data = data_cols();
    auto partitions = partition_cols();
    for (size_t i = 0; i < data.size(); ++i) {
        data[i] = data[i]->with_expr_id(ExprId(int64_t(i)));
    }
    for (size_t i = 0; i < partitions.size(); ++i) {
        partitions[i] = partitions[i]->with_expr_id(ExprId(int64_t(i + data.size())));
    }
    auto access = CurrentAccess::get();
    return NodeFactory<HiveTableRelation>::make(access, CatalogTable::normalize(table_meta()),
        std::move(data), std::move(partitions), std::optional<Statistics>{}, pruned_partitions());
}
bool HiveTableRelation::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const HiveTableRelation &>(plan);
    if (!(table_meta() == other.table_meta()) || data_cols().size() != other.data_cols().size() ||
            pruned_partitions() != other.pruned_partitions()) {
        return false;
    }
    const auto left = output();
    const auto right = other.output();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) {
        if (!left[i]->fast_equals(*right[i])) return false;
    }
    const auto a = table_stats();
    const auto b = other.table_stats();
    return a.has_value() == b.has_value() && (!a || *a == *b);
}
size_t HiveTableRelation::parameter_hash() const {
    auto hash = table_meta().hash_code();
    for (auto attribute : output()) hash = hash * 31U + attribute->hash_code();
    return hash;
}
std::string HiveTableRelation::arg_string(int32_t maximum) const {
    std::string catalog = table_meta().identifier.to_string();
    if (table_meta().storage.serde) catalog += ", " + *table_meta().storage.serde;
    const auto limit = sql::internal::SQLConf::get()->max_metadata_string_length();
    std::vector<std::string> metadata{std::move(catalog),
        "Data Cols: " + abbreviate_metadata(columns_text(data_cols(), maximum), limit),
        "Partition Cols: " + abbreviate_metadata(columns_text(partition_cols(), maximum), limit)};
    if (const auto pruned = pruned_partitions()) {
        std::vector<std::string> values;
        for (const auto &partition : *pruned) {
            std::string value = "(";
            bool first = true;
            for (const auto &entry : partition.spec) {
                if (!first) value += ", ";
                first = false;
                value += entry.first + "=" + entry.second;
            }
            if (partition.storage.serde && partition.storage.serde != table_meta().storage.serde) {
                value += ", " + *partition.storage.serde;
            }
            values.push_back(value + ')');
        }
        metadata.push_back("Pruned Partitions: " + abbreviate_metadata(truncated(values, maximum), limit));
    }
    return truncated(metadata, maximum);
}
std::string HiveTableRelation::simple_string(int32_t maximum) const {
    return node_name() + " " + arg_string(maximum);
}
std::string HiveTableRelation::code_arguments() const {
    const auto attributes = [](const Attributes &values) {
        std::string result = "Seq(";
        for (size_t i = 0; i < values.size(); ++i) { if (i) result += ','; result += values[i]->as_code(); }
        return result + ')';
    };
    namespace diag = catalog_metadata_description;
    return "CatalogTable(" + diag::table(table_meta()) + ")," + attributes(data_cols()) + ',' + attributes(partition_cols()) + ',' +
        diag::statistics(table_stats()) + ',' + diag::partitions(pruned_partitions());
}
HiveTableRelation::JsonFields HiveTableRelation::json_fields() const {
    const auto attributes = [](const Attributes &values) {
        std::string result = "[";
        for (size_t i = 0; i < values.size(); ++i) { if (i) result += ','; result += values[i]->to_json(); }
        return result + ']';
    };
    namespace diag = catalog_metadata_description;
    return {{"tableMeta", diag::table(table_meta())}, {"dataCols", attributes(data_cols())},
        {"partitionCols", attributes(partition_cols())}, {"tableStats", diag::statistics(table_stats())},
        {"prunedPartitions", diag::partitions(pruned_partitions())}};
}
}
