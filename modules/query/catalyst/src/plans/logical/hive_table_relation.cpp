// Spark 4.0.1 catalog/interface.scala:1079-1153, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::catalyst {
namespace {
void validate_columns(const PlanSchema &schema, const LogicalPlan::Attributes &columns) {
    if (schema.fields.size() != columns.size()) {
        throw std::invalid_argument("HiveTableRelation schema arity mismatch");
    }
    for (size_t i = 0; i < columns.size(); ++i) {
        if (!CurrentAccess::get().cast<const AttributeReference>(columns[i]) ||
                !schema.fields[i].data_type.EqualsIncludingCollation(columns[i]->data_type())) {
            throw std::invalid_argument("HiveTableRelation requires actual schema-typed AttributeReferences");
        }
    }
}
std::string columns_text(const LogicalPlan::Attributes &columns, int32_t maximum) {
    std::string text = "[";
    for (size_t i = 0; i < columns.size() && i < lemo::catalyst::diagnostic_field_count(maximum); ++i) {
        if (i) text += ", ";
        text += columns[i]->simple_string(maximum);
    }
    if (columns.size() > lemo::catalyst::diagnostic_field_count(maximum)) {
        text += ", ... " + std::to_string(columns.size() - lemo::catalyst::diagnostic_field_count(maximum)) + " more fields";
    }
    return text + "]";
}
}
HiveTableRelation::GCArgs HiveTableRelation::prepare(PlanningOwnerAccess &access, CatalogTable table,
        Attributes data, Attributes partitions, std::optional<Statistics> stats, Partitions pruned) {
    if (!table.identifier.database) {
        throw std::invalid_argument("HiveTableRelation requires a database-qualified table");
    }
    validate_columns(table.data_schema(), data);
    validate_columns(table.partition_schema(), partitions);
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
    std::string text = "[" + table_meta().identifier.to_string();
    if (table_meta().storage.serde) text += ", " + *table_meta().storage.serde;
    const auto limit = size_t(sql::internal::SQLConf::get()->max_metadata_string_length());
    const auto abbreviate = [limit](std::string value) {
        if (value.size() > limit) value = value.substr(0, limit > 3 ? limit - 3 : 0) + "...";
        return value;
    };
    text += ", Data Cols: " + abbreviate(columns_text(data_cols(), maximum)) +
        ", Partition Cols: " + abbreviate(columns_text(partition_cols(), maximum));
    if (const auto pruned = pruned_partitions()) {
        std::string values = "[";
        for (size_t i = 0; i < pruned->size() && i < lemo::catalyst::diagnostic_field_count(maximum); ++i) {
            if (i) values += ", ";
            values += "(";
            bool first = true;
            for (const auto &entry : pruned->at(i).spec) {
                if (!first) values += ", ";
                first = false;
                values += entry.first + "=" + entry.second;
            }
            if (pruned->at(i).storage.serde && pruned->at(i).storage.serde != table_meta().storage.serde) {
                values += ", " + *pruned->at(i).storage.serde;
            }
            values += ")";
        }
        if (pruned->size() > lemo::catalyst::diagnostic_field_count(maximum)) {
            values += ", ... " + std::to_string(pruned->size() - lemo::catalyst::diagnostic_field_count(maximum)) + " more fields";
        }
        text += ", Pruned Partitions: " + abbreviate(values + "]");
    }
    return text + "]";
}
std::string HiveTableRelation::simple_string(int32_t maximum) const {
    return node_name() + " " + arg_string(maximum);
}
}
