// Helpers for the fixed Spark 4.0.1 Product fields below; Apache-2.0.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
#include "lemo/catalyst/util/row_level_projections.hpp"
#include "lemo/catalyst/table_identifier.hpp"
#include "lemo/catalyst/plans/logical/python_batch_map_descriptions.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <algorithm>

namespace lemo::execution::batch_pp_detail {
// Expressions have structural equality. RDDs, functions, arrays and connector
// services retain source reference identity; never compare their display text.
template<class T> bool same(PlanningBorrow<T> a, PlanningBorrow<T> b) {
    if (!a || !b) return !a && !b;
    if constexpr (std::is_base_of_v<catalyst::Expression, std::remove_const_t<T>> ||
            std::is_base_of_v<catalyst::LogicalPlan, std::remove_const_t<T>>)
        return a->fast_equals(*b);
    else return catalyst::CurrentAccess::get().same_identity(a, b);
}
template<class T> size_t hash(PlanningBorrow<T> value) {
    if (!value) return 0;
    if constexpr (std::is_base_of_v<catalyst::Expression, std::remove_const_t<T>> ||
            std::is_base_of_v<catalyst::LogicalPlan, std::remove_const_t<T>>)
        return value->hash_code();
    else return catalyst::CurrentAccess::get().identity_hash(value);
}
inline bool same(const catalyst::PlanSchema &a, const catalyst::PlanSchema &b) { return a.fields == b.fields; }
inline size_t hash(const catalyst::PlanSchema &value) { return value.fields.size(); }
inline size_t hash(const catalyst::TableIdentifier &value) {
    size_t result = std::hash<std::string>{}(value.table);
    if (value.database) result = result * 31U + std::hash<std::string>{}(*value.database);
    if (value.catalog) result = result * 31U + std::hash<std::string>{}(*value.catalog);
    return result;
}
inline bool same(PlanningBorrow<const catalyst::ResourceProfileDescription> a,
                 PlanningBorrow<const catalyst::ResourceProfileDescription> b) {
    return bool(a) == bool(b) && (!a || a->same_profile(*b));
}
inline size_t hash(PlanningBorrow<const catalyst::ResourceProfileDescription> value) {
    return value ? value->profile_hash() : 0U;
}
inline bool same(const std::shared_ptr<const catalyst::Identifier> &a, const std::shared_ptr<const catalyst::Identifier> &b) {
    return a == b || (a && b && a->equals(*b));
}
inline size_t hash(const std::shared_ptr<const catalyst::Identifier> &value) { return value ? value->hash_code() : 0; }
inline bool same(const catalyst::ProjectingInternalRow &a, const catalyst::ProjectingInternalRow &b) { return a == b; }
inline size_t hash(const catalyst::ProjectingInternalRow &value) {
    size_t result = hash(value.schema);
    for (auto ordinal : value.col_ordinals) result = result * 31U + std::hash<int32_t>{}(ordinal);
    return result;
}
template<class T> bool same(const T &a, const T &b) { return a == b; }
template<class T> size_t hash(const T &value) { return std::hash<T>{}(value); }
template<class T> bool same(const std::optional<T> &a, const std::optional<T> &b) {
    return bool(a) == bool(b) && (!a || same(*a, *b));
}
template<class T> size_t hash(const std::optional<T> &value) { return value ? hash(*value) + 1U : 0U; }
template<class T> bool same(const std::vector<T> &a, const std::vector<T> &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!same(a[i], b[i])) return false;
    return true;
}
template<class T> size_t hash(const std::vector<T> &values) {
    size_t result = 0;
    for (const auto &value : values) result = result * 31U + hash(value);
    return result;
}
inline size_t hash(const catalyst::ReplaceDataProjections &value) {
    return hash(value.row_projection) * 31U + hash(value.metadata_projection);
}
inline size_t hash(const catalyst::WriteDeltaProjections &value) {
    return (hash(value.row_projection) * 31U + hash(value.row_id_projection)) * 31U + hash(value.metadata_projection);
}
inline std::string describe(const std::string &value, int32_t) { return value; }
inline std::string describe(bool value, int32_t) { return value ? "true" : "false"; }
inline std::string describe(const catalyst::PlanSchema &value, int32_t) { return value.data_type().ToString(); }
inline std::string describe(const catalyst::TableIdentifier &value, int32_t) { return value.to_string(); }
inline std::string describe(const std::shared_ptr<const catalyst::Identifier> &value, int32_t) {
    return value ? value->to_string() : "null";
}
inline std::string describe(const catalyst::ProjectingInternalRow &value, int32_t fields) {
    std::string result = describe(value.schema, fields) + "[";
    for (auto ordinal : value.col_ordinals) { if (result.back() != '[') result += ','; result += std::to_string(ordinal); }
    return result + ']';
}
inline std::string describe(const catalyst::ReplaceDataProjections &value, int32_t fields) {
    return describe(value.row_projection, fields) + (value.metadata_projection ? ",metadata=" + describe(*value.metadata_projection, fields) : "");
}
inline std::string describe(const catalyst::WriteDeltaProjections &value, int32_t fields) {
    return std::string(value.row_projection ? describe(*value.row_projection, fields) : "null") +
        ",rowId=" + describe(value.row_id_projection, fields) +
        (value.metadata_projection ? ",metadata=" + describe(*value.metadata_projection, fields) : "");
}
template<class T> std::string describe(PlanningBorrow<T> value, int32_t fields) {
    if (!value) return "null";
    if constexpr (std::is_base_of_v<catalyst::Expression, std::remove_const_t<T>> ||
            std::is_base_of_v<catalyst::LogicalPlan, std::remove_const_t<T>>)
        return value->simple_string(fields);
    else return "reference#" + std::to_string(catalyst::CurrentAccess::get().identity_hash(value));
}
template<class T> std::string describe(const std::optional<T> &value, int32_t fields) {
    return value ? describe(*value, fields) : "null";
}
template<class T> std::string describe(const std::vector<T> &values, int32_t fields) {
    std::string result = "[";
    const auto count = std::min(values.size(), lemo::catalyst::diagnostic_field_count(fields));
    for (size_t i = 0; i < count; ++i) { if (i) result += ','; result += describe(values[i], fields); }
    if (count < values.size()) result += ",...";
    return result + ']';
}
template<class T> std::string json(const T &value) { return catalyst::AnyTreeNode::quote_json(describe(value, 25)); }
inline std::string json(bool value) { return value ? "true" : "false"; }
inline catalyst::SortOrder::Ordering ascending(const SparkPlan::Attributes &keys) {
    auto access = catalyst::CurrentAccess::get();
    catalyst::SortOrder::Ordering result;
    for (auto key : keys) result.push_back(catalyst::NodeFactory<catalyst::SortOrder>::make(access, key, catalyst::SortDirection::ascending()));
    return result;
}
inline PlanningBorrow<const catalyst::Distribution> clustered(const SparkPlan::Attributes &keys) {
    auto access = catalyst::CurrentAccess::get();
    if (keys.empty()) return catalyst::NodeFactory<catalyst::AllTuples>::make(access);
    return catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access,
        SparkPlan::Expressions(keys.begin(), keys.end()), sql::internal::SQLConf::get()->require_all_cluster_keys_for_distribution());
}
} // namespace lemo::execution::batch_pp_detail
