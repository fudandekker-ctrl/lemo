// Spark 4.0.1 v2Commands.scala UpdateTable/MergeIntoTable/Assignment and
// AssignmentUtils.scala:214-233; 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Apache-2.0. Metadata checks only; no assignment rewrite or execution.
#include "lemo/catalyst/plans/logical/row_level_predicate_commands.hpp"
#include "lemo/catalyst/plans/logical/write_schema_compatibility.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/catalog/supports_row_level_operations.hpp"
#include "lemo/catalyst/analysis/named_relation.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/identifier.hpp>
#include <algorithm>
#include <set>
namespace lemo::catalyst {
namespace {
std::string field_sequence(const std::vector<std::string> &fields, int32_t maximum) {
    const auto count = std::min(fields.size(), diagnostic_field_count(maximum));
    std::string result = "[";
    for (size_t i = 0; i < count; ++i) { if (i) result += ", "; result += fields[i]; }
    if (diagnostic_fields_truncated(fields.size(), maximum)) {
        if (count) result += ", ";
        result += "... " + std::to_string(fields.size() - count) + " more fields";
    }
    return result + ']';
}
bool assignments_aligned(const LogicalPlan::Attributes &attrs, const MergeAction::Assignments &assignments) {
    if (attrs.size() != assignments.size()) return false;
    auto access = CurrentAccess::get();
    for (size_t i = 0; i < attrs.size(); ++i) {
        const auto attr = attrs[i];
        const auto assignment = assignments[i];
        if (!attr || !assignment) throw std::invalid_argument("alignment requires actual attributes and assignments");
        constexpr const char *raw_key = "__CHAR_VARCHAR_TYPE_STRING";
        const auto metadata = attr->metadata();
        if (metadata.contains(raw_key)) {
            (void)metadata.get<std::string>(raw_key);
            throw UnsupportedMetadataOperation("Row-level assignment raw CHAR/VARCHAR schema requires qualified original-type parsing");
        }
        const auto attr_type = attr->data_type();
        const auto attr_facts = attr->type_annotations();
        const auto key = access.cast<const Attribute>(assignment->key());
        if (!key) return false;
        const bool sensitive = sql::internal::SQLConf::get()->case_sensitive_analysis();
        const auto key_name = key->name();
        const auto attr_name = attr->name();
        if (!(sensitive ? key_name == attr_name : duckdb::Identifier(key_name) == duckdb::Identifier(attr_name))) return false;
        const auto value = assignment->value();
        const auto value_type = value->data_type();
        const auto value_facts = value->type_annotations();
        if (!write_schema_description::compatible_type(value_type, attr_type, value_facts, attr_facts) ||
                (!attr->nullable() && value->nullable())) return false;
    }
    return true;
}
}
std::string Assignment::simple_string(int32_t) const {
    // Expression.simpleString uses Expression.toString and the current conf
    // limit, not its caller's maxFields. argString still excludes both children.
    const auto name = pretty_name();
    const auto maximum = sql::internal::SQLConf::get()->max_to_string_fields();
    const auto count = std::min(size_t(2), diagnostic_field_count(maximum));
    std::string result = name + '(';
    if (count > 0) result += key()->simple_string(maximum);
    if (count > 1) result += ", " + value()->simple_string(maximum);
    if (diagnostic_fields_truncated(2, maximum)) {
        if (count) result += ", ";
        result += "... " + std::to_string(2 - count) + " more fields";
    }
    return result + ')';
}
std::string MergeAction::simple_string(int32_t) const {
    const auto name = pretty_name();
    const auto predicate = condition();
    const auto updates = assignments();
    const auto maximum = sql::internal::SQLConf::get()->max_to_string_fields();
    const auto total = size_t(1) + updates.size();
    const auto count = std::min(total, diagnostic_field_count(maximum));
    std::string result = name + '(';
    if (count) result += predicate ? "Some(" + (*predicate)->simple_string(maximum) + ')' : "None";
    for (size_t i = 1; i < count; ++i) result += ", " + updates[i - 1]->simple_string(maximum);
    if (diagnostic_fields_truncated(total, maximum)) {
        if (count) result += ", ";
        result += "... " + std::to_string(total - count) + " more fields";
    }
    return result + ')';
}
bool UpdateTable::aligned() const {
    auto &cached = fields_.get<2>();
    if (!cached) {
        const auto output = table()->output();
        const auto updates = assignments();
        const bool value = assignments_aligned(output, updates);
        if (!cached) cached = value;
    }
    return *cached;
}
bool UpdateTable::rewritable() const {
    auto &cached = fields_.get<3>();
    if (!cached) {
        auto access = CurrentAccess::get(); auto relation = table();
        while (auto alias = access.cast<const SubqueryAlias>(relation)) relation = alias->child();
        const auto source = access.cast<const DataSourceV2Relation>(relation);
        const bool value = source && dynamic_cast<const SupportsRowLevelOperations *>(source->table().operator->());
        if (!cached) cached = value;
    }
    return *cached;
}
bool UpdateTable::skip_schema_resolution() const {
    auto target = table();
    if (const auto *named = dynamic_cast<const NamedRelation *>(target.operator->())) return named->skip_schema_resolution();
    if (auto alias = CurrentAccess::get().cast<const SubqueryAlias>(target))
        if (const auto *named = dynamic_cast<const NamedRelation *>(alias->child().operator->())) return named->skip_schema_resolution();
    return false;
}
std::string UpdateTable::arg_string(int32_t maximum) const {
    std::vector<std::string> values;
    for (auto assignment : assignments()) values.push_back(assignment->simple_string(maximum));
    std::string result;
    if (!values.empty()) result = field_sequence(values, maximum);
    if (auto predicate = condition()) {
        if (!result.empty()) result += ", ";
        result += (*predicate)->simple_string(maximum);
    }
    return result;
}
std::string UpdateTable::code_arguments() const {
    const auto table_code = table()->as_code();
    std::string values = "[";
    for (auto assignment : assignments()) { if (values.size() > 1) values += ','; values += assignment->as_code(); }
    const auto predicate = condition();
    return table_code + ',' + values + "]," + (predicate ? "Some(" + (*predicate)->as_code() + ')' : "None");
}
UpdateTable::JsonFields UpdateTable::json_fields() const {
    const auto table_json = table()->to_json();
    std::string values = "[";
    for (auto assignment : assignments()) { if (values.size() > 1) values += ','; values += assignment->to_json(); }
    const auto predicate = condition();
    return {{"table", table_json}, {"assignments", values + ']'}, {"condition", predicate ? (*predicate)->to_json() : "null"}};
}
bool MergeIntoTable::aligned() const {
    auto &cached = fields_.get<5>();
    if (!cached) {
        bool value = true; auto access = CurrentAccess::get();
        for (const auto &group : {matched_actions(), not_matched_actions(), not_matched_by_source_actions()}) {
            for (const auto &action : group) {
                if (auto update = access.cast<const UpdateAction>(action)) {
                    const auto output = target_table()->output();
                    value = assignments_aligned(output, update->assignments());
                } else if (access.cast<const DeleteAction>(action)) {
                    value = true;
                } else if (auto insert = access.cast<const InsertAction>(action)) {
                    const auto output = target_table()->output();
                    value = assignments_aligned(output, insert->assignments());
                } else {
                    value = false;
                }
                if (!value) break;
            }
            if (!value) break;
        }
        if (!cached) cached = value;
    }
    return *cached;
}
bool MergeIntoTable::rewritable() const {
    auto &cached = fields_.get<6>();
    if (!cached) {
        auto access = CurrentAccess::get(); auto relation = target_table();
        while (auto alias = access.cast<const SubqueryAlias>(relation)) relation = alias->child();
        const auto source = access.cast<const DataSourceV2Relation>(relation);
        const bool value = source && dynamic_cast<const SupportsRowLevelOperations *>(source->table().operator->());
        if (!cached) cached = value;
    }
    return *cached;
}
bool MergeIntoTable::skip_schema_resolution() const {
    auto target = target_table();
    if (const auto *named = dynamic_cast<const NamedRelation *>(target.operator->())) return named->skip_schema_resolution();
    if (auto alias = CurrentAccess::get().cast<const SubqueryAlias>(target))
        if (const auto *named = dynamic_cast<const NamedRelation *>(alias->child().operator->())) return named->skip_schema_resolution();
    return false;
}
std::vector<TableWritePrivilege> MergeIntoTable::get_write_privileges(const Actions &matched, const Actions &not_matched, const Actions &by_source) {
    std::set<TableWritePrivilege> privileges; auto access = CurrentAccess::get();
    for (const auto *group : {&matched, &not_matched, &by_source}) for (const auto &action : *group) {
        if (!action) throw std::invalid_argument("missing merge action in privileges");
        if (access.cast<const DeleteAction>(action)) privileges.insert(TableWritePrivilege::DELETE);
        else if (access.cast<const UpdateAction>(action) || access.cast<const UpdateStarAction>(action)) privileges.insert(TableWritePrivilege::UPDATE);
        else if (access.cast<const InsertAction>(action) || access.cast<const InsertStarAction>(action)) privileges.insert(TableWritePrivilege::INSERT);
        else throw std::invalid_argument("unknown sealed merge action");
    }
    return {privileges.begin(), privileges.end()};
}
std::string MergeIntoTable::arg_string(int32_t maximum) const {
    std::string result = merge_condition()->simple_string(maximum);
    for (const auto &group : {matched_actions(), not_matched_actions(), not_matched_by_source_actions()}) {
        if (!group.empty()) {
            std::vector<std::string> values;
            for (const auto &action : group) values.push_back(action->simple_string(maximum));
            result += ", " + field_sequence(values, maximum);
        }
    }
    return result + ", " + (with_schema_evolution() ? "true" : "false");
}
std::string MergeIntoTable::code_arguments() const {
    const auto target = target_table()->as_code();
    const auto source = source_table()->as_code();
    std::string result = target + ',' + source + ',' + merge_condition()->as_code();
    for (const auto &group : {matched_actions(), not_matched_actions(), not_matched_by_source_actions()}) {
        result += ",["; bool first = true;
        for (const auto &action : group) { if (!first) result += ','; first = false; result += action->as_code(); }
        result += ']';
    }
    return result + ',' + (with_schema_evolution() ? "true" : "false");
}
MergeIntoTable::JsonFields MergeIntoTable::json_fields() const {
    JsonFields result{{"targetTable", target_table()->to_json()}, {"sourceTable", source_table()->to_json()}, {"mergeCondition", merge_condition()->to_json()}};
    const char *names[] = {"matchedActions", "notMatchedActions", "notMatchedBySourceActions"};
    size_t i = 0;
    for (const auto &group : {matched_actions(), not_matched_actions(), not_matched_by_source_actions()}) {
        std::string values = "[";
        for (const auto &action : group) { if (values.size() > 1) values += ','; values += action->to_json(); }
        result.push_back({names[i++], values + ']'});
    }
    result.push_back({"withSchemaEvolution", with_schema_evolution() ? "true" : "false"});
    return result;
}
size_t MergeIntoTable::parameter_hash() const {
    auto hash = merge_condition()->hash_code();
    for (const auto &group : {matched_actions(), not_matched_actions(), not_matched_by_source_actions()}) {
        hash = hash * 31U + group.size();
        for (const auto &action : group) hash = hash * 31U + action->hash_code();
    }
    return hash * 31U + size_t(with_schema_evolution());
}
} // namespace lemo::catalyst
