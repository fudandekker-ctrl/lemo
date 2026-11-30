// Spark 4.0.1 v2Commands.scala write/row-level logical models; Apache-2.0.
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/plans/logical/resolve_connector_references.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <duckdb/common/types.hpp>
namespace lemo::catalyst {
namespace {
void require_named(LogicalPlan::Ptr table) {
    if (!table || !dynamic_cast<const NamedRelation *>(&*table)) {
        throw std::invalid_argument("V2 write requires an actual NamedRelation");
    }
}
bool skips_schema(LogicalPlan::Ptr table) {
    return dynamic_cast<const NamedRelation &>(*table).skip_schema_resolution();
}
bool compatible_type(const duckdb::LogicalType &input, const duckdb::LogicalType &output,
        TypeAnnotationsPtr in, TypeAnnotationsPtr out) {
    if (!input.EqualsIncludingCollation(output)) return false;
    using T = duckdb::LogicalTypeId;
    if (input.id() == T::STRUCT) {
        const auto count = duckdb::StructType::GetChildCount(input);
        for (size_t i = 0; i < count; ++i) {
            const StructField *a = in && i < in->fields().size() ? &in->fields()[i] : nullptr;
            const StructField *b = out && i < out->fields().size() ? &out->fields()[i] : nullptr;
            if (b && !b->nullable && (!a || a->nullable)) return false;
            if (!compatible_type(duckdb::StructType::GetChildType(input, i),
                    duckdb::StructType::GetChildType(output, i), a ? a->type_annotations : TypeAnnotationsPtr{},
                    b ? b->type_annotations : TypeAnnotationsPtr{})) return false;
        }
    } else if (input.id() == T::LIST || input.id() == T::ARRAY || input.id() == T::MAP) {
        if (out && out->contains_null() == std::optional<bool>(false) &&
                (!in || in->contains_null() != std::optional<bool>(false))) return false;
        const auto annotation = [](TypeAnnotationsPtr value, size_t index) {
            return value && index < value->children().size() ? value->children()[index] : TypeAnnotationsPtr{};
        };
        if (input.id() == T::LIST) {
            return compatible_type(duckdb::ListType::GetChildType(input), duckdb::ListType::GetChildType(output),
                annotation(in, 0), annotation(out, 0));
        }
        if (input.id() == T::ARRAY) {
            return compatible_type(duckdb::ArrayType::GetChildType(input), duckdb::ArrayType::GetChildType(output),
                annotation(in, 0), annotation(out, 0));
        }
        return compatible_type(duckdb::MapType::KeyType(input), duckdb::MapType::KeyType(output),
                annotation(in, 0), annotation(out, 0)) &&
            compatible_type(duckdb::MapType::ValueType(input), duckdb::MapType::ValueType(output),
                annotation(in, 1), annotation(out, 1));
    }
    return true;
}
LogicalPlan::Attributes schema_attributes(const PlanSchema &schema) {
    auto access = CurrentAccess::get();
    LogicalPlan::Attributes result;
    for (const auto &field : schema.fields) {
        auto value = NodeFactory<AttributeReference>::make(access, field.name, field.data_type,
            field.nullable, field.metadata);
        result.push_back(value->with_type_annotations(field.type_annotations));
    }
    return result;
}
LogicalPlan::Attributes optional_schema_attributes(const std::optional<PlanSchema> &schema) {
    return schema ? schema_attributes(*schema) : LogicalPlan::Attributes{};
}
void require_output_scope(const V2WriteCommand &command) {
    if (!command.table()->resolved() || !command.query()->resolved()) {
        throw std::logic_error("`outputResolved` can only be called when `table` and `query` are both resolved.");
    }
}
std::string write_args(const V2WriteCommand &command, int32_t maximum) {
    return command.table()->simple_string(maximum) + ", " + command.query()->simple_string(maximum);
}
}
V2WriteCommand::GCBase V2WriteCommand::prepare_write(PlanningOwnerAccess &access, Ptr table, Ptr query, bool by_name) {
    require_named(table);
    if (!query) throw std::invalid_argument("V2 write requires its actual query");
    return {capture_origin(), prepare_children(access, {query}), {access.member(table), by_name}};
}
bool V2WriteCommand::are_compatible(const Attributes &input, const Attributes &output) {
    if (input.size() != output.size()) return false;
    for (size_t i = 0; i < input.size(); ++i) {
        const auto a = input[i], b = output[i];
        if (a->name() != b->name() || (!b->nullable() && a->nullable())) return false;
        // CharVarcharUtils stores canonical catalogString, not executable SQL.
        // Compare original type declarations before native VARCHAR erasure.
        constexpr const char *key = "__CHAR_VARCHAR_TYPE_STRING";
        const auto am = a->metadata(), bm = b->metadata();
        if (am.contains(key) != bm.contains(key)) return false;
        if (am.contains(key) && am.get<std::string>(key) != bm.get<std::string>(key)) return false;
        if (!compatible_type(a->data_type(), b->data_type(), a->type_annotations(), b->type_annotations())) return false;
    }
    return true;
}
bool V2WriteCommand::resolved() const {
    return table()->resolved() && query()->resolved() && output_resolved();
}
bool V2WriteCommand::output_resolved() const {
    require_output_scope(*this);
    return skips_schema(table()) || are_compatible(query()->output(), table()->output());
}
BatchV2WriteCommand::GCBase BatchV2WriteCommand::prepare_batch(PlanningOwnerAccess &access, Ptr table, Ptr query,
        V2WriteOptions options, bool by_name, connector::Write::Ptr write, std::optional<Ptr> analyzed) {
    return {prepare_write(access, table, query, by_name),
        {std::move(options), access.member(write), access.member(analyzed ? *analyzed : Ptr{})}};
}
bool BatchV2WriteCommand::same_batch_parameters(const BatchV2WriteCommand &other) const {
    auto access = CurrentAccess::get();
    if (!table()->fast_equals(*other.table()) || is_by_name() != other.is_by_name() ||
            write_options() != other.write_options() || bool(write()) != bool(other.write())) return false;
    if (write() && !access.same_identity(write(), other.write())) return false;
    const auto a = analyzed_query(), b = other.analyzed_query();
    return a.has_value() == b.has_value() && (!a || (*a)->fast_equals(**b));
}
size_t BatchV2WriteCommand::batch_parameter_hash() const {
    size_t hash = table()->hash_code() * 31U + size_t(is_by_name());
    for (const auto &item : write_options()) hash = hash * 31U + std::hash<std::string>{}(item.first + item.second);
    if (write()) hash = hash * 31U + CurrentAccess::get().identity_hash(write());
    if (auto analyzed = analyzed_query()) hash = hash * 31U + (*analyzed)->hash_code();
    return hash;
}
PlanningBorrow<const AppendData> AppendData::by_name(Ptr table, Ptr query, V2WriteOptions options) {
    auto access = CurrentAccess::get();
    return NodeFactory<AppendData>::make(access, table, query, std::move(options), true);
}
PlanningBorrow<const AppendData> AppendData::by_position(Ptr table, Ptr query, V2WriteOptions options) {
    auto access = CurrentAccess::get();
    return NodeFactory<AppendData>::make(access, table, query, std::move(options), false);
}
LogicalPlan::Ptr AppendData::with_new_query(Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<AppendData>::make(access, table(), query, write_options(), is_by_name(), write(), analyzed_query());
}
LogicalPlan::Ptr AppendData::with_new_table(Ptr table) const {
    auto access = CurrentAccess::get();
    return NodeFactory<AppendData>::make(access, table, query(), write_options(), is_by_name(), write(), analyzed_query());
}
LogicalPlan::Ptr AppendData::with_write_and_query(connector::Write::Ptr write, Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<AppendData>::make(access, table(), query, write_options(), is_by_name(), write, analyzed_query());
}
PlanningBorrow<const Command> AppendData::store_analyzed_query() const {
    auto access = CurrentAccess::get();
    return NodeFactory<AppendData>::make(access, table(), query(), write_options(), is_by_name(), write(), std::optional<Ptr>(query()));
}
LogicalPlan::Ptr AppendData::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("AppendData query child arity");
    return with_new_query(children[0]);
}
LogicalPlan::Ptr AppendData::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("AppendData has no ordinary expression fields");
    return with_new_query(query());
}
bool AppendData::same_parameters(const LogicalPlan &other) const { return same_batch_parameters(static_cast<const AppendData &>(other)); }
std::string AppendData::arg_string(int32_t maximum) const { return write_args(*this, maximum); }
OverwriteByExpression::GCArgs OverwriteByExpression::prepare(PlanningOwnerAccess &access, Ptr table,
        Expression::Ptr expression, Ptr query, V2WriteOptions options, bool by_name, connector::Write::Ptr write,
        std::optional<Ptr> analyzed) {
    if (!expression) throw std::invalid_argument("OverwriteByExpression requires its delete expression");
    return {prepare_batch(access, table, query, std::move(options), by_name, write, analyzed), access.member(expression)};
}
PlanningBorrow<const OverwriteByExpression> OverwriteByExpression::by_name(Ptr table, Ptr query,
        Expression::Ptr expression, V2WriteOptions options) {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwriteByExpression>::make(access, table, expression, query, std::move(options), true);
}
PlanningBorrow<const OverwriteByExpression> OverwriteByExpression::by_position(Ptr table, Ptr query,
        Expression::Ptr expression, V2WriteOptions options) {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwriteByExpression>::make(access, table, expression, query, std::move(options), false);
}
LogicalPlan::Ptr OverwriteByExpression::with_new_query(Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwriteByExpression>::make(access, table(), delete_expr(), query, write_options(), is_by_name(), write(), analyzed_query());
}
LogicalPlan::Ptr OverwriteByExpression::with_new_table(Ptr table) const {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwriteByExpression>::make(access, table, delete_expr(), query(), write_options(), is_by_name(), write(), analyzed_query());
}
LogicalPlan::Ptr OverwriteByExpression::with_write_and_query(connector::Write::Ptr write, Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwriteByExpression>::make(access, table(), delete_expr(), query, write_options(), is_by_name(), write, analyzed_query());
}
PlanningBorrow<const Command> OverwriteByExpression::store_analyzed_query() const {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwriteByExpression>::make(access, table(), delete_expr(), query(), write_options(), is_by_name(), write(), std::optional<Ptr>(query()));
}
LogicalPlan::Ptr OverwriteByExpression::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("OverwriteByExpression query child arity");
    return with_new_query(children[0]);
}
LogicalPlan::Ptr OverwriteByExpression::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != 1) throw std::invalid_argument("OverwriteByExpression delete expression arity");
    auto access = CurrentAccess::get();
    return NodeFactory<OverwriteByExpression>::make(access, table(), expressions[0], query(), write_options(), is_by_name(), write(), analyzed_query());
}
bool OverwriteByExpression::same_parameters(const LogicalPlan &other) const {
    const auto &node = static_cast<const OverwriteByExpression &>(other);
    return same_batch_parameters(node) && delete_expr()->fast_equals(*node.delete_expr());
}
std::string OverwriteByExpression::arg_string(int32_t maximum) const { return write_args(*this, maximum); }
PlanningBorrow<const OverwritePartitionsDynamic> OverwritePartitionsDynamic::by_name(Ptr table, Ptr query, V2WriteOptions options) {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwritePartitionsDynamic>::make(access, table, query, std::move(options), true);
}
PlanningBorrow<const OverwritePartitionsDynamic> OverwritePartitionsDynamic::by_position(Ptr table, Ptr query, V2WriteOptions options) {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwritePartitionsDynamic>::make(access, table, query, std::move(options), false);
}
LogicalPlan::Ptr OverwritePartitionsDynamic::with_new_query(Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwritePartitionsDynamic>::make(access, table(), query, write_options(), is_by_name(), write());
}
LogicalPlan::Ptr OverwritePartitionsDynamic::with_new_table(Ptr table) const {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwritePartitionsDynamic>::make(access, table, query(), write_options(), is_by_name(), write());
}
LogicalPlan::Ptr OverwritePartitionsDynamic::with_write_and_query(connector::Write::Ptr write, Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<OverwritePartitionsDynamic>::make(access, table(), query, write_options(), is_by_name(), write);
}
PlanningBorrow<const Command> OverwritePartitionsDynamic::store_analyzed_query() const { return CurrentAccess::get().cast<const Command>(self()); }
LogicalPlan::Ptr OverwritePartitionsDynamic::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("OverwritePartitionsDynamic query child arity");
    return with_new_query(children[0]);
}
LogicalPlan::Ptr OverwritePartitionsDynamic::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("OverwritePartitionsDynamic has no expression fields");
    return with_new_query(query());
}
bool OverwritePartitionsDynamic::same_parameters(const LogicalPlan &other) const { return same_batch_parameters(static_cast<const OverwritePartitionsDynamic &>(other)); }
std::string OverwritePartitionsDynamic::arg_string(int32_t maximum) const { return write_args(*this, maximum); }
RowLevelWrite::GCBase RowLevelWrite::prepare_row_level(PlanningOwnerAccess &access, Ptr table,
        Expression::Ptr condition, Ptr query, Ptr original) {
    require_named(original);
    if (!condition) throw std::invalid_argument("Row-level write requires its original condition");
    return {prepare_write(access, table, query, false), {access.member(condition), access.member(original)}};
}
connector::RowLevelOperation::Ptr RowLevelWrite::operation() const {
    auto access = CurrentAccess::get();
    if (!operation_) {
        auto relation = table();
        // Source EliminateSubqueryAliases(table), then a root relation match.
        // Removing aliases below any other root cannot turn it into a relation.
        while (auto alias = access.cast<const SubqueryAlias>(relation)) relation = alias->child();
        if (auto source = access.cast<const DataSourceV2Relation>(relation)) {
            if (auto operation_table = access.cast<const connector::RowLevelOperationTable>(source->table())) {
                operation_ = access.member(operation_table->operation());
            }
        }
        if (!operation_) {
            throw AnalysisException("_LEGACY_ERROR_TEMP_3057", "", {{"table", table()->tree_string()}},
                origin(), "Cannot obtain row-level operation from " + table()->simple_string());
        }
    }
    return access.local(operation_);
}
bool RowLevelWrite::operation_resolved() const {
    const auto attribute = query()->output().at(0);
    return attribute->name() == RowDeltaUtils::OPERATION_COLUMN &&
        attribute->data_type() == duckdb::LogicalType::INTEGER && !attribute->nullable();
}
LogicalPlan::Attributes RowLevelWrite::projected_metadata_attrs() const {
    Attributes result;
    for (auto named : resolve_connector_references(operation()->required_metadata_attributes(), original_table())) {
        auto attribute = CurrentAccess::get().cast<const AttributeReference>(named);
        if (!attribute) throw std::logic_error("row-level metadata reference must resolve to AttributeReference");
        result.push_back(attribute);
    }
    return result;
}
bool RowLevelWrite::same_row_level_parameters(const RowLevelWrite &other) const {
    return table()->fast_equals(*other.table()) && condition()->fast_equals(*other.condition()) &&
        original_table()->fast_equals(*other.original_table());
}
size_t RowLevelWrite::row_level_parameter_hash() const {
    return (table()->hash_code() * 31U + condition()->hash_code()) * 31U + original_table()->hash_code();
}
ReplaceData::GCArgs ReplaceData::prepare(PlanningOwnerAccess &access, Ptr table, Expression::Ptr condition,
        Ptr query, Ptr original, ReplaceDataProjections projections, std::optional<Expression::Ptr> filter,
        connector::Write::Ptr write) {
    return {prepare_row_level(access, table, condition, query, original),
        {qualify_native(std::move(projections)), access.member(filter ? *filter : Expression::Ptr{}), access.member(write)}};
}
bool ReplaceData::output_resolved() const {
    require_output_scope(*this);
    if (!operation_resolved()) return false;
    const auto row = schema_attributes(row_projection_schema());
    if (!skips_schema(table()) && !are_compatible(row, table()->output())) return false;
    auto metadata = projected_metadata_attrs();
    for (auto &attribute : metadata) {
        if (operation()->command() != connector::RowLevelOperation::Command::DELETE &&
                !MetadataAttribute::is_preserved_on_update(*attribute)) attribute = attribute->with_nullability(true);
    }
    return are_compatible(optional_schema_attributes(metadata_projection_schema()), metadata);
}
LogicalPlan::Ptr ReplaceData::with_new_query(Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<ReplaceData>::make(access, table(), condition(), query, original_table(), projections(), group_filter_condition(), write());
}
LogicalPlan::Ptr ReplaceData::with_new_table(Ptr table) const {
    auto access = CurrentAccess::get();
    return NodeFactory<ReplaceData>::make(access, table, condition(), query(), original_table(), projections(), group_filter_condition(), write());
}
LogicalPlan::Ptr ReplaceData::with_write_and_query(connector::Write::Ptr write, Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<ReplaceData>::make(access, table(), condition(), query, original_table(), projections(), group_filter_condition(), write);
}
PlanningBorrow<const Command> ReplaceData::store_analyzed_query() const { return CurrentAccess::get().cast<const Command>(self()); }
LogicalPlan::Expressions ReplaceData::expression_arguments() const {
    Expressions result{condition()};
    if (auto filter = group_filter_condition()) result.push_back(*filter);
    return result;
}
LogicalPlan::Ptr ReplaceData::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("ReplaceData query child arity");
    return with_new_query(children[0]);
}
LogicalPlan::Ptr ReplaceData::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != (group_filter_condition() ? 2U : 1U)) throw std::invalid_argument("ReplaceData expression arity");
    auto access = CurrentAccess::get();
    std::optional<Expression::Ptr> filter;
    if (expressions.size() == 2) filter = expressions[1];
    return NodeFactory<ReplaceData>::make(access, table(), expressions[0], query(), original_table(), projections(), filter, write());
}
bool ReplaceData::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ReplaceData &>(plan);
    if (!same_row_level_parameters(other) || !(projections() == other.projections()) ||
            bool(write()) != bool(other.write())) return false;
    if (write() && !CurrentAccess::get().same_identity(write(), other.write())) return false;
    const auto a = group_filter_condition(), b = other.group_filter_condition();
    return a.has_value() == b.has_value() && (!a || (*a)->fast_equals(**b));
}
size_t ReplaceData::parameter_hash() const {
    auto hash = row_level_parameter_hash();
    if (auto filter = group_filter_condition()) hash = hash * 31U + (*filter)->hash_code();
    return hash;
}
std::string ReplaceData::arg_string(int32_t maximum) const { return write_args(*this, maximum); }
WriteDelta::GCArgs WriteDelta::prepare(PlanningOwnerAccess &access, Ptr table, Expression::Ptr condition,
        Ptr query, Ptr original, WriteDeltaProjections projections, connector::DeltaWrite::Ptr write) {
    return {prepare_row_level(access, table, condition, query, original), {qualify_native(std::move(projections)), access.member(write)}};
}
connector::SupportsDelta::Ptr WriteDelta::delta_operation() const {
    auto result = CurrentAccess::get().cast<const connector::SupportsDelta>(operation());
    if (!result) throw std::logic_error("WriteDelta row-level operation does not support deltas");
    return result;
}
bool WriteDelta::output_resolved() const {
    require_output_scope(*this);
    if (!operation_resolved()) return false;
    const auto operation = delta_operation();
    const auto row = optional_schema_attributes(row_projection_schema());
    const auto expected = operation->command() == connector::RowLevelOperation::Command::DELETE ? Attributes{} : table()->output();
    if (!skips_schema(table()) && !are_compatible(row, expected)) return false;
    Attributes ids;
    for (auto named : resolve_connector_references(operation->row_id(), original_table())) {
        auto attribute = CurrentAccess::get().cast<const AttributeReference>(named);
        if (!attribute) throw std::logic_error("row ID reference must resolve to AttributeReference");
        ids.push_back(attribute);
    }
    if (!are_compatible(schema_attributes(row_id_projection_schema()), ids)) return false;
    auto metadata = projected_metadata_attrs();
    for (auto &attribute : metadata) {
        bool preserve = false;
        using Command = connector::RowLevelOperation::Command;
        if (operation->command() == Command::DELETE) {
            preserve = MetadataAttribute::is_preserved_on_delete(*attribute);
        } else if (operation->represent_update_as_delete_and_insert()) {
            preserve = MetadataAttribute::is_preserved_on_delete(*attribute) && MetadataAttribute::is_preserved_on_reinsert(*attribute);
        } else if (operation->command() == Command::UPDATE) {
            preserve = MetadataAttribute::is_preserved_on_update(*attribute);
        } else {
            preserve = MetadataAttribute::is_preserved_on_delete(*attribute) && MetadataAttribute::is_preserved_on_update(*attribute);
        }
        if (!preserve) attribute = attribute->with_nullability(true);
    }
    return are_compatible(optional_schema_attributes(metadata_projection_schema()), metadata);
}
LogicalPlan::Ptr WriteDelta::with_new_query(Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<WriteDelta>::make(access, table(), condition(), query, original_table(), projections(), write());
}
LogicalPlan::Ptr WriteDelta::with_new_table(Ptr table) const {
    auto access = CurrentAccess::get();
    return NodeFactory<WriteDelta>::make(access, table, condition(), query(), original_table(), projections(), write());
}
LogicalPlan::Ptr WriteDelta::with_write_and_query(connector::DeltaWrite::Ptr write, Ptr query) const {
    auto access = CurrentAccess::get();
    return NodeFactory<WriteDelta>::make(access, table(), condition(), query, original_table(), projections(), write);
}
PlanningBorrow<const Command> WriteDelta::store_analyzed_query() const { return CurrentAccess::get().cast<const Command>(self()); }
LogicalPlan::Ptr WriteDelta::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("WriteDelta query child arity");
    return with_new_query(children[0]);
}
LogicalPlan::Ptr WriteDelta::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != 1) throw std::invalid_argument("WriteDelta condition arity");
    auto access = CurrentAccess::get();
    return NodeFactory<WriteDelta>::make(access, table(), expressions[0], query(), original_table(), projections(), write());
}
bool WriteDelta::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const WriteDelta &>(plan);
    return same_row_level_parameters(other) && projections() == other.projections() &&
        bool(write()) == bool(other.write()) && (!write() || CurrentAccess::get().same_identity(write(), other.write()));
}
std::string WriteDelta::arg_string(int32_t maximum) const { return write_args(*this, maximum); }
DeleteFromTable::GCArgs DeleteFromTable::prepare(PlanningOwnerAccess &access, Ptr table, Expression::Ptr condition) {
    if (!table || !condition) throw std::invalid_argument("DeleteFromTable requires its table and condition");
    return {capture_origin(), prepare_children(access, {table}), access.member(condition)};
}
LogicalPlan::Ptr DeleteFromTable::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("DeleteFromTable table child arity");
    auto access = CurrentAccess::get();
    return NodeFactory<DeleteFromTable>::make(access, children[0], condition());
}
LogicalPlan::Ptr DeleteFromTable::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != 1) throw std::invalid_argument("DeleteFromTable condition arity");
    auto access = CurrentAccess::get();
    return NodeFactory<DeleteFromTable>::make(access, table(), expressions[0]);
}
bool DeleteFromTable::same_parameters(const LogicalPlan &plan) const {
    return condition()->fast_equals(*static_cast<const DeleteFromTable &>(plan).condition());
}
DeleteFromTableWithFilters::GCArgs DeleteFromTableWithFilters::prepare(PlanningOwnerAccess &access, Ptr table, Predicates conditions) {
    if (!table) throw std::invalid_argument("DeleteFromTableWithFilters requires its table");
    for (const auto &condition : conditions) if (!condition) throw std::invalid_argument("metadata delete requires actual predicates");
    return {capture_origin(), prepare_children(access, {}), {access.member(table), FieldCodec<Predicates>::store(access, conditions)}};
}
LogicalPlan::Ptr DeleteFromTableWithFilters::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("DeleteFromTableWithFilters is a logical leaf");
    auto access = CurrentAccess::get();
    return NodeFactory<DeleteFromTableWithFilters>::make(access, table(), condition());
}
LogicalPlan::Ptr DeleteFromTableWithFilters::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("metadata delete has no Catalyst expression fields");
    return copy_with_children({});
}
bool DeleteFromTableWithFilters::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DeleteFromTableWithFilters &>(plan);
    if (!table()->fast_equals(*other.table())) return false;
    const auto a = condition(), b = other.condition();
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!CurrentAccess::get().same_identity(a[i], b[i])) return false;
    return true;
}
}
