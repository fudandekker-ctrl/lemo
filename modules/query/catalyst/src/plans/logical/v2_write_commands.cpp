#include "lemo/catalyst/plans/logical/write_schema_compatibility.hpp"
#include "lemo/catalyst/plans/logical/catalog_metadata_description.hpp"
// Spark 4.0.1 v2Commands.scala write/row-level logical models; Apache-2.0.
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/plans/logical/resolve_connector_references.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <duckdb/common/types.hpp>
#include "lemo/sql/internal/sql_conf.hpp"
#include <regex>
#include <locale>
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
}
V2WriteCommand::GCBase V2WriteCommand::prepare_write(PlanningOwnerAccess &access, Ptr table, Ptr query, bool by_name) {
    require_named(table);
    if (!query) throw std::invalid_argument("V2 write requires its actual query");
    return {capture_origin(), prepare_children(access, {query}), {access.member(table), by_name, std::nullopt}};
}
bool V2WriteCommand::are_compatible(const Attributes &input, const Attributes &output) {
    if (input.size() != output.size()) return false;
    for (size_t i = 0; i < input.size(); ++i) {
        const auto a = input[i], b = output[i];
        if (!a || !b) throw std::invalid_argument("null V2 write schema attribute");
        constexpr const char *key = "__CHAR_VARCHAR_TYPE_STRING";
        const auto input_metadata = a->metadata();
        if (input_metadata.contains(key)) {
            (void)input_metadata.get<std::string>(key);
            throw UnsupportedMetadataOperation("V2 write raw CHAR/VARCHAR schema requires qualified original-type parsing");
        }
        const auto in_type = a->data_type(); const auto in_facts = a->type_annotations();
        const auto output_metadata = b->metadata();
        if (output_metadata.contains(key)) {
            (void)output_metadata.get<std::string>(key);
            throw UnsupportedMetadataOperation("V2 write raw CHAR/VARCHAR schema requires qualified original-type parsing");
        }
        const auto out_type = b->data_type(); const auto out_facts = b->type_annotations();
        // Source resolves effective data types before the name/type/NULL tests.
        // Raw declarations are parsed types in Spark, never comparable strings.
        if (a->name() != b->name() || !write_schema_description::compatible_type(in_type, out_type, in_facts, out_facts) ||
                (!b->nullable() && a->nullable())) return false;
    }
    return true;
}
bool V2WriteCommand::resolved() const {
    auto &cached = fields_.get<2>();
    if (!cached) {
        const bool value = table()->resolved() && query()->resolved() && output_resolved();
        if (!cached) cached = value;
    }
    return *cached;
}
bool V2WriteCommand::output_resolved() const {
    require_output_scope(*this);
    if (skips_schema(table())) return true;
    // Scala evaluates query.output before table.output; C++ function arguments
    // do not establish that order when either descriptor accessor can throw.
    const auto input = query()->output();
    const auto output = table()->output();
    return are_compatible(input, output);
}
BatchV2WriteCommand::GCBase BatchV2WriteCommand::prepare_batch(PlanningOwnerAccess &access, Ptr table, Ptr query,
        V2WriteOptions options, bool by_name, connector::Write::Ptr write, std::optional<Ptr> analyzed) {
    if (analyzed && !*analyzed) throw std::invalid_argument("V2 write analyzedQuery must be a non-null plan when present");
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
namespace {
// Compiler diagnostics only. Native ordered maps and opaque Write identities
// replace Scala collection/object spelling, without invoking a write provider.
std::string batch_options_json(const V2WriteOptions &options) {
    std::string result = "{";
    for (const auto &entry : options) {
        if (result.size() > 1) result += ',';
        result += AnyTreeNode::quote_json(entry.first) + ':' + AnyTreeNode::quote_json(entry.second);
    }
    return result + '}';
}
std::string batch_write_identity(connector::Write::Ptr write) {
    return write ? "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(write)) + '}' : "null";
}
V2WriteOptions batch_redacted_options(V2WriteOptions options) {
    const auto conf = sql::internal::SQLConf::get();
    const auto redact = [&](const std::string &key, const std::string &source_default, const std::string &native_pattern) {
        const auto configured = conf->get_conf_string(key, source_default).value_or(source_default);
        if (!configured.empty() && configured != source_default)
            throw UnsupportedMetadataOperation("custom Java SQLConf option redaction regex is not qualified");
        std::regex pattern; pattern.imbue(std::locale::classic());
        pattern.assign(configured.empty() ? "" : native_pattern, std::regex::ECMAScript | std::regex::icase);
        for (auto &entry : options)
            if (std::regex_search(entry.first, pattern) || std::regex_search(entry.second, pattern))
                entry.second = "*********(redacted)";
    };
    redact("spark.sql.redaction.options.regex", "(?i)url", "url");
    redact("spark.redaction.regex", "(?i)secret|password|token|access[.]?key", "secret|password|token|access[.]?key");
    return options;
}
std::string batch_write_arg_string(const BatchV2WriteCommand &command, int32_t maximum, Expression::Ptr expression = {}) {
    auto access = CurrentAccess::get(); std::string result;
    const auto add = [&](const std::string &value) { if (!result.empty()) result += ", "; result += value; };
    // TreeNode.argString omits children by identity, unlike clone's structural
    // containsChild test. analyzedQuery can alias query or be a distinct equal plan.
    if (!access.same_identity(command.table(), command.query())) add(command.table()->simple_string(maximum));
    if (expression) add(expression->simple_string(maximum));
    if (!command.write_options().empty()) {
        const auto options = batch_redacted_options(command.write_options());
        const auto count = std::min(options.size(), diagnostic_field_count(maximum));
        std::string text = "["; size_t i = 0;
        for (const auto &entry : options) { if (i++ == count) break; if (i > 1) text += ", "; text += entry.first + '=' + entry.second; }
        if (diagnostic_fields_truncated(options.size(), maximum)) {
            if (count) text += ", ";
            text += "... " + std::to_string(options.size() - count) + " more fields";
        }
        add(text + ']');
    }
    add(command.is_by_name() ? "true" : "false");
    if (command.write()) add(batch_write_identity(command.write()));
    if (auto analyzed = command.analyzed_query(); analyzed && !access.same_identity(*analyzed, command.query())) add((*analyzed)->simple_string(maximum));
    return result;
}
}
std::string AppendData::arg_string(int32_t maximum) const { return batch_write_arg_string(*this, maximum); }
std::string AppendData::code_arguments() const {
    const auto analyzed = analyzed_query();
    return table()->as_code() + ',' + query()->as_code() + ',' + batch_options_json(write_options()) + ',' +
        (is_by_name() ? "true" : "false") + ',' + batch_write_identity(write()) + ',' +
        (analyzed ? "Some(" + (*analyzed)->as_code() + ')' : "None");
}
AppendData::JsonFields AppendData::json_fields() const {
    const auto analyzed = analyzed_query();
    return {{"table", table()->to_json()}, {"query", query()->to_json()}, {"writeOptions", batch_options_json(write_options())},
        {"isByName", is_by_name() ? "true" : "false"}, {"write", batch_write_identity(write())},
        {"analyzedQuery", analyzed ? (*analyzed)->to_json() : "null"}};
}
LogicalPlan::Ptr AppendData::clone() const {
    return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
        auto access = CurrentAccess::get();
        const auto new_table = contains_child(table()) ? table()->clone() : table();
        const auto new_query = query()->clone();
        auto analyzed = analyzed_query();
        if (analyzed && contains_child(*analyzed)) analyzed = (*analyzed)->clone();
        const auto result = NodeFactory<AppendData>::make(access, new_table, new_query,
            write_options(), is_by_name(), write(), analyzed);
        result->copy_tags_from(*this);
        // Preserve AnalysisHelper.clone in addition to TreeNode Product clone.
        if (this->analyzed()) result->set_analyzed();
        return result;
    });
}
OverwriteByExpression::GCArgs OverwriteByExpression::prepare(PlanningOwnerAccess &access, Ptr table,
        Expression::Ptr expression, Ptr query, V2WriteOptions options, bool by_name, connector::Write::Ptr write,
        std::optional<Ptr> analyzed) {
    if (!expression) throw std::invalid_argument("OverwriteByExpression requires its delete expression");
    return {prepare_batch(access, table, query, std::move(options), by_name, write, analyzed), access.member(expression)};
}
bool OverwriteByExpression::resolved() const {
    if (!resolved_cache_) {
        const bool value = table()->resolved() && query()->resolved() && output_resolved() && delete_expr()->resolved();
        if (!resolved_cache_) resolved_cache_ = value;
    }
    return *resolved_cache_;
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
std::string OverwriteByExpression::arg_string(int32_t maximum) const {
    return batch_write_arg_string(*this, maximum, delete_expr());
}
std::string OverwriteByExpression::code_arguments() const {
    const auto analyzed = analyzed_query();
    return table()->as_code() + ',' + delete_expr()->as_code() + ',' + query()->as_code() + ',' + batch_options_json(write_options()) + ',' +
        (is_by_name() ? "true" : "false") + ',' + batch_write_identity(write()) + ',' +
        (analyzed ? "Some(" + (*analyzed)->as_code() + ')' : "None");
}
OverwriteByExpression::JsonFields OverwriteByExpression::json_fields() const {
    const auto analyzed = analyzed_query();
    return {{"table", table()->to_json()}, {"deleteExpr", delete_expr()->to_json()}, {"query", query()->to_json()},
        {"writeOptions", batch_options_json(write_options())}, {"isByName", is_by_name() ? "true" : "false"},
        {"write", batch_write_identity(write())}, {"analyzedQuery", analyzed ? (*analyzed)->to_json() : "null"}};
}
LogicalPlan::Ptr OverwriteByExpression::clone() const {
    return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
        auto access = CurrentAccess::get();
        const auto new_table = contains_child(table()) ? table()->clone() : table();
        const auto new_query = query()->clone();
        auto analyzed = analyzed_query();
        if (analyzed && contains_child(*analyzed)) analyzed = (*analyzed)->clone();
        // Expression is a non-child Product field in this LogicalPlan tree.
        const auto result = NodeFactory<OverwriteByExpression>::make(access, new_table, delete_expr(), new_query,
            write_options(), is_by_name(), write(), analyzed);
        result->copy_tags_from(*this);
        // Preserve AnalysisHelper.clone in addition to TreeNode Product clone.
        if (this->analyzed()) result->set_analyzed();
        return result;
    });
}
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
std::string OverwritePartitionsDynamic::arg_string(int32_t maximum) const { return batch_write_arg_string(*this, maximum); }
std::string OverwritePartitionsDynamic::code_arguments() const {
    return table()->as_code() + ',' + query()->as_code() + ',' + batch_options_json(write_options()) + ',' +
        (is_by_name() ? "true" : "false") + ',' + batch_write_identity(write());
}
OverwritePartitionsDynamic::JsonFields OverwritePartitionsDynamic::json_fields() const {
    // Exactly five source fields: this command has no analyzedQuery/V1 fallback.
    return {{"table", table()->to_json()}, {"query", query()->to_json()}, {"writeOptions", batch_options_json(write_options())},
        {"isByName", is_by_name() ? "true" : "false"}, {"write", batch_write_identity(write())}};
}
LogicalPlan::Ptr OverwritePartitionsDynamic::clone() const {
    return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
        auto access = CurrentAccess::get();
        const auto new_table = contains_child(table()) ? table()->clone() : table();
        const auto new_query = query()->clone();
        const auto result = NodeFactory<OverwritePartitionsDynamic>::make(access, new_table, new_query,
            write_options(), is_by_name(), write());
        result->copy_tags_from(*this);
        // Preserve AnalysisHelper.clone in addition to TreeNode Product clone.
        if (this->analyzed()) result->set_analyzed();
        return result;
    });
}
RowLevelWrite::GCBase RowLevelWrite::prepare_row_level(PlanningOwnerAccess &access, Ptr table,
        Expression::Ptr condition, Ptr query, Ptr original, bool by_name) {
    require_named(original);
    if (!condition) throw std::invalid_argument("Row-level write requires its original condition");
    return {prepare_write(access, table, query, by_name), {access.member(condition), access.member(original)}};
}
connector::RowLevelOperation::Ptr RowLevelWrite::resolve_table_operation() const {
    auto access = CurrentAccess::get();
    auto relation = table();
    // Source concrete nodes eliminate aliases then match a root operation table.
    while (auto alias = access.cast<const SubqueryAlias>(relation)) relation = alias->child();
    if (auto source = access.cast<const DataSourceV2Relation>(relation)) {
        if (auto operation_table = access.cast<const connector::RowLevelOperationTable>(source->table())) {
            if (auto operation = operation_table->operation()) return operation;
        }
    }
    throw AnalysisException("_LEGACY_ERROR_TEMP_3057", "", {{"table", table()->tree_string()}},
        origin(), "Cannot obtain row-level operation from " + table()->simple_string());
}
bool RowLevelWrite::operation_resolved() const {
    const auto attribute = query()->output().at(0);
    return attribute->name() == RowDeltaUtils::OPERATION_COLUMN &&
        attribute->data_type() == duckdb::LogicalType::INTEGER && !attribute->nullable();
}
LogicalPlan::Attributes RowLevelWrite::projected_metadata_attrs() const {
    Attributes result;
    const auto references = operation()->required_metadata_attributes();
    const auto original = original_table();
    for (auto named : resolve_connector_references(references, original)) {
        auto attribute = CurrentAccess::get().cast<const AttributeReference>(named);
        if (!attribute) throw std::logic_error("row-level metadata reference must resolve to AttributeReference");
        result.push_back(attribute);
    }
    return result;
}
bool RowLevelWrite::same_row_level_parameters(const RowLevelWrite &other) const {
    return is_by_name() == other.is_by_name() && table()->fast_equals(*other.table()) && condition()->fast_equals(*other.condition()) &&
        original_table()->fast_equals(*other.original_table());
}
size_t RowLevelWrite::row_level_parameter_hash() const {
    return ((table()->hash_code() * 31U + condition()->hash_code()) * 31U + original_table()->hash_code()) * 31U + size_t(is_by_name());
}
ReplaceData::GCArgs ReplaceData::prepare(PlanningOwnerAccess &access, Ptr table, Expression::Ptr condition,
        Ptr query, Ptr original, ReplaceDataProjections projections, std::optional<Expression::Ptr> filter,
        connector::Write::Ptr write) {
    if (filter && !*filter) throw std::invalid_argument("ReplaceData groupFilterCondition must be a non-null expression when present");
    return {prepare_row_level(access, table, condition, query, original),
        {qualify_native(std::move(projections)), access.member(filter ? *filter : Expression::Ptr{}), access.member(write)}};
}
connector::RowLevelOperation::Ptr ReplaceData::operation() const {
    auto access = CurrentAccess::get();
    if (!operation_) operation_ = access.member(resolve_table_operation());
    return access.local(operation_);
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
namespace {
std::string projecting_row_json(const ProjectingInternalRow &row) {
    std::string ordinals = "[";
    for (auto ordinal : row.col_ordinals) { if (ordinals.size() > 1) ordinals += ','; ordinals += std::to_string(ordinal); }
    return "{\"schema\":" + catalog_metadata_description::schema(row.schema.fields) + ",\"colOrdinals\":" + ordinals + "]}";
}
std::string replace_projections_json(const ReplaceDataProjections &projections) {
    return "{\"rowProjection\":" + projecting_row_json(projections.row_projection) + ",\"metadataProjection\":" +
        (projections.metadata_projection ? projecting_row_json(*projections.metadata_projection) : "null") + '}';
}
size_t projecting_row_hash(const ProjectingInternalRow &row) {
    size_t hash = row.schema.fields.size();
    for (const auto &field : row.schema.fields) hash = hash * 31U + field.hash_code();
    hash = hash * 31U + row.col_ordinals.size();
    for (auto ordinal : row.col_ordinals) hash = hash * 31U + std::hash<int32_t>{}(ordinal);
    return hash;
}
size_t replace_projections_hash(const ReplaceDataProjections &projections) {
    auto hash = projecting_row_hash(projections.row_projection) * 31U + size_t(projections.metadata_projection.has_value());
    if (projections.metadata_projection) hash = hash * 31U + projecting_row_hash(*projections.metadata_projection);
    return hash;
}
std::string row_write_arg_string(const RowLevelWrite &command, connector::Write::Ptr write, int32_t maximum) {
    std::string result;
    if (!CurrentAccess::get().same_identity(command.table(), command.query())) result = command.table()->simple_string(maximum);
    if (write) { if (!result.empty()) result += ", "; result += batch_write_identity(write); }
    return result;
}
}
size_t ReplaceData::parameter_hash() const {
    auto hash = row_level_parameter_hash() * 31U + replace_projections_hash(projections());
    if (auto filter = group_filter_condition()) hash = hash * 31U + (*filter)->hash_code();
    if (write()) hash = hash * 31U + CurrentAccess::get().identity_hash(write());
    return hash;
}
std::string ReplaceData::arg_string(int32_t maximum) const { return row_write_arg_string(*this, write(), maximum); }
std::string ReplaceData::code_arguments() const {
    const auto filter = group_filter_condition();
    return table()->as_code() + ',' + condition()->as_code() + ',' + query()->as_code() + ',' + original_table()->as_code() +
        ",ReplaceDataProjections(" + replace_projections_json(projections()) + ")," +
        (filter ? "Some(" + (*filter)->as_code() + ')' : "None") + ',' + batch_write_identity(write());
}
ReplaceData::JsonFields ReplaceData::json_fields() const {
    const auto filter = group_filter_condition();
    return {{"table", table()->to_json()}, {"condition", condition()->to_json()}, {"query", query()->to_json()},
        {"originalTable", original_table()->to_json()}, {"projections", replace_projections_json(projections())},
        {"groupFilterCondition", filter ? (*filter)->to_json() : "null"}, {"write", batch_write_identity(write())}};
}
LogicalPlan::Ptr ReplaceData::clone() const {
    return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
        auto access = CurrentAccess::get();
        const auto new_table = contains_child(table()) ? table()->clone() : table();
        const auto new_query = query()->clone();
        const auto new_original = contains_child(original_table()) ? original_table()->clone() : original_table();
        const auto result = NodeFactory<ReplaceData>::make(access, new_table, condition(), new_query, new_original,
            projections(), group_filter_condition(), write());
        result->copy_tags_from(*this);
        if (this->analyzed()) result->set_analyzed();
        return result;
    });
}
WriteDelta::GCArgs WriteDelta::prepare(PlanningOwnerAccess &access, Ptr table, Expression::Ptr condition,
        Ptr query, Ptr original, WriteDeltaProjections projections, connector::DeltaWrite::Ptr write) {
    return {prepare_row_level(access, table, condition, query, original), {qualify_native(std::move(projections)), access.member(write)}};
}
connector::RowLevelOperation::Ptr WriteDelta::operation() const { return delta_operation(); }
connector::SupportsDelta::Ptr WriteDelta::delta_operation() const {
    auto access = CurrentAccess::get();
    if (!operation_) {
        auto result = access.cast<const connector::SupportsDelta>(resolve_table_operation());
        if (!result) throw std::logic_error("WriteDelta row-level operation does not support deltas");
        operation_ = access.member(result);
    }
    return access.local(operation_);
}
bool WriteDelta::output_resolved() const {
    require_output_scope(*this);
    if (!operation_resolved()) return false;
    const auto operation = delta_operation();
    const auto expected = operation->command() == connector::RowLevelOperation::Command::DELETE ? Attributes{} : table()->output();
    const auto row = optional_schema_attributes(row_projection_schema());
    if (!skips_schema(table()) && !are_compatible(row, expected)) return false;
    Attributes ids;
    const auto row_ids = operation->row_id();
    const auto original = original_table();
    for (auto named : resolve_connector_references(row_ids, original)) {
        auto attribute = CurrentAccess::get().cast<const AttributeReference>(named);
        if (!attribute) throw std::logic_error("row ID reference must resolve to AttributeReference");
        ids.push_back(attribute);
    }
    if (!are_compatible(schema_attributes(row_id_projection_schema()), ids)) return false;
    auto metadata = projected_metadata_attrs();
    for (auto &attribute : metadata) {
        bool preserve = false;
        using Command = connector::RowLevelOperation::Command;
        const auto command = operation->command();
        switch (command) {
        case Command::DELETE:
            preserve = MetadataAttribute::is_preserved_on_delete(*attribute);
            break;
        case Command::UPDATE:
        case Command::MERGE:
            if (operation->represent_update_as_delete_and_insert()) {
                preserve = MetadataAttribute::is_preserved_on_delete(*attribute) && MetadataAttribute::is_preserved_on_reinsert(*attribute);
            } else if (command == Command::UPDATE) {
                preserve = MetadataAttribute::is_preserved_on_update(*attribute);
            } else {
                preserve = MetadataAttribute::is_preserved_on_delete(*attribute) && MetadataAttribute::is_preserved_on_update(*attribute);
            }
            break;
        default:
            throw std::invalid_argument("unknown delta row-level command");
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
namespace {
std::string delta_projections_json(const WriteDeltaProjections &projections) {
    return "{\"rowProjection\":" + (projections.row_projection ? projecting_row_json(*projections.row_projection) : "null") +
        ",\"rowIdProjection\":" + projecting_row_json(projections.row_id_projection) + ",\"metadataProjection\":" +
        (projections.metadata_projection ? projecting_row_json(*projections.metadata_projection) : "null") + '}';
}
size_t delta_projections_hash(const WriteDeltaProjections &projections) {
    size_t hash = size_t(projections.row_projection.has_value());
    if (projections.row_projection) hash = hash * 31U + projecting_row_hash(*projections.row_projection);
    hash = hash * 31U + projecting_row_hash(projections.row_id_projection);
    hash = hash * 31U + size_t(projections.metadata_projection.has_value());
    if (projections.metadata_projection) hash = hash * 31U + projecting_row_hash(*projections.metadata_projection);
    return hash;
}
}
size_t WriteDelta::parameter_hash() const {
    auto hash = row_level_parameter_hash() * 31U + delta_projections_hash(projections());
    if (write()) hash = hash * 31U + CurrentAccess::get().identity_hash(write());
    return hash;
}
std::string WriteDelta::arg_string(int32_t maximum) const { return row_write_arg_string(*this, write(), maximum); }
std::string WriteDelta::code_arguments() const {
    return table()->as_code() + ',' + condition()->as_code() + ',' + query()->as_code() + ',' + original_table()->as_code() +
        ",WriteDeltaProjections(" + delta_projections_json(projections()) + ")," + batch_write_identity(write());
}
WriteDelta::JsonFields WriteDelta::json_fields() const {
    return {{"table", table()->to_json()}, {"condition", condition()->to_json()}, {"query", query()->to_json()},
        {"originalTable", original_table()->to_json()}, {"projections", delta_projections_json(projections())}, {"write", batch_write_identity(write())}};
}
LogicalPlan::Ptr WriteDelta::clone() const {
    return CurrentOrigin::with_origin(origin(), [&]() -> Ptr {
        auto access = CurrentAccess::get();
        const auto new_table = contains_child(table()) ? table()->clone() : table();
        const auto new_query = query()->clone();
        const auto new_original = contains_child(original_table()) ? original_table()->clone() : original_table();
        const auto result = NodeFactory<WriteDelta>::make(access, new_table, condition(), new_query, new_original, projections(), write());
        result->copy_tags_from(*this);
        if (this->analyzed()) result->set_analyzed();
        return result;
    });
}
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
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->equals(*b[i])) return false;
    return true;
}
size_t DeleteFromTableWithFilters::parameter_hash() const {
    size_t hash = table()->hash_code() * 31U + 1U;
    for (const auto &predicate : condition()) hash = hash * 31U + predicate->hash_code();
    return hash;
}
namespace {
std::vector<std::string> delete_filter_descriptions(const DeleteFromTableWithFilters::Predicates &predicates) {
    std::vector<std::string> result;
    result.reserve(predicates.size());
    for (const auto &predicate : predicates) result.push_back(predicate->describe());
    return result;
}
std::string delete_filter_sequence(const std::vector<std::string> &values, int32_t maximum) {
    const auto count = std::min(values.size(), diagnostic_field_count(maximum));
    std::string result = "[";
    for (size_t i = 0; i < count; ++i) { if (i) result += ", "; result += values[i]; }
    if (diagnostic_fields_truncated(values.size(), maximum)) {
        if (count) result += ", ";
        result += "... " + std::to_string(values.size() - count) + " more fields";
    }
    return result + ']';
}
}
std::string DeleteFromTableWithFilters::arg_string(int32_t maximum) const {
    auto result = table()->simple_string(maximum);
    const auto predicates = condition();
    if (!predicates.empty()) {
        // Source formatArg maps the strict Seq before applying maxFields.
        const auto descriptions = delete_filter_descriptions(predicates);
        result += ", " + delete_filter_sequence(descriptions, maximum);
    }
    return result;
}
std::string DeleteFromTableWithFilters::code_arguments() const {
    const auto table_code = table()->as_code();
    const auto descriptions = delete_filter_descriptions(condition());
    std::string sequence = "[";
    for (const auto &description : descriptions) { if (sequence.size() > 1) sequence += ", "; sequence += description; }
    return table_code + ", " + sequence + ']';
}
DeleteFromTableWithFilters::JsonFields DeleteFromTableWithFilters::json_fields() const {
    // TreeNode JSON intentionally omits nonempty Seq[Java Predicate]: these
    // descriptors are neither TreeNode, Partitioning, DataType nor Product.
    // The empty Seq is encoded as [] by the earlier children/forall branch.
    return {{"table", table()->to_json()}, {"condition", condition().empty() ? "[]" : "null"}};
}

}
