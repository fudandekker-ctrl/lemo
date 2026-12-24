#include "lemo/cli/metadata_view_command_host.hpp"

#include "lemo/catalog/metadata_client.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/string_util.hpp>
#include <unordered_set>

namespace lemo {
namespace c = catalyst;
namespace e = execution;
namespace {
std::optional<MetadataViewHead> current_view(MetadataClient &client, const MetadataTable &name) {
    try {
        return client.load_view(name).head;
    } catch (const MetadataError &error) {
        if (error.code != MetadataErrorCode::NotFound) throw;
        return {};
    }
}

MetadataViewDefinition make_definition(const AuthorizedViewWrite &target, const c::LogicalPlan::Ptr &query,
        const std::string &sql, const e::command::CreateViewCommand::UserColumns &columns,
        const std::vector<std::string> &temporary_functions, MetadataProperties properties) {
    if (sql.empty() || !query->resolved())
        throw e::UnsupportedQueryExecutionPath("persistent view requires analyzed SQL and its original text");
    if (!temporary_functions.empty())
        throw e::UnsupportedQueryExecutionPath("persistent view cannot reference temporary functions");
    auto access = e::CurrentAccess::get();
    query->foreach_with_subqueries([&](const c::LogicalPlan::Ptr &node) {
        if (const auto view = access.cast<const c::View>(node); view && view->is_temp_view())
            throw e::UnsupportedQueryExecutionPath("persistent view cannot reference temporary views");
    });

    const auto &output = query->output();
    if (!columns.empty() && columns.size() != output.size())
        throw e::UnsupportedQueryExecutionPath("view column aliases must match the definition output");
    const auto conf = sql::internal::SQLConf::get();
    properties["view.sqlConfig.spark.sql.caseSensitive"] = conf->case_sensitive_analysis() ? "true" : "false";
    properties["view.sqlConfig.spark.sql.ansi.enabled"] = conf->ansi_enabled() ? "true" : "false";
    properties["view.sqlConfig.spark.sql.session.timeZone"] = conf->session_local_time_zone();

    LogicalSchema schema;
    std::unordered_set<std::string> names;
    for (size_t index = 0; index < output.size(); ++index) {
        const auto attribute = output[index];
        if (attribute->metadata().contains(c::auto_generated_alias))
            throw e::UnsupportedQueryExecutionPath("persistent view output requires explicit names for expressions");
        const auto name = columns.empty() ? attribute->name() : columns[index].first;
        const auto key_name = conf->case_sensitive_analysis() ? name : duckdb::StringUtil::Lower(name);
        if (!names.insert(key_name).second)
            throw e::UnsupportedQueryExecutionPath("duplicate persistent view column: " + name);
        const auto key = std::to_string(index);
        properties["view.query.out.col." + key] = attribute->name();
        if (!columns.empty() && columns[index].second)
            properties["lemo.view.column-comment." + key] = *columns[index].second;
        schema.push_back({static_cast<uint32_t>(index + 1), name, encode_duckdb_type(attribute->data_type()),
            attribute->nullable()});
    }
    properties["view.query.out.numCols"] = std::to_string(output.size());
    return {sql, "duckdb", target.default_catalog, target.default_namespace, std::move(schema), std::move(properties)};
}

std::string schema_mode(c::ViewSchemaMode mode) {
    switch (mode) {
    case c::ViewSchemaMode::Binding: return "BINDING";
    case c::ViewSchemaMode::Compensation: return "COMPENSATION";
    case c::ViewSchemaMode::TypeEvolution: return "TYPE EVOLUTION";
    case c::ViewSchemaMode::Evolution: return "EVOLUTION";
    case c::ViewSchemaMode::Unsupported: return {};
    }
    throw e::UnsupportedQueryExecutionPath("unknown view schema mode");
}
} // namespace

std::optional<c::CatalogTable> load_metadata_view(const Endpoint &endpoint, const MetadataTable &authorized_view,
        const c::TableIdentifier &logical_name) {
    MetadataClient client(endpoint);
    const auto snapshot = [&]() -> std::optional<MetadataViewSnapshot> {
        try {
            return client.load_current_view(authorized_view);
        } catch (const MetadataError &failure) {
            if (failure.code != MetadataErrorCode::NotFound) throw;
            return {};
        }
    }();
    if (!snapshot) return {};
    if (!snapshot->current || snapshot->head.view_id.empty() || snapshot->head.metadata.empty())
        throw MetadataError(MetadataErrorCode::Unsupported, "view metadata response lacks a typed current version");

    const auto &version = *snapshot->current;
    auto properties = version.properties;
    properties["lemo.view.id"] = snapshot->head.view_id;
    properties["lemo.view.metadata"] = snapshot->head.metadata;
    const auto default_catalog = version.default_catalog.value_or(logical_name.catalog.value_or(""));
    if (default_catalog.empty())
        throw MetadataError(MetadataErrorCode::Validation, "view resolution requires its catalog");
    std::vector<std::string> resolution_scope{default_catalog};
    resolution_scope.insert(resolution_scope.end(), version.default_namespace.begin(), version.default_namespace.end());
    properties["view.catalogAndNamespace.numParts"] = std::to_string(resolution_scope.size());
    for (size_t index = 0; index < resolution_scope.size(); ++index)
        properties["view.catalogAndNamespace.part." + std::to_string(index)] = resolution_scope[index];

    const auto property = [&](const std::string &name) -> std::optional<std::string> {
        const auto found = properties.find(name);
        return found == properties.end() ? std::nullopt : std::optional<std::string>(found->second);
    };
    c::PlanSchema schema;
    for (size_t index = 0; index < version.schema.size(); ++index) {
        const auto &column = version.schema[index];
        c::MetadataBuilder metadata;
        if (const auto comment = property("lemo.view.column-comment." + std::to_string(index)))
            metadata.put("comment", *comment);
        schema.fields.push_back({column.name, decode_duckdb_type(column.type), column.nullable, metadata.build(), {}});
    }

    std::optional<std::string> definition;
    for (const auto &representation : version.representations) {
        if (!duckdb::StringUtil::CIEquals(representation.dialect, "duckdb")) continue;
        if (definition) throw MetadataError(MetadataErrorCode::Validation, "multiple DuckDB view definitions");
        definition = representation.sql;
    }
    const auto comment = property("comment");
    const auto collation = property("lemo.view.collation");
    return c::CatalogTable(logical_name, c::CatalogTableType::VIEW, c::CatalogStorageFormat{},
        std::move(schema), {}, {}, {}, "", 0, 0, "", std::move(properties), {},
        definition, comment, collation, {}, false, true, {}, definition);
}

c::RelationResolutionSettings::LookupPersistentView make_metadata_view_lookup(
        e::PlanningOwnerAccess &access, Endpoint endpoint, AuthorizeViewLookup authorize) {
    if (!authorize || endpoint.host.empty() || endpoint.port == 0)
        throw std::invalid_argument("view lookup requires metadata endpoint and read authorization");
    using Capture = std::tuple<std::string, uint16_t, AuthorizeViewLookup>;
    return c::RelationResolutionSettings::LookupPersistentView::make(access,
        Capture{std::move(endpoint.host), endpoint.port, std::move(authorize)},
        [](e::PlanningOwnerAccess &, const Capture &capture, const c::TableIdentifier &name) {
            const auto authorized = std::get<2>(capture)(name);
            return load_metadata_view({std::get<0>(capture), std::get<1>(capture)}, authorized, name);
        });
}

MetadataViewCommandHost::Fields MetadataViewCommandHost::prepare(e::PlanningOwnerAccess &access,
        Endpoint endpoint, Authorize authorize) {
    if (!authorize) throw std::invalid_argument("view command host requires an authorization callback");
    if (endpoint.host.empty() || endpoint.port == 0)
        throw std::invalid_argument("view command host requires a metadata endpoint");
    return Fields({std::move(endpoint.host), endpoint.port, c::FieldCodec<Authorize>::store(access, authorize)});
}

AuthorizedViewWrite MetadataViewCommandHost::authorize(const c::TableIdentifier &name, ViewWriteIntent intent) const {
    if (!name.catalog || !name.database)
        throw e::UnsupportedQueryExecutionPath("metadata view host requires a qualified persistent view");
    auto access = e::CurrentAccess::get();
    return c::FieldRead<StoredAuthorize>::read(access, fields_.get<2>())(name, intent);
}

void MetadataViewCommandHost::create_view(const e::command::CreateViewCommand &command) const {
    if (!command.is_analyzed()) throw e::UnsupportedQueryExecutionPath("view command requires completed analysis");
    if (command.view_type() != c::ViewType::PersistedView)
        throw e::UnsupportedQueryExecutionPath("metadata view host requires a persistent view");
    const auto target = authorize(command.name(),
        command.replace() ? ViewWriteIntent::CreateOrReplace : ViewWriteIntent::Create);
    MetadataClient client(endpoint());
    auto properties = command.properties();
    for (const auto &property : properties)
        if (property.first.rfind("view.", 0) == 0 || property.first.rfind("lemo.view.", 0) == 0)
            throw e::UnsupportedQueryExecutionPath("view catalog properties are reserved");
    if (command.comment()) properties["comment"] = *command.comment();
    if (command.collation()) properties["lemo.view.collation"] = *command.collation();
    if (const auto mode = schema_mode(command.view_schema_mode()); !mode.empty()) properties["view.schemaMode"] = mode;
    auto definition = make_definition(target, command.plan(), command.original_text().value_or(""),
        command.user_specified_columns(), command.referred_temp_functions(), std::move(properties));
    if (command.replace()) definition.property_update = MetadataViewPropertyUpdate::Replace;
    const auto current = current_view(client, target.view);
    if (command.allow_existing() && (current || client.table_exists(target.view))) return;
    if (current && command.replace())
        check_cyclic_view_reference(command.plan(), command.name());
    try {
        (void)client.commit_view(target.view, definition, command.replace() ? current : std::nullopt);
    } catch (const MetadataError &failure) {
        if (!command.allow_existing() || failure.code != MetadataErrorCode::Conflict ||
            (!current_view(client, target.view) && !client.table_exists(target.view)))
            throw;
    }
}

void MetadataViewCommandHost::alter_view_as(const e::command::AlterViewAsCommand &command) const {
    if (!command.is_analyzed()) throw e::UnsupportedQueryExecutionPath("view command requires completed analysis");
    const auto target = authorize(command.name(), ViewWriteIntent::Alter);
    MetadataClient client(endpoint());
    const auto current = client.load_view(target.view).head;
    check_cyclic_view_reference(command.query(), command.name());
    auto definition = make_definition(target, command.query(), command.original_text(), {},
        command.referred_temp_functions(), {});
    definition.property_update = MetadataViewPropertyUpdate::RefreshDefinition;
    (void)client.commit_view(target.view, definition, current);
}
} // namespace lemo
