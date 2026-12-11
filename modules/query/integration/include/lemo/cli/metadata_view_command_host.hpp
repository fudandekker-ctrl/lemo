#pragma once

#include "lemo/catalog/metadata_model.hpp"
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/transport/endpoint.hpp"
#include "lemo/execution/command/create_view_command.hpp"

namespace lemo {

// The entry point supplies the authorized destination and the SQL resolution
// scope captured for this request.
struct AuthorizedViewWrite {
    MetadataTable view;
    std::optional<std::string> default_catalog;
    std::vector<std::string> default_namespace;
};

// The caller has already resolved and authorized the metadata target. The
// logical identity remains in the SessionCatalog naming domain.
std::optional<catalyst::CatalogTable> load_metadata_view(const Endpoint &, const MetadataTable &authorized_view,
    const catalyst::TableIdentifier &logical_name);

using AuthorizeViewLookup = catalyst::PlanningClosure<MetadataTable(const catalyst::TableIdentifier &)>;
catalyst::RelationResolutionSettings::LookupPersistentView make_metadata_view_lookup(
    execution::PlanningOwnerAccess &, Endpoint, AuthorizeViewLookup);

enum class ViewWriteIntent { Create, CreateOrReplace, Alter };

class MetadataViewCommandHost final : public execution::command::ViewCommandHost {
public:
    using Authorize = catalyst::PlanningClosure<AuthorizedViewWrite(const catalyst::TableIdentifier &, ViewWriteIntent)>;

    void create_view(const execution::command::CreateViewCommand &) const override;
    void alter_view_as(const execution::command::AlterViewAsCommand &) const override;
    void Trace(cppgc::Visitor *visitor) const override { ViewCommandHost::Trace(visitor); fields_.Trace(visitor); }

private:
    using StoredAuthorize = catalyst::FieldCodec<Authorize>::Stored;
    using Fields = catalyst::PlanningFields<std::string, uint16_t, StoredAuthorize>;
    using GCArgs = Fields;
    friend struct catalyst::NodeFactory<MetadataViewCommandHost>;
    static Fields prepare(execution::PlanningOwnerAccess &, Endpoint, Authorize);

public:
    MetadataViewCommandHost(execution::PlanningOwnerAccess &access, Fields &&fields) noexcept
        : ViewCommandHost(access), fields_(std::move(fields)) {}

private:
    AuthorizedViewWrite authorize(const catalyst::TableIdentifier &, ViewWriteIntent) const;
    Endpoint endpoint() const { return {fields_.get<0>(), fields_.get<1>()}; }
    Fields fields_;
};
} // namespace lemo
