// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
// LogicalWriteInfo.java and LogicalWriteInfoImpl.scala.
#pragma once
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
namespace lemo::catalyst::connector {
class LogicalWriteInfo : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const LogicalWriteInfo>;
    virtual const CaseInsensitiveStringMap &options() const = 0;
    virtual const std::string &query_id() const = 0;
    virtual PlanSchema schema() const = 0;
    virtual std::optional<PlanSchema> row_id_schema() const {
        throw std::logic_error("_LEGACY_ERROR_TEMP_3133: rowIdSchema is unsupported");
    }
    virtual std::optional<PlanSchema> metadata_schema() const {
        throw std::logic_error("_LEGACY_ERROR_TEMP_3134: metadataSchema is unsupported");
    }
protected:
    explicit LogicalWriteInfo(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class LogicalWriteInfoImpl final : public LogicalWriteInfo {
    using Fields = PlanningFields<std::string, QualifiedNative<PlanSchema>, QualifiedNative<CaseInsensitiveStringMap>,
        std::optional<QualifiedNative<PlanSchema>>, std::optional<QualifiedNative<PlanSchema>>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<LogicalWriteInfoImpl>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string query_id, PlanSchema schema,
            CaseInsensitiveStringMap options, std::optional<PlanSchema> row_id = {}, std::optional<PlanSchema> metadata = {}) {
        std::optional<QualifiedNative<PlanSchema>> stored_row_id, stored_metadata;
        if (row_id) stored_row_id = qualify_native(std::move(*row_id));
        if (metadata) stored_metadata = qualify_native(std::move(*metadata));
        return {Fields({std::move(query_id), qualify_native(std::move(schema)), qualify_native(std::move(options)),
            std::move(stored_row_id), std::move(stored_metadata)})};
    }
public:
    LogicalWriteInfoImpl(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LogicalWriteInfo(access), fields_(std::move(args.fields)) {}
    const CaseInsensitiveStringMap &options() const override { return fields_.get<2>().get(); }
    const std::string &query_id() const override { return fields_.get<0>(); }
    PlanSchema schema() const override { return fields_.get<1>().get(); }
    std::optional<PlanSchema> row_id_schema() const override {
        const auto &schema = fields_.get<3>(); return schema ? std::optional<PlanSchema>(schema->get()) : std::nullopt;
    }
    std::optional<PlanSchema> metadata_schema() const override {
        const auto &schema = fields_.get<4>(); return schema ? std::optional<PlanSchema>(schema->get()) : std::nullopt;
    }
    void Trace(cppgc::Visitor *visitor) const override { LogicalWriteInfo::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
} // namespace lemo::catalyst::connector
