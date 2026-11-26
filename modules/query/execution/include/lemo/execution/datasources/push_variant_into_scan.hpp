// Spark 4.0.1 PushVariantIntoScan.scala, fixed 29434ea; Apache 2.0.
#pragma once
#include "lemo/catalyst/planning/operation_patterns.hpp"
#include "lemo/catalyst/expressions/variant/variant_get.hpp"
#include "lemo/catalyst/expressions/variant/variant_path.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/execution/datasources/file_format.hpp"
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include <map>
#include <unordered_map>
namespace lemo::execution::datasources {
struct VariantMetadata {
    std::string path;
    bool fail_on_error;
    std::string time_zone_id;
    inline static constexpr const char *metadata_key = "__VARIANT_METADATA_KEY";
    inline static constexpr const char *path_key = "path";
    inline static constexpr const char *fail_on_error_key = "failOnError";
    inline static constexpr const char *time_zone_id_key = "timeZoneId";
    catalyst::Metadata to_metadata() const;
    std::vector<catalyst::variant::VariantPathSegment> parsed_path() const;
    static VariantMetadata from_metadata(const catalyst::Metadata &);
    static bool is_variant_struct(const catalyst::AnnotatedType &);
    bool operator==(const VariantMetadata &other) const {
        return path == other.path && fail_on_error == other.fail_on_error && time_zone_id == other.time_zone_id;
    }
};
struct RequestedVariantField {
    VariantMetadata path;
    catalyst::AnnotatedType target_type;
    static RequestedVariantField full_variant(const catalyst::AnnotatedType &);
    bool operator==(const RequestedVariantField &other) const { return path == other.path && target_type == other.target_type; }
};
struct StructPath {
    using Path = std::pair<catalyst::ExprId, std::vector<int32_t>>;
    static std::optional<Path> unapply(catalyst::Expression::Ptr);
};
// This host qualifies an ACTUAL native Parquet reader for the metadata schema.
// It never evaluates query rows or installs a separate parser/binder/reader.
class VariantScanHost : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const VariantScanHost>;
    using Defaults = std::vector<std::optional<duckdb::Value>>;
    virtual bool supports_projection(FileFormat::Ptr) const = 0;
    virtual Defaults existence_default_values(const catalyst::LogicalPlan::Attributes &) const = 0;
    virtual std::string fold_path(catalyst::Expression::Ptr) const = 0;
protected:
    explicit VariantScanHost(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
// Owner-local source algorithm. All Borrow values die with the caller's frame;
// this mapping never enters a Task, closure or second state authority.
class VariantInRelation final {
public:
    using Expr = catalyst::Expression::Ptr;
    using Path = std::vector<int32_t>;
    using AttributeMap = std::unordered_map<catalyst::ExprId, catalyst::AttributePtr, catalyst::ExprIdHash>;
    explicit VariantInRelation(VariantScanHost::Ptr host, std::string cast_zone)
        : host_(host), cast_zone_(std::move(cast_zone)) {}
    void add_variant_fields(catalyst::ExprId, const catalyst::AnnotatedType &,
        const std::optional<duckdb::Value> &, const Path & = {});
    bool empty() const { return mapping_.empty(); }
    bool has_variants() const;
    bool has_variants(catalyst::ExprId) const;
    void collect_requested_fields(Expr);
    catalyst::AnnotatedType rewrite_type(catalyst::ExprId, const catalyst::AnnotatedType &, const Path & = {}) const;
    Expr rewrite_expr(Expr, const AttributeMap &) const;
private:
    struct Fields {
        explicit Fields(catalyst::AnnotatedType type) : original_type(std::move(type)) {}
        catalyst::AnnotatedType original_type;
        std::vector<RequestedVariantField> requested;
    };
    using Paths = std::map<Path, Fields>;
    using Mapping = std::unordered_map<catalyst::ExprId, Paths, catalyst::ExprIdHash>;
    Fields *find_fields(Expr);
    const Fields *find_fields(Expr) const;
    RequestedVariantField field(const catalyst::variant::VariantGet &) const;
    RequestedVariantField field(const catalyst::Cast &) const;
    static size_t ordinal(const Fields &, const RequestedVariantField &);
    static void add_field(Fields &, RequestedVariantField);
    Mapping mapping_;
    VariantScanHost::Ptr host_;
    std::string cast_zone_;
};
class PushVariantIntoScan final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs {
        cppgc::Member<const catalyst::PhysicalOperation> operation;
        cppgc::Member<const VariantScanHost> host;
    };
    friend struct catalyst::NodeFactory<PushVariantIntoScan>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::CollapseProjectOptions = {}, VariantScanHost::Ptr = {});
public:
    PushVariantIntoScan(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.datasources.PushVariantIntoScan"),
          operation_(args.operation), host_(args.host) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor); visitor->Trace(operation_); visitor->Trace(host_); }
private:
    Ptr rewrite_plan(const Ptr &, const std::vector<catalyst::NamedExpressionPtr> &,
        const catalyst::Expression::Children &, LogicalRelation::Ptr, HadoopFsRelation::Ptr) const;
    cppgc::Member<const catalyst::PhysicalOperation> operation_;
    cppgc::Member<const VariantScanHost> host_;
};
} // namespace lemo::execution::datasources
