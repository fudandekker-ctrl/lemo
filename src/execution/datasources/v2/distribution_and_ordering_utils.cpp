// Spark 4.0.1 DistributionAndOrderingUtils.scala, full prepareQuery algorithm.
// Apache-2.0; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/distribution_and_ordering_utils.hpp"
#include "lemo/catalyst/analysis/resolve_time_zone.hpp"
#include "lemo/catalyst/expressions/transform_expression.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
namespace v2 = catalyst::connector;
namespace {
class WriteTypeCoercionExecutor final : public c::RuleExecutor<c::LogicalPlan> {
    using Base = c::RuleExecutor<c::LogicalPlan>;
    struct GCArgs { StoredBatches batches; };
    friend struct c::NodeFactory<WriteTypeCoercionExecutor>;
    static GCArgs prepare(PlanningOwnerAccess &access, DistributionAndOrderingResolution::Rules types) {
        if (types.empty()) throw std::invalid_argument("write type-coercion provider returned no source rules");
        for (auto rule : types) if (!rule) throw std::invalid_argument("null write type-coercion rule");
        auto zone = c::ResolveTimeZone::ZoneProvider::make(access, std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &) { return sql::internal::SQLConf::get()->session_local_time_zone(); });
        auto time_zone = c::NodeFactory<c::ResolveTimeZone>::make(access, std::move(zone));
        return {{Batch{"Resolve TypeCoercion", fixed_point(1), std::move(types)}.store(access),
            Batch{"Resolve TimeZone", fixed_point(1), {time_zone}}.store(access)}};
    }
public:
    WriteTypeCoercionExecutor(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access), batches_(std::move(args.batches)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        Base::Trace(visitor);
        for (const auto &batch : batches_) for (auto rule : std::get<2>(batch)) visitor->Trace(rule);
    }
protected:
    std::string name() const override { return "DistributionAndOrderingUtils.TypeCoercionExecutor"; }
    std::vector<Batch> batches() const override {
        auto access = c::CurrentAccess::get();
        std::vector<Batch> result;
        for (const auto &batch : batches_) result.push_back(Batch::load(access, batch));
        return result;
    }
    c::RuleExecutorSettings settings() const override {
        return c::rule_executor_settings_from_sql_conf(sql::internal::SQLConf::get());
    }
private:
    StoredBatches batches_;
};
[[noreturn]] void invalid_requirement(const std::string &error, const std::string &message) {
    throw c::AnalysisException(error, "", {}, c::Origin{}, message);
}
c::Expression::Ptr resolve_transform_expression(c::Expression::Ptr expression) {
    return expression->transform([](const c::Expression::Ptr &node) -> std::optional<c::Expression::Ptr> {
        auto access = c::CurrentAccess::get();
        auto transform = access.cast<const c::TransformExpression>(node);
        if (!transform) return {};
        auto scalar = dynamic_cast<const c::ScalarFunction *>(&*transform->function());
        if (!scalar) return {}; // Source matches ScalarFunction only.
        auto definition = scalar->native_definition();
        if (!definition) throw std::logic_error("write transform ScalarFunction has no actual native definition");
        auto arguments = transform->children().to_vector();
        if (transform->num_buckets_opt()) arguments.insert(arguments.begin(),
            c::NodeFactory<c::Literal>::make(access, duckdb::Value::INTEGER(*transform->num_buckets_opt())));
        // Coercion follows construction, exactly as in the source executor.
        // Do not use resolved_function(), which validates inputs before casting.
        auto resolved = c::NodeFactory<c::ApplyFunctionExpression>::make(access, definition, std::move(arguments));
        auto declared = transform->function()->result_type();
        if (!resolved->data_type().EqualsIncludingCollation(declared.native_type) ||
                !c::same_type_annotations(resolved->type_annotations(), declared.annotations))
            throw std::invalid_argument("write transform native result differs from its declared type");
        return resolved;
    });
}
}
c::LogicalPlan::Ptr DistributionAndOrderingUtils::prepare_query(v2::Write::Ptr write,
        c::LogicalPlan::Ptr query, V2ExpressionUtils::Catalog catalog,
        DistributionAndOrderingResolution::Ptr resolution) {
    if (!write || !query) throw std::invalid_argument("write preparation requires actual Write and query");
    auto access = c::CurrentAccess::get();
    auto requirements = access.cast<const v2::RequiresDistributionAndOrdering>(write);
    if (!requirements) return query;
    const auto num_partitions = requirements->required_num_partitions();
    const auto partition_size = requirements->advisory_partition_size_in_bytes();
    const auto requested = requirements->required_distribution();
    if (!requested) throw std::invalid_argument("write requiredDistribution returned null");
    c::Expression::Children distribution;
    if (auto ordered = access.cast<const v2::OrderedDistribution>(requested)) {
        for (auto expression : V2ExpressionUtils::to_catalyst_ordering(ordered->ordering(), query, catalog)) {
            auto resolved = access.cast<const c::SortOrder>(resolve_transform_expression(expression));
            if (!resolved) throw std::logic_error("resolved write ordering lost SortOrder");
            distribution.push_back(resolved);
        }
    } else if (auto clustered = access.cast<const v2::ClusteredDistribution>(requested)) {
        // Source performs the whole conversion map before resolving transforms.
        for (auto expression : clustered->clustering())
            distribution.push_back(V2ExpressionUtils::to_catalyst(expression, query, catalog));
        for (auto &expression : distribution) expression = resolve_transform_expression(expression);
    } else if (!access.cast<const v2::UnspecifiedDistribution>(requested)) {
        throw std::invalid_argument("unrecognized connector write distribution");
    }
    c::LogicalPlan::Ptr distributed = query;
    if (!distribution.empty()) {
        const auto count = num_partitions > 0 ? std::optional<int32_t>(num_partitions) : std::nullopt;
        const auto size = partition_size > 0 ? std::optional<int64_t>(partition_size) : std::nullopt;
        if (count && size) invalid_requirement("INVALID_WRITE_DISTRIBUTION.PARTITION_NUM_AND_SIZE", "Number and size of partitions cannot be specified together");
        const c::PartitionExpressionOptions options{sql::internal::SQLConf::get()->num_shuffle_partitions()};
        if (requirements->distribution_strictly_required())
            distributed = c::NodeFactory<c::RepartitionByExpression>::make(access, distribution, query, count, size, options);
        else
            distributed = c::NodeFactory<c::RebalancePartitions>::make(access, distribution, query, count, size, options);
    } else if (num_partitions > 0) {
        invalid_requirement("INVALID_WRITE_DISTRIBUTION.PARTITION_NUM_WITH_UNSPECIFIED_DISTRIBUTION", "Number of partitions cannot be specified with unspecified distribution");
    } else if (partition_size > 0) {
        invalid_requirement("INVALID_WRITE_DISTRIBUTION.PARTITION_SIZE_WITH_UNSPECIFIED_DISTRIBUTION", "Partition size cannot be specified with unspecified distribution");
    }
    auto ordering = V2ExpressionUtils::to_catalyst_ordering(requirements->required_ordering(), query, catalog);
    c::LogicalPlan::Ptr prepared = distributed;
    if (!ordering.empty()) {
        for (auto &expression : ordering) {
            auto resolved = access.cast<const c::SortOrder>(resolve_transform_expression(expression));
            if (!resolved) throw std::logic_error("resolved write ordering lost SortOrder");
            expression = resolved;
        }
        prepared = c::NodeFactory<c::Sort>::make(access, std::move(ordering), false, distributed);
    }
    if (!resolution) throw std::logic_error("write distribution requires the actual type-coercion provider");
    auto rules = resolution->type_coercion_rules(sql::internal::SQLConf::get()->ansi_enabled());
    auto executor = c::NodeFactory<WriteTypeCoercionExecutor>::make(access, std::move(rules));
    return executor->execute(prepared);
}
} // namespace lemo::execution::datasources::v2
