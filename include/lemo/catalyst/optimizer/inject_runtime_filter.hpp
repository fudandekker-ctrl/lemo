// Spark 4.0.1 InjectRuntimeFilter.scala, fixed 29434ea; Apache 2.0.
#pragma once
#include "lemo/catalyst/optimizer/runtime_filter_backend.hpp"
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
#include "lemo/catalyst/optimizer/column_pruning.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
namespace lemo::catalyst {
class InjectRuntimeFilter final : public Rule<LogicalPlan>, public PredicateHelper {
    using Stats = typename FieldCodec<StatisticsOptions>::Stored;
    using Default = typename FieldCodec<DefaultLiteralFactory>::Stored;
    struct GCArgs {
        cppgc::Member<const RuntimeFilterBackend> backend;
        cppgc::Member<const ColumnPruning> prune;
        cppgc::Member<const ConstantFolding> fold;
        Stats statistics;
        Default default_literal;
    };
    friend struct NodeFactory<InjectRuntimeFilter>;
    static GCArgs prepare(PlanningOwnerAccess &, RuntimeFilterBackend::Ptr = {}, StatisticsOptions = {},
        DefaultLiteralFactory = {}, NestedColumnAliasingOptions = {}, ConstantEvaluator = {});
public:
    InjectRuntimeFilter(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.catalyst.optimizer.InjectRuntimeFilter"),
          backend_(args.backend), prune_(args.prune), fold_(args.fold), statistics_(std::move(args.statistics)),
          default_literal_(std::move(args.default_literal)) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *) const override;
private:
    using KeyPlan = std::pair<Expression::Ptr, Ptr>;
    Ptr inject_bloom_filter(Expression::Ptr application_key, const Ptr &application,
        Expression::Ptr creation_key, const Ptr &creation) const;
    std::optional<KeyPlan> extract_selective_filter_over_scan(const Ptr &, Expression::Ptr) const;
    static bool is_simple_expression(Expression::Ptr);
    bool is_probably_shuffle_join(const Ptr &, const Ptr &, const JoinHint &) const;
    bool probably_has_shuffle(const Ptr &) const;
    BigInt max_scan_byte_size(const Ptr &) const;
    std::optional<KeyPlan> extract_beneficial_filter_creation_plan(const Ptr &application, const Ptr &creation,
        Expression::Ptr application_key, Expression::Ptr creation_key) const;
    static bool has_dynamic_pruning_subquery(Ptr, Ptr, Expression::Ptr, Expression::Ptr);
    bool has_bloom_filter(const Ptr &, Expression::Ptr) const;
    Ptr try_inject_runtime_filter(const Ptr &) const;
    StatisticsOptions statistics() const { auto access = CurrentAccess::get(); return FieldRead<Stats>::read(access, statistics_); }
    DefaultLiteralFactory default_literal() const { auto access = CurrentAccess::get(); return FieldRead<Default>::read(access, default_literal_); }
    cppgc::Member<const RuntimeFilterBackend> backend_;
    cppgc::Member<const ColumnPruning> prune_;
    cppgc::Member<const ConstantFolding> fold_;
    const Stats statistics_;
    const Default default_literal_;
};
} // namespace lemo::catalyst
