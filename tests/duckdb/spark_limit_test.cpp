#include "cspark/execution/limit.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/catalyst/plans/logical/return_answer.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/execution/insert_sort_for_limit_and_offset.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/spark_task/unary.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include <limits>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// limit.scala:192-301; InsertSortForLimitAndOffset.scala and its matching suite.
// Native SQL supplies explicit test boundaries; these fixtures implement neither
// scanning nor Shuffle. Every row operation below executes inside DuckDB.
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace x = e::exchange;
namespace d = duckdb;
using PP = e::SparkPlan::Ptr;
using Attributes = e::SparkPlan::Attributes;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection");
}
class Input final : public e::LeafExecNode {
public:
    Input(Attributes output, c::PartitioningPtr partitioning) : output_(std::move(output)), partitioning_(std::move(partitioning)) {}
    Attributes output() const override { return output_; }
    c::PartitioningPtr output_partitioning() const override { return partitioning_; }
    std::string node_name() const override { return "NativeBoundaryFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "boundary fixture is a leaf"); return std::make_shared<Input>(output_, partitioning_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "boundary fixture has no expression fields"); return copy_with_children({});
    }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &p = static_cast<const Input &>(other); return output_ == p.output_ && *partitioning_ == *p.partitioning_;
    }
    size_t parameter_hash() const override { return output_.size(); }
    BatchRDDPtr do_execute() const override { throw std::logic_error("fixture requires an explicit native boundary"); }
private:
    const Attributes output_;
    const c::PartitioningPtr partitioning_;
};
// A genuine unknown UnaryExecNode role tests the source whitelist; it is not an
// invented AQE wrapper and does not claim any execution capability.
class UnknownUnary final : public e::UnaryExecNode {
public:
    explicit UnknownUnary(Ptr child) : UnaryExecNode(std::move(child)) {}
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "UnknownUnaryFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<UnknownUnary>(children.at(0)); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "unknown fixture has no expression fields"); return copy_with_children({child()});
    }
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    BatchRDDPtr do_execute() const override { throw std::logic_error("unknown unary has no native backend"); }
};
auto attribute(const char *name) { return std::make_shared<c::AttributeReference>(name, d::LogicalType::INTEGER); }
auto native_input(d::Connection &con, const std::string &sql) {
    auto statements = con.ExtractStatements(sql); d::unique_ptr<d::LogicalOperator> result;
    con.context->RunFunctionInTransaction([&] {
        d::Planner planner(*con.context); planner.CreatePlan(std::move(statements.at(0))); result = std::move(planner.plan);
    });
    return result;
}
auto execute(d::Connection &con, d::unique_ptr<d::LogicalOperator> plan) {
    plan->ResolveOperatorTypes(); auto result = con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));
    result->Complete(); if (result->HasError()) result->ThrowError(); return result;
}
void same_rows(d::QueryResult &actual, d::QueryResult &expected) {
    check(!expected.HasError(), "DuckDB reference query succeeds");
    check(actual.RowCount() == expected.RowCount() && actual.ColumnCount() == expected.ColumnCount(), "native limit preserves exact reference schema/cardinality");
    for (d::idx_t row = 0; row < actual.RowCount(); ++row)
        for (d::idx_t column = 0; column < actual.ColumnCount(); ++column)
            check(d::Value::NotDistinctFrom(actual.Collection().GetValue(column, row), expected.Collection().GetValue(column, row)),
                "native slice agrees with DuckDB SQL including NULLs and duplicates");
}
auto compile(d::Connection &con, PP root, PP boundary, const std::string &sql) {
    uint64_t next_index = 10000;
    cspark::NativeTaskRegionOptions options;
    options.allocate_index = [&] { return d::TableIndex(next_index++); };
    cspark::NativeTaskInputBinding binding{boundary, [sql](d::Connection &connection, const cspark::NativeTaskIndexAllocator &) {
        return native_input(connection, sql);
    }};
    return cspark::compile_native_task_region(con, root, {binding}, options);
}
void physical_contracts() {
    auto k = attribute("k"); auto v = attribute("v");
    auto multi = std::make_shared<Input>(Attributes{k, v}, std::make_shared<c::RoundRobinPartitioning>(3));
    auto local = std::make_shared<e::LocalLimitExec>(5, multi);
    auto global = std::make_shared<e::GlobalLimitExec>(5, multi, 2);
    check(local->output() == multi->output() && local->output_partitioning() == multi->output_partitioning() &&
        local->output_ordering() == multi->output_ordering() && local->used_inputs().empty(), "BaseLimit preserves output properties without evaluating inputs");
    check(dynamic_cast<const c::UnspecifiedDistribution *>(local->required_child_distribution()[0].get()) &&
        dynamic_cast<const c::AllTuples *>(global->required_child_distribution()[0].get()), "only GlobalLimit requires AllTuples");
    auto clone = std::dynamic_pointer_cast<const e::GlobalLimitExec>(global->clone());
    check(clone && clone->limit() == 5 && clone->offset() == 2 && clone->child()->fast_equals(*multi) && clone->fast_equals(*global) &&
        clone->id() != global->id() && clone->hash_code() == global->hash_code(), "GlobalLimit clone preserves constructor fields and refreshes lifecycle");
    auto changed = std::dynamic_pointer_cast<const e::GlobalLimitExec>(global->with_new_children({local}));
    check(changed && changed->limit() == 5 && changed->offset() == 2 && changed->child() == local, "GlobalLimit child replacement preserves slice bounds");
    auto other_offset = std::make_shared<e::GlobalLimitExec>(5, multi, 1);
    check(local->clone()->fast_equals(*local) && !global->same_result(*other_offset), "Local copy and canonical Global offset distinction");
    rejects([&] { e::GlobalLimitExec invalid(-1, multi); }, "GlobalLimit requires");
    rejects([&] { e::GlobalLimitExec invalid(-2, multi, 1); }, "GlobalLimit requires");
    rejects([&] { e::GlobalLimitExec invalid(-1, multi, -1); }, "GlobalLimit requires");
    e::GlobalLimitExec offset_only(-1, multi, 1);
    check(offset_only.limit() == -1 && offset_only.offset() == 1, "source offset-only sentinel is legal");
    x::EnsureRequirements ensure;
    check(ensure.apply(local) == local, "LocalLimit does not introduce Shuffle");
    auto prepared = std::dynamic_pointer_cast<const e::GlobalLimitExec>(ensure.apply(global));
    auto shuffle = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(prepared->child());
    check(shuffle && dynamic_cast<const c::SinglePartition *>(shuffle->output_partitioning().get()) &&
        shuffle->child() == multi && x::ValidateRequirements::validate(*prepared), "EnsureRequirements inserts necessary SinglePartition for GlobalLimit");
    auto single = std::make_shared<Input>(Attributes{k, v}, c::SinglePartition::instance());
    auto satisfied = std::make_shared<e::GlobalLimitExec>(5, single, 2);
    check(ensure.apply(satisfied) == satisfied, "already SinglePartition needs no extra Exchange");
}
void ordering_rule(d::Connection &con) {
    auto k = attribute("k"); auto v = attribute("v");
    auto source = std::make_shared<Input>(Attributes{k, v}, c::SinglePartition::instance());
    auto logical = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{k, v});
    cspark::CatalystExpressionCompiler compiler(con, c::AttributeSeq(source->output()));
    auto order = compiler.bind_order(std::make_shared<c::SortOrder>(k, c::SortDirection::ascending(), c::NullOrdering::nulls_first()));
    auto sort = std::make_shared<e::SortExec>(c::SortOrder::Ordering{order}, true, source);
    auto filtered = std::make_shared<e::FilterExec>(c::Literal::true_literal(), sort);
    auto local = std::make_shared<e::LocalLimitExec>(50, filtered);
    auto alias = std::make_shared<c::Alias>(v, "renamed");
    c::AliasProjectionOptions alias_options; alias_options.candidate_limit = 2; alias_options.empty_to_null_ordering_compatible = true;
    auto project = std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{alias}, local, alias_options);
    c::TreeNodeTag<std::string> tag{"limit-test-origin"};
    project->set_tag_value(tag, std::string("project-origin")); project->set_logical_link(logical);
    auto shuffle = std::make_shared<x::ShuffleExchangeExec>(c::SinglePartition::instance(), project);
    auto global = std::make_shared<e::GlobalLimitExec>(4, shuffle, 1);
    e::InsertSortForLimitAndOffset rule;
    auto rewritten = std::dynamic_pointer_cast<const e::GlobalLimitExec>(rule.apply(global));
    auto outer = std::dynamic_pointer_cast<const e::ProjectExec>(rewritten->child());
    check(outer && outer->output().size() == 1 && outer->output()[0]->expr_id() == alias->expr_id(), "restoring Project preserves original schema and ExprId");
    auto restored_sort = std::dynamic_pointer_cast<const e::SortExec>(outer->child());
    check(restored_sort && !restored_sort->global() && restored_sort->sort_order()[0] == order, "rule adds requested local sort after SinglePartition Shuffle");
    auto new_shuffle = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(restored_sort->child());
    auto widened = std::dynamic_pointer_cast<const e::ProjectExec>(new_shuffle->child());
    check(widened && widened->project_list().size() == 2 && widened->project_list()[0] == alias &&
        widened->output()[1]->expr_id() == k->expr_id(), "ordering column propagates through Project alongside original alias");
    auto expected = std::make_shared<e::ProjectExec>(widened->project_list(), local, alias_options);
    check(widened->fast_equals(*expected) && widened->hash_code() == expected->hash_code(), "widening preserves nondefault alias projection options");
    check(widened->get_tag_value(tag) == std::optional<std::string>("project-origin") && widened->logical_link() == logical,
        "widened original Project retains tag and logical link");
    check(outer->logical_link() && restored_sort->logical_link() &&
        outer->logical_link()->node_name() == "Project" && restored_sort->logical_link()->node_name() == "Sort", "new physical sort/schema restoration receive matching logical links");
    check(widened->child() == local && x::ValidateRequirements::validate(*rewritten), "LocalLimit and Filter whitelist traversal preserves producer subtree");
    check(e::InsertSortForLimitAndOffset(false).apply(global) == global, "disabled rule is identity");
    // Consume a real native boundary at the rewritten Shuffle. Its SQL has the
    // widened output layout but intentionally random fetch order. Producer
    // Filter/LocalLimit/global Sort lie outside this consumer Task region.
    const std::string rows = "SELECT * FROM (VALUES (3::INTEGER,30::INTEGER),(0,10),(4,NULL),(1,20),(2,20)) t(k,v)";
    auto actual = execute(con, compile(con, rewritten, new_shuffle, "SELECT v,k FROM (" + rows + ") q"));
    auto reference = con.Query("SELECT v FROM (" + rows + ") q ORDER BY k ASC NULLS FIRST LIMIT 3 OFFSET 1");
    same_rows(*actual, *reference);
    auto unchanged = [&](PP child, c::PartitioningPtr partitioning = c::SinglePartition::instance()) {
        auto exchange = std::make_shared<x::ShuffleExchangeExec>(partitioning, child);
        auto limit = std::make_shared<e::GlobalLimitExec>(2, exchange, 1);
        check(rule.apply(limit) == limit, "rule leaves unmatched source shape unchanged");
    };
    auto unlinked = std::make_shared<e::SortExec>(c::SortOrder::Ordering{order}, true, source);
    unchanged(unlinked);
    unchanged(project, std::make_shared<c::RoundRobinPartitioning>(2));
    auto local_sort = std::make_shared<e::SortExec>(c::SortOrder::Ordering{order}, false, source);
    local_sort->set_logical_link(logical); unchanged(local_sort);
    auto unknown = std::make_shared<UnknownUnary>(sort); unknown->set_logical_link(logical); unchanged(unknown);
    auto no_exchange = std::make_shared<e::GlobalLimitExec>(2, project, 1);
    check(rule.apply(no_exchange) == no_exchange, "rule requires exact ShuffleExchangeExec child");
    auto direct_sort = std::make_shared<e::SortExec>(c::SortOrder::Ordering{order}, true, source);
    direct_sort->set_logical_link(logical);
    auto direct_shuffle = std::make_shared<x::ShuffleExchangeExec>(c::SinglePartition::instance(), direct_sort);
    auto direct_limit = std::make_shared<e::GlobalLimitExec>(2, direct_shuffle);
    auto direct = std::dynamic_pointer_cast<const e::GlobalLimitExec>(rule.apply(direct_limit));
    check(bool(std::dynamic_pointer_cast<const e::SortExec>(direct->child())), "no schema restoration Project when ordering columns already present");
}
// SparkStrategies.scala:1017-1031, basicLogicalOperators.scala:1631-1652,
// PlannerSuite.scala:1385-1397 at the fixed Spark commit above. These exercise
// the actual BasicOperators strategy and recursive SparkPlanner, not SQL parsing
// or a synthetic strategy which supplies preconstructed Limit operators.
class RelationBoundaryStrategy final : public e::SparkStrategy {
public:
    Candidates apply(const c::LogicalPlan::Ptr &logical) const override {
        if (!dynamic_cast<const c::LocalRelation *>(logical.get())) return {};
        return {std::make_shared<Input>(logical->output(), std::make_shared<c::RoundRobinPartitioning>(3))};
    }
};
class LimitPlanner final : public e::SparkPlanner {
public:
    std::vector<StrategyPtr> strategies() const override {
        return {std::make_shared<RelationBoundaryStrategy>(), std::make_shared<e::BasicOperators>()};
    }
};
void basic_limit_planning(d::Connection &con) {
    using LP = c::LogicalPlan::Ptr;
    auto k = attribute("k"); auto v = attribute("v");
    auto relation = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{k, v});
    const auto integer = [](int32_t value) { return std::make_shared<c::Literal>(d::Value::INTEGER(value)); };
    e::BasicOperators basic;
    const auto one = [&](LP logical) {
        const auto candidates = basic.apply(logical);
        check(candidates.size() == 1, "BasicOperators chooses exactly one source Limit branch"); return candidates[0];
    };
    const auto deferred_child = [](PP physical, LP expected) {
        auto later = std::dynamic_pointer_cast<const e::PlanLater>(physical);
        check(later && later->plan() == expected, "PlanLater retains the precise unplanned logical child");
    };
    const auto combined = [&](LP logical, int32_t limit, int32_t offset, LP expected) {
        auto global = std::dynamic_pointer_cast<const e::GlobalLimitExec>(one(logical));
        check(global && global->limit() == limit && global->offset() == offset, "composite branch preserves source upper bound and offset");
        auto local = std::dynamic_pointer_cast<const e::LocalLimitExec>(global->child());
        check(local && local->limit() == limit, "both composite branches retain LocalLimitExec before single-partition exchange");
        deferred_child(local->child(), expected);
    };
    auto limit_then_offset = std::make_shared<c::Offset>(integer(2), c::Limit::apply(integer(5), relation));
    combined(limit_then_offset, 5, 2, relation);
    auto offset_then_limit = std::make_shared<c::GlobalLimit>(integer(3),
        std::make_shared<c::Offset>(integer(2), std::make_shared<c::LocalLimit>(integer(5), relation)));
    combined(offset_then_limit, 5, 2, relation);
    auto local = std::dynamic_pointer_cast<const e::LocalLimitExec>(one(std::make_shared<c::LocalLimit>(integer(5), relation)));
    check(local && local->limit() == 5, "ordinary LocalLimit is planned directly"); deferred_child(local->child(), relation);
    auto global = std::dynamic_pointer_cast<const e::GlobalLimitExec>(one(std::make_shared<c::GlobalLimit>(integer(5), relation)));
    check(global && global->limit() == 5 && global->offset() == 0, "ordinary GlobalLimit has source default offset");
    deferred_child(global->child(), relation);
    auto offset = std::dynamic_pointer_cast<const e::GlobalLimitExec>(one(std::make_shared<c::Offset>(integer(2), relation)));
    check(offset && offset->limit() == -1 && offset->offset() == 2, "ordinary Offset uses GlobalLimit offset-only sentinel");
    deferred_child(offset->child(), relation);
    // The source guard requires global+offset == local, not merely the same
    // node types. Failure falls through to the original individual node.
    auto mismatched_local = std::make_shared<c::LocalLimit>(integer(6), relation);
    auto mismatched_offset = std::make_shared<c::Offset>(integer(2), mismatched_local);
    auto fallback = std::dynamic_pointer_cast<const e::GlobalLimitExec>(one(std::make_shared<c::GlobalLimit>(integer(3), mismatched_offset)));
    check(fallback && fallback->limit() == 3 && fallback->offset() == 0, "failed composite count guard falls back to ordinary GlobalLimit");
    deferred_child(fallback->child(), mismatched_offset);
    auto missing_local = std::make_shared<c::Offset>(integer(2), relation);
    fallback = std::dynamic_pointer_cast<const e::GlobalLimitExec>(one(std::make_shared<c::GlobalLimit>(integer(3), missing_local)));
    check(fallback && fallback->limit() == 3 && fallback->offset() == 0, "missing LocalLimit is not folded into an OffsetAndLimit");
    deferred_child(fallback->child(), missing_local);
    auto unequal_limits = std::make_shared<c::GlobalLimit>(integer(5), std::make_shared<c::LocalLimit>(integer(4), relation));
    fallback = std::dynamic_pointer_cast<const e::GlobalLimitExec>(one(std::make_shared<c::Offset>(integer(2), unequal_limits)));
    check(fallback && fallback->limit() == -1 && fallback->offset() == 2, "LimitAndOffset requires equal paired logical counts");
    deferred_child(fallback->child(), unequal_limits);
    auto plain_global = std::make_shared<c::GlobalLimit>(integer(5), relation);
    fallback = std::dynamic_pointer_cast<const e::GlobalLimitExec>(one(std::make_shared<c::Offset>(integer(2), plain_global)));
    check(fallback && fallback->limit() == -1, "Offset over unpaired GlobalLimit remains an individual Offset");
    deferred_child(fallback->child(), plain_global);
    const c::Expression::Children non_integer_literals{
        std::make_shared<c::Literal>(d::Value::BIGINT(3)),
        std::make_shared<c::Literal>(d::Value::DOUBLE(3)),
        std::make_shared<c::Literal>(d::Value::SMALLINT(3)),
        std::make_shared<c::Literal>(d::Value(d::LogicalType::INTEGER)),
        k, std::make_shared<c::Add>(integer(1), integer(2))};
    for (const auto &expression : non_integer_literals) {
        check(basic.apply(std::make_shared<c::LocalLimit>(expression, relation)).empty() &&
            basic.apply(std::make_shared<c::GlobalLimit>(expression, relation)).empty() &&
            basic.apply(std::make_shared<c::Offset>(expression, relation)).empty(),
            "only non-NULL INTEGER Literal matches; no cast, fold/eval or implicit single-partition fallback");
        auto invalid_inner_offset = std::make_shared<c::Offset>(expression, std::make_shared<c::LocalLimit>(integer(5), relation));
        fallback = std::dynamic_pointer_cast<const e::GlobalLimitExec>(one(std::make_shared<c::GlobalLimit>(integer(3), invalid_inner_offset)));
        check(fallback && fallback->limit() == 3 && fallback->offset() == 0, "nonliteral composite field preserves single-node fallback");
        deferred_child(fallback->child(), invalid_inner_offset);
        auto noninteger_pair = c::Limit::apply(expression, relation);
        fallback = std::dynamic_pointer_cast<const e::GlobalLimitExec>(one(std::make_shared<c::Offset>(integer(2), noninteger_pair)));
        check(fallback && fallback->limit() == -1, "non-INTEGER paired count cannot collapse LimitAndOffset");
        deferred_child(fallback->child(), noninteger_pair);
    }
    // Int addition is a source wrapping operation. The extractor matches this
    // pre-analysis edge, while PP construction must still reject an illegal
    // negative bound explicitly instead of swallowing it or deferring it.
    auto wrapped = std::make_shared<c::GlobalLimit>(integer(std::numeric_limits<int32_t>::max()),
        std::make_shared<c::Offset>(integer(1), std::make_shared<c::LocalLimit>(integer(std::numeric_limits<int32_t>::min()), relation)));
    check(c::OffsetAndLimit::unapply(*wrapped).has_value(), "source wrapping equality matches the INT32 overflow shape");
    rejects([&] { basic.apply(wrapped); }, "GlobalLimit requires");
    auto overflow_planner = std::make_shared<LimitPlanner>();
    rejects([&] { overflow_planner->plan(wrapped).next(); }, "GlobalLimit requires");
    check(basic.apply(std::make_shared<c::ReturnAnswer>(limit_then_offset)).empty(), "BasicOperators does not pretend to implement root SpecialLimits");
    rejects([&] { overflow_planner->plan(std::make_shared<c::ReturnAnswer>(limit_then_offset)).next(); }, "No plan for");
    cspark::CatalystExpressionCompiler compiler(con, c::AttributeSeq(relation->output()));
    auto order = compiler.bind_order(std::make_shared<c::SortOrder>(k, c::SortDirection::ascending(), c::NullOrdering::nulls_first()));
    auto sorted = std::make_shared<c::Sort>(c::SortOrder::Ordering{order}, true, relation);
    std::vector<LP> middle_shapes{
        std::make_shared<c::Offset>(integer(2), c::Limit::apply(integer(5), sorted)),
        std::make_shared<c::GlobalLimit>(integer(3), std::make_shared<c::Offset>(integer(2), std::make_shared<c::LocalLimit>(integer(5), sorted))),
        c::Limit::apply(integer(3), std::make_shared<c::Offset>(integer(2), sorted))};
    auto planner = std::make_shared<LimitPlanner>();
    const std::string rows = "SELECT * FROM (VALUES (5::INTEGER,7::INTEGER),(1,NULL),(4,9),(0,7),(3,NULL),(2,7)) t(k,v)";
    for (const auto &middle : middle_shapes) {
        auto root = std::make_shared<c::Filter>(c::Literal::true_literal(), middle);
        auto physical = planner->plan(root).next();
        auto filter = std::dynamic_pointer_cast<const e::FilterExec>(physical);
        auto planned_global = filter ? std::dynamic_pointer_cast<const e::GlobalLimitExec>(filter->child()) : nullptr;
        auto planned_local = planned_global ? std::dynamic_pointer_cast<const e::LocalLimitExec>(planned_global->child()) : nullptr;
        check(planned_global && planned_local, "real recursive SparkPlanner retains both limit phases in a middle-plan consumer");
        if (planned_global->offset() == 2) {
            check(planned_global->limit() == 5 && planned_local->limit() == 5,
                "combined middle-plan shape retains upper bound and local reduction");
        } else {
            auto inner_offset = std::dynamic_pointer_cast<const e::GlobalLimitExec>(planned_local->child());
            check(planned_global->limit() == 3 && planned_global->offset() == 0 && planned_local->limit() == 3 &&
                inner_offset && inner_offset->limit() == -1 && inner_offset->offset() == 2,
                "without local-limit pushdown, conservative per-node planning retains outer LocalLimit and inner offset GlobalLimit");
        }
        check(!physical->exists([](const PP &node) { return dynamic_cast<const e::PlanLater *>(node.get()) != nullptr; }),
            "recursive SparkPlanner resolves every placeholder through BasicOperators and a LocalRelation-only boundary fixture");
        auto prepared = e::InsertSortForLimitAndOffset().apply(x::EnsureRequirements().apply(physical));
        check(x::ValidateRequirements::validate(*prepared), "real strategy PP passes distribution and restored-order preparation");
        std::shared_ptr<const x::ShuffleExchangeExec> boundary;
        prepared->foreach([&](const PP &node) {
            auto shuffle = std::dynamic_pointer_cast<const x::ShuffleExchangeExec>(node);
            if (shuffle && dynamic_cast<const c::SinglePartition *>(shuffle->output_partitioning().get())) boundary = shuffle;
        });
        check(bool(boundary), "prepared middle GlobalLimit has an explicit single-partition native input boundary");
        int restored_sorts = 0;
        prepared->foreach([&](const PP &node) {
            auto sort_node = std::dynamic_pointer_cast<const e::SortExec>(node);
            if (sort_node && !sort_node->global() && sort_node->child() == boundary) ++restored_sorts;
        });
        check(restored_sorts == 1, "planner logical links enable InsertSort after the single-partition exchange");
        // The Shuffle producer is outside this consumer Task; the supplied SQL
        // intentionally scrambles fetch order, with no alternate computation.
        auto actual = execute(con, compile(con, prepared, boundary, rows));
        auto reference = con.Query(rows + " ORDER BY k ASC NULLS FIRST LIMIT 3 OFFSET 2");
        same_rows(*actual, *reference);
    }
}
void native_slices(d::Connection &con) {
    auto k = attribute("k"); auto v = attribute("v");
    auto source = std::make_shared<Input>(Attributes{k, v}, c::SinglePartition::instance());
    const std::string rows = "SELECT * FROM (VALUES (0::INTEGER,NULL::INTEGER),(1,7),(2,7),(3,NULL),(4,9),(5,7)) t(k,v)";
    const std::string ordered = rows + " ORDER BY k";
    const int32_t maximum = std::numeric_limits<int32_t>::max();
    // Explicit SQL counts are derived from the pinned slice(from, until)
    // contract; do not use the lowering's count formula as the test oracle.
    struct Slice { int32_t limit, offset; const char *sql_suffix; };
    for (const auto &slice : std::vector<Slice>{{4,1," LIMIT 3 OFFSET 1"},{-1,2," OFFSET 2"},
            {0,0," LIMIT 0"},{0,2," LIMIT 0 OFFSET 2"},{2,2," LIMIT 0 OFFSET 2"},
            {2,5," LIMIT 0 OFFSET 5"},{maximum,0," LIMIT 2147483647"},
            {maximum,maximum-1," LIMIT 1 OFFSET 2147483646"},
            {maximum,maximum," LIMIT 0 OFFSET 2147483647"}}) {
        auto global = std::make_shared<e::GlobalLimitExec>(slice.limit, source, slice.offset);
        auto actual = execute(con, compile(con, global, source, ordered));
        auto reference = con.Query(ordered + slice.sql_suffix);
        same_rows(*actual, *reference);
    }
    for (int32_t limit : {0, 3, maximum}) {
        auto local = std::make_shared<e::LocalLimitExec>(limit, source);
        auto actual = execute(con, compile(con, local, source, ordered));
        auto reference = con.Query(ordered + " LIMIT " + std::to_string(limit)); same_rows(*actual, *reference);
    }
    auto alias = std::make_shared<c::Alias>(v, "renamed");
    auto project = std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{k, alias}, source);
    cspark::CatalystExpressionCompiler compiler(con, c::AttributeSeq(project->output()));
    auto key = compiler.bind_order(std::make_shared<c::SortOrder>(k, c::SortDirection::ascending()));
    auto sort = std::make_shared<e::SortExec>(c::SortOrder::Ordering{key}, false, project);
    auto local = std::make_shared<e::LocalLimitExec>(5, sort);
    auto global = std::make_shared<e::GlobalLimitExec>(4, local, 1);
    auto native = compile(con, global, source, rows);
    auto *cursor = native.get();
    // Region's final schema projection, then the complete ordinary pipeline.
    check(cursor->type == d::LogicalOperatorType::LOGICAL_PROJECTION, "Task region preserves final native schema");
    cursor = cursor->children.at(0).get();
    for (auto kind : {d::LogicalOperatorType::LOGICAL_LIMIT, d::LogicalOperatorType::LOGICAL_LIMIT,
            d::LogicalOperatorType::LOGICAL_ORDER_BY, d::LogicalOperatorType::LOGICAL_PROJECTION}) {
        check(cursor->type == kind && cursor->children.size() == 1, "Project Sort LocalLimit GlobalLimit remain a continuous native tree");
        cursor = cursor->children[0].get();
    }
    auto actual = execute(con, std::move(native));
    auto reference = con.Query(ordered + " LIMIT 3 OFFSET 1"); same_rows(*actual, *reference);
    auto multi = std::make_shared<Input>(Attributes{k,v}, std::make_shared<c::RoundRobinPartitioning>(2));
    auto invalid = std::make_shared<e::GlobalLimitExec>(4, multi, 1);
    rejects([&] { cspark::compile_native_limit(*invalid, native_input(con, rows)); }, "single-partition");
    rejects([&] { compile(con, invalid, multi, rows); }, "unmet physical");
    e::LocalLimitExec limit(3, source);
    rejects([&] { cspark::compile_native_limit(limit, native_input(con, "SELECT 1::INTEGER k")); }, "input width");
    rejects([&] { cspark::compile_native_limit(limit, native_input(con, "SELECT 1::BIGINT k,2::INTEGER v")); }, "input type");
    rejects([&] { compile(con, global, source, "SELECT 1::INTEGER k"); }, "output width");
    rejects([&] { compile(con, global, source, "SELECT 1::BIGINT k,2::INTEGER v"); }, "output type");
    rejects([&] { cspark::compile_native_limit(limit, nullptr); }, "planned input subtree");
}
} // namespace
int main() {
    try {
        d::DuckDB db(nullptr); d::Connection con(db);
        physical_contracts(); ordering_rule(con); native_slices(con); basic_limit_planning(con);
        std::cout << "Native Limit and ordering preparation contracts passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
