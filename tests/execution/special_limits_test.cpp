#include "cspark/execution/limit.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/query_execution.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/remove_redundant_sorts.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/return_answer.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/execution/sort_exec.hpp"
#include <iostream>
#include <limits>

// Fixed Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// SparkStrategies.scala:85-137; limit.scala:48-177,310-411;
// PlannerSuite.scala:203-262,1310-1325 (SPARK-39890); SQLConf.scala:4101-4108;
// ByteArrayUtils.MAX_ROUNDED_ARRAY_LENGTH. These are planning/explicit rejection
// tests, not a replacement for unimplemented distributed collection execution.
namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace d = duckdb;
using PP = e::SparkPlan::Ptr;
using LP = c::LogicalPlan::Ptr;
using Attributes = e::SparkPlan::Attributes;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected explicit rejection");
}
// Real PP leaf role only; no scan, row evaluator or fake distributed executor.
class Input final : public e::LeafExecNode {
public:
    explicit Input(Attributes output, std::shared_ptr<int> executions = std::make_shared<int>(0))
        : output_(std::move(output)), executions_(std::move(executions)) {}
    Attributes output() const override { return output_; }
    c::PartitioningPtr output_partitioning() const override { return std::make_shared<c::RoundRobinPartitioning>(3); }
    std::string node_name() const override { return "SpecialLimitInputFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "fixture is leaf"); return std::make_shared<Input>(output_, executions_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        Attributes output;
        for (const auto &expression : expressions) {
            auto attribute = std::dynamic_pointer_cast<const c::Attribute>(expression);
            check(bool(attribute), "fixture output remains an Attribute"); output.push_back(attribute);
        }
        return std::make_shared<Input>(output, executions_);
    }
    bool same_parameters(const SparkPlan &other) const override {
        const auto &p = static_cast<const Input &>(other);
        if (output_.size() != p.output_.size()) return false;
        for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*p.output_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t result = 0; for (const auto &a : output_) result = result * 31 + a->hash_code(); return result; }
    BatchRDDPtr do_execute() const override { ++*executions_; throw std::logic_error("fixture has no computation backend"); }
private:
    const Attributes output_;
    const std::shared_ptr<int> executions_;
};
class RelationStrategy final : public e::SparkStrategy {
public:
    Candidates apply(const LP &plan) const override {
        if (!dynamic_cast<const c::LocalRelation *>(plan.get())) return {};
        return {std::make_shared<Input>(plan->output())};
    }
};
class Planner final : public e::SparkPlanner {
public:
    std::vector<StrategyPtr> strategies() const override {
        return {std::make_shared<e::SpecialLimits>(), std::make_shared<RelationStrategy>(), std::make_shared<e::BasicOperators>()};
    }
};
auto integer(int32_t value) { return std::make_shared<c::Literal>(d::Value::INTEGER(value)); }
auto attribute(const char *name) { return std::make_shared<c::AttributeReference>(name, d::LogicalType::INTEGER); }
PP one(const e::SpecialLimits &strategy, LP logical) {
    auto candidates = strategy.apply(logical); check(candidates.size() == 1, "one SpecialLimits candidate required"); return candidates[0];
}
void deferred(PP plan, LP expected) {
    auto later = std::dynamic_pointer_cast<const e::PlanLater>(plan);
    check(later && later->plan() == expected, "PlanLater retains exact remaining logical subtree");
}
LP answer(LP child) { return std::make_shared<c::ReturnAnswer>(std::move(child)); }
std::vector<LP> shapes(LP child) {
    return {std::make_shared<c::Offset>(integer(2), c::Limit::apply(integer(5), child)),
        std::make_shared<c::GlobalLimit>(integer(3), std::make_shared<c::Offset>(integer(2), std::make_shared<c::LocalLimit>(integer(5), child))),
        c::Limit::apply(integer(5), child)};
}
void strategy_shapes() {
    auto k = attribute("k"), v = attribute("v");
    auto relation = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{k, v});
    auto order = std::make_shared<c::SortOrder>(k, c::SortDirection::ascending());
    auto sort = std::make_shared<c::Sort>(c::SortOrder::Ordering{order}, true, relation);
    auto alias = std::make_shared<c::Alias>(k, "renamed");
    c::AliasProjectionOptions options; options.candidate_limit = 2; options.empty_to_null_ordering_compatible = true;
    auto project = std::make_shared<c::Project>(c::Project::ProjectList{v, alias}, sort, options);
    e::SpecialLimits special(6);
    for (LP child : std::vector<LP>{sort, project}) {
        auto variants = shapes(child);
        for (size_t i = 0; i < variants.size(); ++i) for (bool root : {false, true}) {
            auto top = std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(one(special, root ? answer(variants[i]) : variants[i]));
            check(top && top->limit() == 5 && top->offset() == (i == 2 ? 0 : 2) && top->sort_order()[0] == order,
                "six TopK source shapes match root and middle with correct upper bound/offset/order");
            deferred(top->child(), relation);
            auto expected = child == project ? project->output() : relation->output();
            check(top->output().size() == expected.size(), "TopK preserves direct/project output width");
            for (size_t j = 0; j < expected.size(); ++j) check(top->output()[j]->expr_id() == expected[j]->expr_id(), "TopK preserves output order and ExprIds");
            if (child == project) {
                auto physical_expected = std::make_shared<e::TakeOrderedAndProjectExec>(5, top->sort_order(), top->project_list(), top->child(), top->offset(), options);
                check(top->fast_equals(*physical_expected) && top->hash_code() == physical_expected->hash_code(), "logical Project alias options reach TopK constructor unchanged");
            }
            e::SpecialLimits threshold(5);
            check(threshold.apply(variants[i]).empty(), "strict threshold equality prevents middle TopK including sum+offset");
            check(bool(std::dynamic_pointer_cast<const e::CollectLimitExec>(one(threshold, answer(variants[i])))), "strict threshold equality chooses root CollectLimit fallback");
        }
    }
    // OffsetAndLimit compares combined count 3+2, rather than its outer 3.
    check(e::SpecialLimits(4).apply(shapes(sort)[1]).empty(), "sum plus offset participates in TopK threshold");
    const int32_t default_threshold = std::numeric_limits<int32_t>::max() - 15;
    check(e::SpecialLimits().apply(c::Limit::apply(integer(default_threshold), sort)).empty(), "default equals fixed ByteArrayUtils cap and remains strict");
    check(!e::SpecialLimits().apply(c::Limit::apply(integer(default_threshold - 1), sort)).empty(), "one below fixed default cap permits descriptor selection");
    auto local_sort = std::make_shared<c::Sort>(c::SortOrder::Ordering{order}, false, relation);
    auto filter = std::make_shared<c::Filter>(c::Literal::true_literal(), sort);
    for (LP unmatched : std::vector<LP>{local_sort, filter, relation}) {
        auto logical = c::Limit::apply(integer(5), unmatched);
        check(special.apply(logical).empty(), "local Sort/Filter/unsorted middle limit does not match TopK");
        auto collect = std::dynamic_pointer_cast<const e::CollectLimitExec>(one(special, answer(logical)));
        check(collect && collect->limit() == 5 && collect->offset() == 0, "root fallback collects unmatched normal Limit"); deferred(collect->child(), unmatched);
    }
    auto unsorted_shapes = shapes(relation);
    for (size_t i = 0; i < unsorted_shapes.size(); ++i) {
        check(special.apply(unsorted_shapes[i]).empty(), "middle fallback remains BasicOperators responsibility");
        auto collect = std::dynamic_pointer_cast<const e::CollectLimitExec>(one(special, answer(unsorted_shapes[i])));
        check(collect && collect->limit() == 5 && collect->offset() == (i == 2 ? 0 : 2),
            "root fallback composite CollectLimit retains combined upper bound and skip"); deferred(collect->child(), relation);
    }
    auto offset = std::dynamic_pointer_cast<const e::CollectLimitExec>(one(special, answer(std::make_shared<c::Offset>(integer(2), relation))));
    check(offset && offset->limit() == -1 && offset->offset() == 2, "root offset-only uses legal Collect sentinel"); deferred(offset->child(), relation);
    auto tail = std::dynamic_pointer_cast<const e::CollectTailExec>(one(special, answer(std::make_shared<c::Tail>(integer(4), relation))));
    check(tail && tail->limit() == 4, "root Tail selects CollectTail"); deferred(tail->child(), relation);
    deferred(one(special, answer(relation)), relation);
    const c::Expression::Children invalid{std::make_shared<c::Literal>(d::Value::BIGINT(5)),
        std::make_shared<c::Literal>(d::Value::DOUBLE(5)), std::make_shared<c::Literal>(d::Value::SMALLINT(5)),
        std::make_shared<c::Literal>(d::Value("5")), std::make_shared<c::Literal>(d::Value(d::LogicalType::INTEGER)),
        k, std::make_shared<c::Add>(integer(2), integer(3))};
    for (const auto &value : invalid) {
        for (LP logical : std::vector<LP>{c::Limit::apply(value, sort), std::make_shared<c::Offset>(value, relation), std::make_shared<c::Tail>(value, relation)}) {
            check(special.apply(logical).empty(), "SpecialLimits does not cast or evaluate non-INTEGER/nonliteral counts");
            deferred(one(special, answer(logical)), logical);
        }
    }
    rejects([&] { one(special, answer(std::make_shared<c::Tail>(integer(-1), relation))); }, "CollectTail requires");
    rejects([&] { one(special, answer(std::make_shared<c::Offset>(integer(0), relation))); }, "CollectLimit requires");
}
void node_contracts() {
    auto k = attribute("k"), v = attribute("v"); auto executions = std::make_shared<int>(0);
    auto source = std::make_shared<Input>(Attributes{k, v}, executions);
    auto alias = std::make_shared<c::Alias>(k, "renamed");
    auto order = std::make_shared<c::SortOrder>(k, c::SortDirection::ascending());
    c::AliasProjectionOptions options; options.candidate_limit = 2; options.empty_to_null_ordering_compatible = true;
    auto top = std::make_shared<e::TakeOrderedAndProjectExec>(5, c::SortOrder::Ordering{order}, e::TakeOrderedAndProjectExec::NamedList{alias, v}, source, 2, options);
    auto collect = std::make_shared<e::CollectLimitExec>(5, source, 2);
    auto tail = std::make_shared<e::CollectTailExec>(5, source);
    check(collect->output() == source->output() && tail->output() == source->output(), "Collect descriptors delegate child output");
    check(top->output()[0]->expr_id() == alias->expr_id() && top->output_ordering().size() == 1 &&
        top->output_ordering()[0]->child()->semantic_equals(*alias->to_attribute()), "SPARK-39890 TopK exposes ordering through projected alias");
    auto redundant_sort = std::make_shared<e::SortExec>(c::SortOrder::Ordering{
        std::make_shared<c::SortOrder>(alias->to_attribute(), c::SortDirection::ascending())}, true, top);
    check(e::RemoveRedundantSorts().apply(redundant_sort) == top, "alias-aware TopK lets existing rule remove redundant global Sort");
    check(top->expressions().size() == 3 && top->references().contains(*k) && top->references().contains(*v), "TopK ordinary expression traversal includes ordering and projection fields");
    check(e::RemoveRedundantSorts(false).apply(redundant_sort) == redundant_sort,
        "disabled sort removal preserves the legal unoptimized descriptor tree");
    auto mapped = std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(top->transform_expressions_down(
        [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> { if (expression == k) return v; return {}; }));
    check(mapped && mapped->sort_order()[0]->child() == v && mapped->project_list()[0]->to_attribute()->expr_id() == alias->expr_id() &&
        mapped->child() == source && mapped->limit() == 5 && mapped->offset() == 2, "TopK rewrite updates both fields without changing child/bounds/alias identity");
    auto mapped_expected = std::make_shared<e::TakeOrderedAndProjectExec>(5, mapped->sort_order(), mapped->project_list(), source, 2, options);
    check(mapped->fast_equals(*mapped_expected) && mapped->hash_code() == mapped_expected->hash_code(), "TopK expression copy retains original options and structural hash");
    auto changed_options = options; changed_options.candidate_limit = 1;
    auto different = std::make_shared<e::TakeOrderedAndProjectExec>(5, top->sort_order(), top->project_list(), source, 2, changed_options);
    check(!top->fast_equals(*different) && top->hash_code() != different->hash_code(), "TopK immutable options participate in structural identity");
    auto changed_bound = std::make_shared<e::TakeOrderedAndProjectExec>(6, top->sort_order(), top->project_list(), source, 2, options);
    auto changed_offset = std::make_shared<e::TakeOrderedAndProjectExec>(5, top->sort_order(), top->project_list(), source, 1, options);
    auto changed_order = std::make_shared<e::TakeOrderedAndProjectExec>(5,
        c::SortOrder::Ordering{std::make_shared<c::SortOrder>(k, c::SortDirection::descending())}, top->project_list(), source, 2, options);
    check(!top->same_result(*changed_bound) && !top->same_result(*changed_offset) && !top->same_result(*changed_order),
        "TopK canonical identity retains bound, offset and ordering direction");
    auto replacement_source = std::make_shared<Input>(Attributes{k, v});
    auto replaced = std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(top->with_new_children({
        std::make_shared<e::LocalLimitExec>(10, replacement_source)}));
    check(replaced && replaced->limit() == 5 && replaced->offset() == 2 && replaced->sort_order() == top->sort_order() &&
        replaced->project_list() == top->project_list(), "TopK child replacement preserves all constructor fields");
    auto other_offset = std::make_shared<e::CollectLimitExec>(5, source, 1);
    check(!collect->same_result(*other_offset), "Collect canonical identity retains offset");
    rejects([&] { e::CollectLimitExec invalid(-1, source); }, "CollectLimit requires");
    rejects([&] { e::CollectLimitExec invalid(-2, source, 1); }, "CollectLimit requires");
    rejects([&] { e::CollectTailExec invalid(-1, source); }, "CollectTail requires");
    d::DuckDB database(nullptr); d::Connection connection(database);
    for (PP node : std::vector<PP>{collect, tail, top}) {
        auto copied = node->clone();
        check(copied->fast_equals(*node) && copied->hash_code() == node->hash_code() && copied->id() != node->id() && copied->same_result(*node),
            "all special descriptors clone/canonicalize complete fields with fresh lifecycle");
        check(node->children().size() == 1 && node->children()[0] == source && source->output_partitioning()->num_partitions() == 3 &&
            dynamic_cast<const c::SinglePartition *>(node->output_partitioning().get()) &&
            dynamic_cast<const c::UnspecifiedDistribution *>(node->required_child_distribution()[0].get()), "special node retains multi-partition child and declares Single output without requiring full-input Gather");
        check(e::exchange::EnsureRequirements().apply(node) == node, "EnsureRequirements does not gather the entire special-node child");
        rejects([&] { node->execute(); }, std::dynamic_pointer_cast<const e::CollectLimitExec>(node) ?
            "native RDD backend unavailable" : "requires distributed native");
        int input_builds = 0;
        cspark::NativeTaskRegionOptions region; region.allocate_index = [] { return d::TableIndex(1000); };
        cspark::NativeTaskInputBinding binding{source, [&](d::Connection &, const cspark::NativeTaskIndexAllocator &) -> d::unique_ptr<d::LogicalOperator> {
            ++input_builds; throw std::logic_error("unsupported root must not build native input");
        }};
        rejects([&] { cspark::compile_native_task_region(connection, node, {binding}, region); }, "Unsupported physical node");
        check(input_builds == 0 && *executions == 0, "unsupported special execution fails before input construction/computation");
    }
}
void recursive_planning() {
    auto k = attribute("k"), v = attribute("v");
    auto relation = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{k, v});
    auto sort = std::make_shared<c::Sort>(c::SortOrder::Ordering{std::make_shared<c::SortOrder>(k, c::SortDirection::ascending())}, true, relation);
    auto planner = std::make_shared<Planner>();
    std::vector<LP> logicals{c::Limit::apply(integer(5), relation), std::make_shared<c::Tail>(integer(5), relation), c::Limit::apply(integer(5), sort)};
    for (size_t i = 0; i < logicals.size(); ++i) {
        auto physical = e::QueryExecution::create_spark_plan(*planner, logicals[i]);
        check((i == 0 && dynamic_cast<const e::CollectLimitExec *>(physical.get())) ||
            (i == 1 && dynamic_cast<const e::CollectTailExec *>(physical.get())) ||
            (i == 2 && dynamic_cast<const e::TakeOrderedAndProjectExec *>(physical.get())), "real ReturnAnswer path selects all three special node identities");
        check(physical->logical_link() == logicals[i] && physical->output().size() == 2 &&
            physical->output()[0]->expr_id() == k->expr_id() && physical->output()[1]->expr_id() == v->expr_id(), "real planning preserves root logical link and output schema");
        check(!physical->exists([](const PP &node) { return dynamic_cast<const e::PlanLater *>(node.get()) != nullptr; }), "shared-owned recursive planner resolves all PlanLater nodes");
        check(dynamic_cast<const Input *>(physical->children()[0].get()), "only LocalRelation leaf fixture supplies physical input");
    }
    auto middle = std::make_shared<c::Filter>(c::Literal::true_literal(), c::Limit::apply(integer(5), sort));
    auto physical = e::QueryExecution::create_spark_plan(*planner, middle);
    auto filter = std::dynamic_pointer_cast<const e::FilterExec>(physical);
    check(filter && dynamic_cast<const e::TakeOrderedAndProjectExec *>(filter->child().get()), "TopK also appears below a real middle-plan Filter");
    auto unsorted_middle = std::make_shared<c::Filter>(c::Literal::true_literal(), c::Limit::apply(integer(5), relation));
    auto ordinary = planner->plan(unsorted_middle).next();
    auto ordinary_filter = std::dynamic_pointer_cast<const e::FilterExec>(ordinary);
    auto ordinary_global = ordinary_filter ? std::dynamic_pointer_cast<const e::GlobalLimitExec>(ordinary_filter->child()) : nullptr;
    check(ordinary_global && dynamic_cast<const e::LocalLimitExec *>(ordinary_global->child().get()),
        "non-root unsorted Limit falls through SpecialLimits to real BasicOperators Global/Local planning");
}
} // namespace
int main() {
    try { strategy_shapes(); node_contracts(); recursive_planning(); std::cout << "Special Limit planning/rejection contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
