#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include <iostream>
namespace {
namespace c = cspark::catalyst; namespace e = cspark::execution; namespace agg = e::aggregate; namespace d = duckdb;
using Expr = c::Expression::Ptr; using Attrs = e::SparkPlan::Attributes; using Named = std::shared_ptr<const c::NamedExpression>;
using Names = std::vector<Named>; using AExprs = std::vector<std::shared_ptr<const c::AggregateExpression>>;
void check(bool v, const char *m) { if (!v) throw std::runtime_error(m); }
template<class F> void rejects(F f, const char *text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
auto attr(const char *s) { return std::make_shared<c::AttributeReference>(s, d::LogicalType::INTEGER); }
auto alias(Expr e, const char *s) { return std::make_shared<c::Alias>(e, s); }
// Native aggregate metadata only. No SUM implementation, state allocator or evaluator.
class Function final : public c::AggregateFunction {
public:
    Function(Expr argument, BufferAttributes buffers, BufferAttributes input)
        : args_{std::move(argument)}, buffers_(std::move(buffers)), input_(std::move(input)) {}
    const Children &children() const override { return args_; }
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    d::LogicalType agg_buffer_schema() const override { return d::LogicalType::STRUCT({{"state", d::LogicalType::INTEGER}}); }
    BufferAttributes agg_buffer_attributes() const override { return buffers_; }
    BufferAttributes input_agg_buffer_attributes() const override { return input_; }
    std::string node_name() const override { return "AggregateMetadataFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &e) const override {
        const auto &other = static_cast<const Function &>(e);
        return buffers_.size() == other.buffers_.size() && input_.size() == other.input_.size();
    }
    size_t parameter_hash() const override { return buffers_.size() * 31 + input_.size(); }
    Expr copy_with_children(Children cs) const override { return std::make_shared<Function>(cs.at(0), buffers_, input_); }
private:
    Children args_; BufferAttributes buffers_, input_;
};
class Input final : public e::LeafExecNode {
public:
    Input(Attrs output, c::PartitioningPtr partitioning, c::SortOrder::Ordering ordering = {})
        : output_(std::move(output)), partitioning_(std::move(partitioning)), ordering_(std::move(ordering)) {}
    Attrs output() const override { return output_; }
    c::PartitioningPtr output_partitioning() const override { return partitioning_; }
    c::SortOrder::Ordering output_ordering() const override { return ordering_; }
    std::string node_name() const override { return "AggregateInputFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_children(Children cs) const override { check(cs.empty(), "leaf"); return std::make_shared<Input>(output_, partitioning_, ordering_); }
    Ptr copy_with_expressions(Expressions es) const override {
        c::ExpressionFieldRewriter r(es); auto attributes = r.rewrite(output_); r.require_consumed();
        return std::make_shared<Input>(attributes, partitioning_, ordering_);
    }
    bool same_parameters(const e::SparkPlan &p) const override {
        const auto &other = static_cast<const Input &>(p);
        if (output_.size() != other.output_.size() || !(*partitioning_ == *other.partitioning_)) return false;
        for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t h = partitioning_->num_partitions(); for (const auto &a : output_) h = h * 31 + a->hash_code(); return h; }
    BatchRDDPtr do_execute() const override { throw std::logic_error("fixture has no computation"); }
private:
    Attrs output_; c::PartitioningPtr partitioning_; c::SortOrder::Ordering ordering_;
};
// Exposes the source protected input/buffer contracts and instantiates the
// partition-only trait composition; it is not a native hash aggregate operator.
class MetadataAggregate final : public agg::BaseAggregateExec<> {
public:
    explicit MetadataAggregate(std::shared_ptr<const agg::SortAggregateExec> plan)
        : BaseAggregateExec({}, plan->child()), plan_(std::move(plan)) {}
    const std::optional<Expressions> &required_child_distribution_expressions() const override { return plan_->required_child_distribution_expressions(); }
    bool is_streaming() const override { return plan_->is_streaming(); }
    std::optional<int32_t> num_shuffle_partitions() const override { return plan_->num_shuffle_partitions(); }
    const NamedList &grouping_expressions() const override { return plan_->grouping_expressions(); }
    const AggregateList &aggregate_expressions() const override { return plan_->aggregate_expressions(); }
    const Attributes &aggregate_attributes() const override { return plan_->aggregate_attributes(); }
    int32_t initial_input_buffer_offset() const override { return plan_->initial_input_buffer_offset(); }
    const NamedList &result_expressions() const override { return plan_->result_expressions(); }
    Attrs inputs() const { return input_attributes(); }
    Attrs buffers() const { return aggregate_buffer_attributes(); }
    std::string node_name() const override { return "AggregateContractFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return plan_->expressions(); }
    Ptr copy_with_children(Children) const override { throw std::logic_error("unused fixture copy"); }
    Ptr copy_with_expressions(Expressions) const override { throw std::logic_error("unused fixture copy"); }
    bool same_parameters(const e::SparkPlan &p) const override { return plan_->fast_equals(*static_cast<const MetadataAggregate &>(p).plan_); }
    size_t parameter_hash() const override { return plan_->hash_code(); }
    BatchRDDPtr do_execute() const override { throw std::logic_error("fixture has no computation"); }
private:
    std::shared_ptr<const agg::SortAggregateExec> plan_;
};
void run() {
    auto k = attr("key"), value = attr("value"), old_input = attr("old_input"), current_input = attr("current_input"), buffer = attr("buffer");
    auto fn = std::make_shared<Function>(value, c::AggregateFunction::BufferAttributes{buffer}, c::AggregateFunction::BufferAttributes{current_input});
    auto partial = std::make_shared<c::AggregateExpression>(fn, c::AggregateMode::Partial, false);
    auto final = std::make_shared<c::AggregateExpression>(fn, c::AggregateMode::Final, false, std::nullopt, partial->result_id());
    auto hash = std::make_shared<c::HashPartitioning>(c::Expression::Children{k}, 8);
    auto input = std::make_shared<Input>(Attrs{k, old_input}, hash,
        c::SortOrder::Ordering{std::make_shared<c::SortOrder>(k, c::SortDirection::ascending())});
    auto make = [&](std::optional<c::Expression::Children> required, AExprs functions, Names output, Names groups = {}, bool streaming = false,
        std::optional<int32_t> partitions = std::nullopt) {
        return std::make_shared<agg::SortAggregateExec>(required, streaming, partitions, groups, functions, Attrs{partial->result_attribute()},
            1, output, input);
    };
    auto local = make(std::nullopt, {partial}, {k, current_input}, {k});
    auto grouped = make(c::Expression::Children{k}, {final}, {k, final->result_attribute()}, {k});
    auto global = make(c::Expression::Children{}, {final}, {final->result_attribute()});
    check(dynamic_cast<const c::UnspecifiedDistribution *>(local->required_child_distribution()[0].get()) &&
        dynamic_cast<const c::ClusteredDistribution *>(grouped->required_child_distribution()[0].get()) &&
        dynamic_cast<const c::AllTuples *>(global->required_child_distribution()[0].get()), "None / Some(keys) / Some(empty) distribution distinction");
    check(!grouped->required_child_distribution()[0]->required_num_partitions() &&
        global->required_child_distribution()[0]->required_num_partitions() == 1, "only empty-key final requires a single partition");
    auto base_local = std::make_shared<MetadataAggregate>(local), base_final = std::make_shared<MetadataAggregate>(grouped);
    check(base_local->inputs() == input->output() && base_final->inputs() == Attrs({k, current_input}),
        "SPARK-31620 final input tail uses current function buffer identities after copy; Partial keeps original child");
    check(base_final->buffers() == Attrs{buffer} && base_final->produced_attributes().contains(*current_input) &&
        base_final->produced_attributes().contains(*buffer) && base_final->produced_attributes().contains(*final->result_attribute()) &&
        !base_final->produced_attributes().contains(*k), "produced attributes cover result/internal/rebound buffers but exclude unchanged group");
    check(base_local->output_ordering().empty(), "partition-only base does not claim child ordering");
    auto x = alias(k, "renamed_key");
    auto renamed = make(c::Expression::Children{k}, {final}, {x, final->result_attribute()}, {k});
    auto projected_hash = std::dynamic_pointer_cast<const c::HashPartitioning>(renamed->output_partitioning());
    check(projected_hash && projected_hash->num_partitions() == 8 && projected_hash->expressions()[0]->semantic_equals(*x->to_attribute()),
        "aggregate output alias projects hash guarantee without gather");
    const auto orders = renamed->output_ordering();
    check(orders.size() == 1 && orders[0]->child()->semantic_equals(*x->to_attribute()) && orders[0]->is_ascending() && orders[0]->null_ordering().is_nulls_first(),
        "SortAggregate projects ascending grouping order through result alias");
    check(grouped->required_child_ordering().size() == 1 && grouped->required_child_ordering()[0].size() == 1 &&
        global->required_child_ordering()[0].empty(), "source grouping-only required child ordering; global empty");
    check(global->output_partitioning()->num_partitions() == 8 && dynamic_cast<const c::UnknownPartitioning *>(global->output_partitioning().get()),
        "dropping group loses hash guarantee without claiming single-partition output before preparation");
    check(e::exchange::ValidateRequirements::validate(*grouped) && !e::exchange::ValidateRequirements::validate(*global), "existing validator accepts clustered input, rejects unsatisfied AllTuples");
    auto cosmetic_input = std::dynamic_pointer_cast<const c::AttributeReference>(old_input->with_name("cosmetic"));
    auto cosmetic_fn = std::make_shared<Function>(value, c::AggregateFunction::BufferAttributes{}, c::AggregateFunction::BufferAttributes{cosmetic_input});
    auto cosmetic_final = std::make_shared<c::AggregateExpression>(cosmetic_fn, c::AggregateMode::Final, false);
    auto cosmetic_plan = make(c::Expression::Children{k}, {cosmetic_final}, {k}, {k});
    check(std::make_shared<MetadataAggregate>(cosmetic_plan)->produced_attributes().contains(*cosmetic_input),
        "input buffer missing check uses structural equality, not ExprId");
    auto duplicate_result = make(std::nullopt, {}, {k, k}, {k});
    check(duplicate_result->produced_attributes().contains(*k), "Seq.diff removes only one grouping occurrence, not all matching results");
    auto current2 = attr("current_input2"), old2 = attr("old_input2");
    auto fn2 = std::make_shared<Function>(value, c::AggregateFunction::BufferAttributes{}, c::AggregateFunction::BufferAttributes{current2});
    auto fn_complete = std::make_shared<Function>(value, c::AggregateFunction::BufferAttributes{}, c::AggregateFunction::BufferAttributes{value});
    auto merge2 = std::make_shared<c::AggregateExpression>(fn2, c::AggregateMode::PartialMerge, false);
    auto complete = std::make_shared<c::AggregateExpression>(fn_complete, c::AggregateMode::Complete, false);
    auto mixed_input = std::make_shared<Input>(Attrs{k, old_input, old2}, hash);
    auto mixed = std::make_shared<agg::SortAggregateExec>(std::nullopt, false, std::nullopt, Names{k}, AExprs{final, complete, merge2},
        Attrs{}, 42, Names{k}, mixed_input);
    check(std::make_shared<MetadataAggregate>(mixed)->inputs() == Attrs({k, current_input, current2}),
        "mixed modes replace only Final/PartialMerge tail in aggregate order; offset does not select input tail");
    auto short_input = std::make_shared<Input>(Attrs{k}, hash);
    auto short_plan = std::dynamic_pointer_cast<const agg::SortAggregateExec>(mixed->with_new_children({short_input}));
    check(std::make_shared<MetadataAggregate>(short_plan)->inputs() == Attrs({current_input, current2}), "source dropRight saturates when current buffers exceed child width");
    auto cosmetic_group = k->with_name("different_name");
    auto different_group = make(std::nullopt, {}, {cosmetic_group}, {k});
    check(different_group->produced_attributes().contains(*k), "result-group diff uses structural equality despite equal ExprId");
    auto converted = base_final->to_sort_aggregate();
    check(converted->child() == input && converted->grouping_expressions() == grouped->grouping_expressions() &&
        converted->aggregate_expressions() == grouped->aggregate_expressions() && converted->initial_input_buffer_offset() == 1 &&
        converted->result_expressions() == grouped->result_expressions(), "toSortAggregate preserves complete common descriptor");
    auto clone = std::dynamic_pointer_cast<const agg::SortAggregateExec>(renamed->clone());
    check(clone && clone->fast_equals(*renamed) && clone->hash_code() == renamed->hash_code(), "clone structural identity");
    auto rewritten = std::dynamic_pointer_cast<const agg::SortAggregateExec>(renamed->transform_expressions_down([&](const Expr &expr) -> std::optional<Expr> {
        if (expr->fast_equals(*k)) return k->with_name("changed");
        return {};
    }));
    check(rewritten && rewritten->grouping_expressions()[0]->name() == "changed" && rewritten->child() == input &&
        rewritten->initial_input_buffer_offset() == 1 && rewritten->aggregate_expressions()[0]->result_id() == final->result_id(), "expression rewrite preserves shape and non-expression fields");
    check(grouped->same_result(*grouped->clone()), "inherited canonicalization remains usable");
    auto other_key = attr("key");
    auto sem_child1 = std::make_shared<Input>(Attrs{k}, std::make_shared<c::UnknownPartitioning>(8));
    auto sem_child2 = std::make_shared<Input>(Attrs{other_key}, std::make_shared<c::UnknownPartitioning>(8));
    auto sem1 = std::make_shared<agg::SortAggregateExec>(c::Expression::Children{k}, false, std::nullopt, Names{k}, AExprs{},
        Attrs{}, 0, Names{alias(k, "display_one")}, sem_child1);
    auto sem2 = std::make_shared<agg::SortAggregateExec>(c::Expression::Children{other_key}, false, std::nullopt, Names{other_key}, AExprs{},
        Attrs{}, 0, Names{alias(other_key, "display_two")}, sem_child2);
    check(!sem1->fast_equals(*sem2) && sem1->same_result(*sem2) && sem1->semantic_hash() == sem2->semantic_hash(),
        "group-only aggregate canonicalization normalizes different ExprIds and result alias display names");
    auto required_empty = std::make_shared<agg::SortAggregateExec>(c::Expression::Children{}, false, std::nullopt, Names{}, AExprs{}, Attrs{}, 0, Names{}, sem_child1);
    auto required_none = std::make_shared<agg::SortAggregateExec>(std::nullopt, false, std::nullopt, Names{}, AExprs{}, Attrs{}, 0, Names{}, sem_child1);
    check(!required_empty->fast_equals(*required_none), "optional empty requirement differs structurally from missing requirement");
    check(renamed->simple_string().find("SortAggregate(key=[") == 0 && renamed->verbose_string().find("output=[") != std::string::npos &&
        renamed->verbose_string_with_operator_id().find("Aggregate Attributes") != std::string::npos, "source explain fields");
    auto streaming = make(c::Expression::Children{k}, {final}, {k}, {k}, true);
    rejects([&] { streaming->required_child_distribution(); }, "Expected to set the number");
    auto stateful = make(c::Expression::Children{k}, {final}, {k}, {k}, true, 8);
    rejects([&] { stateful->required_child_distribution(); }, "Stateful streaming");
    rejects([&] { local->execute(); }, "complete DuckDB Task backend");
}
}
int main() { try { run(); std::cout << "Aggregate planning contracts passed\n"; return 0; }
catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
