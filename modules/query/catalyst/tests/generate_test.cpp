#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/optimizer/propagate_empty_relation.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
namespace d = duckdb;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
template<class F> void rejects(F f) {
    try { f(); } catch (const std::invalid_argument &) { return; }
    throw std::runtime_error("expected Generate field rejection");
}
class Source final : public LeafNode {
private:
    using Stored=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;};friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes attrs) {return {capture_origin(),prepare_children(access,{}),{FieldCodec<Attributes>::store(access,attrs)}};}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output() const override {auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
    std::optional<int64_t> max_rows() const override { return 1; }
    Statistics compute_stats(const StatisticsOptions &) const override { return Statistics(100, BigInt(1), {}, true); }
    DistinctKeys distinct_keys(const DistinctKeyOptions &) const override { return {ExpressionSet({output()[0]})}; }
    std::string node_name() const override { return "GenerateSourceFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return copy_with_children({}); }
    Ptr copy_with_children(Children) const override { return make<Source>(output()); }
    bool same_parameters(const LogicalPlan &p) const override { return output() == static_cast<const Source &>(p).output(); }
    size_t parameter_hash() const override { return output().size(); }
private:
    PlanningFields<Stored> fields_;
};
// Planning metadata only: this fixture has no row-producing/close kernel and
// is not an Explode implementation or an executable UDTF.
class ReadCounter final : public lemo::execution::PlanningHeapObject {
    struct GCArgs {std::tuple<int> fields;};friend struct NodeFactory<ReadCounter>;static GCArgs prepare(PlanningOwnerAccess &) {return {{0}};}
public:
    ReadCounter(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void increment() const {++fields_.get<0>();}int count() const {return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
class GeneratorProbe final : public Generator {
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    using Schema=QualifiedNative<d::LogicalType>;
    struct GCArgs {PreparedOrigin origin;std::tuple<StoredChildren,Schema,bool,bool,cppgc::Member<const ReadCounter>> fields;};friend struct NodeFactory<GeneratorProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr input,d::LogicalType schema,bool ready=true,bool broken=false,PlanningBorrow<const ReadCounter> reads={}) {
        if(!reads)reads=NodeFactory<ReadCounter>::make(access);
        return {capture_origin(),{FieldCodec<Children>::store(access,Children{input}),qualify_native(std::move(schema)),ready,broken,access.member(reads)}};
    }
    const d::LogicalType &schema() const {return fields_.get<1>().get();}
    bool ready() const {return fields_.get<2>();}bool broken() const {return fields_.get<3>();}
    PlanningBorrow<const ReadCounter> counter() const {auto access=CurrentAccess::get();return access.local(fields_.get<4>());}
public:
    GeneratorProbe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Generator(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {Generator::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children() const override {return member_view(fields_.get<0>());}
    bool resolved() const override {return ready() && Expression::resolved();}
    d::LogicalType element_schema() const override {counter()->increment();if(broken())throw std::runtime_error("generator schema not bound");return schema();}
    std::string node_name() const override {return "GeneratorSchemaFixture";}
    std::string arg_string(int32_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    Ptr copy_with_children(Children c) const override {return make<GeneratorProbe>(c.at(0),schema(),ready(),broken(),counter());}
    bool same_parameters(const Expression &p) const override {const auto &g=static_cast<const GeneratorProbe &>(p);return ready()==g.ready() && broken()==g.broken() && schema().EqualsIncludingCollation(g.schema());}
    size_t parameter_hash() const override {return schema().Hash() ^ ready() ^ (broken()<<1);}
private:PlanningFields<StoredChildren,Schema,bool,bool,cppgc::Member<const ReadCounter>> fields_;
};
void contracts() {
    auto a = make<AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = make<AttributeReference>("b", d::LogicalType::INTEGER);
    auto g = make<AttributeReference>("generated", d::LogicalType::INTEGER, false, Metadata{},
        ExprId::new_expr_id(), std::vector<std::string>{"old", "qualifier"});
    auto source = make<Source>(LogicalPlan::Attributes{a, b});
    auto reads = make<ReadCounter>();
    auto generator = make<GeneratorProbe>(a, d::LogicalType::STRUCT({{"col", d::LogicalType::INTEGER}}), true, false, reads);
    auto plan = make<Generate>(generator, std::vector<int32_t>{0, 0, -1, 99}, true,
        std::optional<std::string>{"new"}, LogicalPlan::Attributes{g}, source);
    check(plan->required_child_output() == LogicalPlan::Attributes{b} && plan->required_child_output() == LogicalPlan::Attributes{b},
          "duplicate/negative/out-of-range indexes follow source set membership");
    auto output = plan->output();
    check(output.size() == 2 && output[0] == b && output[1]->expr_id() == g->expr_id() && output[1]->nullable() &&
          output[1]->qualifier() == std::vector<std::string>{"new"}, "outer nullability and qualifier replace old qualifier");
    check(!g->nullable() && g->qualifier() == std::vector<std::string>({"old", "qualifier"}), "stored generator output remains unchanged");
    check(plan->produced_attributes().contains(*g) && !plan->produced_attributes().iterator()[0]->nullable(),
          "producedAttributes uses unmodified generatorOutput");
    check(plan->references().contains(*a) && plan->missing_input().empty() && plan->input_set().contains(*a),
          "unrequired output column remains available to generator input references");
    check(plan->expressions().size() == 2 && plan->expressions()[0] == generator && plan->expressions()[1] == g,
          "source expression fields are generator followed by generatorOutput");
    check(plan->has_own_pattern(TreePattern::GENERATE) && plan->resolved() && plan->resolved() && reads->count() == 1,
          "Generate pattern and first successful lazy resolution");
    check(!plan->max_rows() && !plan->max_rows_per_partition() && plan->distinct_keys({}).empty(),
          "generator expansion does not inherit child row bound or unique keys");
    auto no_qualifier = make<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt,
                                                 LogicalPlan::Attributes{g}, source);
    check(no_qualifier->output()[2]->qualifier() == g->qualifier() && !no_qualifier->output()[2]->nullable(),
          "absent qualifier and non-outer preserve generator annotations");
    auto empty_qualifier = make<Generate>(generator, std::vector<int32_t>{}, false, std::optional<std::string>{""},
                                                    LogicalPlan::Attributes{g}, source);
    check(empty_qualifier->output()[2]->qualifier() == std::vector<std::string>{""}, "defined empty qualifier differs from None");
    auto clone = cast<const Generate>(plan->clone());
    check(clone && clone->fast_equals(*plan) && clone->hash_code() == plan->hash_code() && clone->unrequired_child_index() == plan->unrequired_child_index(),
          "deep copy retains source constructor fields");
    auto child2 = make<Source>(LogicalPlan::Attributes{b, a});
    auto copied = cast<const Generate>(plan->with_new_children({child2}));
    check(copied && copied->required_child_output() == LogicalPlan::Attributes{a} && copied->generator() == generator && copied->outer() &&
          copied->qualifier() == plan->qualifier(), "child replacement recomputes required outputs and retains generator/specs");
    auto renamed = g->with_name("renamed");
    auto mapped = cast<const Generate>(plan->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        return e == g ? renamed : e;
    }));
    check(mapped && mapped->generator_output()[0] == renamed && mapped->generator() == generator, "output attribute copy retains generator expression");
    rejects([&] { plan->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr { return e == generator ? a : e; }); });
    rejects([&] { plan->map_expressions([&](const Expression::Ptr &e) -> Expression::Ptr {
        return e == g ? make<Alias>(a, "not_attribute") : e;
    }); });
    auto missing = make<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{}, source);
    check(!missing->resolved(), "element schema arity must match generator output");
    auto wrong_type = make<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{g->with_data_type(d::LogicalType::VARCHAR)}, source);
    check(wrong_type->resolved(), "source resolved guard checks arity, not field type assignment owned by analysis");
    auto unresolved_output = make<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{UnresolvedAttribute::quoted("x")}, source);
    check(!unresolved_output->resolved(), "all generator output attributes must resolve");
    auto never_read = make<ReadCounter>();
    auto unresolved_generator = make<GeneratorProbe>(a, d::LogicalType::INTEGER, false, true, never_read);
    check(!make<Generate>(unresolved_generator, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{g}, source)->resolved() && never_read->count() == 0, "unresolved generator short-circuits schema access");
    auto unbound_child = make<Project>(Project::ProjectList{UnresolvedAttribute::quoted("x")}, source);
    auto schema_guard = make<GeneratorProbe>(a, d::LogicalType::INTEGER, true, true, never_read);
    check(!make<Generate>(schema_guard, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{g}, unbound_child)->resolved() && never_read->count() == 0, "unresolved child short-circuits schema access");
    auto all_pruned = make<Generate>(generator, std::vector<int32_t>{0, 1}, false, std::nullopt,
                                               LogicalPlan::Attributes{g}, source);
    check(all_pruned->required_child_output().empty() && all_pruned->output().size() == 1 &&
          all_pruned->references().contains(*a) && all_pruned->missing_input().empty(),
          "ColumnPruningSuite all-child-output removal still preserves generator input access");
    auto wrong_width = make<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt,
                                                LogicalPlan::Attributes{g, g}, source);
    check(!wrong_width->resolved(), "source generator schema/output arity mismatch is unresolved");
    auto invalid_schema = make<GeneratorProbe>(a, d::LogicalType::INTEGER);
    auto malformed = make<Generate>(invalid_schema, std::vector<int32_t>{}, false, std::nullopt,
        LogicalPlan::Attributes{g}, source);
    bool bad_schema = false;
    try { malformed->resolved(); } catch (const std::logic_error &e) { bad_schema = std::string(e.what()).find("must be STRUCT") != std::string::npos; }
    check(bad_schema, "malformed native generator schema is an explicit contract error");
    auto produced = plan->produced_attributes().iterator().at(0);
    check(!produced->nullable() && produced->qualifier() == g->qualifier(), "producedAttributes uses raw generatorOutput, not qualified/nullable output");
    auto size = plan->stats({});
    check(size.size_in_bytes == 100 && !size.row_count && !size.is_runtime && size.attribute_stats.size() == 0,
          "size-only Generate uses source default, not output row-width scaling");
    plan->invalidate_stats_cache(); StatisticsOptions cbo; cbo.cbo_enabled = true;
    check(plan->stats(cbo).row_count == BigInt(1), "CBO Generate retains source default child-row product estimate");
    auto empty = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto on_empty = make<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt, LogicalPlan::Attributes{g}, empty);
    check(make<PropagateEmptyRelation>()->apply(on_empty) == on_empty, "ordinary Generator cannot be erased: close may emit rows");
    auto array_value = make<Literal>(d::Value(d::LogicalType::LIST(d::LogicalType::INTEGER)));
    auto real_explode = make<Generate>(make<Explode>(array_value), std::vector<int32_t>{}, true,
        std::optional<std::string>{"q"}, LogicalPlan::Attributes{g}, empty);
    auto eliminated = cast<const LocalRelation>(make<PropagateEmptyRelation>()->apply(real_explode));
    check(eliminated && eliminated->output().back()->expr_id() == real_explode->output().back()->expr_id() &&
        eliminated->output().back()->qualifier() == std::vector<std::string>{"q"} && eliminated->output().back()->nullable(),
        "source Generate(Explode) over empty child preserves output identity and outer/qualifier annotations");
    auto pos = make<Generate>(make<PosExplode>(array_value), std::vector<int32_t>{}, false,
        std::nullopt, LogicalPlan::Attributes{a, g}, empty);
    check(make<PropagateEmptyRelation>()->apply(pos) == pos, "source match is Explode, not generic ExplodeBase or all generators");

}
void description_diagnostics() {
    const auto input = make<AttributeReference>("input", d::LogicalType::INTEGER);
    const auto source = make<Source>(LogicalPlan::Attributes{input});
    d::child_list_t<d::LogicalType> fields;
    LogicalPlan::Attributes output;
    std::vector<int32_t> unrequired;
    for (int i = 0; i < 31; ++i) {
        const auto name = "generated_final_" + std::to_string(i);
        fields.emplace_back(d::Identifier(name), d::LogicalType::INTEGER);
        output.push_back(make<AttributeReference>(name, d::LogicalType::INTEGER));
        unrequired.push_back(i);
    }
    const auto generator = make<GeneratorProbe>(input, d::LogicalType::STRUCT(std::move(fields)));
    const auto plan = make<Generate>(generator, unrequired, true, std::optional<std::string>{""}, output, source);
    check(plan->resolved() && plan->required_child_output().empty() && plan->as_code().find("generated_final_30") != std::string::npos &&
        plan->to_json().find("generated_final_30") != std::string::npos && plan->code_arguments().find("29,30]") != std::string::npos,
        "Generate full code/JSON preserve every constructor output and unrequired index beyond short display limit");
    check(plan->arg_string(2).find("generated_final_0") != std::string::npos && plan->arg_string(2).find("generated_final_30") == std::string::npos &&
        plan->arg_string(2).find("...") != std::string::npos, "Generate short diagnostic includes generated output while honoring its field limit");
    check(plan->json_fields().size() == 6 && plan->as_code() == plan->clone()->as_code() && plan->hash_code() == plan->clone()->hash_code(),
        "all six Generate fields survive cloning without including resolution or required-output caches");
    const auto without_qualifier = make<Generate>(generator, unrequired, true, std::optional<std::string>{}, output, source);
    check(!plan->fast_equals(*without_qualifier) && plan->as_code() != without_qualifier->as_code(), "Some(empty) qualifier remains distinct from None in Product and diagnostics");
}

} // namespace

TEST(CatalystGenerate, Contracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        contracts();
    });
}

TEST(CatalystGenerate, DescriptionDiagnostics) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        description_diagnostics();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
