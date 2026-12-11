#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/generate_optimization.hpp"
#include "lemo/catalyst/optimizer/column_pruning.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <iostream>

namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class F> void rejects(F action, const char *fragment) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(fragment) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection: " + std::string(fragment));
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
Expr one() { return make<Literal>(d::Value::INTEGER(1)); }
AttributePtr array_attribute(bool contains_null, bool field_nullable, bool fixed = false, bool tie = false) {
    auto element = tie ? d::LogicalType::STRUCT({{"first", d::LogicalType::INTEGER}, {"second", d::LogicalType::INTEGER}})
        : d::LogicalType::STRUCT({{"wide", d::LogicalType::VARCHAR}, {"id", d::LogicalType::INTEGER}, {"price", d::LogicalType::DOUBLE}});
    std::vector<StructField> fields;
    for (size_t i = 0; i < d::StructType::GetChildCount(element); ++i)
        fields.push_back({d::StructType::GetChildName(element, i).GetIdentifierName(), d::StructType::GetChildType(element, i), field_nullable, {}, {}});
    auto type = fixed ? d::LogicalType::ARRAY(element, 2) : d::LogicalType::LIST(element);
    auto annotations = TypeAnnotations::collection(type, contains_null, TypeAnnotations::struct_type(element, fields));
    return make<AttributeReference>("items", type, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, annotations);
}
PlanningBorrow<const Generate> generate(Expr input, bool position = false, bool outer = false, std::vector<AttributePtr> outputs = {}) {
    auto source = make<LocalRelation>(LogicalPlan::Attributes{cast<const Attribute>(input)});
    PlanningBorrow<const Generator> generator = position
        ? PlanningBorrow<const Generator>(make<PosExplode>(input)) : make<Explode>(input);
    const auto schema = generator->element_schema_annotations();
    if (outputs.empty()) for (const auto &field : schema->fields())
        outputs.push_back(make<AttributeReference>("old_" + field.name, field.data_type, field.nullable,
            MetadataBuilder().put("old", true).build(), ExprId::new_expr_id(), std::vector<std::string>{"old_qualifier"}, field.type_annotations));
    return make<Generate>(generator, std::vector<int32_t>{0}, outer, "generated", outputs, source);
}
PlanningBorrow<const Project> project(LP child, bool constant = false) {
    return make<Project>(constant ? Project::ProjectList{make<Alias>(one(), "one")} : Project::ProjectList{}, child);
}
class SourceBatch final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<SourceBatch>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    SourceBatch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override { return "SourceGenerateOptimization"; }
    std::vector<Batch> batches() const override {
        return {{"GenerateOptimization", fixed_point(100), {make<ColumnPruning>(),
            make<CollapseProject>(), make<GenerateOptimization>()}}};
    }
private:PlanningFields<>fields_;
};
class Configured final:public Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<Configured>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings={}){return {prepare_base(access,{},std::move(settings)),{}};}
public:
    Configured(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch> default_batches() const override {
        return {{"GenerateOptimization", once, {make<GenerateOptimization>()}}};
    }
private:PlanningFields<>fields_;
};
class Unassembled final:public Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<Unassembled>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,{}),{}};}
public:
    Unassembled(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
private:PlanningFields<>fields_;
};
void rule_contracts() {
    auto rule=make<GenerateOptimization>();
    for (bool position : {false, true}) for (bool outer : {false, true})
        for (bool contains_null : {false, true}) for (bool field_nullable : {false, true}) {
            auto input = array_attribute(contains_null, field_nullable);
            auto original = generate(input, position, outer);
            TreeNodeTag<std::string> tag{"generate"}; original->set_tag_value(tag, std::string("original"));
            auto top = project(original, true);
            auto after = cast<const Project>(rule->apply(top));
            auto result = cast<const Generate>(after->child());
            const auto extractor = cast<const GetArrayStructFields>(result->generator()->children()[0]);
            check(extractor && extractor->ordinal() == 1 && extractor->num_fields() == 3, "native layout selects integer field");
            check(extractor->contains_null() == (contains_null || field_nullable), "element/field NULL annotations combined");
            check(result->generator_output().size() == original->generator_output().size(), "generator arity unchanged");
            for (size_t i = 0; i < result->generator_output().size(); ++i) {
                check(result->generator_output()[i]->expr_id() == original->generator_output()[i]->expr_id() &&
                    result->generator_output()[i]->name() == original->generator_output()[i]->name(), "old output identity/name retained");
                check(result->generator_output()[i]->data_type() == d::LogicalType::INTEGER && result->generator_output()[i]->metadata().empty() &&
                    result->generator_output()[i]->qualifier().empty(), "output type/metadata/qualifier derive from new schema");
            }
            check(result->outer() == outer && result->qualifier() == original->qualifier() &&
                result->unrequired_child_index() == original->unrequired_child_index() && result->child() == original->child() &&
                result->get_tag_value(tag) == original->get_tag_value(tag), "Generate copy keeps state/child/tags");
            check(after->project_list().to_vector() == top->project_list().to_vector() && original->generator()->children()[0] == input, "parent projection and original tree retained");
            auto needed = make<Project>(Project::ProjectList{original->generator_output().back()}, original);
            check(rule->apply(needed) == needed, "referenced generated value prevents pruning");
            auto needed_child = make<Project>(Project::ProjectList{input}, original);
            check(rule->apply(needed_child) == needed_child, "any Project reference prevents source match");
            check(rule->apply(original) == original && rule->apply(after)->fast_equals(*after), "no Project and repeated scalar-element pass unchanged");
        }
    for (bool fixed : {false, true}) {
        auto result = cast<const Project>(rule->apply(project(generate(array_attribute(false, false, fixed, true)))));
        auto g = cast<const Generate>(result->child());
        auto extractor = cast<const GetArrayStructFields>(g->generator()->children()[0]);
        check(extractor->ordinal() == 0, "stable first field chosen for equal native sizes, LIST and fixed ARRAY");
    }
    auto primitive = make<AttributeReference>("ints", d::LogicalType::LIST(d::LogicalType::INTEGER));
    auto one_field = make<AttributeReference>("one", d::LogicalType::LIST(d::LogicalType::STRUCT({{"v", d::LogicalType::INTEGER}})));
    auto map = make<AttributeReference>("map", d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER));
    for (const auto &input : {primitive, one_field, map}) {
        auto p = project(generate(input)); check(rule->apply(p) == p, "non multi-field struct array unchanged");
    }
    auto input = array_attribute(true, true);
    auto inline_generator = make<Inline>(input);
    auto inlined = make<Generate>(inline_generator, std::vector<int32_t>{0}, false, std::nullopt, LogicalPlan::Attributes{},
        make<LocalRelation>(LogicalPlan::Attributes{input}));
    auto inline_project = project(inlined); check(rule->apply(inline_project) == inline_project, "Inline is not ExplodeBase");
    auto invalid = generate(input, false, false, {make<AttributeReference>("a", d::LogicalType::INTEGER),
        make<AttributeReference>("b", d::LogicalType::INTEGER)});
    rejects([&] { rule->apply(project(invalid)); }, "arity differs");
    auto p = project(generate(input));
    {
        auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.GenerateOptimization");
        lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            check(make<Configured>()->execute(p) == p, "real optimizer exclusion");
        });
    }
    check(make<Configured>()->execute(p) != p, "real optimizer consumer");
    rejects([&] { make<Unassembled>()->execute(p); }, "default batches require query-owned OptimizerServices");
    rejects([&] { rule->apply(nullptr); }, "null plan");
}
auto source_combination() {
    d::DuckDB db(nullptr); d::Connection connection(db);
    auto input = array_attribute(true, true); auto generated = generate(input);
    auto selected = make<Project>(Project::ProjectList{generated->generator_output()[0]}, generated);
    auto count = make<Alias>(lemo::bind_native_count(connection, one())->to_aggregate_expression(), "count");
    auto aggregate = make<Aggregate>(LogicalPlan::Expressions{}, Aggregate::AggregateList{count}, selected);
    auto result = cast<const Aggregate>(make<SourceBatch>()->execute(aggregate));
    check(result && result->aggregate_expressions() == aggregate->aggregate_expressions(), "source count-only aggregate retained");
    auto found = result->find([](const LP &p) { return dynamic_cast<const Generate *>(p.operator->()) != nullptr; });
    check(bool(found), "source combination retains generator");
    auto g = cast<const Generate>(found);
    check(g->generator_output()[0]->data_type() == d::LogicalType::INTEGER && dynamic_cast<const Project *>(g->child().operator->()),
        "ColumnPruning and CollapseProject expose count-only prune and project extractor below Generate");
    auto first = make<Alias>(lemo::bind_native_first(connection, generated->generator_output()[0], false)->to_aggregate_expression(), "needed");
    auto needs_struct = make<Aggregate>(LogicalPlan::Expressions{}, Aggregate::AggregateList{count, first}, selected);
    auto kept = make<SourceBatch>()->execute(needs_struct)->find([](const LP &p) { return dynamic_cast<const Generate *>(p.operator->()) != nullptr; });
    check(kept && cast<const Generate>(kept)->generator_output()[0]->data_type() == d::ListType::GetChildType(input->data_type()),
        "real struct-consuming native First keeps struct, no fake collectList support");
    return result;
}
uint64_t native_unnest_rows(d::Connection &connection, const Expr &input) {
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq(std::vector<AttributePtr>{}));
    auto native = compiler.compile(input);
    auto element = input->data_type().id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(input->data_type()) : d::ArrayType::GetChildType(input->data_type());
    // Fixed native SelectBinder inserts ARRAY -> LIST before LogicalUnnest.
    if (input->data_type().id() == d::LogicalTypeId::ARRAY)
        native = lemo::bind_native_cast(connection, std::move(native), d::LogicalType::LIST(element));
    auto unnest = d::make_uniq<d::LogicalUnnest>(d::TableIndex(100));
    auto expression = d::make_uniq<d::BoundUnnestExpression>(element); expression->ChildMutable() = std::move(native);
    unnest->expressions.push_back(std::move(expression)); unnest->children.push_back(d::make_uniq<d::LogicalDummyScan>(d::TableIndex(101)));
    d::vector<d::unique_ptr<d::Expression>> values; values.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1)));
    auto root = d::make_uniq<d::LogicalProjection>(d::TableIndex(102), std::move(values)); root->children.push_back(std::move(unnest));
    root->ResolveOperatorTypes(); auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    result->Complete(); if (result->HasError()) result->ThrowError();
    for (d::idx_t i = 0; i < result->RowCount(); ++i) check(result->Collection().GetValue(0, i) == d::Value::INTEGER(1), "constant Project full row bag");
    return result->RowCount();
}
void native_cardinality() {
    d::DuckDB db(nullptr); d::Connection connection(db);
    const auto element = d::ListType::GetChildType(array_attribute(true, true)->data_type());
    auto fields = TypeAnnotations::native_empty(element)->fields();
    std::vector<std::pair<d::Value, uint64_t>> cases;
    cases.emplace_back(d::Value(d::LogicalType::LIST(element)), 0);
    cases.emplace_back(d::Value::LIST(element, {}), 0);
    auto value = d::Value::STRUCT({{"wide", d::Value("data")}, {"id", d::Value::INTEGER(7)}, {"price", d::Value::DOUBLE(2.0)}});
    cases.emplace_back(d::Value::LIST(element, {value, d::Value(element), value}), 3);
    cases.emplace_back(d::Value::ARRAY(element, {value, d::Value(element)}), 2);
    for (const auto &entry : cases) {
        auto literal = make<Literal>(entry.first);
        auto extracted = make<GetArrayStructFields>(literal, fields[1], 1, 3, true);
        check(native_unnest_rows(connection, literal) == entry.second && native_unnest_rows(connection, extracted) == entry.second,
            "native original and rewritten arrays preserve expected UNNEST/constant Project rows including NULL elements");
    }
}
}
int main() { lemo::test::initialize_planner_conf();
    try { lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](PlanningOwnerAccess &){rule_contracts();auto result=source_combination();native_cardinality();return result;});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto aggregate=access.borrow(root);check(aggregate->resolved() && aggregate->max_rows()==1 && aggregate->aggregate_expressions().size()==1 && aggregate->clone()->fast_equals(*aggregate),"Root retains native count aggregate and generated subtree across frames");}); std::cout << "GenerateOptimization contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
