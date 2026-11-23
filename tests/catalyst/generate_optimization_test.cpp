#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/generate_optimization.hpp"
#include "cspark/catalyst/optimizer/column_pruning.hpp"
#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/duckdb/semantic.hpp"
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <iostream>

namespace {
using namespace cspark::catalyst;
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
Expr one() { return std::make_shared<Literal>(d::Value::INTEGER(1)); }
AttributePtr array_attribute(bool contains_null, bool field_nullable, bool fixed = false, bool tie = false) {
    auto element = tie ? d::LogicalType::STRUCT({{"first", d::LogicalType::INTEGER}, {"second", d::LogicalType::INTEGER}})
        : d::LogicalType::STRUCT({{"wide", d::LogicalType::VARCHAR}, {"id", d::LogicalType::INTEGER}, {"price", d::LogicalType::DOUBLE}});
    std::vector<StructField> fields;
    for (size_t i = 0; i < d::StructType::GetChildCount(element); ++i)
        fields.push_back({d::StructType::GetChildName(element, i).GetIdentifierName(), d::StructType::GetChildType(element, i), field_nullable, {}, {}});
    auto type = fixed ? d::LogicalType::ARRAY(element, 2) : d::LogicalType::LIST(element);
    auto annotations = TypeAnnotations::collection(type, contains_null, TypeAnnotations::struct_type(element, fields));
    return std::make_shared<AttributeReference>("items", type, true, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, annotations);
}
std::shared_ptr<const Generate> generate(Expr input, bool position = false, bool outer = false, std::vector<AttributePtr> outputs = {}) {
    auto source = std::make_shared<LocalRelation>(LogicalPlan::Attributes{std::dynamic_pointer_cast<const Attribute>(input)});
    std::shared_ptr<const Generator> generator = position
        ? std::shared_ptr<const Generator>(std::make_shared<PosExplode>(input)) : std::make_shared<Explode>(input);
    const auto schema = generator->element_schema_annotations();
    if (outputs.empty()) for (const auto &field : schema->fields())
        outputs.push_back(std::make_shared<AttributeReference>("old_" + field.name, field.data_type, field.nullable,
            MetadataBuilder().put("old", true).build(), ExprId::new_expr_id(), std::vector<std::string>{"old_qualifier"}, field.type_annotations));
    return std::make_shared<Generate>(generator, std::vector<int32_t>{0}, outer, "generated", outputs, source);
}
std::shared_ptr<const Project> project(LP child, bool constant = false) {
    return std::make_shared<Project>(constant ? Project::ProjectList{std::make_shared<Alias>(one(), "one")} : Project::ProjectList{}, child);
}
class SourceBatch final : public RuleExecutor<LogicalPlan> {
protected:
    std::string name() const override { return "SourceGenerateOptimization"; }
    std::vector<Batch> batches() const override {
        return {{"GenerateOptimization", fixed_point(100), {std::make_shared<ColumnPruning>(),
            std::make_shared<CollapseProject>(), std::make_shared<GenerateOptimization>()}}};
    }
};
class Configured final : public Optimizer {
public:
    explicit Configured(OptimizerSettings settings = {}) : Optimizer(nullptr, std::move(settings)) {}
    std::vector<Batch> default_batches() const override {
        return {{"GenerateOptimization", once, {std::make_shared<GenerateOptimization>()}}};
    }
};
class Unassembled final : public Optimizer { public: Unassembled() : Optimizer(nullptr) {} };
void rule_contracts() {
    GenerateOptimization rule;
    for (bool position : {false, true}) for (bool outer : {false, true})
        for (bool contains_null : {false, true}) for (bool field_nullable : {false, true}) {
            auto input = array_attribute(contains_null, field_nullable);
            auto original = generate(input, position, outer);
            TreeNodeTag<std::string> tag{"generate"}; original->set_tag_value(tag, std::string("original"));
            auto top = project(original, true);
            auto after = std::dynamic_pointer_cast<const Project>(rule.apply(top));
            auto result = std::dynamic_pointer_cast<const Generate>(after->child());
            const auto extractor = std::dynamic_pointer_cast<const GetArrayStructFields>(result->generator()->children()[0]);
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
            check(after->project_list() == top->project_list() && original->generator()->children()[0] == input, "parent projection and original tree retained");
            auto needed = std::make_shared<Project>(Project::ProjectList{original->generator_output().back()}, original);
            check(rule.apply(needed) == needed, "referenced generated value prevents pruning");
            auto needed_child = std::make_shared<Project>(Project::ProjectList{input}, original);
            check(rule.apply(needed_child) == needed_child, "any Project reference prevents source match");
            check(rule.apply(original) == original && rule.apply(after)->fast_equals(*after), "no Project and repeated scalar-element pass unchanged");
        }
    for (bool fixed : {false, true}) {
        auto result = std::dynamic_pointer_cast<const Project>(rule.apply(project(generate(array_attribute(false, false, fixed, true)))));
        auto g = std::dynamic_pointer_cast<const Generate>(result->child());
        auto extractor = std::dynamic_pointer_cast<const GetArrayStructFields>(g->generator()->children()[0]);
        check(extractor->ordinal() == 0, "stable first field chosen for equal native sizes, LIST and fixed ARRAY");
    }
    auto primitive = std::make_shared<AttributeReference>("ints", d::LogicalType::LIST(d::LogicalType::INTEGER));
    auto one_field = std::make_shared<AttributeReference>("one", d::LogicalType::LIST(d::LogicalType::STRUCT({{"v", d::LogicalType::INTEGER}})));
    auto map = std::make_shared<AttributeReference>("map", d::LogicalType::MAP(d::LogicalType::INTEGER, d::LogicalType::INTEGER));
    for (const auto &input : {primitive, one_field, map}) {
        auto p = project(generate(input)); check(rule.apply(p) == p, "non multi-field struct array unchanged");
    }
    auto input = array_attribute(true, true);
    auto inline_generator = std::make_shared<Inline>(input);
    auto inlined = std::make_shared<Generate>(inline_generator, std::vector<int32_t>{0}, false, std::nullopt, LogicalPlan::Attributes{},
        std::make_shared<LocalRelation>(LogicalPlan::Attributes{input}));
    auto inline_project = project(inlined); check(rule.apply(inline_project) == inline_project, "Inline is not ExplodeBase");
    auto invalid = generate(input, false, false, {std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER),
        std::make_shared<AttributeReference>("b", d::LogicalType::INTEGER)});
    rejects([&] { rule.apply(project(invalid)); }, "arity differs");
    auto p = project(generate(input));
    {
        auto exclusion_conf = cspark::sql::internal::SQLConf::get()->clone();
        exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.GenerateOptimization");
        cspark::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
            check(Configured().execute(p) == p, "real optimizer exclusion");
        });
    }
    check(Configured().execute(p) != p, "real optimizer consumer");
    rejects([&] { Unassembled().execute(p); }, "unavailable");
    rejects([&] { rule.apply(nullptr); }, "null plan");
}
void source_combination() {
    d::DuckDB db(nullptr); d::Connection connection(db);
    auto input = array_attribute(true, true); auto generated = generate(input);
    auto selected = std::make_shared<Project>(Project::ProjectList{generated->generator_output()[0]}, generated);
    auto count = std::make_shared<Alias>(cspark::bind_native_count(connection, one())->to_aggregate_expression(), "count");
    auto aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{}, Aggregate::AggregateList{count}, selected);
    auto result = std::dynamic_pointer_cast<const Aggregate>(SourceBatch().execute(aggregate));
    check(result && result->aggregate_expressions() == aggregate->aggregate_expressions(), "source count-only aggregate retained");
    auto found = result->find([](const LP &p) { return dynamic_cast<const Generate *>(p.get()) != nullptr; });
    check(bool(found), "source combination retains generator");
    auto g = std::dynamic_pointer_cast<const Generate>(found);
    check(g->generator_output()[0]->data_type() == d::LogicalType::INTEGER && dynamic_cast<const Project *>(g->child().get()),
        "ColumnPruning and CollapseProject expose count-only prune and project extractor below Generate");
    auto first = std::make_shared<Alias>(cspark::bind_native_first(connection, generated->generator_output()[0], false)->to_aggregate_expression(), "needed");
    auto needs_struct = std::make_shared<Aggregate>(LogicalPlan::Expressions{}, Aggregate::AggregateList{count, first}, selected);
    auto kept = SourceBatch().execute(needs_struct)->find([](const LP &p) { return dynamic_cast<const Generate *>(p.get()) != nullptr; });
    check(kept && std::dynamic_pointer_cast<const Generate>(kept)->generator_output()[0]->data_type() == d::ListType::GetChildType(input->data_type()),
        "real struct-consuming native First keeps struct, no fake collectList support");
}
uint64_t native_unnest_rows(d::Connection &connection, const Expr &input) {
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq(std::vector<AttributePtr>{}));
    auto native = compiler.compile(input);
    auto element = input->data_type().id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(input->data_type()) : d::ArrayType::GetChildType(input->data_type());
    // Fixed native SelectBinder inserts ARRAY -> LIST before LogicalUnnest.
    if (input->data_type().id() == d::LogicalTypeId::ARRAY)
        native = cspark::bind_native_cast(connection, std::move(native), d::LogicalType::LIST(element));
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
        auto literal = std::make_shared<Literal>(entry.first);
        auto extracted = std::make_shared<GetArrayStructFields>(literal, fields[1], 1, 3, true);
        check(native_unnest_rows(connection, literal) == entry.second && native_unnest_rows(connection, extracted) == entry.second,
            "native original and rewritten arrays preserve expected UNNEST/constant Project rows including NULL elements");
    }
}
}
int main() { cspark::test::initialize_planner_conf();
    try { rule_contracts(); source_combination(); native_cardinality(); std::cout << "GenerateOptimization contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
