#include "cspark/catalyst/analysis/widen_set_operation_types.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/pivot.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/duckdb/semantic.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class Function> void rejects(Function function) {
    try { function(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected set-operation coercion rejection");
}
std::shared_ptr<const LocalRelation> relation(std::vector<d::LogicalType> types) {
    LogicalPlan::Attributes output;
    for (size_t i = 0; i < types.size(); ++i)
        output.push_back(std::make_shared<AttributeReference>("c" + std::to_string(i), types[i]));
    return std::make_shared<LocalRelation>(std::move(output));
}
// Matches upstream's unresolved ReferenceAllColumns regression fixture.
class AllColumnsFixture final : public ReferenceAllColumns<UnaryNode> {
public:
    explicit AllColumnsFixture(Ptr child) : ReferenceAllColumns(std::move(child)) {}
    bool resolved() const override { return false; }
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "AllColumnsFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("all-columns expression arity");
        return std::make_shared<AllColumnsFixture>(child());
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("all-columns child arity");
        return std::make_shared<AllColumnsFixture>(children[0]);
    }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class Resolution final : public RuleExecutor<LogicalPlan> {
public:
    explicit Resolution(std::shared_ptr<const WidenSetOperationTypes> rule) : rule_(std::move(rule)) {}
    std::string name() const override { return "NativeSetOperationResolutionFixture"; }
protected:
    std::vector<Batch> batches() const override { return {{"WideningFixture", fixed_point(10, true), {rule_}}}; }
private:
    const std::shared_ptr<const WidenSetOperationTypes> rule_;
};
void run() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto finder = [&](const std::vector<AnnotatedType> &inputs) { return compiler.find_set_operation_type(inputs); };
    auto caster = [&](Expression::Ptr value, d::LogicalType type) {
        return compiler.bind_cast(std::make_shared<Cast>(std::move(value), std::move(type)));
    };
    WidenSetOperationTypes rule(finder, caster);
    auto small = relation({d::LogicalType::SMALLINT});
    auto big = relation({d::LogicalType::BIGINT});
    auto raw = std::make_shared<Union>(small, big);
    auto parent = std::make_shared<Project>(Project::ProjectList{small->output()[0]}, raw);
    auto result = std::dynamic_pointer_cast<const Project>(rule.apply(parent));
    auto widened = std::dynamic_pointer_cast<const Union>(result->child());
    auto projected = std::dynamic_pointer_cast<const Project>(widened->children()[0]);
    auto alias = std::dynamic_pointer_cast<const Alias>(projected->project_list()[0]);
    auto cast = std::dynamic_pointer_cast<const Cast>(alias->child());
    check(widened->resolved() && widened->children().size() == 2 && widened->children()[1] == big && projected->child() == small,
        "only mismatching child receives Project, preserving multi-input structure");
    check(cast && cast->resolved() && alias->name() == small->output()[0]->name() && alias->expr_id() != small->output()[0]->expr_id(),
        "native-bound widening creates fresh Alias with original name");
    check(result->output()[0]->expr_id() == alias->expr_id() && result->missing_input().empty() && result->output()[0]->data_type() == d::LogicalType::BIGINT,
        "new output mapping updates parent references");
    check(rule.apply(result) == result, "already resolved input is a fixed point");
    cspark::CatalystExpressionCompiler local(connection, AttributeSeq(small->output()));
    auto native = local.compile(cast);
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::SMALLINT}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::SMALLINT(-5)); input.data[0].SetValue(1, d::Value(d::LogicalType::SMALLINT)); input.data[0].SetValue(2, d::Value::SMALLINT(8));
    d::Vector output(d::LogicalType::BIGINT);
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    check(output.GetValue(0).GetValue<int64_t>() == -5 && output.GetValue(1).IsNull() && output.GetValue(2).GetValue<int64_t>() == 8,
        "DuckDB executes complete batch Cast with NULL; no C++ value conversion");
    for (bool all : {false, true}) {
        for (bool difference : {false, true}) {
            LogicalPlan::Ptr operation = difference ? std::static_pointer_cast<const LogicalPlan>(std::make_shared<Except>(small, big, all)) :
                std::static_pointer_cast<const LogicalPlan>(std::make_shared<Intersect>(small, big, all));
            auto top = std::make_shared<Project>(Project::ProjectList{small->output()[0]}, operation);
            auto changed = std::dynamic_pointer_cast<const Project>(rule.apply(top));
            check(changed->child()->resolved() && changed->missing_input().empty(), "Except/Intersect map widened left output to parent");
            check(difference ? std::dynamic_pointer_cast<const Except>(changed->child())->is_all() == all :
                std::dynamic_pointer_cast<const Intersect>(changed->child())->is_all() == all, "ALL flag preserved");
        }
    }
    auto huge = relation({d::LogicalType::HUGEINT});
    auto nary = std::dynamic_pointer_cast<const Union>(rule.apply(std::make_shared<Union>(LogicalPlan::Children{small, big, huge})));
    check(nary->children().size() == 3 && nary->children()[2] == huge && nary->output()[0]->data_type() == d::LogicalType::HUGEINT, "n-ary union remains n-ary after common type alignment");
    auto wrapper = std::make_shared<AllColumnsFixture>(raw);
    auto wrapped_parent = std::make_shared<Project>(Project::ProjectList{small->output()[0]}, wrapper);
    auto wrapped = std::dynamic_pointer_cast<const Project>(rule.apply(wrapped_parent));
    check(wrapped->output()[0]->expr_id() != small->output()[0]->expr_id() && wrapped->output()[0]->data_type() == d::LogicalType::BIGINT,
        "mapping passes through unresolved ReferenceAllColumns without reading its references");
    Resolution resolution(std::make_shared<WidenSetOperationTypes>(finder, caster));
    check(resolution.execute(parent)->resolved(), "actual RuleExecutor converges with native type queries and bound Casts");
    const auto left_type = d::LogicalType::STRUCT({{"n", d::LogicalType::SMALLINT}});
    const auto right_type = d::LogicalType::STRUCT({{"n", d::LogicalType::BIGINT}});
    auto left_facts = TypeAnnotations::struct_type(left_type, {{"n", d::LogicalType::SMALLINT, false, MetadataBuilder().put("old", true).build(), {}}});
    auto right_facts = TypeAnnotations::struct_type(right_type, {{"n", d::LogicalType::BIGINT, false, {}, {}}});
    auto left_value = std::make_shared<AttributeReference>("payload", left_type, false, MetadataBuilder().put("root", true).build(),
        ExprId::new_expr_id(), std::vector<std::string>{}, left_facts);
    auto right_value = std::make_shared<AttributeReference>("payload", right_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, right_facts);
    auto struct_left = std::make_shared<LocalRelation>(LogicalPlan::Attributes{left_value});
    auto struct_right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{right_value});
    auto struct_union = std::dynamic_pointer_cast<const Union>(rule.apply(std::make_shared<Union>(struct_left, struct_right)));
    auto generated = struct_union->children()[0]->output()[0];
    check(generated->metadata().empty() && generated->type_annotations() && generated->type_annotations()->fields()[0].metadata.empty() &&
        generated->type_annotations()->fields()[0].data_type == d::LogicalType::BIGINT,
        "widened native complex result preserves target schema facts and source Alias root-metadata behavior");
    const auto mixed = finder({{d::LogicalType::INTEGER}, {d::LogicalType::VARCHAR}});
    check(mixed && mixed->native_type == d::LogicalType::VARCHAR && !compiler.find_unpivot_type({{d::LogicalType::INTEGER}, {d::LogicalType::VARCHAR}}),
        "native setop ForceMax behavior is distinct from Unpivot type query");
    for (const auto &query : {std::string("SELECT 1::SMALLINT UNION ALL SELECT 2::BIGINT"), std::string("SELECT 1::INTEGER UNION ALL SELECT '2'::VARCHAR")}) {
        auto oracle = connection.Query(query); check(!oracle->HasError(), "native set-operation oracle query");
        const auto expected = query.find("SMALLINT") != std::string::npos ? finder({{d::LogicalType::SMALLINT}, {d::LogicalType::BIGINT}}) : mixed;
        check(oracle->GetTypes()[0].EqualsIncludingCollation(expected->native_type), "type-only service agrees with native SQL binder");
    }
    check(cspark::find_native_set_operation_type(connection, {d::LogicalType::SQLNULL, d::LogicalType::SQLNULL}) == d::LogicalType::INTEGER,
        "top-level NULL type becomes native INTEGER");
    check(cspark::find_native_set_operation_type(connection, {d::LogicalType::SQLNULL}, true) == d::LogicalType::SQLNULL,
        "query scope may explicitly retain SQLNULL");
    check(cspark::find_native_set_operation_type(connection, {d::LogicalType::LIST(d::LogicalType::SQLNULL)}) == d::LogicalType::LIST(d::LogicalType::INTEGER),
        "native NULL type exchange recurses through collections");
    rejects([&] { cspark::find_native_set_operation_type(connection, {}); });
    rejects([&] { cspark::find_native_set_operation_type(connection, {d::LogicalType(d::LogicalTypeId::ANY)}); });
    WidenSetOperationTypes missing;
    check(missing.apply(result) == result, "already resolved plans need no backend callbacks");
    rejects([&] { missing.apply(raw); });
    auto by_name = std::make_shared<Union>(LogicalPlan::Children{small, big}, true, true);
    check(missing.apply(by_name) == by_name, "by-name union delegated to ResolveUnion without premature type queries");
    auto mismatch = std::make_shared<Union>(LogicalPlan::Children{small, relation({d::LogicalType::BIGINT, d::LogicalType::INTEGER})});
    check(missing.apply(mismatch) == mismatch, "width mismatch remains for analysis validation");
    auto unready = std::make_shared<Pivot>(std::nullopt, std::make_shared<Literal>(d::Value(1)), LogicalPlan::Expressions{}, LogicalPlan::Expressions{}, small);
    auto blocked = std::make_shared<Union>(unready, big);
    check(missing.apply(blocked) == blocked, "unresolved child blocks type queries and output access");
    auto analyzed = std::make_shared<Union>(small, big); analyzed->set_analyzed();
    check(missing.apply(analyzed) == analyzed, "analyzed subtree skipped");
    auto none = [](const std::vector<AnnotatedType> &) -> std::optional<AnnotatedType> { return {}; };
    check(WidenSetOperationTypes(none).apply(raw) == raw, "no target returns original node without requiring Cast provider");
    auto left = relation({d::LogicalType::SMALLINT, d::LogicalType::INTEGER});
    auto right = relation({d::LogicalType::BIGINT, d::LogicalType::VARCHAR});
    auto partial_finder = [&](const std::vector<AnnotatedType> &inputs) -> std::optional<AnnotatedType> {
        return inputs[0].native_type == d::LogicalType::SMALLINT ? finder(inputs) : std::nullopt;
    };
    auto partial = std::dynamic_pointer_cast<const Union>(WidenSetOperationTypes(partial_finder, caster).apply(std::make_shared<Union>(left, right)));
    check(!partial->resolved() && partial->children()[0]->output()[1] == left->output()[1], "missing target retains that position without fake successful resolution");
    size_t queries = 0, casts = 0;
    auto ordered_finder = [&](const std::vector<AnnotatedType> &inputs) { ++queries; return finder(inputs); };
    auto ordered_caster = [&](Expression::Ptr value, d::LogicalType type) { check(queries == 2, "all targets selected before any Cast"); ++casts; return caster(value, type); };
    WidenSetOperationTypes(ordered_finder, ordered_caster).apply(std::make_shared<Union>(left, right));
    check(queries == 2 && casts > 0, "one common type query per position");
    queries = 0; casts = 0;
    auto failure = [&](const std::vector<AnnotatedType> &inputs) -> std::optional<AnnotatedType> { if (++queries == 2) throw std::runtime_error("native binding failed"); return finder(inputs); };
    rejects([&] { WidenSetOperationTypes(failure, ordered_caster).apply(std::make_shared<Union>(left, right)); });
    check(casts == 0, "native type failure propagates before building any Cast");
    rejects([&] { WidenSetOperationTypes(finder, [](Expression::Ptr value, d::LogicalType type) { return std::make_shared<Cast>(value, type); }).apply(raw); });
}
}
int main() {
    try { run(); std::cout << "Set-operation widening contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
