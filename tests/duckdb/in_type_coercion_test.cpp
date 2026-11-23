#include "cspark/catalyst/analysis/in_type_coercion.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/in.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/optimizer/rewrite_predicate_subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection");
}
template<class T, class U> auto as(const std::shared_ptr<U> &p) {
    auto result = std::dynamic_pointer_cast<const T>(p); check(bool(result), "unexpected coercion shape"); return result;
}
E lit(d::Value v) { return std::make_shared<Literal>(std::move(v)); }
E integer(int v) { return lit(d::Value::INTEGER(v)); }
E real(double v) { return lit(d::Value::DOUBLE(v)); }
auto attr(std::string name, d::LogicalType type) { return std::make_shared<AttributeReference>(std::move(name), std::move(type), true); }
P project(E e) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e), "v")}, std::make_shared<OneRowRelation>()); }
E value(const P &p) { return as<Alias>(as<Project>(p)->project_list()[0])->child(); }
d::Value oracle(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql); if (result->HasError()) throw std::runtime_error(result->GetError());
    auto chunk = result->Fetch(); check(chunk && chunk->size() == 1, "independent SQL cardinality"); return chunk->GetValue(0, 0);
}
bool same(const d::Value &a, const d::Value &b) { return a.type() == b.type() && a.IsNull() == b.IsNull() && (a.IsNull() || a == b); }
class Batch final : public RuleExecutor<LogicalPlan> {
public:
    explicit Batch(std::shared_ptr<const InConversion> rule) : rule_(std::move(rule)) {}
protected:
    std::string name() const override { return "InCoercionSourceBatch"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override { return {{"Resolution", fixed_point(10, true, "inCoercionTestMaxIterations"), {rule_}}}; }
private:
    std::shared_ptr<const InConversion> rule_;
};
void list_contracts_and_execution() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto helper = std::make_shared<InTypeCoercion>(cspark::native_in_type_coercion_bindings(connection));
    auto rule = std::make_shared<InConversion>(helper, true); Batch batch(rule);
    const std::vector<std::pair<std::shared_ptr<const In>, std::string>> cases{
        {std::make_shared<In>(integer(2), Expression::Children{real(1.5), real(2), real(2)}), "SELECT 2 IN (1.5::DOUBLE,2::DOUBLE,2::DOUBLE)"},
        {std::make_shared<In>(lit(d::Value(d::LogicalType::SQLNULL)), Expression::Children{integer(1), real(2)}), "SELECT NULL IN (1,2::DOUBLE)"},
        {std::make_shared<In>(integer(3), Expression::Children{lit(d::Value(d::LogicalType::SQLNULL)), real(2)}), "SELECT 3 IN (NULL,2::DOUBLE)"},
        {std::make_shared<In>(lit(d::Value("2")), Expression::Children{integer(2)}), "SELECT '2' IN (2)"},
        {std::make_shared<In>(lit(d::Value::BOOLEAN(true)), Expression::Children{integer(1)}), "SELECT TRUE IN (1)"},
        {std::make_shared<In>(lit(d::Value::DECIMAL(123,7,2)), Expression::Children{integer(1),lit(d::Value::DECIMAL(123,8,2))}), "SELECT 1.23::DECIMAL(7,2) IN (1,1.23::DECIMAL(8,2))"}
    };
    for (const auto &entry : cases) {
        auto input = project(entry.first); const TreeNodeTag<int> tag{"in_coercion"}; input->set_tag_value(tag, 7);
        auto result = batch.execute(input); auto converted = as<In>(value(result));
        check(converted != entry.first && converted->children().size() == entry.first->children().size(), "heterogeneous source IN rewritten preserving arity");
        for (size_t i = 0; i < converted->children().size(); ++i)
            check(as<Cast>(converted->children()[i])->child() == entry.first->children()[i], "source wraps every operand in order, including already-target type");
        check(!converted->resolved(), "type coercion does not invent native parent proof");
        check(as<Alias>(as<Project>(result)->project_list()[0])->expr_id() == as<Alias>(as<Project>(input)->project_list()[0])->expr_id() && result->get_tag_value(tag) == 7 && value(input) == entry.first, "output identity, tags and original tree preserved");
        auto bound = compiler.bind_in(converted);
        check(bound->resolved() && same(compiler.evaluate_constant(bound), oracle(connection, entry.second)), "real native preparation and full IN computation match independent SQL");
        check(batch.execute(result)->fast_equals(*result), "source type coercion fixed point before parent preparation");
    }
    auto same_type = std::make_shared<In>(integer(1), Expression::Children{integer(2)});
    auto empty = std::make_shared<In>(integer(1), Expression::Children{}, true);
    check(helper->apply(same_type) == same_type && helper->apply(empty) == empty, "same types and empty list unchanged, configuration retained");
    auto waiting = project(std::make_shared<In>(integer(1), Expression::Children{std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"}), real(2)}));
    check(rule->apply(waiting)->fast_equals(*waiting), "unresolved member waits before helper type access");
    auto waiting_value = project(std::make_shared<In>(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"}), Expression::Children{integer(1)}));
    check(rule->apply(waiting_value)->fast_equals(*waiting_value), "unresolved value waits");
    auto analyzed = project(cases.front().first); analyzed->set_analyzed(); check(rule->apply(analyzed) == analyzed, "analyzed subtree skipped");
    CombinedTypeCoercionRule combined({std::make_shared<InConversion>(helper)});
    check(value(combined.apply(project(cases.front().first)))->fast_equals(*value(rule->apply(project(cases.front().first)))), "production Combined consumes transform without test-only RuleId");
    auto bad = as<In>(helper->apply(std::make_shared<In>(lit(d::Value("bad")), Expression::Children{integer(1)})));
    rejects([&] { compiler.evaluate_constant(compiler.bind_in(bad)); }, "bad");
    auto x = attr("x", d::LogicalType::INTEGER); cspark::CatalystExpressionCompiler column_compiler(connection, AttributeSeq({x}));
    auto expression = column_compiler.bind_in(as<In>(helper->apply(std::make_shared<In>(x, Expression::Children{real(2), real(2), lit(d::Value(d::LogicalType::DOUBLE))}))));
    auto native = column_compiler.compile(expression); d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER}); input.SetChildCardinality(4);
    for (size_t i = 0; i < 4; ++i) input.data[0].SetValue(i, i == 2 ? d::Value(d::LogicalType::INTEGER) : d::Value::INTEGER(i == 3 ? 2 : static_cast<int>(i+1)));
    d::Vector output(d::LogicalType::BOOLEAN);
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    check(output.GetValue(0).IsNull() && output.GetValue(1).GetValue<bool>() && output.GetValue(2).IsNull() && output.GetValue(3).GetValue<bool>(), "native NULL, miss, duplicates and multirow batch");
}
void subquery_rewrite_and_consumers() {
    d::DuckDB database(nullptr); d::Connection connection(database); cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_in_type_coercion_bindings(connection); auto helper = std::make_shared<InTypeCoercion>(bindings); InConversion rule(helper, true);
    auto lhs = attr("outer_value", d::LogicalType::DOUBLE), rhs = attr("right_value", d::LogicalType::INTEGER);
    auto right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{rhs});
    auto query = std::make_shared<ListQuery>(right, Expression::Children{}, ExprId::new_expr_id(), 1);
    auto original = std::make_shared<InSubquery>(Expression::Children{lhs}, query, true);
    auto converted = as<InSubquery>(value(rule.apply(project(original)))); auto projected = as<Project>(converted->query()->plan()); auto alias = as<Alias>(projected->project_list()[0]);
    check(converted->values()[0] == lhs && as<Cast>(alias->child())->child() == rhs && alias->name() == rhs->name() && alias->expr_id() != rhs->expr_id(), "RHS-only Cast has original name and new Alias identity");
    check(projected->child() == right && converted->query()->expr_id() == query->expr_id() && converted->query()->num_cols() == 1 && converted->legacy_in_subquery_nullability(), "Project has original child, ListQuery identity and configuration retained");
    check(!converted->native_binding() && !converted->resolved(), "rewritten subquery requires separate native row/order preparation");
    auto bound = compiler.bind_in_subquery(converted); check(bound->resolved(), "actual native IN-subquery preparation consumes coerced types");
    check(helper->apply(bound) == bound && helper->apply(converted) == converted, "resolved and same-typed unbound subqueries do not grow Projects");
    PredicateSubqueryRewriteOptions options; options.domain.bind_comparison = [&](auto e) { return compiler.bind_comparison(e); };
    auto joined = RewritePredicateSubquery(options).apply(std::make_shared<Filter>(bound, std::make_shared<LocalRelation>(LogicalPlan::Attributes{lhs})));
    auto joins = joined->collect<std::shared_ptr<const Join>>([](const P &p) -> std::optional<std::shared_ptr<const Join>> { if (auto j = std::dynamic_pointer_cast<const Join>(p)) return j; return {}; });
    check(joins.size() == 1 && joins[0]->join_type()->sql() == "LEFT SEMI" && joins[0]->condition(), "real predicate-subquery rewrite consumes analyzed coercion into semi join");
    auto small_lhs = attr("left_small", d::LogicalType::SMALLINT), large_rhs = attr("right_large", d::LogicalType::BIGINT);
    auto wide_right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{large_rhs});
    auto outer = attr("correlated", d::LogicalType::INTEGER); auto join_condition = compiler.bind_comparison(std::make_shared<EqualTo>(outer, outer));
    auto hint = std::make_shared<HintInfo>(HintInfo{BROADCAST});
    auto wide_query = std::make_shared<ListQuery>(wide_right, Expression::Children{outer}, ExprId::new_expr_id(), 1, Expression::Children{join_condition}, hint);
    auto left_only = as<InSubquery>(helper->apply(std::make_shared<InSubquery>(Expression::Children{small_lhs}, wide_query)));
    auto left_project = as<Project>(left_only->query()->plan());
    check(left_project->project_list()[0] == large_rhs && as<Cast>(left_only->values()[0])->child() == small_lhs, "LHS-only conversion still adds source Project with unchanged RHS attribute");
    check(left_only->query()->outer_attrs() == wide_query->outer_attrs() && left_only->query()->join_cond() == wide_query->join_cond() && left_only->query()->expr_id() == wide_query->expr_id() && left_only->query()->hint() == hint, "ListQuery correlated attachments, hint and identity retained");
    auto a = attr("a", d::LogicalType::SMALLINT), b = attr("b", d::LogicalType::DOUBLE);
    auto c = attr("c", d::LogicalType::BIGINT), e = attr("e", d::LogicalType::INTEGER);
    auto multi_right = std::make_shared<LocalRelation>(LogicalPlan::Attributes{c,e}); auto multi_query = std::make_shared<ListQuery>(multi_right, Expression::Children{}, ExprId::new_expr_id(), 2);
    auto multi = as<InSubquery>(helper->apply(std::make_shared<InSubquery>(Expression::Children{a,b}, multi_query)));
    check(as<Project>(multi->query()->plan())->project_list()[0] == c && as<Cast>(multi->values()[0])->data_type() == d::LogicalType::BIGINT && as<Alias>(as<Project>(multi->query()->plan())->project_list()[1])->data_type() == d::LogicalType::DOUBLE, "multiple columns adapt independently");
    check(compiler.bind_in_subquery(multi)->resolved(), "multi-column native row and ordering binding");
    auto narrowed_query = std::make_shared<ListQuery>(multi_right, Expression::Children{}, ExprId::new_expr_id(), 1);
    auto wrong_width = std::make_shared<InSubquery>(Expression::Children{a}, narrowed_query); check(helper->apply(wrong_width) == wrong_width, "guard uses full plan output width even when childOutputs matches LHS");
    auto unsupported = std::make_shared<InSubquery>(Expression::Children{attr("d", d::LogicalType::DATE)}, std::make_shared<ListQuery>(right, Expression::Children{}, ExprId::new_expr_id(), 1));
    check(helper->apply(unsupported) == unsupported, "native no-common pair preserves entire input");
    cspark::CatalystExpressionCompiler task_compiler(connection, AttributeSeq({lhs}));
    rejects([&] { task_compiler.compile(bound); }, "Unsupported");
}
void provider_contracts_and_lifetime() {
    d::DuckDB database(nullptr); d::Connection connection(database); cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_in_type_coercion_bindings(connection); auto input = std::make_shared<In>(integer(1), Expression::Children{real(2)});
    auto none = bindings; none.wider_common = [](const auto &) -> std::optional<AnnotatedType> { return {}; };
    check(InTypeCoercion(none).apply(input) == input, "no common list type preserves original");
    auto invalid = bindings; invalid.wider_common = [](const auto &) -> std::optional<AnnotatedType> { return AnnotatedType(d::LogicalType(d::LogicalTypeId::INVALID)); };
    rejects([&] { InTypeCoercion(invalid).apply(input); }, "incomplete common type");
    rejects([&] { InTypeCoercion().apply(input); }, "service unavailable");
    auto throws = bindings; throws.wider_common = [](const auto &) -> std::optional<AnnotatedType> { throw std::runtime_error("type lookup failed"); };
    rejects([&] { InTypeCoercion(throws).apply(input); }, "type lookup failed");
    auto rhs = attr("r", d::LogicalType::BIGINT); auto query = std::make_shared<ListQuery>(std::make_shared<LocalRelation>(LogicalPlan::Attributes{rhs,rhs}), Expression::Children{}, ExprId::new_expr_id(), 2);
    auto sub = std::make_shared<InSubquery>(Expression::Children{integer(1),integer(2)}, query);
    int calls = 0, casts = 0; auto all = bindings;
    all.wider_two = [&](const auto &, const auto &) -> std::optional<AnnotatedType> { ++calls; if (calls == 1) return {}; return AnnotatedType(d::LogicalType::BIGINT); };
    all.cast = [&](auto child, auto type) { ++casts; return bindings.cast(std::move(child), std::move(type)); };
    check(InTypeCoercion(all).apply(sub) == sub && calls == 2 && casts == 0, "all pairs queried, none prevents every Cast and partial rewrite");
    calls = 0; all.wider_two = [&](const auto &, const auto &) -> std::optional<AnnotatedType> { if (++calls == 1) return {}; throw std::runtime_error("later pair failed"); };
    rejects([&] { InTypeCoercion(all).apply(sub); }, "later pair failed"); check(casts == 0, "later error not swallowed behind earlier None");
    auto collation = attr("s", d::LogicalType::VARCHAR_COLLATION("nocase"));
    rejects([&] { InTypeCoercion(bindings).apply(std::make_shared<In>(collation, Expression::Children{integer(1)})); }, "collation requires qualified");
    E description;
    { d::DuckDB old(nullptr); d::Connection c(old); auto h = InTypeCoercion(cspark::native_in_type_coercion_bindings(c)); description = h.apply(input); }
    check(same(compiler.evaluate_constant(compiler.bind_in(as<In>(description))), oracle(connection, "SELECT 1::DOUBLE IN (2::DOUBLE)")), "descriptors rebind after producer connection destroyed");
    Expression::Rule retained;
    { auto h = std::make_shared<InTypeCoercion>(bindings); retained = InConversion(h, true).transform(); }
    check(retained(input).has_value(), "transform owns helper lifetime");
}
} // namespace
int main() {
    try { list_contracts_and_execution(); subquery_rewrite_and_consumers(); provider_contracts_and_lifetime(); std::cout << "IN type coercion contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
