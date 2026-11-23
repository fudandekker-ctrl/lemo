#include "cspark/catalyst/optimizer/propagate_empty_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using Ptr = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f, const std::string &text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected: " + text);
}
class Executor final : public RuleExecutor<LogicalPlan> {
public:
    Executor(CastSupport::CastFactory factory = {}, bool enabled = true) : factory_(std::move(factory)), enabled_(enabled) {}
protected:
    std::string name() const override { return "PropagateEmptyFixture"; }
    std::vector<Batch> batches() const override {
        std::vector<std::shared_ptr<const Rule<LogicalPlan>>> rules;
        if (enabled_) rules.push_back(std::make_shared<PropagateEmptyRelation>(factory_));
        return {{"Propagate Empty Relation", fixed_point(10), std::move(rules)}};
    }
private:
    CastSupport::CastFactory factory_;
    bool enabled_;
};
class ProtectedInputs final : public PropagateEmptyRelationBase {
public:
    ProtectedInputs() : PropagateEmptyRelationBase("tests.ProtectedInputs") {}
    std::optional<Ptr> local_match(const Ptr &plan) const { return common_apply_func(plan); }
protected:
    bool can_execute_without_join(const Ptr &) const override { return false; }
    Ptr apply_internal(const Ptr &plan) const override {
        return plan->transform_up([&](const Ptr &node) { return common_apply_func(node); });
    }
};
std::shared_ptr<const LocalRelation> relation(std::shared_ptr<d::Connection> connection, AttributePtr attr,
                                             bool nonempty, bool stream = false) {
    if (!nonempty) return std::make_shared<LocalRelation>(LogicalPlan::Attributes{attr}, nullptr, stream);
    auto result = connection->Query("VALUES (7::INTEGER)");
    if (result->HasError()) throw std::runtime_error(result->GetError());
    auto chunk = result->Fetch();
    auto data = std::make_shared<cspark::NativeLocalRelationData>(connection, result->GetTypes(),
        std::vector<std::reference_wrapper<d::DataChunk>>{*chunk});
    return std::make_shared<LocalRelation>(LogicalPlan::Attributes{attr}, cspark::catalyst_local_relation_data(data), stream);
}
void expect_empty(const Ptr &plan, const LogicalPlan::Attributes &output, bool stream = false) {
    auto local = std::dynamic_pointer_cast<const LocalRelation>(plan);
    check(local && local->max_rows() == 0 && local->is_streaming() == stream, "empty relation and streaming marker");
    check(local->output().size() == output.size() && local->resolved(), "resolved empty output width");
    for (size_t i = 0; i < output.size(); ++i)
        check(local->output()[i]->fast_equals(*output[i]), "empty relation preserves exact source output attributes");
}
void union_cases(std::shared_ptr<d::Connection> connection) {
    auto metadata = MetadataBuilder().put("test", int64_t(1)).build();
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER, true, metadata);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::INTEGER, false);
    auto c = std::make_shared<AttributeReference>("c", d::LogicalType::INTEGER, false);
    auto ae = relation(connection, a, false), av = relation(connection, a, true);
    auto be = relation(connection, b, false), bv = relation(connection, b, true), cv = relation(connection, c, true);
    PropagateEmptyRelation rule;
    auto all = std::make_shared<Union>(ae, be); expect_empty(rule.apply(all), all->output());
    auto keep_first = std::make_shared<Union>(av, be);
    check(rule.apply(keep_first) == av, "source keeps first nonempty branch without alias when identities match");
    auto remove_first = std::make_shared<Union>(ae, bv);
    auto projected = std::dynamic_pointer_cast<const Project>(rule.apply(remove_first));
    check(projected && projected->child() == bv, "empty first union branch is replaced with output alias projection");
    const auto alias = std::dynamic_pointer_cast<const Alias>(projected->project_list().at(0));
    check(alias && alias->expr_id() == a->expr_id() && alias->name() == "a" && alias->child() == b &&
          alias->explicit_metadata() == std::optional<Metadata>(metadata), "source union old identity/name/explicit metadata");
    check(!projected->output()[0]->nullable() && projected->resolved(), "source union nullability may become nonnullable");
    auto many = std::make_shared<Union>(LogicalPlan::Children{ae, bv, cv}, true, true, SetOperationOptions{false});
    auto result = std::dynamic_pointer_cast<const Project>(rule.apply(many));
    auto reduced = result ? std::dynamic_pointer_cast<const Union>(result->child()) : nullptr;
    check(reduced && reduced->children() == LogicalPlan::Children{bv, cv} && !reduced->by_name() &&
          !reduced->allow_missing_col() && !reduced->options().lazy_output, "source constructs positional Union, retaining query config");
    auto none = std::make_shared<Union>(av, bv);
    check(rule.apply(none) == none && Executor({}, false).execute(remove_first) == remove_first, "no empty branch and optional-rule exclusion");
    auto streaming = relation(connection, b, false, true);
    auto mixed = std::make_shared<Union>(ae, streaming);
    expect_empty(rule.apply(mixed), mixed->output(), true);
}
void join_cases(std::shared_ptr<d::Connection> connection, cspark::CatalystExpressionCompiler &compiler) {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER, false);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::INTEGER, false);
    CastSupport::CastFactory factory = [&](Expression::Ptr e, d::LogicalType t) { return compiler.bind_cast(std::make_shared<Cast>(e, t)); };
    const std::vector<JoinType::Ptr> types{std::make_shared<Inner>(), std::make_shared<Cross>(),
        std::make_shared<LeftOuter>(), std::make_shared<RightOuter>(), std::make_shared<FullOuter>(),
        std::make_shared<LeftAnti>(), std::make_shared<LeftSemi>()};
    for (bool left_nonempty : {false, true}) for (bool right_nonempty : {false, true}) for (const auto &type : types) {
        auto left = relation(connection, a, left_nonempty), right = relation(connection, b, right_nonempty);
        auto join = std::make_shared<Join>(left, right, type, std::make_shared<EqualTo>(a, b));
        auto result = Executor(factory).execute(join);
        const bool lo = dynamic_cast<const LeftOuter *>(type.get()), ro = dynamic_cast<const RightOuter *>(type.get());
        const bool fo = dynamic_cast<const FullOuter *>(type.get()), anti = dynamic_cast<const LeftAnti *>(type.get());
        if (left_nonempty && right_nonempty) check(result == join, "nonempty conditional join remains unchanged");
        else if (anti && left_nonempty && !right_nonempty) check(result == left, "anti join with empty right returns left");
        else if (((lo || fo) && left_nonempty && !right_nonempty) || ((ro || fo) && right_nonempty && !left_nonempty)) {
            auto p = std::dynamic_pointer_cast<const Project>(result);
            check(p && p->project_list().size() == 2 && p->missing_input().empty() && p->resolved(), "outer join becomes resolved NULL projection");
            size_t index = left_nonempty ? 1 : 0;
            auto null = std::dynamic_pointer_cast<const Alias>(p->project_list()[index]);
            auto cast = null ? std::dynamic_pointer_cast<const Cast>(null->child()) : nullptr;
            check(cast && cast->native_binding() && null->expr_id() == (left_nonempty ? b : a)->expr_id() &&
                  compiler.evaluate_constant(cast).IsNull(), "NULL side uses native bound Cast and original ExprId");
        } else expect_empty(result, join->output());
    }
    for (const auto &type : types) {
        auto left = relation(connection, a, true), right = relation(connection, b, true);
        auto join = std::make_shared<Join>(left, right, type, Literal::false_literal());
        auto result = Executor(factory).execute(join);
        if (dynamic_cast<const FullOuter *>(type.get())) check(result == join, "source does not remove nonempty full outer false join");
        else if (dynamic_cast<const LeftAnti *>(type.get())) check(result == left, "source anti false join returns left");
        else if (dynamic_cast<const LeftOuter *>(type.get()) || dynamic_cast<const RightOuter *>(type.get()))
            check(dynamic_cast<const Project *>(result.get()), "source outer false condition NULL projection");
        else expect_empty(result, join->output());
    }
    auto left = relation(connection, a, true), right = relation(connection, b, true);
    auto semi = std::make_shared<Join>(left, right, std::make_shared<LeftSemi>());
    auto anti = std::make_shared<Join>(left, right, std::make_shared<LeftAnti>());
    check(Executor(factory).execute(semi) == left, "unconditional semi with known nonempty right");
    expect_empty(Executor(factory).execute(anti), anti->output());
    auto unknown = std::make_shared<Join>(left, std::make_shared<OneRowRelation>(), std::make_shared<LeftSemi>());
    check(Executor(factory).execute(unknown) == unknown, "nonEmpty only recognizes native LocalRelation");
    auto bound_zero = std::make_shared<Offset>(std::make_shared<Literal>(d::Value::INTEGER(1)), std::make_shared<OneRowRelation>());
    auto bound_join = std::make_shared<Join>(bound_zero, right, std::make_shared<Inner>());
    check(bound_zero->max_rows() == 0 && Executor(factory).execute(bound_join) == bound_join,
          "empty propagation does not replace LocalRelation proof with arbitrary maxRows zero");
    ProtectedInputs protected_rule;
    check(protected_rule.apply(semi) == semi, "canExecuteWithoutJoin protects unconditional semi bypass");
    expect_empty(protected_rule.apply(anti), anti->output());
    auto protected_empty = relation(connection, b, false);
    auto protected_outer = std::make_shared<Join>(left, protected_empty, std::make_shared<LeftOuter>());
    auto protected_anti = std::make_shared<Join>(left, protected_empty, std::make_shared<LeftAnti>());
    check(protected_rule.apply(protected_outer) == protected_outer && protected_rule.apply(protected_anti) == protected_anti,
          "canExecuteWithoutJoin keeps outer and anti joins when input cannot execute alone");
    check(protected_rule.local_match(protected_outer) == std::optional<Ptr>(protected_outer),
          "source common partial function matches a protected unchanged join");
    auto null_condition = std::make_shared<Join>(left, right, std::make_shared<Inner>(),
        std::make_shared<Literal>(d::Value(d::LogicalType::BOOLEAN)));
    check(Executor(factory).execute(null_condition) == null_condition, "NULL literal is not the source FalseLiteral case");
    auto stream = relation(connection, a, false, true);
    auto stream_join = std::make_shared<Join>(stream, right, std::make_shared<Inner>(), Literal::false_literal());
    check(Executor(factory).execute(stream_join) == stream_join, "streaming children preserve join state-management boundary");
    check(!protected_rule.local_match(stream_join), "streaming join fails the source partial-function guard");
    auto outer = std::make_shared<Join>(left, relation(connection, b, false), std::make_shared<LeftOuter>());
    rejects([&] { PropagateEmptyRelation().apply(outer); }, "native Cast binding is not configured");
    auto broken = [&](Expression::Ptr e, d::LogicalType) { return compiler.bind_cast(std::make_shared<Cast>(e, d::LogicalType::VARCHAR)); };
    rejects([&] { PropagateEmptyRelation(broken).apply(outer); }, "incompatible descriptor");
}
void unary_and_root(std::shared_ptr<d::Connection> connection) {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::INTEGER);
    auto empty = relation(connection, a, false);
    auto one = std::make_shared<Literal>(d::Value::INTEGER(1));
    std::vector<Ptr> unary{
        std::make_shared<Project>(Project::ProjectList{a}, empty), std::make_shared<Filter>(Literal::true_literal(), empty),
        std::make_shared<Sort>(SortOrder::Ordering{}, false, empty), std::make_shared<GlobalLimit>(one, empty),
        std::make_shared<LocalLimit>(one, empty), std::make_shared<Offset>(one, empty),
        std::make_shared<RebalancePartitions>(Expression::Children{}, empty),
        std::make_shared<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, empty)};
    for (const auto &plan : unary) expect_empty(Executor().execute(plan), plan->output());
    auto scalar = std::make_shared<Aggregate>(Expression::Children{}, Aggregate::AggregateList{}, empty);
    check(Executor().execute(scalar) == scalar, "global aggregate may produce one row on empty input");
    auto tail = std::make_shared<Tail>(one, empty);
    check(Executor().execute(tail) == tail, "Tail is not an extra source propagation branch");
    check(ProtectedInputs().local_match(tail) == std::optional<Ptr>(tail),
          "source empty-child unary default is a matched unchanged plan");
    auto root = std::make_shared<Repartition>(3, true, empty);
    check(Executor().execute(root) == root, "SPARK-39915 preserves user-specified root repartition");
    auto root2 = std::make_shared<Repartition>(3, true, relation(connection, a, false));
    auto wrapped = std::make_shared<Filter>(Literal::true_literal(), std::make_shared<Project>(Project::ProjectList{a}, root2));
    check(Executor().execute(wrapped) == wrapped, "root repartition tagging walks through Project and Filter");
    auto sort = std::make_shared<Sort>(SortOrder::Ordering{}, false,
        std::make_shared<Repartition>(3, true, relation(connection, a, false)));
    expect_empty(Executor().execute(sort), sort->output());
    auto automatic = std::make_shared<RepartitionByExpression>(Expression::Children{}, relation(connection, a, false), std::nullopt);
    expect_empty(Executor().execute(automatic), automatic->output());
    auto explicit_count = std::make_shared<RepartitionByExpression>(Expression::Children{}, relation(connection, a, false), 2);
    check(Executor().execute(explicit_count) == explicit_count, "explicit repartition count is user specified");
    auto explicit_keys = std::make_shared<RepartitionByExpression>(Expression::Children{a}, relation(connection, a, false), std::nullopt);
    check(Executor().execute(explicit_keys) == explicit_keys, "explicit partition keys are user specified");
    auto stream = relation(connection, a, false, true);
    auto limit = Limit::apply(one, stream);
    check(Executor().execute(limit) == limit, "source streaming Limit guard");
    auto stream_grouped = std::make_shared<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, stream);
    check(Executor().execute(stream_grouped) == stream_grouped, "source streaming grouped aggregate guard");
    auto stream_project = std::make_shared<Project>(Project::ProjectList{a}, stream);
    expect_empty(Executor().execute(stream_project), stream_project->output(), true);
}
} // namespace
int main() {
    try {
        d::DuckDB db(nullptr); auto connection = std::make_shared<d::Connection>(db);
        cspark::CatalystExpressionCompiler compiler(*connection, AttributeSeq({}));
        union_cases(connection); join_cases(connection, compiler); unary_and_root(connection);
        std::cout << "Empty relation propagation contracts passed\n"; return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
