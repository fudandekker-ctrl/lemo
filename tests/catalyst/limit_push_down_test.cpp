#include "cspark/catalyst/optimizer/limit_push_down.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <limits>

// Fixed Spark 4.0.1 / 29434ea: Optimizer.scala800-893,
// LimitPushdownSuite and EliminateSortsSuite483-492.
namespace {
using namespace cspark::catalyst;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T> auto as(const LP &plan) {
    auto result = std::dynamic_pointer_cast<const T>(plan); check(bool(result),"unexpected logical node"); return result;
}
template<class F> void rejects(F action, const char *message) {
    bool rejected = false; try { action(); } catch (const std::exception &) { rejected = true; }
    check(rejected,message);
}
auto literal(int32_t value) { return std::make_shared<Literal>(duckdb::Value::INTEGER(value)); }
// Describes explicit bounds only; not measured data or a substitute executor.
class Source final : public LeafNode {
public:
    Source(Attributes output, std::optional<int64_t> total = {}, std::optional<int64_t> per_partition = {})
        : output_(std::move(output)), total_(total), partition_(per_partition) {}
    Attributes output() const override { return output_; }
    std::optional<int64_t> max_rows() const override { return total_; }
    std::optional<int64_t> max_rows_per_partition() const override { return partition_; }
    std::string node_name() const override { return "LimitBoundFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(),"leaf children"); return std::make_shared<Source>(output_,total_,partition_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(),"leaf expressions"); return std::make_shared<Source>(output_,total_,partition_);
    }
    bool same_parameters(const LogicalPlan &other) const override {
        const auto &source = static_cast<const Source &>(other);
        if (total_ != source.total_ || partition_ != source.partition_ || output_.size() != source.output_.size()) return false;
        for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*source.output_[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { return output_.size(); }
private:
    const Attributes output_;
    const std::optional<int64_t> total_, partition_;
};
struct Fixture {
    AttributePtr a = std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    AttributePtr b = std::make_shared<AttributeReference>("b",duckdb::LogicalType::INTEGER);
    LP left = std::make_shared<Source>(LogicalPlan::Attributes{a});
    LP right = std::make_shared<Source>(LogicalPlan::Attributes{b});
};
std::shared_ptr<const Union> result_union(const LP &plan) { return as<Union>(as<LocalLimit>(plan)->child()); }
void bounds_and_union() {
    Fixture f; LimitPushDown rule; auto five = literal(5);
    for (int64_t bound : {4,5,8}) {
        auto child = std::make_shared<Source>(LogicalPlan::Attributes{f.a},100,bound);
        auto u = std::make_shared<Union>(LogicalPlan::Children{child});
        auto result = result_union(rule.apply(std::make_shared<LocalLimit>(five,u)));
        if (bound > 5) check(as<LocalLimit>(result->children()[0])->child() == child,"strictly smaller limit inserts below Union");
        else check(result->children()[0] == child,"equal/larger limit retains bound; uses per-partition not total cap");
    }
    auto bounded = Limit::apply(literal(8),f.left);
    auto u = std::make_shared<Union>(LogicalPlan::Children{bounded});
    auto inserted = as<LocalLimit>(result_union(rule.apply(std::make_shared<LocalLimit>(five,u)))->children()[0]);
    check(inserted->limit_expr() == five && bool(std::dynamic_pointer_cast<const LocalLimit>(inserted->child())),
        "insertion strips one GlobalLimit while preserving inner LocalLimit pending EliminateLimits");
    auto small = Limit::apply(literal(4),f.left);
    check(result_union(rule.apply(std::make_shared<LocalLimit>(five,std::make_shared<Union>(LogicalPlan::Children{small}))))->children()[0] == small,
        "non-inserting path never strips GlobalLimit");
    auto two = std::make_shared<Union>(f.left,f.right);
    auto result = result_union(rule.apply(std::make_shared<LocalLimit>(five,two)));
    check(as<LocalLimit>(result->children()[0])->limit_expr() == five && as<LocalLimit>(result->children()[1])->limit_expr() == five,
        "same original limit expression pushed to both unknown-bound branches");
}
void joins() {
    Fixture f; LimitPushDown rule; auto five = literal(5);
    for (int kind = 0; kind < 8; ++kind) for (bool conditional : {false,true}) for (bool projected : {false,true}) {
        JoinType::Ptr type;
        if (kind == 0) type = std::make_shared<Inner>(); if (kind == 1) type = std::make_shared<Cross>();
        if (kind == 2) type = std::make_shared<LeftOuter>(); if (kind == 3) type = std::make_shared<RightOuter>();
        if (kind == 4) type = std::make_shared<FullOuter>(); if (kind == 5) type = std::make_shared<LeftSemi>();
        if (kind == 6) type = std::make_shared<LeftAnti>(); if (kind == 7) type = std::make_shared<LeftSingle>();
        std::optional<Expr> condition = conditional ? std::optional<Expr>(std::make_shared<EqualTo>(f.a,f.b)) : std::nullopt;
        JoinHint hint{HintInfo{SHUFFLE_MERGE},HintInfo{BROADCAST}};
        auto join = std::make_shared<Join>(f.left,f.right,type,condition,hint);
        LP child = projected ? LP(std::make_shared<Project>(Project::ProjectList{f.a},join)) : LP(join);
        auto original = std::make_shared<LocalLimit>(five,child); auto rewritten = as<LocalLimit>(rule.apply(original));
        auto result = as<Join>(projected ? as<Project>(rewritten->child())->child() : rewritten->child());
        const bool push_left = conditional ? kind == 2 : kind < 7;
        const bool push_right = conditional ? kind == 3 : kind < 7;
        check(bool(std::dynamic_pointer_cast<const LocalLimit>(result->left())) == push_left,"left Join limit matrix");
        check(bool(std::dynamic_pointer_cast<const LocalLimit>(result->right())) == push_right,"right Join limit matrix including independent semi-right1");
        if (push_right) check(IntegerLiteral::unapply(*as<LocalLimit>(result->right())->limit_expr()) ==
            (kind == 5 || kind == 6 ? 1 : 5),"semi/anti right cap is fixed1, not outer limit");
        check(result->condition() == condition && result->hint() == hint && result->join_type() == type,"Join parameters unchanged");
    }
    for (bool anti : {false,true}) {
        JoinType::Ptr type = anti ? JoinType::Ptr(std::make_shared<LeftAnti>()) : JoinType::Ptr(std::make_shared<LeftSemi>());
        auto bare = std::make_shared<Join>(f.left,f.right,type);
        auto result = as<Join>(rule.apply(bare));
        check(result->left() == f.left && as<LocalLimit>(result->right())->child() == f.right,"bare semi/anti right existence cap applies without outer limit");
        auto known_one = std::make_shared<Source>(LogicalPlan::Attributes{f.b},1,9);
        auto guarded = std::make_shared<Join>(f.left,known_one,type);
        check(rule.apply(guarded) == guarded,"outer semi guard reads total maxRows before per-partition helper");
    }
}
void aggregate_one() {
    Fixture f; LimitPushDown rule;
    auto sort = std::make_shared<Sort>(SortOrder::Ordering{std::make_shared<SortOrder>(f.a,SortDirection::ascending())},true,f.left);
    auto aggregate = std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},sort);
    auto original = Limit::apply(literal(1),aggregate);
    auto result = as<Project>(as<LocalLimit>(as<GlobalLimit>(rule.apply(original))->child())->child());
    check(as<LocalLimit>(result->child())->child() == f.left,"limit1 group-only invokes actual EliminateSorts before Project conversion");
    auto alias = std::make_shared<Alias>(f.a,"out");
    auto outer = std::make_shared<Project>(Project::ProjectList{alias},aggregate);
    auto projected = as<Project>(as<LocalLimit>(as<GlobalLimit>(rule.apply(Limit::apply(literal(1),outer)))->child())->child());
    check(projected->project_list()[0] == alias && bool(std::dynamic_pointer_cast<const Project>(projected->child())),
        "outer Project and alias identity retained above aggregate-derived Project");
    auto two = Limit::apply(literal(2),aggregate);
    check(rule.apply(two) == two,"only exact INTEGER1 group-only is transformed");
    auto mismatched = std::make_shared<GlobalLimit>(literal(1),std::make_shared<LocalLimit>(literal(2),aggregate));
    check(rule.apply(mismatched) == mismatched,"Limit extractor requires matching pair expressions");
}
class Batch final : public RuleExecutor<LogicalPlan> {
public:
    Batch(LimitPushDownOptions options, ConstantEvaluator evaluator) : options_(std::move(options)), evaluator_(std::move(evaluator)) {}
protected:
    std::string name() const override { return "LimitPushDownNativeFixture"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {
        return {{"Limit pushdown",fixed_point(10),{std::make_shared<LimitPushDown>(options_),std::make_shared<ConstantFolding>(evaluator_)}}};
    }
private:
    const LimitPushDownOptions options_; const ConstantEvaluator evaluator_;
};
void native_offset(duckdb::Connection &connection) {
    Fixture f; size_t binds = 0; LimitPushDownOptions options;
    options.bind_add = [&](const std::shared_ptr<const Add> &description) {
        ++binds; return std::dynamic_pointer_cast<const Add>(cspark::bind_native_binary_arithmetic(connection,description));
    };
    LimitPushDown rule(options); auto le = literal(1), oe = literal(2);
    auto original = std::make_shared<LocalLimit>(le,std::make_shared<Offset>(oe,f.left));
    auto result = as<Offset>(rule.apply(original)); auto local = as<LocalLimit>(result->child());
    auto sum = std::dynamic_pointer_cast<const Add>(local->limit_expr());
    check(sum && sum->left() == le && sum->right() == oe && sum->binding_matches_input() && result->offset_expr() == oe && binds == 1,
        "Offset rewrite binds actual Add, retains operand order/identity, does not fold result");
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    check(compiler.evaluate_constant(sum).GetValue<int32_t>() == 3,"DuckDB alone computes offset sum");
    Batch batch(options,[&](const Expr &e) { return compiler.evaluate_for_folding(e); });
    auto folded = as<Offset>(batch.execute(original));
    check(IntegerLiteral::unapply(*as<LocalLimit>(folded->child())->limit_expr()) == 3,"real batch folds bound Add via native evaluator");
    rejects([&]{ LimitPushDown().apply(original); },"missing Add service explicitly rejected");
    auto legacy = options; legacy.arithmetic_mode = EvalMode::Legacy;
    rejects([&]{ LimitPushDown(legacy).apply(original); },"unsupported native legacy is not silently bound as ANSI");
    auto malformed = options; malformed.bind_add = [](const auto &) -> std::shared_ptr<const Add> { return {}; };
    rejects([&]{ LimitPushDown(malformed).apply(original); },"null binder result explicitly rejected");
    auto nested = std::make_shared<LocalLimit>(literal(std::numeric_limits<int32_t>::max()-1),
        std::make_shared<Offset>(literal(1),std::make_shared<Offset>(literal(1),f.left)));
    auto expression = as<LocalLimit>(as<Offset>(as<Offset>(rule.apply(nested))->child())->child())->limit_expr();
    rejects([&]{ compiler.evaluate_constant(expression); },"nested generated ANSI overflow propagates from DuckDB");
}
}
int main() {
    try { bounds_and_union(); joins(); aggregate_one(); duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
        native_offset(connection); std::cout << "LimitPushDown contracts and native Add passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
