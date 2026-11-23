#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/constant_propagation.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include <iostream>

// Expected structure follows Spark 4.0.1 ConstantPropagationSuite, independently
// of the later ConstantFolding / BooleanSimplification effects.
namespace {
using namespace cspark::catalyst;
using Expr = Expression::Ptr;
using LP = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *fragment) {
    try { action(); } catch (const std::exception &error) {
        check(std::string(error.what()).find(fragment) != std::string::npos, "unexpected rejection"); return;
    }
    throw std::runtime_error("expected rejection");
}
Expr num(int value) { return std::make_shared<Literal>(duckdb::Value::INTEGER(value)); }
Expr both(Expr a, Expr b) { return std::make_shared<And>(a,b); }
Expr either(Expr a, Expr b) { return std::make_shared<Or>(a,b); }
Expr negate(Expr a) { return std::make_shared<Not>(a); }
Expr condition(const LP &plan) { return std::dynamic_pointer_cast<const Filter>(plan)->condition(); }
struct Fixture {
    duckdb::DuckDB database{nullptr}; duckdb::Connection connection{database};
    AttributePtr a = std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    AttributePtr b = std::make_shared<AttributeReference>("b",duckdb::LogicalType::INTEGER);
    AttributePtr d = std::make_shared<AttributeReference>("d",duckdb::LogicalType::INTEGER,false);
    cspark::CatalystExpressionCompiler compiler{connection,AttributeSeq({a,b,d})};
    LP leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b,d});
    Expr eq(Expr l, Expr r, bool safe=false) {
        return compiler.bind_comparison(safe ? std::shared_ptr<const BinaryComparison>(std::make_shared<EqualNullSafe>(l,r)) :
            std::shared_ptr<const BinaryComparison>(std::make_shared<EqualTo>(l,r)));
    }
    Expr gt(Expr l, Expr r) { return compiler.bind_comparison(std::make_shared<GreaterThan>(l,r)); }
    std::shared_ptr<const BinaryArithmetic> add_template;
    Expr add(Expr l, Expr r) {
        // Bind a generic two-slot native kernel once. Independent expected
        // trees then retain exactly the same definition as immutable rewrites;
        // rebinding literal-specialized kernels would compare different facts.
        if (!add_template) add_template=cspark::bind_native_binary_arithmetic(connection,std::make_shared<Add>(a,b,EvalMode::Ansi));
        return add_template->with_new_children({l,r});
    }
    LP filter(Expr e) { return std::make_shared<Filter>(e,leaf); }
    Expr rewrite(Expr e) { return condition(ConstantPropagation().apply(filter(e))); }
    void expected(Expr before, Expr after, const char *message) { auto actual=rewrite(before); if (!actual->fast_equals(*after)) { std::cerr << "actual " << actual->to_json() << "\nexpected " << after->to_json() << "\n"; } check(actual->fast_equals(*after),message); }
};
class Executor final : public RuleExecutor<LogicalPlan> {
public:
    explicit Executor(ConstantEvaluator evaluate) : evaluate_(std::move(evaluate)) {}
protected:
    std::string name() const override { return "ConstantPropagationSourceBatch"; }
    std::vector<Batch> batches() const override {
        return {{"ConstantPropagation",fixed_point(10),{std::make_shared<ConstantPropagation>(),
            std::make_shared<ConstantFolding>(evaluate_),std::make_shared<BooleanSimplification>()}}};
    }
private:
    ConstantEvaluator evaluate_;
};
class Exclusion final : public Optimizer {
public:
    explicit Exclusion(OptimizerSettings settings={}) : Optimizer(nullptr,std::move(settings)) {}
    std::vector<Batch> default_batches() const override {
        return {{"ConstantPropagation",fixed_point(10),{std::make_shared<ConstantPropagation>()}}};
    }
};
class Unassembled final : public Optimizer { public: Unassembled() : Optimizer(nullptr) {} };
void source_structure() {
    Fixture f;
    const auto witness=f.eq(f.b,num(10));
    f.expected(both(f.eq(f.a,f.add(f.b,num(1))),witness),
        both(f.eq(f.a,f.add(num(10),num(1))),witness),"basic substitution is not C++ folding");
    f.expected(both(negate(f.eq(f.a,f.add(f.b,num(1)))),witness),
        both(negate(f.eq(f.a,f.add(num(10),num(1)))),witness),"outside NOT into comparison");
    auto inside=both(negate(witness),f.eq(f.a,f.b));
    f.expected(inside,inside,"NOT never exports mappings");
    auto or_inside=both(either(f.eq(f.a,num(2)),witness),f.gt(f.b,f.a));
    f.expected(or_inside,or_inside,"OR never exports mappings");
    f.expected(both(f.eq(f.a,num(2)),either(f.gt(f.b,f.a),witness)),
        both(f.eq(f.a,num(2)),either(f.gt(f.b,num(2)),witness)),"outer AND enters OR");
    // A nested comparison is not a mapping source, but its attributes are replaced.
    f.expected(both(f.eq(f.a,num(0)),f.eq(f.eq(f.b,f.a),f.eq(f.b,num(0)))),
        both(f.eq(f.a,num(0)),f.eq(f.eq(f.b,num(0)),f.eq(f.b,num(0)))),"nested comparison pre-order");
    f.expected(both(f.eq(f.a,num(1)),both(f.eq(f.a,num(2)),f.gt(f.b,f.a))),
        both(f.eq(num(2),num(1)),both(f.eq(f.a,num(2)),f.gt(f.b,num(2)))),"rightmost conflict wins, earlier witness replaced");
    auto copy=f.eq(f.a,num(1)); auto original=f.eq(f.a,num(1));
    check(copy!=original && copy->fast_equals(*original),"independent structural predicate");
    f.expected(both(original,copy),both(original,copy),"structurally equal witnesses protected");
    auto nullable=negate(both(f.eq(f.a,num(1)),f.gt(f.a,num(0))));
    f.expected(nullable,nullable,"nullable NOT safeToReplace false");
    f.expected(negate(both(f.eq(f.d,num(1)),f.gt(f.d,num(0)))),
        negate(both(f.eq(f.d,num(1)),f.gt(num(1),num(0)))),"nonnull NOT substitution");
    auto twice=negate(negate(both(f.eq(f.a,num(1)),f.gt(f.a,num(0)))));
    f.expected(twice,twice,"double NOT does not reset nullIsFalse");
    for (bool safe : {false,true}) for (bool reverse : {false,true}) {
        auto literal=std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
        auto evidence=reverse?f.eq(literal,f.a,safe):f.eq(f.a,literal,safe);
        f.expected(both(evidence,f.gt(f.b,f.a)),both(evidence,f.gt(f.b,literal)),"four equality directions and typed NULL");
    }
    // ExprId, rather than name or pointer, is the map identity.
    auto renamed=f.a->with_name("renamed");
    f.expected(both(f.eq(f.a,num(1)),f.gt(f.b,renamed)),
        both(f.eq(f.a,num(1)),f.gt(f.b,num(1))),"same ExprId cosmetic rename");
    auto other=std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    auto distinct=both(f.eq(f.a,num(1)),f.gt(f.b,other));
    f.expected(distinct,distinct,"same name distinct ExprId");
    auto boolean=std::make_shared<AttributeReference>("flag",duckdb::LogicalType::BOOLEAN);
    auto boolean_eq=f.eq(boolean,Literal::true_literal());
    rejects([&]{f.rewrite(both(boolean_eq,boolean));},"unqualified");
    auto input=f.filter(both(f.eq(f.a,num(1)),f.gt(f.b,f.a)));
    TreeNodeTag<std::string> tag{"constant-propagation"}; input->set_tag_value(tag,std::string("kept"));
    auto output=ConstantPropagation().apply(input);
    check(output->children()[0]==f.leaf && output->same_output(*input) && output->get_tag_value(tag)==input->get_tag_value(tag),"Filter identity and tags");
    check(condition(input)->references().contains(*f.a),"original tree immutable");
    check(ConstantPropagation().apply(output)->fast_equals(*output),"rule idempotent");
    auto outer=std::make_shared<Filter>(f.gt(f.b,f.a),input);
    auto nested=ConstantPropagation().apply(outer);
    check(condition(nested)==outer->condition() && nested->children()[0]->fast_equals(*output),"bottom-up Filter traversal, no mapping between filters");
    auto project=std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(condition(input),"condition")},f.leaf);
    check(ConstantPropagation().apply(project)==project,"Project is outside rule domain");
    rejects([&]{ConstantPropagation().apply(nullptr);},"null plan");
}
void combinations_and_native() {
    Fixture f;
    Executor executor([&](const Expr &e){return f.compiler.evaluate_for_folding(e);});
    auto input=f.filter(both(f.eq(f.a,f.add(f.b,num(1))),f.eq(f.b,num(10))));
    auto expected=both(f.eq(f.a,num(11)),f.eq(f.b,num(10)));
    check(condition(executor.execute(input))->fast_equals(*expected),"source FixedPoint + ConstantFolding + BooleanSimplification");
    auto specialized=cspark::bind_native_binary_arithmetic(f.connection,std::make_shared<Add>(f.b,num(1),EvalMode::Ansi));
    auto specialized_input=f.filter(both(f.eq(f.a,specialized),f.eq(f.b,num(10))));
    auto specialized_output=condition(ConstantPropagation().apply(specialized_input));
    auto rewritten_add=std::dynamic_pointer_cast<const BinaryArithmetic>(specialized_output->children()[0]->children()[1]);
    check(rewritten_add && rewritten_add->function()==specialized->function() && rewritten_add->binding_matches_input(),
        "literal-specialized native definition retained and still qualified");
    check(condition(executor.execute(specialized_input))->fast_equals(*expected),"specialized native Add folds to independent source expected 11");
    auto branches=either(both(f.eq(f.a,num(1)),f.gt(f.b,f.a)),both(f.eq(f.b,num(2)),f.gt(f.a,f.b)));
    f.expected(branches,either(both(f.eq(f.a,num(1)),f.gt(f.b,num(1))),
        both(f.eq(f.b,num(2)),f.gt(f.a,num(2)))),"OR branches optimize independently");
    auto conflict=f.filter(both(f.eq(f.a,num(1)),f.eq(f.a,num(2))));
    check(condition(executor.execute(conflict))->fast_equals(*Literal::false_literal()),"conflict folds false in source combination");
    auto dup=f.eq(f.a,num(1));
    check(condition(executor.execute(f.filter(both(dup,f.eq(f.a,num(1))))))->fast_equals(*dup),"duplicate eliminated by later BooleanSimplification");
    auto original=both(f.eq(f.a,num(1)),either(f.gt(f.b,f.a),negate(f.eq(f.a,f.b))));
    auto rewritten=f.rewrite(original);
    std::vector<duckdb::Value> values{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::INTEGER(0),duckdb::Value::INTEGER(1),duckdb::Value::INTEGER(2)};
    for(const auto &a:values) for(const auto &b:values) {
        auto eval=[&](const Expr &e){
            auto substituted=e->transform([&](const Expr &node)->std::optional<Expr>{
                if(const auto *attr=dynamic_cast<const AttributeReference*>(node.get())) {
                    if(attr->expr_id()==f.a->expr_id()) return std::make_shared<Literal>(a);
                    if(attr->expr_id()==f.b->expr_id()) return std::make_shared<Literal>(b);
                }
                return {};
            });
            auto value=f.compiler.evaluate_constant(substituted);
            return !value.IsNull() && value.GetValue<bool>();
        };
        check(eval(original)==eval(rewritten),"native Filter TRUE acceptance including NULL");
    }
    auto null_witness=negate(both(f.eq(f.d,std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER))),f.gt(f.d,num(0))));
    // Execute the exact unqualified source rewrite independently. The rule
    // must reject this path rather than return this different Filter condition.
    auto typed_null=std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    auto propagated_null=negate(both(f.eq(f.d,typed_null),f.gt(typed_null,num(0))));
    auto eval_nonnull_negative=[&](const Expr &e) {
        auto substituted=e->transform([&](const Expr &node)->std::optional<Expr> {
            if(const auto *attr=dynamic_cast<const AttributeReference*>(node.get()))
                if(attr->expr_id()==f.d->expr_id()) return num(-1);
            return {};
        });
        return f.compiler.evaluate_constant(substituted);
    };
    auto before_null=eval_nonnull_negative(null_witness), after_null=eval_nonnull_negative(propagated_null);
    check(!before_null.IsNull() && before_null.GetValue<bool>(),"independent native NOT(NULL AND FALSE) is TRUE");
    check(after_null.IsNull(),"independent native unqualified source rewrite is NULL");
    rejects([&]{f.rewrite(null_witness);},"NULL witness under NOT");
    auto reverse_null=negate(both(f.eq(typed_null,f.d),f.gt(f.d,num(0))));
    rejects([&]{f.rewrite(reverse_null);},"NULL witness under NOT");
    auto nested_null=negate(either(Literal::false_literal(),both(f.eq(f.d,typed_null),f.gt(f.d,num(0)))));
    rejects([&]{f.rewrite(nested_null);},"NULL witness under NOT");
    // Null-safe equality retains a FALSE witness for the nonnullable input;
    // its source replacement does not have the ordinary-equality counterexample.
    for (bool reverse : {false,true}) {
        auto witness=reverse?f.eq(typed_null,f.d,true):f.eq(f.d,typed_null,true);
        auto safe_null=negate(both(witness,f.gt(f.d,num(0))));
        f.expected(safe_null,negate(both(witness,f.gt(typed_null,num(0)))),"null-safe NULL witness retains source mechanism");
        auto safe_value=eval_nonnull_negative(f.rewrite(safe_null));
        check(!safe_value.IsNull() && safe_value.GetValue<bool>(),"native null-safe witness still accepts negative nonnull row");
    }
    OptimizerSettings settings;
    auto simple=f.filter(both(f.eq(f.a,num(1)),f.gt(f.b,f.a)));
    {
        using Conf = cspark::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.ConstantPropagation");
        Conf::with_existing_conf(excluded_conf, [&] {
            check(Exclusion(settings).execute(simple)->fast_equals(*simple),"real Optimizer exclusion");
        });
    }
    check(!Exclusion().execute(simple)->fast_equals(*simple),"real Optimizer configured consumer");
    rejects([&]{Unassembled().execute(simple);},"unavailable");
    auto raw=both(std::make_shared<EqualTo>(f.a,num(1)),f.gt(f.b,f.a));
    rejects([&]{f.rewrite(raw);},"unqualified");
    auto float_a=std::make_shared<AttributeReference>("f",duckdb::LogicalType::DOUBLE);
    auto fl=std::make_shared<Literal>(duckdb::Value::DOUBLE(0.0));
    auto float_eq=f.eq(float_a,fl);
    rejects([&]{f.rewrite(both(float_eq,f.eq(float_a,fl)));},"unqualified");
    auto text=std::make_shared<AttributeReference>("s",duckdb::LogicalType::VARCHAR);
    auto text_eq=f.eq(text,std::make_shared<Literal>(duckdb::Value("A")));
    rejects([&]{f.rewrite(both(text_eq,text_eq));},"unqualified");
}
}
int main() { cspark::test::initialize_planner_conf();
    try { source_structure(); combinations_and_native(); std::cout<<"constant propagation contracts passed\n"; return 0; }
    catch(const std::exception &error) { std::cerr<<error.what()<<'\n'; return 1; }
}
