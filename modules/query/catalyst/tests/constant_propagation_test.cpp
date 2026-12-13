#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/constant_propagation.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>

// Expected structure follows Spark 4.0.1 ConstantPropagationSuite, independently
// of the later ConstantFolding / BooleanSimplification effects.
namespace {
using namespace lemo::catalyst;
using Expr = Expression::Ptr;
using LP = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *fragment) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(fragment) == std::string::npos) {
            throw std::runtime_error(std::string("expected rejection containing ") + fragment +
                                     ", received: " + error.what());
        }
        return;
    }
    throw std::runtime_error("expected rejection");
}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
ConstantEvaluator evaluator(const lemo::NativePlanningConnection &connection,LogicalPlan::Attributes attrs){
    auto access=CurrentAccess::get();using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,LogicalPlan::Attributes>;
    return ConstantEvaluator::make(access,Captures(qualify_native(connection),std::move(attrs)),[](PlanningOwnerAccess &,const Captures &captures,const Expr &e){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq(std::get<1>(captures))).evaluate_for_folding(e);});
}
Expr num(int value) { return make<Literal>(duckdb::Value::INTEGER(value)); }
Expr both(Expr a, Expr b) { return make<And>(a,b); }
Expr either(Expr a, Expr b) { return make<Or>(a,b); }
Expr negate(Expr a) { return make<Not>(a); }
Expr condition(const LP &plan) { return cast<const Filter>(plan)->condition(); }
struct Fixture {
    duckdb::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease;
    duckdb::Connection &connection;
    AttributePtr a = make<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    AttributePtr b = make<AttributeReference>("b",duckdb::LogicalType::INTEGER);
    AttributePtr d = make<AttributeReference>("d",duckdb::LogicalType::INTEGER,false);
    lemo::CatalystExpressionCompiler compiler{connection,AttributeSeq({a,b,d})};
    LP leaf = make<LocalRelation>(LogicalPlan::Attributes{a,b,d});
    explicit Fixture(duckdb::DuckDB *retained_database=nullptr):lease(lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(retained_database?*retained_database:database))),connection(*lease.get()){}
    Expr eq(Expr l, Expr r, bool safe=false) {
        return compiler.bind_comparison(safe ? PlanningBorrow<const BinaryComparison>(make<EqualNullSafe>(l,r)) :
            PlanningBorrow<const BinaryComparison>(make<EqualTo>(l,r)));
    }
    Expr gt(Expr l, Expr r) { return compiler.bind_comparison(make<GreaterThan>(l,r)); }
    PlanningBorrow<const BinaryArithmetic> add_template;
    Expr add(Expr l, Expr r) {
        // Bind a generic two-slot native kernel once. Independent expected
        // trees then retain exactly the same definition as immutable rewrites;
        // rebinding literal-specialized kernels would compare different facts.
        if (!add_template) add_template=lemo::bind_native_binary_arithmetic(connection,make<Add>(a,b,EvalMode::Ansi));
        return add_template->with_new_children({l,r});
    }
    LP filter(Expr e) { return make<Filter>(e,leaf); }
    Expr rewrite(Expr e) { return condition(make<ConstantPropagation>()->apply(filter(e))); }
    void expected(Expr before, Expr after, const char *message) { auto actual=rewrite(before); if (!actual->fast_equals(*after)) { std::cerr << "actual " << actual->to_json() << "\nexpected " << after->to_json() << "\n"; } check(actual->fast_equals(*after),message); }
};
class Executor final:public RuleExecutor<LogicalPlan> {
    using Stored=typename FieldCodec<ConstantEvaluator>::Stored;
    struct GCArgs{std::tuple<Stored>fields;};friend struct NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &access,ConstantEvaluator evaluate){return {{FieldCodec<ConstantEvaluator>::store(access,evaluate)}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "ConstantPropagationSourceBatch";}
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {{"ConstantPropagation",fixed_point(10),{make<ConstantPropagation>(),make<ConstantFolding>(FieldRead<Stored>::read(access,fields_.get<0>())),make<BooleanSimplification>()}}};}
private:PlanningFields<Stored>fields_;
};
class Exclusion final:public Optimizer {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<Exclusion>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings={}){return {prepare_base(access,{},std::move(settings)),{}};}
public:
    Exclusion(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch>default_batches()const override{return {{"ConstantPropagation",fixed_point(10),{make<ConstantPropagation>()}}};}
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
        auto literal=make<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
        auto evidence=reverse?f.eq(literal,f.a,safe):f.eq(f.a,literal,safe);
        f.expected(both(evidence,f.gt(f.b,f.a)),both(evidence,f.gt(f.b,literal)),"four equality directions and typed NULL");
    }
    // ExprId, rather than name or pointer, is the map identity.
    auto renamed=f.a->with_name("renamed");
    f.expected(both(f.eq(f.a,num(1)),f.gt(f.b,renamed)),
        both(f.eq(f.a,num(1)),f.gt(f.b,num(1))),"same ExprId cosmetic rename");
    auto other=make<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    auto distinct=both(f.eq(f.a,num(1)),f.gt(f.b,other));
    f.expected(distinct,distinct,"same name distinct ExprId");
    auto boolean=make<AttributeReference>("flag",duckdb::LogicalType::BOOLEAN);
    auto boolean_eq=f.eq(boolean,Literal::true_literal());
    f.expected(both(boolean_eq,boolean),both(boolean_eq,boolean),"valid unqualified boolean remains unchanged");
    auto input=f.filter(both(f.eq(f.a,num(1)),f.gt(f.b,f.a)));
    TreeNodeTag<std::string> tag{"constant-propagation"}; input->set_tag_value(tag,std::string("kept"));
    auto output=make<ConstantPropagation>()->apply(input);
    check(output->children()[0]==f.leaf && output->same_output(*input) && output->get_tag_value(tag)==input->get_tag_value(tag),"Filter identity and tags");
    check(condition(input)->references().contains(*f.a),"original tree immutable");
    check(make<ConstantPropagation>()->apply(output)->fast_equals(*output),"rule idempotent");
    auto outer=make<Filter>(f.gt(f.b,f.a),input);
    auto nested=make<ConstantPropagation>()->apply(outer);
    check(condition(nested)==outer->condition() && nested->children()[0]->fast_equals(*output),"bottom-up Filter traversal, no mapping between filters");
    auto project=make<Project>(Project::ProjectList{make<Alias>(condition(input),"condition")},f.leaf);
    check(make<ConstantPropagation>()->apply(project)==project,"Project is outside rule domain");
    rejects([&]{make<ConstantPropagation>()->apply(nullptr);},"null plan");
}
auto combinations_and_native(duckdb::DuckDB &database) {
    Fixture f(&database);
    auto executor=make<Executor>(evaluator(f.lease,{f.a,f.b,f.d}));
    auto input=f.filter(both(f.eq(f.a,f.add(f.b,num(1))),f.eq(f.b,num(10))));
    auto expected=both(f.eq(f.a,num(11)),f.eq(f.b,num(10)));
    check(condition(executor->execute(input))->fast_equals(*expected),"source FixedPoint + ConstantFolding + BooleanSimplification");
    auto specialized=lemo::bind_native_binary_arithmetic(f.connection,make<Add>(f.b,num(1),EvalMode::Ansi));
    auto specialized_input=f.filter(both(f.eq(f.a,specialized),f.eq(f.b,num(10))));
    auto specialized_output=condition(make<ConstantPropagation>()->apply(specialized_input));
    auto rewritten_add=cast<const BinaryArithmetic>(specialized_output->children()[0]->children()[1]);
    check(rewritten_add && rewritten_add->function()==specialized->function() && rewritten_add->binding_matches_input(),
        "literal-specialized native definition retained and still qualified");
    check(condition(executor->execute(specialized_input))->fast_equals(*expected),"specialized native Add folds to independent source expected 11");
    auto branches=either(both(f.eq(f.a,num(1)),f.gt(f.b,f.a)),both(f.eq(f.b,num(2)),f.gt(f.a,f.b)));
    f.expected(branches,either(both(f.eq(f.a,num(1)),f.gt(f.b,num(1))),
        both(f.eq(f.b,num(2)),f.gt(f.a,num(2)))),"OR branches optimize independently");
    auto conflict=f.filter(both(f.eq(f.a,num(1)),f.eq(f.a,num(2))));
    check(condition(executor->execute(conflict))->fast_equals(*Literal::false_literal()),"conflict folds false in source combination");
    auto dup=f.eq(f.a,num(1));
    check(condition(executor->execute(f.filter(both(dup,f.eq(f.a,num(1))))))->fast_equals(*dup),"duplicate eliminated by later BooleanSimplification");
    auto original=both(f.eq(f.a,num(1)),either(f.gt(f.b,f.a),negate(f.eq(f.a,f.b))));
    auto rewritten=f.rewrite(original);
    std::vector<duckdb::Value> values{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::INTEGER(0),duckdb::Value::INTEGER(1),duckdb::Value::INTEGER(2)};
    for(const auto &a:values) for(const auto &b:values) {
        auto eval=[&](const Expr &e){
            auto substituted=e->transform([&](const Expr &node)->std::optional<Expr>{
                if(const auto *attr=dynamic_cast<const AttributeReference*>(node.operator->())) {
                    if(attr->expr_id()==f.a->expr_id()) return make<Literal>(a);
                    if(attr->expr_id()==f.b->expr_id()) return make<Literal>(b);
                }
                return {};
            });
            auto value=f.compiler.evaluate_constant(substituted);
            return !value.IsNull() && value.GetValue<bool>();
        };
        check(eval(original)==eval(rewritten),"native Filter TRUE acceptance including NULL");
    }
    auto null_witness=negate(both(f.eq(f.d,make<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER))),f.gt(f.d,num(0))));
    // Execute the exact unqualified source rewrite independently. The rule
    // must reject this path rather than return this different Filter condition.
    auto typed_null=make<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    auto propagated_null=negate(both(f.eq(f.d,typed_null),f.gt(typed_null,num(0))));
    auto eval_nonnull_negative=[&](const Expr &e) {
        auto substituted=e->transform([&](const Expr &node)->std::optional<Expr> {
            if(const auto *attr=dynamic_cast<const AttributeReference*>(node.operator->()))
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
        using Conf = lemo::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.ConstantPropagation");
        Conf::with_existing_conf(excluded_conf, [&] {
            check(make<Exclusion>(settings)->execute(simple)->fast_equals(*simple),"real Optimizer exclusion");
        });
    }
    check(!make<Exclusion>()->execute(simple)->fast_equals(*simple),"real Optimizer configured consumer");
    rejects([&]{make<Unassembled>()->execute(simple);},"default batches require query-owned OptimizerServices");
    auto raw=both(make<EqualTo>(f.a,num(1)),f.gt(f.b,f.a));
    rejects([&]{f.rewrite(raw);},"unqualified");
    auto float_a=make<AttributeReference>("f",duckdb::LogicalType::DOUBLE);
    auto fl=make<Literal>(duckdb::Value::DOUBLE(0.0));
    auto float_eq=f.eq(float_a,fl);
    auto floating = both(float_eq,f.eq(float_a,make<Literal>(duckdb::Value::DOUBLE(1.0))));
    f.expected(floating,floating,"floating equality without value identity stays unchanged");
    auto text=make<AttributeReference>("s",duckdb::LogicalType::VARCHAR);
    auto text_eq=f.eq(text,make<Literal>(duckdb::Value("A")));
    auto text_check = both(text_eq,f.eq(text,make<Literal>(duckdb::Value("B"))));
    f.expected(text_check,text_check,"valid string comparisons without proof remain unchanged");
    auto integral = f.eq(f.a,num(1));
    f.expected(both(text_check,both(integral,f.gt(f.b,f.a))),
        both(text_check,both(integral,f.gt(f.b,num(1)))),
        "an unqualified string witness does not block integral propagation");
    return executor;
}
}

TEST(ConstantPropagation, SourceStructure) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { source_structure(); });
}

TEST(ConstantPropagation, CombinationsAndNativeAcrossCollection) {
    duckdb::DuckDB database(nullptr);lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([&](PlanningOwnerAccess &){return combinations_and_native(database);});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto plan=make<Filter>(make<And>(Literal::true_literal(),Literal::false_literal()),make<OneRowRelation>());auto output=access.borrow(root)->execute(plan);check(condition(output)->fast_equals(*Literal::false_literal()),"Root retains actual executor and native closure captures across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
