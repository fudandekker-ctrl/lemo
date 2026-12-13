#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/eliminate_offsets.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
#include <limits>

// Fixed Spark 4.0.1 / 29434ea: Optimizer.scala2157-2167 and
// EliminateOffsetsSuite.scala33-99; native evaluation replaces Scala eval.
namespace {
using namespace lemo::catalyst;
using LP = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class T> auto as(const LP &plan){auto n=cast<const T>(plan);check(bool(n),"unexpected plan");return n;}
template<class F> void rejects(F f,const char *part){try{f();}catch(const std::exception &e){check(std::string(e.what()).find(part)!=std::string::npos,"wrong rejection");return;}throw std::runtime_error("expected rejection");}
auto literal(int32_t n){return make<Literal>(duckdb::Value::INTEGER(n));}
// Describes explicit bounds only; not measured data or a substitute executor.
class Source final:public LeafNode {
    using Local=std::tuple<Attributes,std::optional<int64_t>,std::optional<int64_t>>;using Stored=typename FieldCodec<Local>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored>fields;};friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes output,std::optional<int64_t>total={},std::optional<int64_t>partition={}){return {capture_origin(),prepare_children(access,{}),{FieldCodec<Local>::store(access,Local(std::move(output),total,partition))}};}
    Local values()const{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{return std::get<0>(values());}std::optional<int64_t>max_rows()const override{return std::get<1>(values());}
    std::optional<int64_t>max_rows_per_partition()const override{return std::get<2>(values());}
    std::string node_name()const override{return "LimitBoundFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf children");return make<Source>(output(),max_rows(),max_rows_per_partition());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf expressions");return make<Source>(output(),max_rows(),max_rows_per_partition());}
    bool same_parameters(const LogicalPlan&other)const override{const auto &source=static_cast<const Source&>(other);const auto a=output(),b=source.output();if(max_rows()!=source.max_rows()||max_rows_per_partition()!=source.max_rows_per_partition()||a.size()!=b.size())return false;for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;}
    size_t parameter_hash()const override{return output().size();}
private:PlanningFields<Stored>fields_;
};
class Counts final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int,int>fields;};friend struct NodeFactory<Counts>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{0,0}};}
public:
    Counts(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    int &evaluations()const{return fields_.get<0>();}int &bindings()const{return fields_.get<1>();}
private:mutable PlanningFields<int,int>fields_;
};
struct Fixture {
    duckdb::DuckDB database{nullptr};lemo::NativePlanningConnection lease;duckdb::Connection &connection;
    explicit Fixture(duckdb::DuckDB *retained=nullptr):lease(lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(retained?*retained:database))),connection(*lease.get()){}
    AttributePtr a=make<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    lemo::CatalystExpressionCompiler compiler{connection,AttributeSeq({a})};
    LP unknown=make<Source>(LogicalPlan::Attributes{a});
    PlanningBorrow<const Counts>counts=make<Counts>();
    EliminateOffsetsOptions options(){
        auto access=CurrentAccess::get();EliminateOffsetsOptions o;
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,LogicalPlan::Attributes,PlanningBorrow<const Counts>>;
        auto captures=Captures(qualify_native(lease),LogicalPlan::Attributes{a},counts);
        o.evaluate=ConstantEvaluator::make(access,captures,[](PlanningOwnerAccess &,const Captures &values,const Expr &e){++std::get<2>(values)->evaluations();return lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(),AttributeSeq(std::get<1>(values))).evaluate_for_folding(e);});
        o.bind_add=EliminateOffsetsOptions::AddBinder::make(access,captures,[](PlanningOwnerAccess &access,const Captures &values,const PlanningBorrow<const Add> &e)->PlanningBorrow<const Add>{++std::get<2>(values)->bindings();return access.cast<const Add>(lemo::bind_native_binary_arithmetic(*std::get<0>(values).get().get(),e));});
        return o;
    }
};
class Executor final:public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<EliminateOffsetsOptionsStored,bool>fields;};friend struct NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &access,EliminateOffsetsOptions options,bool fold=false){return {{FieldCodec<EliminateOffsetsOptions>::store(access,options),fold}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name()const override{return "EliminateOffsetsFixture";}
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();auto options=FieldRead<EliminateOffsetsOptionsStored>::read(access,fields_.get<0>());std::vector<PlanningBorrow<const Rule<LogicalPlan>>>rules{make<EliminateOffsets>(options)};if(fields_.get<1>())rules.push_back(make<ConstantFolding>(options.evaluate));return {{"offset rules",fixed_point(10),rules}};}
private:PlanningFields<EliminateOffsetsOptionsStored,bool>fields_;
};
auto source_contracts(duckdb::DuckDB &database){
    Fixture f(&database);auto rule=make<EliminateOffsets>(f.options());
    auto zero=make<Offset>(literal(0),f.unknown);
    check(rule->apply(zero)==f.unknown && f.counts->evaluations()==1 && f.counts->bindings()==0,"zero eliminates before inspecting child bound");
    for(int n:{3,10,20}){
        auto child=make<Source>(LogicalPlan::Attributes{f.a},10,1);
        auto input=make<Offset>(literal(n),child);
        int before=f.counts->evaluations();
        auto output=rule->apply(input);
        check(f.counts->evaluations()-before==2,"source two lazy evaluations with known maxRows");
        if(n<10)check(output==input,"uses total maxRows, not partition bound");
        else{auto empty=as<LocalRelation>(output);check(empty->max_rows()==0 && empty->output()==child->output(),"equal/greater offset gives empty relation with original output identities");}
    }
    auto unknown=make<Offset>(literal(20),f.unknown);
    int before=f.counts->evaluations();
    check(rule->apply(unknown)==unknown && f.counts->evaluations()-before==1,"unknown bound skips second evaluation");
    auto stream=make<LocalRelation>(LogicalPlan::Attributes{f.a},nullptr,true);
    auto empty=as<LocalRelation>(rule->apply(make<Offset>(literal(1),stream)));
    check(empty->is_streaming() && empty->output()==stream->output() && empty->max_rows()==0,"empty result retains streaming and output metadata");
    auto sum_zero=f.options().bind_add(make<Add>(literal(0),literal(0)));
    check(rule->apply(make<Offset>(sum_zero,f.unknown))==f.unknown,"foldable nonliteral zero evaluated by native engine");
    auto nonfoldable=make<Offset>(f.a,f.unknown);
    check(make<EliminateOffsets>()->apply(nonfoldable)==nonfoldable,"source nonfoldable non-merge path needs no evaluator");
    auto two=literal(2),three=literal(3);
    auto inner=make<Offset>(two,f.unknown);
    auto outer=make<Offset>(three,inner,AliasProjectionOptions{31,true});
    TreeNodeTag<std::string> tag{"offset-rule-test"};outer->set_tag_value(tag,std::string("outer"));
    auto output=as<Offset>(rule->apply(outer));
    auto add=cast<const Add>(output->offset_expr());
    check(add && add->left()==three && add->right()==two && add->binding_matches_input(),"merges using original outer then inner Add operands");
    check(output->child()==f.unknown && outer->child()==inner && output->output()==outer->output(),"immutable input and output identity");
    check(output->get_tag_value(tag)==outer->get_tag_value(tag),"original outer tags retained");
    // Offset options stay encapsulated; their copy/invalidation contract is
    // verified against Offset::copy_with_children/copy_with_expressions.
    check(f.compiler.evaluate_constant(add).GetValue<int32_t>()==5,"actual native sum");
    check(rule->apply(output)==output,"standalone bound Add remains stable without forced folding");
    auto bound=make<Source>(LogicalPlan::Attributes{f.a},10);
    auto exhausted=make<Offset>(literal(7),make<Offset>(literal(5),bound));
    int binds=f.counts->bindings();
    check(as<LocalRelation>(rule->apply(exhausted))->max_rows()==0 && f.counts->bindings()==binds,"empty case wins before merge using inner Offset.maxRows");
    auto nested=make<Offset>(three,make<Offset>(two,make<Offset>(literal(1),f.unknown)));
    auto once=as<Offset>(rule->apply(nested));
    check(bool(cast<const Offset>(once->child())),"preorder applies current match once, not a custom repeated local loop");
    auto executor=make<Executor>(f.options());auto fixed=as<Offset>(executor->execute(nested));
    auto combined=cast<const Add>(fixed->offset_expr());
    check(combined && bool(cast<const Add>(combined->left())) && fixed->child()==f.unknown && f.compiler.evaluate_constant(combined).GetValue<int32_t>()==6,"real FixedPoint merges layers without reassociation");
    auto folding=make<Executor>(f.options(),true);
    check(IntegerLiteral::unapply(*as<Offset>(folding->execute(nested))->offset_expr())==6,"real ConstantFolding consumes native Add");
    check(rule->apply(f.unknown)==f.unknown,"unmatched tree remains unchanged");
    return folding;
}
void failures(){
    Fixture f;auto access=CurrentAccess::get();auto opts=f.options();auto rule=make<EliminateOffsets>(opts);
    auto invalid_cast=f.compiler.bind_cast(make<Cast>(make<Literal>(duckdb::Value("bad")),duckdb::LogicalType::INTEGER));
    rejects([&]{rule->apply(make<Offset>(invalid_cast,f.unknown));},"convert");
    auto overflow=opts.bind_add(make<Add>(literal(std::numeric_limits<int32_t>::max()),literal(1),EvalMode::Ansi));
    rejects([&]{rule->apply(make<Offset>(overflow,f.unknown));},"Overflow");
    auto chain=make<Offset>(literal(3),make<Offset>(literal(2),f.unknown));
    auto wide=make<Offset>(make<Literal>(duckdb::Value::BIGINT(2)),f.unknown);
    auto null=make<Offset>(make<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER)),f.unknown);
    const auto calls_before_wide = f.counts->evaluations();
    check(rule->apply(wide) == wide && f.counts->evaluations() == calls_before_wide,
        "native BIGINT offset remains unchanged without evaluation by the INTEGER rule");
    rejects([&]{rule->apply(null);},"non-NULL");
    auto missing=make<EliminateOffsets>();
    rejects([&]{missing->apply(chain);},"constant evaluation");
    check(missing->apply(f.unknown)==f.unknown,"unused service not required");
    opts.evaluate=ConstantEvaluator::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr&){return ConstantEvaluation::not_foldable();});
    rejects([&]{make<EliminateOffsets>(opts)->apply(chain);},"qualification");
    opts=f.options();opts.evaluate=ConstantEvaluator::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr&){return ConstantEvaluation::failed(std::make_exception_ptr(std::runtime_error("native execution failure")));});
    rejects([&]{make<EliminateOffsets>(opts)->apply(chain);},"native execution failure");
    opts=f.options();opts.evaluate=ConstantEvaluator::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr&)->ConstantEvaluation{throw std::logic_error("binding failure");});
    rejects([&]{make<EliminateOffsets>(opts)->apply(chain);},"binding failure");
    for(auto bad_value:std::vector<duckdb::Value>{duckdb::Value(duckdb::LogicalType::INTEGER),duckdb::Value::BIGINT(2)}) {
        opts=f.options();using Captures=std::tuple<QualifiedNative<duckdb::Value>>;opts.evaluate=ConstantEvaluator::make(access,Captures(qualify_native(bad_value)),[](PlanningOwnerAccess &,const Captures &values,const Expr&){return ConstantEvaluation::evaluated(std::get<0>(values).get());});
        rejects([&]{make<EliminateOffsets>(opts)->apply(chain);},"non-NULL native INTEGER");
    }
    opts=f.options();opts.bind_add={};
    rejects([&]{make<EliminateOffsets>(opts)->apply(chain);},"Add binding");
    opts=f.options();opts.bind_add=EliminateOffsetsOptions::AddBinder::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const PlanningBorrow<const Add>&){return PlanningBorrow<const Add>{};});
    rejects([&]{make<EliminateOffsets>(opts)->apply(chain);},"original INTEGER");
    opts=f.options();opts.bind_add=EliminateOffsetsOptions::AddBinder::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const PlanningBorrow<const Add>&e){return e;});
    rejects([&]{make<EliminateOffsets>(opts)->apply(chain);},"original INTEGER");
    opts=f.options();using BinderCaptures=std::tuple<EliminateOffsetsOptions::AddBinder>;opts.bind_add=EliminateOffsetsOptions::AddBinder::make(access,BinderCaptures(f.options().bind_add),[](PlanningOwnerAccess &,const BinderCaptures &values,const PlanningBorrow<const Add>&e){return std::get<0>(values)(make<Add>(e->right(),e->left(),e->eval_mode()));});
    rejects([&]{make<EliminateOffsets>(opts)->apply(chain);},"original INTEGER");
    auto big=make<Offset>(literal(std::numeric_limits<int32_t>::max()),make<Offset>(literal(1),f.unknown));
    // Source first creates Add without evaluating it; the next optimizer pass
    // evaluates it and must preserve the native overflow, never wrap in C++.
    auto combined=rule->apply(big);
    check(bool(cast<const Add>(as<Offset>(combined)->offset_expr())),"merge leaves arithmetic as native plan");
    rejects([&]{rule->apply(combined);},"Overflow");
    opts=f.options();opts.arithmetic_mode=EvalMode::Legacy;
    rejects([&]{make<EliminateOffsets>(opts)->apply(chain);},"requires native engine support");
    rejects([&]{rule->apply({});},"null plan");
}
}

static int run_contract() {
try{duckdb::DuckDB database(nullptr);lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([&](PlanningOwnerAccess &){auto executor=source_contracts(database);failures();return executor;});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto source=make<Source>(LogicalPlan::Attributes{});auto nested=make<Offset>(literal(3),make<Offset>(literal(2),source));auto result=as<Offset>(access.borrow(root)->execute(nested));check(result->child()==source && IntegerLiteral::unapply(*result->offset_expr())==5,"Root retains actual offset options, native closures and counters across frames");});std::cout<<"EliminateOffsets contracts passed"<<std::endl;return 0;}catch(const std::exception&e){ADD_FAILURE() <<e.what()<<std::endl;return 1;}
    return 0;
}

TEST(CatalystEliminateOffsets, NativeOffsetCombinationAcrossCollection) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
