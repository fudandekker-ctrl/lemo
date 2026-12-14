#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/eliminate_aggregate_filter.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>

// Fixed Spark Optimizer.scala:558-574 and EliminateAggregateFilterSuite.
// Empty result computation is the actual DuckDB aggregate, never a C++ buffer.
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast_node(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn) {auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
namespace d = duckdb;
using Expr = Expression::Ptr;
using LP = LogicalPlan::Ptr;
using Fn = PlanningBorrow<const NativeAggregateFunction>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *fragment) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(fragment)!=std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection: "+std::string(fragment));
}
Expr number(int n) { return make<Literal>(d::Value::INTEGER(n)); }
// Metadata-only negative fixture: no native random implementation is claimed.
class VolatileArgument final : public NondeterministicExpression<UnaryExpression> {
private:
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;};friend struct NodeFactory<VolatileArgument>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child) {return {capture_origin(),prepare_children(access,Children{child})};}
public:VolatileArgument(PlanningOwnerAccess &access,GCArgs &&args) noexcept : NondeterministicExpression(access,std::move(args.origin),std::move(args.children)) {}
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return child()->nullable(); }
    std::string node_name() const override { return "VolatileArgumentFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return make<VolatileArgument>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class Hint final : public AggregateHint {
    struct GCArgs {};friend struct NodeFactory<Hint>;static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:Hint(PlanningOwnerAccess &access,GCArgs &&) noexcept : AggregateHint(access) {}
};
class Probe final : public lemo::execution::PlanningHeapObject {
    struct GCArgs {std::tuple<int> fields;};friend struct NodeFactory<Probe>;static GCArgs prepare(PlanningOwnerAccess &) {return {{0}};}
public:
    Probe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void increment() const {++fields_.get<0>();}int count() const {return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
struct Fixture {
    d::DuckDB database{nullptr};lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    d::Connection &connection=*lease.get();
    AttributePtr a=make<AttributeReference>("a",d::LogicalType::INTEGER);
    AttributePtr key=make<AttributeReference>("k",d::LogicalType::INTEGER);
    LP leaf=make<LocalRelation>(LogicalPlan::Attributes{a,key});
    lemo::CatalystExpressionCompiler compiler{connection,AttributeSeq({a,key})};
    PlanningBorrow<const Probe> probe=make<Probe>();
    int evaluations() const {return probe->count();}
    EliminateAggregateFilter::EmptyEvaluator evaluator() {
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,PlanningBorrow<const Probe>>;
        return closure<EliminateAggregateFilter::EmptyEvaluator>(Captures{qualify_native(lease),probe},[](PlanningOwnerAccess &,const Captures &captures,const AggregateFunction &function) {
            std::get<1>(captures)->increment();const auto *native=dynamic_cast<const NativeAggregateFunction *>(&function);
            if(!native)throw UnsupportedOptimizerPath("unported empty aggregate provider");
            return lemo::evaluate_native_aggregate_empty_result(*std::get<0>(captures).get().get(),*native);
        });
    }
    ConstantEvaluator folder() {
        using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,AttributePtr,AttributePtr>;
        return closure<ConstantEvaluator>(Captures{qualify_native(lease),a,key},[](PlanningOwnerAccess &,const Captures &captures,const Expr &e) {
            lemo::CatalystExpressionCompiler compiler(*std::get<0>(captures).get().get(),AttributeSeq({std::get<1>(captures),std::get<2>(captures)}));return compiler.evaluate_for_folding(e);
        });
    }
    LP plan(const PlanningBorrow<const AggregateExpression> &value, bool grouped=false) {
        Aggregate::AggregateList outputs;
        if(grouped) outputs.push_back(key);
        outputs.push_back(make<Alias>(value,"answer"));
        return make<Aggregate>(grouped?LogicalPlan::Expressions{key}:LogicalPlan::Expressions{},
            outputs,leaf,make<Hint>());
    }
    auto call(const Fn &fn, Expr filter, AggregateMode mode=AggregateMode::Complete, bool distinct=false) {
        return make<AggregateExpression>(fn,mode,distinct,filter);
    }
};
Expr output(const LP &plan) {
    const auto &outputs=cast_node<const Aggregate>(plan)->aggregate_expressions();
    return cast_node<const Alias>(outputs.back())->child();
}
class Executor final : public RuleExecutor<LogicalPlan> {
    using F=typename FieldCodec<ConstantEvaluator>::Stored;using E=typename FieldCodec<EliminateAggregateFilter::EmptyEvaluator>::Stored;
    struct GCArgs {std::tuple<F,E> fields;};friend struct NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &access,ConstantEvaluator fold,EliminateAggregateFilter::EmptyEvaluator empty) {return {{FieldCodec<ConstantEvaluator>::store(access,fold),FieldCodec<EliminateAggregateFilter::EmptyEvaluator>::store(access,empty)}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args) noexcept : RuleExecutor(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {RuleExecutor::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override {return "SourceEliminateAggregateFilterBatch";}
    std::vector<Batch> batches() const override {auto access=CurrentAccess::get();return {{"Operator Optimizations",once,{make<ConstantFolding>(FieldRead<F>::read(access,fields_.get<0>())),make<EliminateAggregateFilter>(FieldRead<E>::read(access,fields_.get<1>()))}}};}
private:PlanningFields<F,E> fields_;
};
class Configured final : public Optimizer {
    using E=typename FieldCodec<EliminateAggregateFilter::EmptyEvaluator>::Stored;
    struct GCArgs {BaseGCArgs base;std::tuple<E> fields;};friend struct NodeFactory<Configured>;
    static GCArgs prepare(PlanningOwnerAccess &access,EliminateAggregateFilter::EmptyEvaluator empty,OptimizerSettings settings={}) {return {prepare_base(access,{},std::move(settings)),{FieldCodec<EliminateAggregateFilter::EmptyEvaluator>::store(access,empty)}};}
public:
    Configured(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {Optimizer::Trace(v);fields_.Trace(v);}
    std::vector<Batch> default_batches() const override {auto access=CurrentAccess::get();return {{"EliminateAggregateFilter",once,{make<EliminateAggregateFilter>(FieldRead<E>::read(access,fields_.get<0>()))}}};}
private:PlanningFields<E> fields_;
};
class Unassembled final : public Optimizer {
    struct GCArgs {BaseGCArgs base;};friend struct NodeFactory<Unassembled>;static GCArgs prepare(PlanningOwnerAccess &access) {return {prepare_base(access,{})};}
public:Unassembled(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Optimizer(access,std::move(args.base)) {}
};
void structural_contracts() {
    Fixture f;
    auto sum=lemo::bind_native_sum(f.connection,f.a);
    auto rule=make<EliminateAggregateFilter>(f.evaluator());
    for(auto mode:{AggregateMode::Partial,AggregateMode::PartialMerge,AggregateMode::Final,AggregateMode::Complete})
        for(bool distinct:{false,true}) for(bool grouped:{false,true}) {
            auto original=f.call(sum,Literal::true_literal(),mode,distinct);
            auto plan=f.plan(original,grouped);
            TreeNodeTag<std::string> tag{"aggregate-filter-test"}; original->set_tag_value(tag,std::string("call"));
            plan->set_tag_value(tag,std::string("aggregate"));
            auto rewritten=rule->apply(plan);
            auto result=cast_node<const AggregateExpression>(output(rewritten));
            check(result && !result->filter() && result->aggregate_function()==sum && result->mode()==mode &&
                result->is_distinct()==distinct && result->result_id()==original->result_id(),"TRUE removes only filter, all call identities retained");
            check(result->get_tag_value(tag)==original->get_tag_value(tag),"expression tags retained");
            auto before=cast_node<const Aggregate>(plan),after=cast_node<const Aggregate>(rewritten);
            check(after && after->child()==before->child() && after->hint()==before->hint() &&
                after->grouping_expressions()==before->grouping_expressions() &&
                after->aggregate_expressions().back()->expr_id()==before->aggregate_expressions().back()->expr_id(),
                "Aggregate relation/grouping/child/hint and output alias identity retained");
            check(rewritten->get_tag_value(tag)==plan->get_tag_value(tag),"plan tags retained");
            check(original->filter() && rule->apply(rewritten)==rewritten,"immutable original and idempotence");
            auto false_plan=f.plan(f.call(sum,Literal::false_literal(),mode,distinct),grouped);
            auto false_result=rule->apply(false_plan);
            check(cast_node<const Aggregate>(false_result) &&
                cast_node<const Literal>(output(false_result))->value().IsNull(),"FALSE keeps global/grouped relation for every mode/distinct");
        }
    check(f.evaluations()==16,"only FALSE branches invoke empty computation");
    auto count=lemo::bind_native_count(f.connection,f.a);
    auto absent=make<AggregateExpression>(count,AggregateMode::Complete,false);
    auto absent_plan=f.plan(absent);
    check(rule->apply(absent_plan)==absent_plan,"no filter unchanged");
    auto null_filter=make<Literal>(d::Value(d::LogicalType::BOOLEAN));
    auto null_plan=f.plan(f.call(count,null_filter));
    check(rule->apply(null_plan)==null_plan,"Boolean NULL is not literal false");
    auto compare=f.compiler.bind_comparison(make<GreaterThan>(number(1),number(2)));
    auto foldable=f.plan(f.call(count,compare));
    check(rule->apply(foldable)==foldable && f.evaluations()==16,"nonliteral foldable predicate left for ConstantFolding");
    auto no_service=make<EliminateAggregateFilter>();
    check(!cast_node<const AggregateExpression>(output(no_service->apply(f.plan(f.call(count,Literal::true_literal())))))->filter(),
        "TRUE needs no evaluator service");
    rejects([&]{no_service->apply(f.plan(f.call(count,Literal::false_literal())));},"evaluator unavailable");
    rejects([&]{rule->apply(nullptr);},"null plan");
}
void native_results_and_combinations() {
    Fixture f;
    std::vector<std::pair<Fn,std::string>> functions{
        {lemo::bind_native_count(f.connection,f.a),"count(a)"},
        {lemo::bind_native_count_star(f.connection),"count(*)"},
        {lemo::bind_native_sum(f.connection,f.a),"sum(a)"},
        {lemo::bind_native_max(f.connection,f.a),"max(a)"},
        {lemo::bind_native_first(f.connection,f.a,false),"first(a)"},
        {lemo::bind_native_first(f.connection,f.a,true),"any_value(a)"},
        {lemo::bind_native_min_by(f.connection,f.a,f.key),"arg_min_null(a,k)"}};
    auto rule=make<EliminateAggregateFilter>(f.evaluator());
    for(const auto &entry:functions) {
        auto plan=f.plan(f.call(entry.first,Literal::false_literal(),AggregateMode::Complete,true));
        auto result=cast_node<const Literal>(output(rule->apply(plan)));
        check(result && result->data_type().EqualsIncludingCollation(entry.first->data_type()) &&
            same_type_annotations(result->type_annotations(),entry.first->type_annotations()),"native empty result type and annotations retained");
        auto sql=f.connection.Query("SELECT "+entry.second+" FILTER (WHERE FALSE) FROM (VALUES (1,2),(NULL,2),(1,2)) t(a,k)");
        sql->Complete(); if(sql->HasError()) sql->ThrowError();
        auto expected=sql->Collection().GetValue(0,0);
        check(d::Value::NotDistinctFrom(result->value(),expected),"empty native aggregate agrees with independent SQL FILTER FALSE");
        if(lemo::native_count_role(*entry.first)!=lemo::NativeCountRole::None)
            check(!result->value().IsNull() && result->value().GetValue<int64_t>()==0,"fixed Count initialized result is zero");
        else check(result->value().IsNull(),"tested fixed sum/max/first/min_by empty final results are NULL");
    }
    auto count=functions[0].first;
    auto false_condition=f.compiler.bind_comparison(make<GreaterThan>(number(1),number(2)));
    auto true_condition=f.compiler.bind_comparison(make<GreaterThan>(number(2),number(1)));
    auto executor=make<Executor>(f.folder(),f.evaluator());
    auto original=f.plan(f.call(count,false_condition,AggregateMode::Complete,true));
    auto limit=make<LocalLimit>(number(1),original);
    auto limited=executor->execute(limit);
    check(cast_node<const LocalLimit>(limited) &&
        cast_node<const Literal>(output(limited->children()[0]))->value().GetValue<int64_t>()==0,
        "source ConstantFolding combination reaches non-root Aggregate below Limit");
    auto true_result=cast_node<const AggregateExpression>(output(executor->execute(f.plan(f.call(count,true_condition,AggregateMode::Complete,true)))));
    check(true_result && !true_result->filter() && true_result->is_distinct(),"folded TRUE removes only filter");
    // Ordinary transformAllExpressions does not enter held subquery plans;
    // OptimizeSubqueries owns that separate scope.
    auto inner=f.plan(f.call(count,Literal::false_literal()));
    auto subquery=make<ScalarSubquery>(inner);
    auto outer=make<Project>(Project::ProjectList{make<Alias>(subquery,"sub")},f.leaf);
    check(rule->apply(outer)==outer && subquery->plan()==inner,"held subquery stays with explicit subquery recursion");
    auto bad_cast=f.compiler.bind_cast(make<Cast>(make<Literal>(d::Value("invalid integer")),d::LogicalType::INTEGER));
    auto count_bad=lemo::bind_native_count(f.connection,bad_cast);
    const auto before_rejection=f.evaluations();
    rejects([&]{rule->apply(f.plan(f.call(count_bad,Literal::false_literal())));},"unqualified argument evaluation");
    auto volatile_count=cast_node<const NativeAggregateFunction>(count->with_new_children({make<VolatileArgument>(f.a)}));
    check(volatile_count && volatile_count->resolved() && !volatile_count->deterministic(),"native definition with volatile argument has no deterministic proof");
    rejects([&]{rule->apply(f.plan(f.call(volatile_count,Literal::false_literal())));},"unqualified argument evaluation");
    check(f.evaluations()==before_rejection,"unqualified FALSE rejected before invoking native empty evaluator");
    check(!cast_node<const AggregateExpression>(output(rule->apply(f.plan(f.call(count_bad,Literal::true_literal())))))->filter(),
        "TRUE only removes filter and retains throwing argument evaluation");
    OptimizerSettings settings;
    auto false_plan=f.plan(f.call(count,Literal::false_literal()));
    {
        using Conf = lemo::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.EliminateAggregateFilter");
        Conf::with_existing_conf(excluded_conf, [&] {
            check(make<Configured>(f.evaluator(),settings)->execute(false_plan)->fast_equals(*false_plan),"real Optimizer exclusion keeps original");
        });
    }
    check(cast_node<const Literal>(output(make<Configured>(f.evaluator())->execute(false_plan)))!=nullptr,"real configured Optimizer consumes rule");
    rejects([&]{make<Unassembled>()->execute(false_plan);},"default batches require query-owned OptimizerServices");
    auto wrong=make<EliminateAggregateFilter>(closure<EliminateAggregateFilter::EmptyEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const AggregateFunction &){return d::Value::INTEGER(0);}));
    rejects([&]{wrong->apply(false_plan);},"invalid native empty aggregate result");
    auto wrong_null=make<EliminateAggregateFilter>(closure<EliminateAggregateFilter::EmptyEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const AggregateFunction &fn){return d::Value(fn.data_type());}));
    rejects([&]{wrong_null->apply(false_plan);},"invalid native empty aggregate result");
    auto failed=make<EliminateAggregateFilter>(closure<EliminateAggregateFilter::EmptyEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const AggregateFunction &)->d::Value{throw std::runtime_error("empty finalize failed");}));
    rejects([&]{failed->apply(false_plan);},"empty finalize failed");
    auto stale=count->with_new_children({make<AttributeReference>("different",d::LogicalType::VARCHAR)});
    rejects([&]{lemo::evaluate_native_aggregate_empty_result(f.connection,*cast_node<const NativeAggregateFunction>(stale));},"rebinding");
    // Preserve the old meaning/timing of default_result metadata.
    check(count->default_result() && !functions[2].first->default_result(),"empty FALSE service does not broaden default_result metadata");
}
std::vector<std::string> execute_phase(Fixture &f, const LP &logical, const std::string &input_sql) {
    const auto aggregate=cast_node<const Aggregate>(logical);
    check(bool(aggregate),"complete phase retains Aggregate relation");
    lemo::execution::aggregate::AggregateExecRequest request;
    request.child=make<lemo::execution::PlanLater>(aggregate->child());
    for(const auto &key:aggregate->grouping_expressions())
        request.grouping_expressions.push_back(cast_node<const NamedExpression>(key));
    for(const auto &named:aggregate->aggregate_expressions()) {
        auto expression=named->transform([&](const Expr &node)->std::optional<Expr> {
            if(auto call=cast_node<const AggregateExpression>(node)) {
                request.aggregate_expressions.push_back(call);
                request.aggregate_attributes.push_back(call->result_attribute());
                return call->result_attribute();
            }
            return {};
        });
        request.result_expressions.push_back(cast_node<const NamedExpression>(expression));
    }
    auto statements=f.connection.ExtractStatements(input_sql);
    d::unique_ptr<d::LogicalOperator> input;
    f.connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*f.connection.context);planner.CreatePlan(std::move(statements[0]));input=std::move(planner.plan);
    });
    auto native=lemo::compile_native_aggregate_phase(f.connection,request,std::move(input),
        {d::TableIndex(1000),d::TableIndex(1001),d::TableIndex(1002),d::TableIndex(1003)},
        lemo::NativeAggregateDistinctInput::NoDistinct);
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));
    result->Complete();if(result->HasError())result->ThrowError();
    const auto expected_output=logical->output();
    check(result->GetTypes().size()==expected_output.size(),"native phase output arity retained");
    for(size_t i=0;i<expected_output.size();++i)
        check(result->GetTypes()[i].EqualsIncludingCollation(expected_output[i]->data_type()),"native phase output type retained");
    std::vector<std::string> rows;
    for(d::idx_t row=0;row<result->RowCount();++row) {
        std::string values;
        for(size_t col=0;col<expected_output.size();++col) values+=result->Collection().GetValue(col,row).ToString()+"|";
        rows.push_back(std::move(values));
    }
    std::sort(rows.begin(),rows.end());return rows;
}
void native_relation_cardinality() {
    Fixture f;
    auto count=lemo::bind_native_count(f.connection,f.a);
    auto rule=make<EliminateAggregateFilter>(f.evaluator());
    for(bool grouped:{false,true}) for(bool empty:{false,true}) for(bool filter:{false,true}) {
        auto plan=f.plan(f.call(count,filter?Literal::true_literal():Literal::false_literal()),grouped);
        auto rewritten=rule->apply(plan);
        const auto input=empty?"SELECT NULL::INTEGER a,NULL::INTEGER k WHERE FALSE":
            "SELECT * FROM (VALUES (1::INTEGER,1::INTEGER),(1,1),(NULL,2),(2,2)) t(a,k)";
        auto before=execute_phase(f,plan,input),after=execute_phase(f,rewritten,input);
        const std::vector<std::string> expected = grouped
            ? (empty ? std::vector<std::string>{} : filter
                ? std::vector<std::string>{"1|2|", "2|1|"} : std::vector<std::string>{"1|0|", "2|0|"})
            : std::vector<std::string>{!empty && filter ? "3|" : "0|"};
        check(before==expected && after==expected,
            "original and rewritten native phases independently match complete global/grouped COUNT results");
    }
}
void original_task_error_boundary() {
    Fixture f;
    auto text=make<AttributeReference>("text",d::LogicalType::VARCHAR);
    auto input_lp=make<LocalRelation>(LogicalPlan::Attributes{text,f.key});
    auto cast=f.compiler.bind_cast(make<Cast>(text,d::LogicalType::INTEGER));
    auto count=lemo::bind_native_count(f.connection,cast);
    auto call=f.call(count,Literal::false_literal());
    lemo::execution::aggregate::AggregateExecRequest request;
    request.child=make<lemo::execution::PlanLater>(input_lp);
    request.aggregate_expressions={call}; request.aggregate_attributes={call->result_attribute()};
    request.result_expressions={make<Alias>(call->result_attribute(),"answer")};
    auto statements=f.connection.ExtractStatements("SELECT text,k FROM (VALUES ('invalid integer',1::INTEGER),('3',1)) t(text,k)");
    d::unique_ptr<d::LogicalOperator> input;
    f.connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*f.connection.context);planner.CreatePlan(std::move(statements[0]));input=std::move(planner.plan);
    });
    auto native=lemo::compile_native_aggregate_phase(f.connection,request,std::move(input),
        {d::TableIndex(1000),d::TableIndex(1001),d::TableIndex(1002),d::TableIndex(1003)},
        lemo::NativeAggregateDistinctInput::NoDistinct);
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));
    result->Complete();
    check(result->HasError() && result->GetError().find("Could not convert")!=std::string::npos,
        "original native Task computes failing argument before FALSE filter");
    auto logical=make<Aggregate>(LogicalPlan::Expressions{},Aggregate::AggregateList{make<Alias>(call,"answer")},input_lp);
    rejects([&]{make<EliminateAggregateFilter>(f.evaluator())->apply(logical);},"unqualified argument evaluation");
}
void independent_instance() {
    Fn saved;
    {
        d::DuckDB producer{nullptr};d::Connection connection{producer};
        saved=lemo::bind_native_sum(connection,make<AttributeReference>("a",d::LogicalType::INTEGER));
    }
    d::DuckDB consumer{nullptr};d::Connection connection{consumer};
    auto empty=lemo::evaluate_native_aggregate_empty_result(connection,*saved);
    check(empty.IsNull() && empty.type().EqualsIncludingCollation(saved->data_type()),"fresh instance restores native definition and initializes empty aggregate");
}
}

TEST(CatalystEliminateAggregateFilter, StructuralContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        structural_contracts();
    });
}

TEST(CatalystEliminateAggregateFilter, NativeResultsAndCombinations) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        native_results_and_combinations();
    });
}

TEST(CatalystEliminateAggregateFilter, NativeRelationCardinality) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        native_relation_cardinality();
    });
}

TEST(CatalystEliminateAggregateFilter, OriginalTaskErrorBoundary) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        original_task_error_boundary();
    });
}

TEST(CatalystEliminateAggregateFilter, IndependentInstance) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        lemo::test::initialize_planner_conf();
        independent_instance();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
