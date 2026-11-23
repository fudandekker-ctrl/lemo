#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/eliminate_aggregate_filter.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/spark_task/aggregate.hpp"
#include "cspark/execution/spark_strategies.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

// Fixed Spark Optimizer.scala:558-574 and EliminateAggregateFilterSuite.
// Empty result computation is the actual DuckDB aggregate, never a C++ buffer.
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using Expr = Expression::Ptr;
using LP = LogicalPlan::Ptr;
using Fn = std::shared_ptr<const NativeAggregateFunction>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *fragment) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(fragment)!=std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection: "+std::string(fragment));
}
Expr number(int n) { return std::make_shared<Literal>(d::Value::INTEGER(n)); }
// Metadata-only negative fixture: no native random implementation is claimed.
class VolatileArgument final : public NondeterministicExpression<UnaryExpression> {
public:
    explicit VolatileArgument(Ptr child) : NondeterministicExpression(std::move(child)) {}
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return child()->nullable(); }
    std::string node_name() const override { return "VolatileArgumentFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<VolatileArgument>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class Hint final : public AggregateHint {};
struct Fixture {
    d::DuckDB database{nullptr}; d::Connection connection{database};
    AttributePtr a=std::make_shared<AttributeReference>("a",d::LogicalType::INTEGER);
    AttributePtr key=std::make_shared<AttributeReference>("k",d::LogicalType::INTEGER);
    LP leaf=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,key});
    cspark::CatalystExpressionCompiler compiler{connection,AttributeSeq({a,key})};
    int evaluations=0;
    EliminateAggregateFilter::EmptyEvaluator evaluator() {
        return [&](const AggregateFunction &function) {
            ++evaluations;
            const auto *native=dynamic_cast<const NativeAggregateFunction *>(&function);
            if(!native) throw UnsupportedOptimizerPath("unported empty aggregate provider");
            return cspark::evaluate_native_aggregate_empty_result(connection,*native);
        };
    }
    LP plan(const std::shared_ptr<const AggregateExpression> &value, bool grouped=false) {
        Aggregate::AggregateList outputs;
        if(grouped) outputs.push_back(key);
        outputs.push_back(std::make_shared<Alias>(value,"answer"));
        return std::make_shared<Aggregate>(grouped?LogicalPlan::Expressions{key}:LogicalPlan::Expressions{},
            outputs,leaf,std::make_shared<Hint>());
    }
    auto call(const Fn &fn, Expr filter, AggregateMode mode=AggregateMode::Complete, bool distinct=false) {
        return std::make_shared<AggregateExpression>(fn,mode,distinct,filter);
    }
};
Expr output(const LP &plan) {
    const auto &outputs=std::dynamic_pointer_cast<const Aggregate>(plan)->aggregate_expressions();
    return std::dynamic_pointer_cast<const Alias>(outputs.back())->child();
}
class Executor final : public RuleExecutor<LogicalPlan> {
public:
    Executor(ConstantEvaluator fold, EliminateAggregateFilter::EmptyEvaluator empty)
        : fold_(std::move(fold)),empty_(std::move(empty)) {}
protected:
    std::string name() const override { return "SourceEliminateAggregateFilterBatch"; }
    std::vector<Batch> batches() const override {
        return {{"Operator Optimizations",once,{std::make_shared<ConstantFolding>(fold_),
            std::make_shared<EliminateAggregateFilter>(empty_)}}};
    }
private:
    ConstantEvaluator fold_;
    EliminateAggregateFilter::EmptyEvaluator empty_;
};
class Configured final : public Optimizer {
public:
    Configured(EliminateAggregateFilter::EmptyEvaluator empty, OptimizerSettings settings={})
        : Optimizer(nullptr,std::move(settings)),empty_(std::move(empty)) {}
    std::vector<Batch> default_batches() const override {
        return {{"EliminateAggregateFilter",once,{std::make_shared<EliminateAggregateFilter>(empty_)}}};
    }
private:
    EliminateAggregateFilter::EmptyEvaluator empty_;
};
class Unassembled final : public Optimizer { public: Unassembled() : Optimizer(nullptr) {} };
void structural_contracts() {
    Fixture f;
    auto sum=cspark::bind_native_sum(f.connection,f.a);
    EliminateAggregateFilter rule(f.evaluator());
    for(auto mode:{AggregateMode::Partial,AggregateMode::PartialMerge,AggregateMode::Final,AggregateMode::Complete})
        for(bool distinct:{false,true}) for(bool grouped:{false,true}) {
            auto original=f.call(sum,Literal::true_literal(),mode,distinct);
            auto plan=f.plan(original,grouped);
            TreeNodeTag<std::string> tag{"aggregate-filter-test"}; original->set_tag_value(tag,std::string("call"));
            plan->set_tag_value(tag,std::string("aggregate"));
            auto rewritten=rule.apply(plan);
            auto result=std::dynamic_pointer_cast<const AggregateExpression>(output(rewritten));
            check(result && !result->filter() && result->aggregate_function()==sum && result->mode()==mode &&
                result->is_distinct()==distinct && result->result_id()==original->result_id(),"TRUE removes only filter, all call identities retained");
            check(result->get_tag_value(tag)==original->get_tag_value(tag),"expression tags retained");
            auto before=std::dynamic_pointer_cast<const Aggregate>(plan),after=std::dynamic_pointer_cast<const Aggregate>(rewritten);
            check(after && after->child()==before->child() && after->hint()==before->hint() &&
                after->grouping_expressions()==before->grouping_expressions() &&
                after->aggregate_expressions().back()->expr_id()==before->aggregate_expressions().back()->expr_id(),
                "Aggregate relation/grouping/child/hint and output alias identity retained");
            check(rewritten->get_tag_value(tag)==plan->get_tag_value(tag),"plan tags retained");
            check(original->filter() && rule.apply(rewritten)==rewritten,"immutable original and idempotence");
            auto false_plan=f.plan(f.call(sum,Literal::false_literal(),mode,distinct),grouped);
            auto false_result=rule.apply(false_plan);
            check(std::dynamic_pointer_cast<const Aggregate>(false_result) &&
                std::dynamic_pointer_cast<const Literal>(output(false_result))->value().IsNull(),"FALSE keeps global/grouped relation for every mode/distinct");
        }
    check(f.evaluations==16,"only FALSE branches invoke empty computation");
    auto count=cspark::bind_native_count(f.connection,f.a);
    auto absent=std::make_shared<AggregateExpression>(count,AggregateMode::Complete,false);
    auto absent_plan=f.plan(absent);
    check(rule.apply(absent_plan)==absent_plan,"no filter unchanged");
    auto null_filter=std::make_shared<Literal>(d::Value(d::LogicalType::BOOLEAN));
    auto null_plan=f.plan(f.call(count,null_filter));
    check(rule.apply(null_plan)==null_plan,"Boolean NULL is not literal false");
    auto compare=f.compiler.bind_comparison(std::make_shared<GreaterThan>(number(1),number(2)));
    auto foldable=f.plan(f.call(count,compare));
    check(rule.apply(foldable)==foldable && f.evaluations==16,"nonliteral foldable predicate left for ConstantFolding");
    auto no_service=EliminateAggregateFilter();
    check(!std::dynamic_pointer_cast<const AggregateExpression>(output(no_service.apply(f.plan(f.call(count,Literal::true_literal())))))->filter(),
        "TRUE needs no evaluator service");
    rejects([&]{no_service.apply(f.plan(f.call(count,Literal::false_literal())));},"evaluator unavailable");
    rejects([&]{rule.apply(nullptr);},"null plan");
}
void native_results_and_combinations() {
    Fixture f;
    std::vector<std::pair<Fn,std::string>> functions{
        {cspark::bind_native_count(f.connection,f.a),"count(a)"},
        {cspark::bind_native_count_star(f.connection),"count(*)"},
        {cspark::bind_native_sum(f.connection,f.a),"sum(a)"},
        {cspark::bind_native_max(f.connection,f.a),"max(a)"},
        {cspark::bind_native_first(f.connection,f.a,false),"first(a)"},
        {cspark::bind_native_first(f.connection,f.a,true),"any_value(a)"},
        {cspark::bind_native_min_by(f.connection,f.a,f.key),"arg_min_null(a,k)"}};
    EliminateAggregateFilter rule(f.evaluator());
    for(const auto &entry:functions) {
        auto plan=f.plan(f.call(entry.first,Literal::false_literal(),AggregateMode::Complete,true));
        auto result=std::dynamic_pointer_cast<const Literal>(output(rule.apply(plan)));
        check(result && result->data_type().EqualsIncludingCollation(entry.first->data_type()) &&
            result->type_annotations()==entry.first->type_annotations(),"native empty result type and annotations retained");
        auto sql=f.connection.Query("SELECT "+entry.second+" FILTER (WHERE FALSE) FROM (VALUES (1,2),(NULL,2),(1,2)) t(a,k)");
        sql->Complete(); if(sql->HasError()) sql->ThrowError();
        auto expected=sql->Collection().GetValue(0,0);
        check(d::Value::NotDistinctFrom(result->value(),expected),"empty native aggregate agrees with independent SQL FILTER FALSE");
        if(cspark::native_count_role(*entry.first)!=cspark::NativeCountRole::None)
            check(!result->value().IsNull() && result->value().GetValue<int64_t>()==0,"fixed Count initialized result is zero");
        else check(result->value().IsNull(),"tested fixed sum/max/first/min_by empty final results are NULL");
    }
    auto count=functions[0].first;
    auto false_condition=f.compiler.bind_comparison(std::make_shared<GreaterThan>(number(1),number(2)));
    auto true_condition=f.compiler.bind_comparison(std::make_shared<GreaterThan>(number(2),number(1)));
    Executor executor([&](const Expr &e){return f.compiler.evaluate_for_folding(e);},f.evaluator());
    auto original=f.plan(f.call(count,false_condition,AggregateMode::Complete,true));
    auto limit=std::make_shared<LocalLimit>(number(1),original);
    auto limited=executor.execute(limit);
    check(std::dynamic_pointer_cast<const LocalLimit>(limited) &&
        std::dynamic_pointer_cast<const Literal>(output(limited->children()[0]))->value().GetValue<int64_t>()==0,
        "source ConstantFolding combination reaches non-root Aggregate below Limit");
    auto true_result=std::dynamic_pointer_cast<const AggregateExpression>(output(executor.execute(f.plan(f.call(count,true_condition,AggregateMode::Complete,true)))));
    check(true_result && !true_result->filter() && true_result->is_distinct(),"folded TRUE removes only filter");
    // Ordinary transformAllExpressions does not enter held subquery plans;
    // OptimizeSubqueries owns that separate scope.
    auto inner=f.plan(f.call(count,Literal::false_literal()));
    auto subquery=std::make_shared<ScalarSubquery>(inner);
    auto outer=std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(subquery,"sub")},f.leaf);
    check(rule.apply(outer)==outer && subquery->plan()==inner,"held subquery stays with explicit subquery recursion");
    auto bad_cast=f.compiler.bind_cast(std::make_shared<Cast>(std::make_shared<Literal>(d::Value("invalid integer")),d::LogicalType::INTEGER));
    auto count_bad=cspark::bind_native_count(f.connection,bad_cast);
    const auto before_rejection=f.evaluations;
    rejects([&]{rule.apply(f.plan(f.call(count_bad,Literal::false_literal())));},"unqualified argument evaluation");
    auto volatile_count=std::dynamic_pointer_cast<const NativeAggregateFunction>(count->with_new_children({std::make_shared<VolatileArgument>(f.a)}));
    check(volatile_count && volatile_count->resolved() && !volatile_count->deterministic(),"native definition with volatile argument has no deterministic proof");
    rejects([&]{rule.apply(f.plan(f.call(volatile_count,Literal::false_literal())));},"unqualified argument evaluation");
    check(f.evaluations==before_rejection,"unqualified FALSE rejected before invoking native empty evaluator");
    check(!std::dynamic_pointer_cast<const AggregateExpression>(output(rule.apply(f.plan(f.call(count_bad,Literal::true_literal())))))->filter(),
        "TRUE only removes filter and retains throwing argument evaluation");
    OptimizerSettings settings;
    auto false_plan=f.plan(f.call(count,Literal::false_literal()));
    {
        using Conf = cspark::sql::internal::SQLConf;
        auto excluded_conf = Conf::get()->clone();
        excluded_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.EliminateAggregateFilter");
        Conf::with_existing_conf(excluded_conf, [&] {
            check(Configured(f.evaluator(),settings).execute(false_plan)->fast_equals(*false_plan),"real Optimizer exclusion keeps original");
        });
    }
    check(std::dynamic_pointer_cast<const Literal>(output(Configured(f.evaluator()).execute(false_plan)))!=nullptr,"real configured Optimizer consumes rule");
    rejects([&]{Unassembled().execute(false_plan);},"unavailable");
    EliminateAggregateFilter wrong([](const AggregateFunction &){return d::Value::INTEGER(0);});
    rejects([&]{wrong.apply(false_plan);},"invalid native empty aggregate result");
    EliminateAggregateFilter wrong_null([](const AggregateFunction &fn){return d::Value(fn.data_type());});
    rejects([&]{wrong_null.apply(false_plan);},"invalid native empty aggregate result");
    EliminateAggregateFilter failed([](const AggregateFunction &)->d::Value{throw std::runtime_error("empty finalize failed");});
    rejects([&]{failed.apply(false_plan);},"empty finalize failed");
    auto stale=count->with_new_children({std::make_shared<AttributeReference>("different",d::LogicalType::VARCHAR)});
    rejects([&]{cspark::evaluate_native_aggregate_empty_result(f.connection,*std::dynamic_pointer_cast<const NativeAggregateFunction>(stale));},"rebinding");
    // Preserve the old meaning/timing of default_result metadata.
    check(count->default_result() && !functions[2].first->default_result(),"empty FALSE service does not broaden default_result metadata");
}
std::vector<std::string> execute_phase(Fixture &f, const LP &logical, const std::string &input_sql) {
    const auto aggregate=std::dynamic_pointer_cast<const Aggregate>(logical);
    check(bool(aggregate),"complete phase retains Aggregate relation");
    cspark::execution::aggregate::AggregateExecRequest request;
    request.child=std::make_shared<cspark::execution::PlanLater>(aggregate->child());
    for(const auto &key:aggregate->grouping_expressions())
        request.grouping_expressions.push_back(std::dynamic_pointer_cast<const NamedExpression>(key));
    for(const auto &named:aggregate->aggregate_expressions()) {
        auto expression=named->transform([&](const Expr &node)->std::optional<Expr> {
            if(auto call=std::dynamic_pointer_cast<const AggregateExpression>(node)) {
                request.aggregate_expressions.push_back(call);
                request.aggregate_attributes.push_back(call->result_attribute());
                return call->result_attribute();
            }
            return {};
        });
        request.result_expressions.push_back(std::dynamic_pointer_cast<const NamedExpression>(expression));
    }
    auto statements=f.connection.ExtractStatements(input_sql);
    d::unique_ptr<d::LogicalOperator> input;
    f.connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*f.connection.context);planner.CreatePlan(std::move(statements[0]));input=std::move(planner.plan);
    });
    auto native=cspark::compile_native_aggregate_phase(f.connection,request,std::move(input),
        {d::TableIndex(1000),d::TableIndex(1001),d::TableIndex(1002),d::TableIndex(1003)},
        cspark::NativeAggregateDistinctInput::NoDistinct);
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
    auto count=cspark::bind_native_count(f.connection,f.a);
    EliminateAggregateFilter rule(f.evaluator());
    for(bool grouped:{false,true}) for(bool empty:{false,true}) for(bool filter:{false,true}) {
        auto plan=f.plan(f.call(count,filter?Literal::true_literal():Literal::false_literal()),grouped);
        auto rewritten=rule.apply(plan);
        const auto input=empty?"SELECT NULL::INTEGER a,NULL::INTEGER k WHERE FALSE":
            "SELECT * FROM (VALUES (1::INTEGER,1::INTEGER),(1,1),(NULL,2),(2,2)) t(a,k)";
        auto before=execute_phase(f,plan,input),after=execute_phase(f,rewritten,input);
        check(before==after,"original and rewritten native phase rows agree including empty/global/grouped cardinality");
        check(after.size()==(grouped?(empty?0U:2U):1U),"independent global/grouped empty cardinality expected");
    }
}
void original_task_error_boundary() {
    Fixture f;
    auto text=std::make_shared<AttributeReference>("text",d::LogicalType::VARCHAR);
    auto input_lp=std::make_shared<LocalRelation>(LogicalPlan::Attributes{text,f.key});
    auto cast=f.compiler.bind_cast(std::make_shared<Cast>(text,d::LogicalType::INTEGER));
    auto count=cspark::bind_native_count(f.connection,cast);
    auto call=f.call(count,Literal::false_literal());
    cspark::execution::aggregate::AggregateExecRequest request;
    request.child=std::make_shared<cspark::execution::PlanLater>(input_lp);
    request.aggregate_expressions={call}; request.aggregate_attributes={call->result_attribute()};
    request.result_expressions={std::make_shared<Alias>(call->result_attribute(),"answer")};
    auto statements=f.connection.ExtractStatements("SELECT text,k FROM (VALUES ('invalid integer',1::INTEGER),('3',1)) t(text,k)");
    d::unique_ptr<d::LogicalOperator> input;
    f.connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*f.connection.context);planner.CreatePlan(std::move(statements[0]));input=std::move(planner.plan);
    });
    auto native=cspark::compile_native_aggregate_phase(f.connection,request,std::move(input),
        {d::TableIndex(1000),d::TableIndex(1001),d::TableIndex(1002),d::TableIndex(1003)},
        cspark::NativeAggregateDistinctInput::NoDistinct);
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));
    result->Complete();
    check(result->HasError() && result->GetError().find("Could not convert")!=std::string::npos,
        "original native Task computes failing argument before FALSE filter");
    auto logical=std::make_shared<Aggregate>(LogicalPlan::Expressions{},Aggregate::AggregateList{std::make_shared<Alias>(call,"answer")},input_lp);
    rejects([&]{EliminateAggregateFilter(f.evaluator()).apply(logical);},"unqualified argument evaluation");
}
void independent_instance() {
    Fn saved;
    {
        d::DuckDB producer{nullptr};d::Connection connection{producer};
        saved=cspark::bind_native_sum(connection,std::make_shared<AttributeReference>("a",d::LogicalType::INTEGER));
    }
    d::DuckDB consumer{nullptr};d::Connection connection{consumer};
    auto empty=cspark::evaluate_native_aggregate_empty_result(connection,*saved);
    check(empty.IsNull() && empty.type().EqualsIncludingCollation(saved->data_type()),"fresh instance restores native definition and initializes empty aggregate");
}
}
int main() { cspark::test::initialize_planner_conf();
    try { structural_contracts();native_results_and_combinations();native_relation_cardinality();original_task_error_boundary();independent_instance();std::cout<<"aggregate filter contracts passed\n";return 0; }
    catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
