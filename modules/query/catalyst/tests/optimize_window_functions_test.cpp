#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
namespace c=lemo::catalyst;namespace d=duckdb;
using Expr=c::Expression::Ptr;using LP=c::LogicalPlan::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *part){try{action();}catch(const std::exception&e){if(std::string(e.what()).find(part)!=std::string::npos)return;throw;}throw std::runtime_error(std::string("missing rejection: ")+part);}
auto number(int n){return make_node<c::Literal>(d::Value::INTEGER(n));}
struct Fixture{
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection owner;
    std::shared_ptr<d::Connection> connection;
    c::AttributePtr p=make_node<c::AttributeReference>("p",d::LogicalType::INTEGER),k=make_node<c::AttributeReference>("k",d::LogicalType::INTEGER),v;
    c::LogicalPlan::Attributes attrs;std::string source;lemo::execution::PlanningBorrow<const c::LocalRelation> leaf;
    explicit Fixture(bool strings=false, bool spark_dialect=false) {
        auto instance = std::make_unique<d::Connection>(database);
        if (spark_dialect) {
            check(!instance->Query("SET dialect_compatibility_mode='spark'")->HasError(), "changed dialect fixture");
        }
        owner = lemo::NativePlanningConnection::create(std::move(instance));
        connection = owner.get();
        v=make_node<c::AttributeReference>("v",strings?d::LogicalType::VARCHAR:d::LogicalType::INTEGER);attrs={p,k,v};leaf=make_node<c::LocalRelation>(attrs);
        source=strings?"SELECT * FROM (VALUES (1,1,NULL::VARCHAR),(1,3,'b'),(1,5,'a'),(2,2,NULL),(2,4,NULL),(2,6,'z')) t(p,k,v)":"SELECT * FROM (VALUES (1,1,NULL::INTEGER),(1,3,2),(1,5,5),(2,2,NULL),(2,4,NULL),(2,6,9)) t(p,k,v)";
    }
    lemo::execution::PlanningBorrow<const c::WindowSpecDefinition> spec(bool following,bool partitioned=true,bool ordered=true,c::FrameType type=c::RowFrame,Expr lower={}){
        lemo::CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(attrs));c::SortOrder::Ordering orders;
        if(ordered)orders.push_back(compiler.bind_order(make_node<c::SortOrder>(k,c::SortDirection::ascending(),c::NullOrdering::nulls_last())));
        return make_node<c::WindowSpecDefinition>(partitioned?c::Expression::Children{p}:c::Expression::Children{},orders,
            make_node<c::SpecifiedWindowFrame>(type,lower?lower:make_node<c::UnboundedPreceding>(),following?Expr(make_node<c::UnboundedFollowing>()):Expr(make_node<c::CurrentRow>())));
    }
    lemo::execution::PlanningBorrow<const c::Window> window(Expr function,lemo::execution::PlanningBorrow<const c::WindowSpecDefinition> spec){
        auto alias=make_node<c::Alias>(make_node<c::WindowExpression>(std::move(function),spec),"result");
        return make_node<c::Window>(c::Window::WindowExpressions{alias},spec->partition_spec().to_vector(),spec->order_spec().to_vector(),leaf);
    }
};
lemo::execution::PlanningBorrow<const c::WindowExpression> expression(const LP &plan){auto w=lemo::execution::CurrentAccess::get().cast<const c::Window>(plan);check(bool(w),"same Window root");return lemo::execution::CurrentAccess::get().cast<const c::WindowExpression>(lemo::execution::CurrentAccess::get().cast<const c::Alias>(w->window_expressions()[0])->child());}
std::vector<std::string> rows(d::QueryResult &result){result.Complete();if(result.HasError())result.ThrowError();std::vector<std::string> out;for(d::idx_t i=0;i<result.RowCount();++i){std::string row;for(size_t j=0;j<result.GetTypes().size();++j)row+=result.Collection().GetValue(j,i).ToString()+"|";out.push_back(row);}std::sort(out.begin(),out.end());return out;}
std::vector<std::string> execute(Fixture&f,const c::WindowExpression &expr){
    auto statements=f.connection->ExtractStatements(f.source);d::unique_ptr<d::LogicalOperator> child;
    f.connection->context->RunFunctionInTransaction([&]{d::Planner planner(*f.connection->context);planner.CreatePlan(std::move(statements[0]));child=std::move(planner.plan);});
    child->ResolveOperatorTypes();const auto bindings=child->GetColumnBindings();auto native=lemo::compile_native_nth_value_window_expression(*f.connection,expr,c::AttributeSeq(f.attrs));
    d::unique_ptr<d::Expression> rebased=std::move(native);d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(rebased,[&](auto&ref,auto&node){node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),bindings.at(ref.Index()));});
    auto window=d::make_uniq<d::LogicalWindow>(d::TableIndex(1000));window->expressions.push_back(std::move(rebased));window->children.push_back(std::move(child));window->ResolveOperatorTypes();
    auto result=f.connection->Query(d::make_uniq<d::LogicalPlanStatement>(std::move(window)));check(result->GetTypes().size()==4&&result->GetTypes()[3]==f.v->data_type(),"native window output schema");return rows(*result);
}
class Optimizer final:public c::Optimizer {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Optimizer>;
    static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,lemo::execution::PlanningBorrow<const c::OptimizeWindowFunctionsBackend> backend,c::OptimizerSettings settings={}){c::OptimizerServices::Arguments args;args.window_functions=backend;settings.services=make_node<c::OptimizerServices>(std::move(args));return {prepare_base(access,{},std::move(settings))};}
public:Optimizer(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::Optimizer(access,std::move(args.base)){}
    std::vector<Batch>default_batches()const override{return {{"OptimizeWindowFunctions",fixed_point(10),{make_node<c::OptimizeWindowFunctions>(service_context()->window_functions())}}};}
};
auto native_backend(lemo::NativePlanningConnection owner){auto access=lemo::execution::CurrentAccess::get();return lemo::make_native_window_functions_backend(access,std::move(owner));}
// Same public metadata and native state type are insufficient to certify First.
class Lookalike final:public c::NativeAggregateDefinition{
    struct GCArgs{std::tuple<cppgc::Member<const c::NativeAggregateDefinition>> fields;};friend struct lemo::catalyst::NodeFactory<Lookalike>;static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,lemo::execution::PlanningBorrow<const c::NativeAggregateDefinition> original){return {{access.member(original)}};}
public:Lookalike(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:NativeAggregateDefinition(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{NativeAggregateDefinition::Trace(v);fields_.Trace(v);}
    const std::vector<c::AnnotatedType>&argument_types()const override{return original()->argument_types();}const c::AnnotatedType&result_type()const override{return original()->result_type();}
    const d::LogicalType&state_type()const override{return original()->state_type();}const std::string&name()const override{return original()->name();}
    bool deterministic()const override{return original()->deterministic();}bool throwable()const override{return original()->throwable();}bool order_dependent()const override{return original()->order_dependent();}
    bool equals(const c::NativeAggregateDefinition&other)const override{return this==&other;}size_t hash_code()const override{return 99;}
private:lemo::execution::PlanningBorrow<const c::NativeAggregateDefinition> original()const{auto access=lemo::execution::CurrentAccess::get();return access.local(fields_.get<0>());}c::PlanningFields<cppgc::Member<const c::NativeAggregateDefinition>> fields_;
};
void source_shapes_and_qualification(){
    Fixture f;auto backend=native_backend(f.owner);auto rule=make_node<c::OptimizeWindowFunctions>(backend);
    for(bool ignore:{false,true})for(bool following:{false,true}){
        auto first=lemo::bind_native_first(*f.connection,f.v,ignore);check(lemo::native_first_ignore_nulls(*f.connection,*first)==ignore,"fixed builtin First NULL policy qualified by provider");
        auto spec=f.spec(following);auto input=f.window(first->to_aggregate_expression(),spec);auto result=rule->apply(input);auto nth=lemo::execution::CurrentAccess::get().cast<const c::NthValue>(expression(result)->window_function());
        check(nth&&nth->resolved()&&nth->ignore_nulls()==ignore&&c::IntegerLiteral::unapply(*nth->offset())==1&&nth->input()==f.v,"source First becomes bound NthValue(input,1,ignoreNulls)");
        check(result->same_output(*input)&&expression(result)->window_spec()==spec,"outer output identity and complete window specification retained");
        check(rule->apply(result)==result,"rewrite fixed point");check(lemo::execution::CurrentAccess::get().cast<const c::WindowFunction>(nth)&&lemo::execution::CurrentAccess::get().cast<const c::OffsetWindowFunction>(nth)&&lemo::execution::CurrentAccess::get().cast<const c::AggregateWindowFunction>(nth),"NthValue trait composition has one WindowFunction base");
        auto def=lemo::execution::CurrentAccess::get().cast<const c::Literal>(nth->default_value());check(def&&def->value().IsNull()&&def->data_type()==f.v->data_type(),"source lazy default is typed NULL");
        check(bool(lemo::execution::CurrentAccess::get().cast<const c::UnspecifiedFrame>(nth->frame())),"NthValue required frame is source UnspecifiedFrame");
        auto copy=lemo::execution::CurrentAccess::get().cast<const c::NthValue>(nth->clone());check(copy->fast_equals(*nth)&&copy->binding_matches_input(),"ordinary copy retains function definition identity");
        rejects([&]{nth->agg_buffer_schema();},"belong to DuckDB");
    }
    auto first=lemo::bind_native_first(*f.connection,f.v,false);
    for(const auto&spec:{f.spec(false,true,false),f.spec(false,true,true,c::RangeFrame),f.spec(false,true,true,c::RowFrame,make_node<c::CurrentRow>())}){auto input=f.window(first->to_aggregate_expression(),spec);check(rule->apply(input)==input,"source unordered/range/non-unbounded-lower qualification");}
    for(const auto exclusion:{c::WindowFrameExclusion::CurrentRow,c::WindowFrameExclusion::Group,c::WindowFrameExclusion::Ties}) {
        const auto spec=f.spec(false);
        const auto frame=lemo::execution::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(spec->frame_specification())->with_exclusion(exclusion);
        const auto excluded_spec=make_node<c::WindowSpecDefinition>(spec->partition_spec().to_vector(),spec->order_spec().to_vector(),frame);
        const auto input=f.window(first->to_aggregate_expression(),excluded_spec);
        check(rule->apply(input)==input,"excluded First keeps its original frame-sensitive function rather than using prefix-only rewrite qualification");
    }
    auto max=lemo::bind_native_max(*f.connection,f.v);auto max_window=f.window(max->to_aggregate_expression(),f.spec(false));check(rule->apply(max_window)==max_window,"other aggregate does not acquire First identity");
    auto fake=make_node<c::NativeAggregateFunction>(c::Expression::Children{f.v},make_node<Lookalike>(first->definition()));auto fake_window=f.window(fake->to_aggregate_expression(),f.spec(false));check(fake->resolved()&&!lemo::native_first_ignore_nulls(*f.connection,*fake)&&rule->apply(fake_window)==fake_window,"public name/facts lookalike cannot obtain native First qualification");
    auto zero=make_node<c::NthValue>(f.v,number(0));check(zero->check_input_data_types().message=="VALUE_OUT_OF_RANGE","source positive offset bound");
    auto nonfoldable=make_node<c::NthValue>(f.v,f.k);check(nonfoldable->check_input_data_types().message=="NON_FOLDABLE_INPUT","source foldability check");
    auto unbound=make_node<c::NthValue>(f.v,number(1));check(!unbound->resolved(),"native definition required before execution");
    auto native=lemo::bind_native_nth_value(*f.connection,unbound);auto changed=native->with_new_children({f.v,number(2)});check(!changed->resolved(),"offset change invalidates old native binding");
    rejects([&]{lemo::compile_native_nth_value_window_expression(*f.connection,*make_node<c::WindowExpression>(native,f.spec(false,true,false)),c::AttributeSeq(f.attrs));},"requires analyzed ORDER");
    auto range = make_node<c::WindowExpression>(native, f.spec(false, true, true, c::RangeFrame));
    auto expected_range = f.connection->Query("SELECT *, nth_value(v,1) OVER "
        "(PARTITION BY p ORDER BY k ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) "
        "FROM (" + f.source + ") t");
    check(execute(f, *range) == rows(*expected_range), "supported RANGE frame preserves native NthValue results");
    auto invalid_range = f.spec(false, true, true, c::RangeFrame, f.k);
    rejects([&] {
        lemo::compile_native_nth_value_window_expression(*f.connection,
            *make_node<c::WindowExpression>(native, invalid_range), c::AttributeSeq(f.attrs));
    }, "requires analyzed ORDER and its native frame");
    auto unresolved_frame=make_node<c::WindowSpecDefinition>(c::Expression::Children{f.p},f.spec(false)->order_spec().to_vector(),make_node<c::UnspecifiedFrame>());
    rejects([&]{lemo::compile_native_nth_value_window_expression(*f.connection,*make_node<c::WindowExpression>(native,unresolved_frame),c::AttributeSeq(f.attrs));},"requires analyzed ORDER");

    rejects([&]{lemo::bind_native_nth_value(*f.connection,zero);},"VALUE_OUT_OF_RANGE");
    rejects([]{auto missing=make_node<c::OptimizeWindowFunctions>(lemo::execution::PlanningBorrow<const c::OptimizeWindowFunctionsBackend>{});},"requires native window backend");
}
void restore_and_empty() {
    lemo::execution::PlanningBorrow<const c::NthValue> saved;
    {
        Fixture producer;
        saved=lemo::bind_native_nth_value(*producer.connection,make_node<c::NthValue>(producer.v,number(2),true));
    }
    Fixture consumer;
    auto rebound=lemo::execution::CurrentAccess::get().cast<const c::NthValue>(saved->with_new_children({consumer.v,number(2)}));
    auto window=consumer.window(rebound,consumer.spec(false));
    auto expected=consumer.connection->Query("SELECT *, nth_value(v,2 IGNORE NULLS) OVER "
        "(PARTITION BY p ORDER BY k ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) "
        "FROM ("+consumer.source+") t");
    check(execute(consumer,*expression(window))==rows(*expected),"restored native definition matches independent offset-2 SQL after producer destruction");
    consumer.source="SELECT NULL::INTEGER p,NULL::INTEGER k,NULL::INTEGER v WHERE FALSE";
    check(execute(consumer,*expression(window)).empty(),"empty native input has no output rows");
    Fixture drift(false, true);
    auto changed = lemo::execution::CurrentAccess::get().cast<const c::NthValue>(
        saved->with_new_children({drift.v, number(2)}));
    auto drift_window = drift.window(changed, drift.spec(false));
    rejects([&]{execute(drift,*expression(drift_window));},"environment changed");
}

void native_results(){
    for(bool strings:{false,true})for(bool following:{false,true})for(bool partitioned:{false,true})for(bool ignore:{false,true}){
        Fixture f(strings);auto backend=native_backend(f.owner);c::OptimizerSettings settings;settings.rule_executor.testing=true;
        auto first=lemo::bind_native_first(*f.connection,f.v,ignore);auto plan=f.window(first->to_aggregate_expression(),f.spec(following,partitioned));auto optimized=make_node<Optimizer>(backend,settings)->execute(plan);
        auto expected=f.connection->Query("SELECT *, "+std::string(ignore?"any_value":"first")+"(v) OVER ("+(partitioned?std::string("PARTITION BY p "):std::string{})+"ORDER BY k ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND "+(following?"UNBOUNDED FOLLOWING":"CURRENT ROW")+") result FROM ("+f.source+") t");
        auto actual_rows=execute(f,*expression(optimized));auto expected_rows=rows(*expected);
        if(actual_rows!=expected_rows){std::cerr<<"strings="<<strings<<" following="<<following<<" partitioned="<<partitioned<<" ignore="<<ignore<<"\n";for(const auto&r:actual_rows)std::cerr<<"actual "<<r<<"\n";for(const auto&r:expected_rows)std::cerr<<"expected "<<r<<"\n";}
        check(actual_rows==expected_rows,"native NthValue equals independent SQL First/ignore-NULL First on NULL/duplicate-safe ordered data");
        {
            auto exclusion_conf = lemo::sql::internal::SQLConf::get()->clone();
            exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.OptimizeWindowFunctions");
            lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
                check(make_node<Optimizer>(backend,settings)->execute(plan)->fast_equals(*plan),"optional exclusion retains legal original First plan");
            });
        }
        auto two=lemo::bind_native_nth_value(*f.connection,make_node<c::NthValue>(f.v,number(2),ignore));auto value=f.window(two,f.spec(following,partitioned));
        auto second=f.connection->Query("SELECT *, nth_value(v, 2"+std::string(ignore?" IGNORE NULLS":"")+") OVER ("+(partitioned?std::string("PARTITION BY p "):std::string{})+"ORDER BY k ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND "+(following?"UNBOUNDED FOLLOWING":"CURRENT ROW")+") result FROM ("+f.source+") t");
        check(execute(f,*expression(value))==rows(*second),"permanent NthValue offset2 matches independent native SQL");
    }
}
}

TEST(CatalystOptimizeWindowFunctions, SourceShapesAndQualification) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](lemo::execution::PlanningOwnerAccess &) {
        source_shapes_and_qualification();
    });
}

TEST(CatalystOptimizeWindowFunctions, NativeResults) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](lemo::execution::PlanningOwnerAccess &) {
        native_results();
    });
}

TEST(CatalystOptimizeWindowFunctions, RestoreAndEmpty) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](lemo::execution::PlanningOwnerAccess &) {
        restore_and_empty();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
