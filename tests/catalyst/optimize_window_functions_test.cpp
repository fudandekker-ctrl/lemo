#include "planner_conf_fixture.hpp"
#include "cspark/native_planning/catalyst_value_window.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/catalyst/optimizer/optimizer_services.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
using Expr=c::Expression::Ptr;using LP=c::LogicalPlan::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *part){try{action();}catch(const std::exception&e){if(std::string(e.what()).find(part)!=std::string::npos)return;throw;}throw std::runtime_error(std::string("missing rejection: ")+part);}
auto number(int n){return std::make_shared<c::Literal>(d::Value::INTEGER(n));}
struct Fixture{
    d::DuckDB database{nullptr};std::shared_ptr<d::Connection> connection=std::make_shared<d::Connection>(database);
    c::AttributePtr p=std::make_shared<c::AttributeReference>("p",d::LogicalType::INTEGER),k=std::make_shared<c::AttributeReference>("k",d::LogicalType::INTEGER),v;
    c::LogicalPlan::Attributes attrs;std::string source;std::shared_ptr<const c::LocalRelation> leaf;
    explicit Fixture(bool strings=false){
        v=std::make_shared<c::AttributeReference>("v",strings?d::LogicalType::VARCHAR:d::LogicalType::INTEGER);attrs={p,k,v};leaf=std::make_shared<c::LocalRelation>(attrs);
        source=strings?"SELECT * FROM (VALUES (1,1,NULL::VARCHAR),(1,3,'b'),(1,5,'a'),(2,2,NULL),(2,4,NULL),(2,6,'z')) t(p,k,v)":"SELECT * FROM (VALUES (1,1,NULL::INTEGER),(1,3,2),(1,5,5),(2,2,NULL),(2,4,NULL),(2,6,9)) t(p,k,v)";
    }
    std::shared_ptr<const c::WindowSpecDefinition> spec(bool following,bool partitioned=true,bool ordered=true,c::FrameType type=c::RowFrame,Expr lower={}){
        cspark::CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(attrs));c::SortOrder::Ordering orders;
        if(ordered)orders.push_back(compiler.bind_order(std::make_shared<c::SortOrder>(k,c::SortDirection::ascending(),c::NullOrdering::nulls_last())));
        return std::make_shared<c::WindowSpecDefinition>(partitioned?c::Expression::Children{p}:c::Expression::Children{},orders,
            std::make_shared<c::SpecifiedWindowFrame>(type,lower?lower:std::make_shared<c::UnboundedPreceding>(),following?Expr(std::make_shared<c::UnboundedFollowing>()):Expr(std::make_shared<c::CurrentRow>())));
    }
    std::shared_ptr<const c::Window> window(Expr function,std::shared_ptr<const c::WindowSpecDefinition> spec){
        auto alias=std::make_shared<c::Alias>(std::make_shared<c::WindowExpression>(std::move(function),spec),"result");
        return std::make_shared<c::Window>(c::Window::WindowExpressions{alias},spec->partition_spec(),spec->order_spec(),leaf);
    }
};
std::shared_ptr<const c::WindowExpression> expression(const LP &plan){auto w=std::dynamic_pointer_cast<const c::Window>(plan);check(bool(w),"same Window root");return std::dynamic_pointer_cast<const c::WindowExpression>(std::dynamic_pointer_cast<const c::Alias>(w->window_expressions()[0])->child());}
std::vector<std::string> rows(d::QueryResult &result){if(result.HasError())result.ThrowError();result.Complete();std::vector<std::string> out;for(d::idx_t i=0;i<result.RowCount();++i){std::string row;for(size_t j=0;j<result.GetTypes().size();++j)row+=result.Collection().GetValue(j,i).ToString()+"|";out.push_back(row);}std::sort(out.begin(),out.end());return out;}
std::vector<std::string> execute(Fixture&f,const c::WindowExpression &expr){
    auto statements=f.connection->ExtractStatements(f.source);d::unique_ptr<d::LogicalOperator> child;
    f.connection->context->RunFunctionInTransaction([&]{d::Planner planner(*f.connection->context);planner.CreatePlan(std::move(statements[0]));child=std::move(planner.plan);});
    child->ResolveOperatorTypes();const auto bindings=child->GetColumnBindings();auto native=cspark::compile_native_nth_value_window_expression(*f.connection,expr,c::AttributeSeq(f.attrs));
    d::unique_ptr<d::Expression> rebased=std::move(native);d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(rebased,[&](auto&ref,auto&node){node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),bindings.at(ref.Index()));});
    auto window=d::make_uniq<d::LogicalWindow>(d::TableIndex(1000));window->expressions.push_back(std::move(rebased));window->children.push_back(std::move(child));window->ResolveOperatorTypes();
    auto result=f.connection->Query(d::make_uniq<d::LogicalPlanStatement>(std::move(window)));check(result->GetTypes().size()==4&&result->GetTypes()[3]==f.v->data_type(),"native window output schema");return rows(*result);
}
class Optimizer final:public c::Optimizer{
public:
    Optimizer(std::shared_ptr<const c::OptimizeWindowFunctionsBackend> backend,c::OptimizerSettings settings={}):c::Optimizer(nullptr,configure(std::move(backend),std::move(settings))){}
    std::vector<Batch> default_batches()const override{return {{"OptimizeWindowFunctions",fixed_point(10),{std::make_shared<c::OptimizeWindowFunctions>(services().window_functions)}}};}
private:
    static c::OptimizerSettings configure(std::shared_ptr<const c::OptimizeWindowFunctionsBackend> backend,c::OptimizerSettings settings){auto native=std::make_shared<c::OptimizerServices>();native->window_functions=std::move(backend);settings.services=std::move(native);return settings;}
};
// Same public metadata and native state type are insufficient to certify First.
class Lookalike final:public c::NativeAggregateDefinition{
public:
    explicit Lookalike(std::shared_ptr<const c::NativeAggregateDefinition> original):original_(std::move(original)){}
    const std::vector<c::AnnotatedType>&argument_types()const override{return original_->argument_types();}const c::AnnotatedType&result_type()const override{return original_->result_type();}
    const d::LogicalType&state_type()const override{return original_->state_type();}const std::string&name()const override{return original_->name();}
    bool deterministic()const override{return original_->deterministic();}bool throwable()const override{return original_->throwable();}bool order_dependent()const override{return original_->order_dependent();}
    bool equals(const c::NativeAggregateDefinition&other)const override{return this==&other;}size_t hash_code()const override{return 99;}
private:const std::shared_ptr<const c::NativeAggregateDefinition> original_;
};
void source_shapes_and_qualification(){
    Fixture f;auto backend=cspark::make_native_window_functions_backend(f.connection);c::OptimizeWindowFunctions rule(backend);
    for(bool ignore:{false,true})for(bool following:{false,true}){
        auto first=cspark::bind_native_first(*f.connection,f.v,ignore);check(cspark::native_first_ignore_nulls(*f.connection,*first)==ignore,"fixed builtin First NULL policy qualified by provider");
        auto spec=f.spec(following);auto input=f.window(first->to_aggregate_expression(),spec);auto result=rule.apply(input);auto nth=std::dynamic_pointer_cast<const c::NthValue>(expression(result)->window_function());
        check(nth&&nth->resolved()&&nth->ignore_nulls()==ignore&&c::IntegerLiteral::unapply(*nth->offset())==1&&nth->input()==f.v,"source First becomes bound NthValue(input,1,ignoreNulls)");
        check(result->same_output(*input)&&expression(result)->window_spec()==spec,"outer output identity and complete window specification retained");
        check(rule.apply(result)==result,"rewrite fixed point");check(dynamic_cast<const c::WindowFunction*>(nth.get())&&dynamic_cast<const c::OffsetWindowFunction*>(nth.get())&&dynamic_cast<const c::AggregateWindowFunction*>(nth.get()),"NthValue trait composition has one WindowFunction base");
        auto def=std::dynamic_pointer_cast<const c::Literal>(nth->default_value());check(def&&def->value().IsNull()&&def->data_type()==f.v->data_type(),"source lazy default is typed NULL");
        check(dynamic_cast<const c::UnspecifiedFrame*>(nth->frame().get()),"NthValue required frame is source UnspecifiedFrame");
        auto copy=std::dynamic_pointer_cast<const c::NthValue>(nth->clone());check(copy->fast_equals(*nth)&&copy->binding_matches_input(),"ordinary copy retains function definition identity");
        rejects([&]{nth->agg_buffer_schema();},"belong to DuckDB");
    }
    auto first=cspark::bind_native_first(*f.connection,f.v,false);
    for(const auto&spec:{f.spec(false,true,false),f.spec(false,true,true,c::RangeFrame),f.spec(false,true,true,c::RowFrame,std::make_shared<c::CurrentRow>())}){auto input=f.window(first->to_aggregate_expression(),spec);check(rule.apply(input)==input,"source unordered/range/non-unbounded-lower qualification");}
    auto max=cspark::bind_native_max(*f.connection,f.v);auto max_window=f.window(max->to_aggregate_expression(),f.spec(false));check(rule.apply(max_window)==max_window,"other aggregate does not acquire First identity");
    auto fake=std::make_shared<c::NativeAggregateFunction>(c::Expression::Children{f.v},std::make_shared<Lookalike>(first->definition()));auto fake_window=f.window(fake->to_aggregate_expression(),f.spec(false));check(fake->resolved()&&!cspark::native_first_ignore_nulls(*f.connection,*fake)&&rule.apply(fake_window)==fake_window,"public name/facts lookalike cannot obtain native First qualification");
    auto zero=std::make_shared<c::NthValue>(f.v,number(0));check(zero->check_input_data_types().message=="VALUE_OUT_OF_RANGE","source positive offset bound");
    auto nonfoldable=std::make_shared<c::NthValue>(f.v,f.k);check(nonfoldable->check_input_data_types().message=="NON_FOLDABLE_INPUT","source foldability check");
    auto unbound=std::make_shared<c::NthValue>(f.v,number(1));check(!unbound->resolved(),"native definition required before execution");
    auto native=cspark::bind_native_nth_value(*f.connection,unbound);auto changed=native->with_new_children({f.v,number(2)});check(!changed->resolved(),"offset change invalidates old native binding");
    rejects([&]{cspark::compile_native_nth_value_window_expression(*f.connection,c::WindowExpression(native,f.spec(false,true,false)),c::AttributeSeq(f.attrs));},"requires analyzed ORDER");
    rejects([&]{cspark::compile_native_nth_value_window_expression(*f.connection,c::WindowExpression(native,f.spec(false,true,true,c::RangeFrame)),c::AttributeSeq(f.attrs));},"qualified ROWS frame");
    auto unresolved_frame=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{f.p},f.spec(false)->order_spec(),std::make_shared<c::UnspecifiedFrame>());
    rejects([&]{cspark::compile_native_nth_value_window_expression(*f.connection,c::WindowExpression(native,unresolved_frame),c::AttributeSeq(f.attrs));},"requires analyzed ORDER");

    rejects([&]{cspark::bind_native_nth_value(*f.connection,zero);},"VALUE_OUT_OF_RANGE");
    rejects([]{c::OptimizeWindowFunctions missing(nullptr);},"requires native window backend");
}
void restore_and_empty() {
    std::shared_ptr<const c::NthValue> saved;
    {
        Fixture producer;
        saved=cspark::bind_native_nth_value(*producer.connection,std::make_shared<c::NthValue>(producer.v,number(2),true));
    }
    Fixture consumer;
    auto rebound=std::dynamic_pointer_cast<const c::NthValue>(saved->with_new_children({consumer.v,number(2)}));
    auto window=consumer.window(rebound,consumer.spec(false));
    check(execute(consumer,*expression(window)).size()==6,"native definition restores after producer instance destruction");
    consumer.source="SELECT NULL::INTEGER p,NULL::INTEGER k,NULL::INTEGER v WHERE FALSE";
    check(execute(consumer,*expression(window)).empty(),"empty native input has no output rows");
    auto changed=consumer.connection->Query("SET dialect_compatibility_mode='spark'");
    check(!changed->HasError(),"changed dialect fixture");
    rejects([&]{execute(consumer,*expression(window));},"environment changed");
}

void native_results(){
    for(bool strings:{false,true})for(bool following:{false,true})for(bool partitioned:{false,true})for(bool ignore:{false,true}){
        Fixture f(strings);auto backend=cspark::make_native_window_functions_backend(f.connection);c::OptimizerSettings settings;settings.rule_executor.testing=true;
        auto first=cspark::bind_native_first(*f.connection,f.v,ignore);auto plan=f.window(first->to_aggregate_expression(),f.spec(following,partitioned));auto optimized=Optimizer(backend,settings).execute(plan);
        auto expected=f.connection->Query("SELECT *, "+std::string(ignore?"any_value":"first")+"(v) OVER ("+(partitioned?std::string("PARTITION BY p "):std::string{})+"ORDER BY k ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND "+(following?"UNBOUNDED FOLLOWING":"CURRENT ROW")+") result FROM ("+f.source+") t");
        auto actual_rows=execute(f,*expression(optimized));auto expected_rows=rows(*expected);
        if(actual_rows!=expected_rows){std::cerr<<"strings="<<strings<<" following="<<following<<" partitioned="<<partitioned<<" ignore="<<ignore<<"\n";for(const auto&r:actual_rows)std::cerr<<"actual "<<r<<"\n";for(const auto&r:expected_rows)std::cerr<<"expected "<<r<<"\n";}
        check(actual_rows==expected_rows,"native NthValue equals independent SQL First/ignore-NULL First on NULL/duplicate-safe ordered data");
        {
            auto exclusion_conf = cspark::sql::internal::SQLConf::get()->clone();
            exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.OptimizeWindowFunctions");
            cspark::sql::internal::SQLConf::with_existing_conf(exclusion_conf, [&] {
                check(Optimizer(backend,settings).execute(plan)->fast_equals(*plan),"optional exclusion retains legal original First plan");
            });
        }
        auto two=cspark::bind_native_nth_value(*f.connection,std::make_shared<c::NthValue>(f.v,number(2),ignore));auto value=f.window(two,f.spec(following,partitioned));
        auto second=f.connection->Query("SELECT *, nth_value(v, 2"+std::string(ignore?" IGNORE NULLS":"")+") OVER ("+(partitioned?std::string("PARTITION BY p "):std::string{})+"ORDER BY k ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND "+(following?"UNBOUNDED FOLLOWING":"CURRENT ROW")+") result FROM ("+f.source+") t");
        check(execute(f,*expression(value))==rows(*second),"permanent NthValue offset2 matches independent native SQL");
    }
}
}
int main(){ cspark::test::initialize_planner_conf();try{source_shapes_and_qualification();native_results();restore_and_empty();}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}return 0;}
