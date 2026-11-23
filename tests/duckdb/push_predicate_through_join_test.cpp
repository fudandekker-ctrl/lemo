#include "cspark/catalyst/optimizer/push_predicate_through_join.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/optimizer/combine_filters.hpp"
#include "cspark/catalyst/optimizer/reorder_join.hpp"
#include "cspark/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected predicate-pushdown failure");}
Expr all(const c::Expression::Children &conditions){check(!conditions.empty(),"fixture nonempty conjunction");auto result=conditions.front();for(size_t i=1;i<conditions.size();++i)result=std::make_shared<c::And>(result,conditions[i]);return result;}
auto filter(Expr condition,Plan child){return std::make_shared<c::Filter>(std::move(condition),std::move(child));}
auto join(Plan left,Plan right,c::JoinType::Ptr type,std::optional<Expr> condition={},c::JoinHint hint=c::JoinHint::NONE){return std::make_shared<c::Join>(std::move(left),std::move(right),std::move(type),std::move(condition),std::move(hint));}
struct Fixture{
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    std::shared_ptr<c::AttributeReference> a=std::make_shared<c::AttributeReference>("left_key",d::LogicalType::INTEGER),
        lv=std::make_shared<c::AttributeReference>("left_value",d::LogicalType::INTEGER),
        b=std::make_shared<c::AttributeReference>("right_key",d::LogicalType::INTEGER),
        rv=std::make_shared<c::AttributeReference>("right_value",d::LogicalType::INTEGER),
        mark=std::make_shared<c::AttributeReference>("matched",d::LogicalType::BOOLEAN,false);
    std::shared_ptr<c::LocalRelation> left=std::make_shared<c::LocalRelation>(Attrs{a,lv}),right=std::make_shared<c::LocalRelation>(Attrs{b,rv});
    c::JoinHint hint{{},c::HintInfo{c::SHUFFLE_HASH}};
    Expr compare(Expr x,Expr y,bool equality=false){std::shared_ptr<const c::BinaryComparison> expression=equality?std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualTo>(x,y)):std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::GreaterThan>(x,y));return compiler.bind_comparison(expression);}
    Expr on(){return compare(a,b,true);}Expr l(){return compare(lv,std::make_shared<c::Literal>(d::Value::INTEGER(0)));}
    Expr r(){return compare(rv,std::make_shared<c::Literal>(d::Value::INTEGER(0)));}Expr both(){return compare(lv,rv);}
    std::vector<c::JoinType::Ptr> types(){return {std::make_shared<c::Inner>(),std::make_shared<c::Cross>(),std::make_shared<c::LeftOuter>(),std::make_shared<c::RightOuter>(),std::make_shared<c::LeftSemi>(),std::make_shared<c::LeftAnti>(),std::make_shared<c::ExistenceJoin>(mark),std::make_shared<c::LeftSingle>(),std::make_shared<c::FullOuter>()};}
};
void direction_matrix(Fixture &f){
    c::PushPredicateThroughJoin rule;
    Expr l=f.l(),r=f.r(),both=f.both(),on=f.on(),t=c::Literal::true_literal();
    check(l->deterministic()&&!l->throwable()&&r->deterministic()&&!r->throwable(),"native integer comparison facts must qualify single-side pushdown");
    for(const auto &type:f.types()){
        auto original_join=join(f.left,f.right,type,on,f.hint);
        auto original_where=filter(all({l,r,both,t}),original_join);
        auto local=rule.apply_locally(original_where);
        if(dynamic_cast<const c::FullOuter *>(type.get())){check(!local&&rule.apply(original_where)==original_where,"FullOuter is not a push-through type");continue;}
        Plan expected;
        if(dynamic_cast<const c::InnerLike *>(type.get()))expected=join(filter(all({l,t}),f.left),filter(r,f.right),type,all({both,on}),f.hint);
        else if(dynamic_cast<const c::RightOuter *>(type.get()))expected=filter(all({l,t,both}),join(f.left,filter(r,f.right),type,on,f.hint));
        else expected=filter(all({r,both}),join(filter(all({l,t}),f.left),f.right,type,on,f.hint));
        check(local&&(*local)->fast_equals(*expected),"WHERE direction/order/hint matrix differs from fixed source");
        // Matrix deliberately includes right references above semi/anti to
        // exercise the helper partition contract, not claim Analyzer validity.
        auto original_on=join(f.left,f.right,type,all({on,l,r,both,t}),f.hint);
        auto pushed_on=rule.apply_locally(original_on);
        if(dynamic_cast<const c::LeftSingle *>(type.get())){check(pushed_on&&*pushed_on==original_on,"LeftSingle ON preserves original node");continue;}
        if(dynamic_cast<const c::InnerLike *>(type.get())||dynamic_cast<const c::LeftSemi *>(type.get()))expected=join(filter(all({l,t}),f.left),filter(r,f.right),type,all({on,both}),f.hint);
        else if(dynamic_cast<const c::RightOuter *>(type.get()))expected=join(filter(all({l,t}),f.left),f.right,type,all({r,on,both}),f.hint);
        else expected=join(f.left,filter(r,f.right),type,all({l,t,on,both}),f.hint);
        check(pushed_on&&(*pushed_on)->fast_equals(*expected),"ON direction/order/hint matrix differs from fixed source");
    }
    auto full=join(f.left,f.right,std::make_shared<c::FullOuter>(),on,f.hint);
    check(!rule.apply_locally(full),"FullOuter ON has no local match");
    auto old_on=all({on,both});auto condition=f.compare(f.a,f.rv);
    auto original=filter(condition,join(f.left,f.right,std::make_shared<c::Inner>(),old_on,f.hint));
    auto result=rule.apply_locally(original);
    auto expected=join(f.left,f.right,std::make_shared<c::Inner>(),all({condition,old_on}),f.hint);
    check(result&&(*result)->fast_equals(*expected),"new WHERE common terms precede original ON as one unsplit expression");
    auto repeated=filter(all({l,l}),join(f.left,f.right,std::make_shared<c::Inner>(),on));
    check(dynamic_cast<const c::Join *>(rule.apply_locally(repeated)->get())->left()->fast_equals(*filter(all({l,l}),f.left)),"pushdown preserves repeated predicates; it does not introduce set deduplication");
}
class Facts final:public c::UnaryExpression{
public:
    Facts(Expr child,bool deterministic,bool throwable,std::vector<std::string> *events=nullptr,std::string name="probe",bool fail_deterministic=false,bool fail_throwable=false)
        :UnaryExpression(std::move(child)),det_(deterministic),throw_(throwable),events_(events),name_(std::move(name)),fail_det_(fail_deterministic),fail_throw_(fail_throwable){}
    bool deterministic()const override{if(events_)events_->push_back(name_+".det");if(fail_det_)throw std::runtime_error(name_+" determinism failed");return det_;}
    bool throwable()const override{if(events_)events_->push_back(name_+".throw");if(fail_throw_)throw std::runtime_error(name_+" throwable failed");return throw_;}
    c::AttributeSet references()const override{if(events_)events_->push_back(name_+".refs");return child()->references();}
    d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "PushdownFactsFixture";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return std::make_shared<Facts>(children.at(0),det_,throw_,events_,name_,fail_det_,fail_throw_);}
    bool same_parameters(const c::Expression &e)const override{return this==&e;}size_t parameter_hash()const override{return 0;}
private:const bool det_,throw_;std::vector<std::string>*events_;const std::string name_;const bool fail_det_,fail_throw_;
};
void facts_and_subqueries(Fixture &f){
    c::PushPredicateThroughJoin rule;
    auto on=f.on(),l=f.l(),r=f.r(),both=f.both();
    auto text=std::make_shared<c::AttributeReference>("cast_text",d::LogicalType::VARCHAR);
    auto cast=f.compiler.bind_cast(std::make_shared<c::Cast>(text,d::LogicalType::INTEGER));
    auto throwable=f.compare(cast,std::make_shared<c::Literal>(d::Value::INTEGER(0)));
    check(throwable->deterministic()&&throwable->throwable(),"real VARCHAR->INTEGER cast separates deterministic and throwable facts");
    auto text_left=std::make_shared<c::LocalRelation>(Attrs{f.a,f.lv,text});
    auto original=filter(all({throwable,both,l,r}),join(text_left,f.right,std::make_shared<c::Inner>(),on,f.hint));
    auto expected=filter(throwable,join(filter(l,text_left),filter(r,f.right),std::make_shared<c::Inner>(),all({both,on}),f.hint));
    check((*rule.apply_locally(original))->fast_equals(*expected),"deterministic throwable stays above join while safe terms move");
    auto unstable=std::make_shared<Facts>(f.a,false,false);
    auto mixed=filter(all({unstable,throwable,both}),join(text_left,f.right,std::make_shared<c::Inner>(),on));
    auto mixed_result=rule.apply_locally(mixed);
    auto residual=dynamic_cast<const c::Filter *>(mixed_result->get());
    check(residual&&residual->condition()->fast_equals(*all({unstable,throwable})),"common safe terms are separated before stayUp, preserving stayUp order");
    auto exists=std::make_shared<c::Exists>(f.right,c::Expression::Children{f.a});
    check(exists->deterministic()&&!exists->throwable(),"correlated Exists metadata qualifies as a single-side predicate");
    auto side=rule.apply_locally(filter(exists,join(f.left,f.right,std::make_shared<c::Inner>(),on)));
    check(side&&(*side)->fast_equals(*join(filter(exists,f.left),f.right,std::make_shared<c::Inner>(),on)),"single-side Exists may push into side Filter without canEvaluateWithinJoin");
    auto or_subquery=std::make_shared<c::Or>(exists,both);
    auto common=rule.apply_locally(filter(all({or_subquery,on}),join(f.left,f.right,std::make_shared<c::Inner>())));
    check(common&&(*common)->fast_equals(*filter(or_subquery,join(f.left,f.right,std::make_shared<c::Inner>(),on))),"cross-side predicate containing Exists stays Filter; ordinary comparison enters ON");
    std::vector<std::string> events;
    auto probe=std::make_shared<Facts>(f.a,true,false,&events,"single");
    auto single=join(f.left,f.right,std::make_shared<c::LeftSingle>(),probe);
    check(*rule.apply_locally(single)==single&&!events.empty()&&events.front()=="single.det","LeftSingle ON still evaluates split metadata before returning original");
    auto fail=std::make_shared<Facts>(f.a,true,false,nullptr,"failure",true);
    rejects([&]{rule.apply_locally(join(f.left,f.right,std::make_shared<c::LeftSingle>(),fail));},"determinism failed");
    auto full=join(f.left,f.right,std::make_shared<c::FullOuter>(),fail);
    check(!rule.apply_locally(full)&&!rule.apply_locally(filter(fail,full)),"unsupported join types do not inspect condition facts");
    events.clear();auto first=std::make_shared<Facts>(f.a,true,false,&events,"first"),second=std::make_shared<Facts>(f.b,true,false,&events,"second",true);
    rejects([&]{rule.apply_locally(join(f.left,f.right,std::make_shared<c::Inner>(),all({first,second})));},"second determinism failed");
    check(events==std::vector<std::string>({"first.det","first.throw","second.det"}),"finish first metadata partition before any side-reference inspection");
    events.clear();auto nondet=std::make_shared<Facts>(f.a,false,false,&events,"nondet",false,true);
    check(rule.apply_locally(filter(nondet,join(f.left,f.right,std::make_shared<c::Inner>(),on))).has_value(),"non-determinism short circuits throwable reads");
    check(events==std::vector<std::string>({"nondet.det","nondet.det"}),"source early guards do not call throwable on rejected non-deterministic condition");
}
class Input final:public e::LeafExecNode{
public:
    explicit Input(Attrs output):output_(std::move(output)){}
    Attributes output()const override{return output_;}c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return std::make_shared<Input>(output_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output_==static_cast<const Input&>(other).output_;}
    size_t parameter_hash()const override{return output_.size();}
    BatchRDDPtr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:const Attrs output_;
};
class Inputs final:public e::SparkStrategy{
public:
    std::vector<std::pair<Plan,e::SparkPlan::Ptr>> bindings;
    Candidates apply(const Plan &logical)const override{for(const auto &binding:bindings)if(binding.first==logical)return {binding.second};return {};}
};
class Planner final:public e::SparkPlanner{
public:std::vector<StrategyPtr> configured;std::vector<StrategyPtr> strategies()const override{return configured;}
};
class Handler final:public c::HintErrorHandler{
public:
    void hint_not_recognized(const std::string &,const std::vector<Expr> &)override{throw std::logic_error("unexpected hint");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)override{throw std::logic_error("unexpected hint relation");}
    void join_not_found_for_join_hint(const c::HintInfo &)override{throw std::logic_error("missing hinted join");}
    void join_hint_not_supported(const c::HintInfo &,const std::string &)override{throw std::logic_error("unsupported join hint");}
    void hint_overridden(const c::HintInfo &)override{throw std::logic_error("overridden hint");}
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const cspark::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}
std::vector<std::string> execute_task(Fixture &f,const Plan &logical,const Plan &left,const Plan &right,const Rows &lrows,const Rows &rrows){
    auto pl=std::make_shared<Input>(left->output()),pr=std::make_shared<Input>(right->output());
    auto inputs=std::make_shared<Inputs>();inputs->bindings={{left,pl},{right,pr}};
    e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    auto defaults=[](const Expr &key){check(key->data_type()==d::LogicalType::INTEGER,"native fixture integer key");return std::make_shared<const c::Literal>(d::Value::INTEGER(0));};
    auto hash=[](const Expr &key){return key->data_type()==d::LogicalType::INTEGER;};
    auto ordered=[](const c::Expression::Children &keys){return std::all_of(keys.begin(),keys.end(),[](const Expr &key){return key->data_type()==d::LogicalType::INTEGER;});};
    auto planner=std::make_shared<Planner>();planner->configured={std::make_shared<e::JoinSelection>(config,defaults,hash,ordered,std::make_shared<Handler>()),inputs,std::make_shared<e::BasicOperators>()};
    auto physical=planner->plan(logical).next();
    auto prepared=e::exchange::EnsureRequirements().apply(physical);
    uint64_t next=1000;int left_builds=0,right_builds=0;
    cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
    cspark::NativeTaskInputBinding l{pl,[&](d::Connection &,const auto &allocate){++left_builds;return native_values(left->output(),lrows,allocate);}};
    cspark::NativeTaskInputBinding r{pr,[&](d::Connection &,const auto &allocate){++right_builds;return native_values(right->output(),rrows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{l,r},options);native->ResolveOperatorTypes();
    check(left_builds==1&&right_builds==1,"one closed Task tree builds each source once, without intermediate materialization");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> bag;
    for(size_t row=0;row<result->RowCount();++row){std::string value;for(size_t column=0;column<result->ColumnCount();++column){if(column)value+='|';auto v=result->Collection().GetValue(column,row);value+=v.IsNull()?"NULL":v.ToString();}bag.push_back(std::move(value));}
    std::sort(bag.begin(),bag.end());return bag;
}
void native_equivalence(Fixture &f){
    const d::Value null(d::LogicalType::INTEGER);
    Rows left{{1,10},{1,-5},{2,30},{3,40},{null,50},{4,null}},right{{1,15},{2,-1},{2,25},{5,50},{null,10}};
    c::PushPredicateThroughJoin rule;
    int checks=0;
    for(const auto &type:f.types()){
        Rows rrows=right;if(dynamic_cast<const c::LeftSingle *>(type.get()))rrows={{1,15},{2,25},{5,50},{null,10}};
        auto on=f.on();
        auto base=join(f.left,f.right,type,on,f.hint);
        c::Expression::Children where{f.l()};
        if(!c::LeftExistence::unapply(type))where.push_back(f.r());
        if(dynamic_cast<const c::ExistenceJoin *>(type.get()))where.push_back(std::make_shared<c::Not>(f.mark));
        for(const auto &condition:std::vector<Expr>{all(where),c::Literal::false_literal(),std::make_shared<c::Literal>(d::Value(d::LogicalType::BOOLEAN))}){
            auto original=filter(condition,base);auto optimized=rule.apply(original);
            check(execute_task(f,original,f.left,f.right,left,rrows)==execute_task(f,optimized,f.left,f.right,left,rrows),"WHERE pushdown changed native result bag for join type");++checks;
        }
        for(const auto &condition:std::vector<Expr>{all({on,f.l(),f.r()}),all({on,c::Literal::false_literal()}),all({on,std::make_shared<c::Literal>(d::Value(d::LogicalType::BOOLEAN))})}){
            auto original=join(f.left,f.right,type,condition,f.hint);auto optimized=rule.apply(original);
            check(execute_task(f,original,f.left,f.right,left,rrows)==execute_task(f,optimized,f.left,f.right,left,rrows),"ON pushdown changed native result bag for join type");++checks;
        }
        // Empty inputs exercise unmatched-row and existence behavior.
        for(bool empty_left:{false,true}){
            Rows lrows=empty_left?Rows{}:left;Rows right_rows=empty_left?rrows:Rows{};
            auto original=join(f.left,f.right,type,all({on,f.l(),f.r()}),f.hint);
            check(execute_task(f,original,f.left,f.right,lrows,right_rows)==execute_task(f,rule.apply(original),f.left,f.right,lrows,right_rows),"empty-side native pushdown behavior differs");++checks;
        }
    }
    check(checks==72,"native matrix scenario count changed");
    auto text=std::make_shared<c::AttributeReference>("raw",d::LogicalType::VARCHAR);
    auto lrel=std::make_shared<c::LocalRelation>(Attrs{f.a,text});
    auto cast=f.compiler.bind_cast(std::make_shared<c::Cast>(text,d::LogicalType::INTEGER));
    auto predicate=f.compare(cast,std::make_shared<c::Literal>(d::Value::INTEGER(0)));
    auto original=filter(predicate,join(lrel,f.right,std::make_shared<c::Inner>(),f.on(),f.hint));
    auto optimized=rule.apply(original);
    check(dynamic_cast<const c::Filter *>(optimized.get()),"throwable real cast remains above native Join");
    Rows valid{{1,d::Value("10")},{2,d::Value("-2")}};
    check(execute_task(f,original,lrel,f.right,valid,right)==execute_task(f,optimized,lrel,f.right,valid,right),"deterministic throwable predicate changed valid-data native output");
    Rows invalid{{1,d::Value("bad")}};
    rejects([&]{execute_task(f,original,lrel,f.right,invalid,right);},"Could not convert");
    rejects([&]{execute_task(f,optimized,lrel,f.right,invalid,right);},"Could not convert");
}
class StatsSource final:public c::LeafNode{
public:
    StatsSource(Attributes output,c::Statistics stats):output_(std::move(output)),stats_(std::move(stats)){}
    Attributes output()const override{return output_;}c::Statistics stats(const c::StatisticsOptions &)const override{return stats_;}
    std::string node_name()const override{return "PushdownBatchStats";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children)const override{return std::make_shared<StatsSource>(output_,stats_);}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &other)const override{return this==&other;}size_t parameter_hash()const override{return 0;}
private:const Attributes output_;const c::Statistics stats_;
};
class JoinBatches final:public c::RuleExecutor<c::LogicalPlan>{
public:
    explicit JoinBatches(c::CostBasedJoinReorderOptions options):options_(std::move(options)){}
protected:
    std::string name()const override{return "JoinPreparationBatchFixture";}
    std::vector<Batch> batches()const override{
        return {{"Operator Optimizations",fixed_point(100),{std::make_shared<c::CombineFilters>(),std::make_shared<c::ReorderJoin>(),std::make_shared<c::PushPredicateThroughJoin>()}},
            {"Join Reorder",fixed_point(1),{std::make_shared<c::CostBasedJoinReorder>(options_)}}};
    }
private:const c::CostBasedJoinReorderOptions options_;
};
void batch_handoff(Fixture &f){
    auto z=std::make_shared<c::AttributeReference>("third",d::LogicalType::INTEGER);
    auto column=[](int count){c::ColumnStat s;s.distinct_count=count;s.null_count=0;s.min=d::Value::INTEGER(1);s.max=d::Value::INTEGER(count);s.avg_len=s.max_len=4;return s;};
    auto t1=std::make_shared<StatsSource>(Attrs{f.a,f.lv},c::Statistics(16000,c::BigInt(1000),c::AttributeMap<c::ColumnStat>({{f.a,column(2)},{f.lv,column(10)}}))),
        t2=std::make_shared<StatsSource>(Attrs{f.b},c::Statistics(240,c::BigInt(20),c::AttributeMap<c::ColumnStat>({{f.b,column(5)}}))),
        t3=std::make_shared<StatsSource>(Attrs{z},c::Statistics(1200,c::BigInt(100),c::AttributeMap<c::ColumnStat>({{z,column(100)}})));
    auto c12=f.on(),c13=f.compare(f.lv,z,true),local=f.compare(f.lv,std::make_shared<c::Literal>(d::Value::INTEGER(5)));
    auto original=filter(all({c12,c13,local}),join(join(t1,t2,std::make_shared<c::Inner>()),t3,std::make_shared<c::Inner>()));
    c::CostBasedJoinReorderOptions options;options.join_reorder_enabled=true;options.star_schema.statistics.cbo_enabled=true;
    c::QueryPlanningTracker tracker;
    auto result=JoinBatches(options).execute_and_track(original,tracker);
    auto filtered=filter(local,t1);
    auto reordered=join(join(filtered,t3,std::make_shared<c::Inner>(),c13),t2,std::make_shared<c::Inner>(),c12);
    const auto output=original->output();auto expected=std::make_shared<c::Project>(c::Project::ProjectList(output.begin(),output.end()),reordered);
    check(result->fast_equals(*expected),"real RuleExecutor batches pass side Filters from ReorderJoin/PushPredicateThroughJoin into CBO search");
    const auto *projection=dynamic_cast<const c::Project *>(result.get());const auto *root=dynamic_cast<const c::Join *>(projection->child().get());
    const auto *lower=dynamic_cast<const c::Join *>(root->left().get());
    // Pinned FilterEstimation uses (max-literal)/(max-min), not a discrete
    // count of integer values: ceil(1000 * (10-5)/(10-1)) = 556.
    check(lower->left()->stats(options.star_schema.statistics).row_count==556,"FilterEstimation supplies source-estimated reduced item rows to CBO");
    const auto summaries=tracker.rules();
    check(summaries.at("org.apache.spark.sql.catalyst.optimizer.PushPredicateThroughJoin").num_effective_invocations>0&&
        summaries.at("org.apache.spark.sql.catalyst.optimizer.CostBasedJoinReorder").num_effective_invocations>0,"tracker confirms both rule consumers actually changed the batch plan");
}

}
int main(){try{Fixture f;direction_matrix(f);facts_and_subqueries(f);native_equivalence(f);batch_handoff(f);std::cout<<"PushPredicateThroughJoin source matrix, metadata/failure gates and complete native Task equivalence passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
