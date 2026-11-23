#include "cspark/catalyst/optimizer/push_predicate_through_join.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/optimizer/combine_filters.hpp"
#include "cspark/catalyst/optimizer/infer_filters_from_constraints.hpp"
#include "cspark/catalyst/optimizer/simplify_binary_comparison.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "cspark/catalyst/optimizer/prune_filters.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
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

c::ExpressionSet conditions(const Plan &plan){auto p=std::dynamic_pointer_cast<const c::Filter>(plan);check(bool(p),"expected inferred Filter");return c::ExpressionSet(c::PredicateHelper::split_conjunctive_predicates(p->condition()));}
c::InferFiltersFromConstraintsOptions configured(Fixture &f){c::InferFiltersFromConstraintsOptions options;options.constraints.null_safe_equality=[&](const Expr &a,const Expr &b){return std::dynamic_pointer_cast<const c::EqualNullSafe>(f.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(a,b)));};return options;}
Expr number(int value){return std::make_shared<c::Literal>(d::Value::INTEGER(value));}
void filter_inference(Fixture &f){
    c::InferFiltersFromConstraints rule(configured(f));
    auto literal=f.compare(f.a,number(1),true),equal=f.compare(f.a,f.lv,true);auto original=filter(all({literal,equal}),f.left);
    auto result=rule.apply(original);auto expected=c::ExpressionSet({std::make_shared<c::IsNotNull>(f.a),std::make_shared<c::IsNotNull>(f.lv),literal,equal,f.compare(f.lv,number(1),true)});
    check(conditions(result)==expected,"source Filter inference adds non-null keys and substituted constant equality");
    check(rule.apply(result)->fast_equals(*result),"Filter inference is idempotent");
    auto existing=filter(all({std::make_shared<c::IsNotNull>(f.a),literal}),f.left);auto above=filter(literal,existing);
    check(rule.apply(above)==above,"child constraints and explicit condition are subtracted");
    c::AliasProjectionOptions projection;projection.candidate_limit=23;projection.empty_to_null_ordering_compatible=true;
    auto with_options=std::make_shared<c::Filter>(equal,f.left,projection);auto copied=std::dynamic_pointer_cast<const c::Filter>(rule.apply(with_options));
    check(copied->projection_options().candidate_limit==23&&!copied->projection_options().empty_to_null_ordering_compatible,"Filter rewrite preserves native budget and clears stale proof");
    auto disabled=configured(f);disabled.constraints.constraint_propagation_enabled=false;
    check(c::InferFiltersFromConstraints(disabled).apply(original)==original,"disabled rule returns original tree before traversal or constraints");
}
void join_directions(Fixture &f){
    auto options=configured(f);options.projection.candidate_limit=29;options.projection.empty_to_null_ordering_compatible=true;c::InferFiltersFromConstraints rule(options);
    for(const auto &type:f.types()){
        auto original=join(f.left,f.right,type,f.on(),f.hint);auto result=std::dynamic_pointer_cast<const c::Join>(rule.apply(original));
        bool l=dynamic_cast<const c::InnerLike *>(type.get())||dynamic_cast<const c::LeftSemi *>(type.get())||dynamic_cast<const c::RightOuter *>(type.get());
        bool r=dynamic_cast<const c::InnerLike *>(type.get())||dynamic_cast<const c::LeftSemi *>(type.get())||dynamic_cast<const c::LeftOuter *>(type.get())||dynamic_cast<const c::LeftAnti *>(type.get());
        if(l){check(conditions(result->left())==c::ExpressionSet({std::make_shared<c::IsNotNull>(f.a)}),"join type left inference direction");auto p=std::dynamic_pointer_cast<const c::Filter>(result->left());check(p->child()==f.left&&p->projection_options().candidate_limit==29&&!p->projection_options().empty_to_null_ordering_compatible,"new inferred Filter consumes query native projection settings");}else check(result->left()==f.left,"preserved left side is unchanged");
        if(r)check(conditions(result->right())==c::ExpressionSet({std::make_shared<c::IsNotNull>(f.b)}),"join type right inference direction");else check(result->right()==f.right,"preserved right side is unchanged");
        check(result->condition()==original->condition()&&result->hint()==f.hint&&*result->join_type()==*type,"condition/type/hint retained");
        check(rule.apply(result)->fast_equals(*result),"join inference does not duplicate already inferred filters");
    }
    auto gt=f.compare(f.a,number(5));auto left=filter(all({std::make_shared<c::IsNotNull>(f.a),gt}),f.left);
    auto original=join(left,f.right,std::make_shared<c::LeftOuter>(),f.on(),f.hint);auto result=std::dynamic_pointer_cast<const c::Join>(rule.apply(original));
    check(result->left()==left&&conditions(result->right())==c::ExpressionSet({std::make_shared<c::IsNotNull>(f.b),f.compare(f.b,number(5))}),"left-outer source constraint propagates only into null-supplying side");
    auto non_equi=std::dynamic_pointer_cast<const c::Join>(rule.apply(join(f.left,f.right,std::make_shared<c::Inner>(),f.both())));
    check(conditions(non_equi->left())==c::ExpressionSet({std::make_shared<c::IsNotNull>(f.lv)})&&conditions(non_equi->right())==c::ExpressionSet({std::make_shared<c::IsNotNull>(f.rv)}),"native non-equality condition infers nullable operands without equality substitution");
    auto no_condition=join(f.left,f.right,std::make_shared<c::Inner>());check(rule.apply(no_condition)->fast_equals(*no_condition),"absent condition and nullable leaves create no filters");
    auto full=join(f.left,f.right,std::make_shared<c::FullOuter>(),f.on());check(rule.apply(full)==full,"full outer join does not infer side filters");
}
class Unstable final:public c::UnaryExpression{
public:explicit Unstable(Ptr child):UnaryExpression(std::move(child)){}bool deterministic()const override{return false;}d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "InferUnstableFixture";}std::string arg_string(size_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:Ptr copy_with_children(Children c)const override{return std::make_shared<Unstable>(c.at(0));}bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
void guards_and_alias(Fixture &f){
    c::InferFiltersFromConstraints rule(configured(f));
    auto unstable=std::make_shared<Unstable>(f.l());auto original=join(f.left,f.right,std::make_shared<c::Inner>(),all({f.on(),unstable,c::Literal::true_literal()}));
    auto result=std::dynamic_pointer_cast<const c::Join>(rule.apply(original));
    check(conditions(result->left())==c::ExpressionSet({std::make_shared<c::IsNotNull>(f.a)})&&conditions(result->right())==c::ExpressionSet({std::make_shared<c::IsNotNull>(f.b)}),"non-deterministic and empty-reference predicates do not enter side filters");
    auto alias=std::make_shared<c::Alias>(number(2),"two");auto right=std::make_shared<c::Project>(c::Project::ProjectList{alias},f.right);
    auto aliased=join(f.left,right,std::make_shared<c::Inner>(),f.compare(f.a,alias->to_attribute(),true));
    auto rewritten=std::dynamic_pointer_cast<const c::Join>(rule.apply(aliased));
    auto equality=f.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(f.a,number(2)));
    check(conditions(rewritten->left())==c::ExpressionSet({std::make_shared<c::IsNotNull>(f.a),equality})&&rewritten->right()==right,"aliased native literal propagates through join equality without changing right Project");
    // A fresh aliased Project with no service must fail, not silently skip inference.
    auto another=std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(number(3),"three")},f.right);
    auto missing=join(f.left,another,std::make_shared<c::Inner>(),f.compare(f.a,another->output()[0],true));
    rejects([&]{c::InferFiltersFromConstraints().apply(missing);},"alias constraints require native NULL-safe equality binding");
    auto off=configured(f);off.constraints.constraint_propagation_enabled=false;check(c::InferFiltersFromConstraints(off).apply(missing)==missing,"disabled rule does not read unavailable native constraint service");
}
void native_type_and_once_guards(Fixture &f){
    c::InferFiltersFromConstraints rule(configured(f));
    auto small=std::make_shared<c::AttributeReference>("small",d::LogicalType::SMALLINT),wide=std::make_shared<c::AttributeReference>("wide",d::LogicalType::BIGINT);
    auto left=std::make_shared<c::LocalRelation>(Attrs{small}),right=std::make_shared<c::LocalRelation>(Attrs{wide});
    auto cast=f.compiler.bind_cast(std::make_shared<c::Cast>(small,d::LogicalType::BIGINT));
    auto eq=[&](Expr a,Expr b){return f.compiler.bind_equality(std::make_shared<c::EqualTo>(a,b));};
    auto five=std::make_shared<c::Literal>(d::Value::BIGINT(5));
    for(bool reverse:{false,true}){
        auto on=reverse?eq(wide,cast):eq(cast,wide);
        auto selected=filter(eq(wide,five),right);
        auto result=std::dynamic_pointer_cast<const c::Join>(rule.apply(join(left,selected,std::make_shared<c::Inner>(),on)));
        check(conditions(result->left())==c::ExpressionSet({std::make_shared<c::IsNotNull>(small),eq(cast,five)}),"native cast-of-attribute substitution propagates high-type constant into cast expression in either equality orientation");
        auto low=filter(eq(small,std::make_shared<c::Literal>(d::Value::SMALLINT(5))),left);
        auto conservative=std::dynamic_pointer_cast<const c::Join>(rule.apply(join(low,right,std::make_shared<c::Inner>(),on)));
        check(conditions(conservative->right())==c::ExpressionSet({std::make_shared<c::IsNotNull>(wide)}),"source asymmetric cast inference does not invent inverse-cast constant propagation");
    }
    auto structure=std::make_shared<c::AttributeReference>("record",d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}}));
    auto field=std::make_shared<c::GetStructField>(structure,0);auto leaf=std::make_shared<c::LocalRelation>(Attrs{structure});auto condition=eq(field,number(1));
    check(conditions(rule.apply(filter(condition,leaf)))==c::ExpressionSet({condition,std::make_shared<c::IsNotNull>(field)}),"nested field inference retains extract-level non-null proof rather than root struct");
    auto alias=std::make_shared<c::Alias>(f.a,"xa");auto project=std::make_shared<c::Project>(c::Project::ProjectList{f.a,alias},f.left);
    auto nse=f.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(alias->to_attribute(),f.a));auto eql=eq(alias->to_attribute(),f.a);
    auto original=filter(all({nse,eql}),project);auto once=rule.apply(original);
    check(conditions(once)==c::ExpressionSet({std::make_shared<c::IsNotNull>(f.a),std::make_shared<c::IsNotNull>(alias->to_attribute()),nse,eql}),"SPARK-43095 source candidates exclude reflexive null-safe substitution");
    check(rule.apply(once)->fast_equals(*once),"alias inference remains stable on second application");
}
class InferBatch final:public c::RuleExecutor<c::LogicalPlan>{
public:explicit InferBatch(c::InferFiltersFromConstraintsOptions options):options_(std::move(options)){}
protected:std::string name()const override{return "InferAndPushDownFiltersSourceBatch";}
    std::vector<Batch>batches()const override{c::PruneFiltersOptions prune;prune.constraints=options_.constraints;return {{"InferAndPushDownFilters",fixed_point(100),{std::make_shared<c::PushPredicateThroughJoin>(),std::make_shared<c::PushPredicateThroughNonJoin>(),std::make_shared<c::InferFiltersFromConstraints>(options_),std::make_shared<c::CombineFilters>(),std::make_shared<c::SimplifyBinaryComparison>(),std::make_shared<c::BooleanSimplification>(),std::make_shared<c::PruneFilters>(prune)}}};}
private:const c::InferFiltersFromConstraintsOptions options_;
};
void batch_cascade(Fixture &f){
    auto third_attr=std::make_shared<c::AttributeReference>("third",d::LogicalType::INTEGER);auto third=std::make_shared<c::LocalRelation>(Attrs{third_attr});
    auto original=join(join(filter(f.compare(f.a,number(5)),f.left),f.right,std::make_shared<c::Inner>(),f.on()),third,std::make_shared<c::Inner>(),f.compare(f.b,third_attr,true));
    auto result=InferBatch(configured(f)).execute(original);check(InferBatch(configured(f)).execute(result)->fast_equals(*result),"source seven-rule fixed-point batch converges over multiple joins");
    std::vector<c::ExpressionSet> filters;result->foreach([&](const Plan &p){if(dynamic_cast<const c::LocalRelation *>(p.get()))return;if(const auto *j=dynamic_cast<const c::Join *>(p.get())){if(dynamic_cast<const c::Filter *>(j->right().get()))filters.push_back(conditions(j->right()));}});
    check(filters.size()==2&&filters[0].contains(f.compare(third_attr,number(5)))&&filters[1].contains(f.compare(f.b,number(5))),"constraints propagate across cascading joins in source rule order");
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
    const d::Value null(d::LogicalType::INTEGER);Rows left{{1,10},{1,-5},{2,30},{3,40},{null,50},{4,null}},right{{1,15},{2,-1},{2,25},{5,50},{null,10}};
    c::InferFiltersFromConstraints rule(configured(f));int scenarios=0;
    for(const auto &type:f.types()){
        Rows rrows=right;if(dynamic_cast<const c::LeftSingle *>(type.get()))rrows={{1,15},{2,25},{5,50},{null,10}};
        for(const auto &condition:std::vector<Expr>{f.on(),all({f.on(),f.compare(f.a,number(1),true)}),all({f.on(),f.both()})}){
            auto original=join(f.left,f.right,type,condition,f.hint);auto optimized=rule.apply(original);
            check(execute_task(f,original,f.left,f.right,left,rrows)==execute_task(f,optimized,f.left,f.right,left,rrows),"inference changed complete native join Task bag");++scenarios;
        }
        for(bool empty_left:{false,true}){auto original=join(f.left,f.right,type,f.on(),f.hint);auto optimized=rule.apply(original);auto lrows=empty_left?Rows{}:left;auto rr=empty_left?rrows:Rows{};
            check(execute_task(f,original,f.left,f.right,lrows,rr)==execute_task(f,optimized,f.left,f.right,lrows,rr),"inference changed empty-side/unmatched native semantics");++scenarios;}
    }
    check(scenarios==45,"native inference scenario count");
}
} // namespace
int main(){try{Fixture f;filter_inference(f);join_directions(f);guards_and_alias(f);native_type_and_once_guards(f);batch_cascade(f);native_equivalence(f);std::cout<<"InferFiltersFromConstraints source direction, constraint sets and native Tasks passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
