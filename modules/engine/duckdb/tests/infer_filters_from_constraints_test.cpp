#include "gtest_runner.hpp"
#include <duckdb/planner/binder.hpp>
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_join.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/optimizer/combine_filters.hpp"
#include "lemo/catalyst/optimizer/infer_filters_from_constraints.hpp"
#include "lemo/catalyst/optimizer/simplify_binary_comparison.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/optimizer/prune_filters.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/optimizer/cost_based_join_reorder.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include "native_join_region_fixture.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected predicate-pushdown failure");}
Expr all(const c::Expression::Children &conditions){check(!conditions.empty(),"fixture nonempty conjunction");auto result=conditions.front();for(size_t i=1;i<conditions.size();++i)result=planning_node<c::And>(result,conditions[i]);return result;}
auto filter(Expr condition,Plan child){return planning_node<c::Filter>(std::move(condition),std::move(child));}
auto join(Plan left,Plan right,c::JoinType::Ptr type,std::optional<Expr> condition={},c::JoinHint hint=c::JoinHint::NONE){return planning_node<c::Join>(std::move(left),std::move(right),std::move(type),std::move(condition),std::move(hint));}
struct Fixture{
    d::DuckDB database{nullptr};lemo::NativePlanningConnection owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*owner.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference> a=planning_node<c::AttributeReference>("left_key",d::LogicalType::INTEGER),
        lv=planning_node<c::AttributeReference>("left_value",d::LogicalType::INTEGER),
        b=planning_node<c::AttributeReference>("right_key",d::LogicalType::INTEGER),
        rv=planning_node<c::AttributeReference>("right_value",d::LogicalType::INTEGER),
        mark=planning_node<c::AttributeReference>("matched",d::LogicalType::BOOLEAN,false);
    e::PlanningBorrow<const c::LocalRelation> left=planning_node<c::LocalRelation>(Attrs{a,lv}),right=planning_node<c::LocalRelation>(Attrs{b,rv});
    c::JoinHint hint{{},c::HintInfo{c::SHUFFLE_HASH}};
    Expr compare(Expr x,Expr y,bool equality=false){e::PlanningBorrow<const c::BinaryComparison> expression=equality?e::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualTo>(x,y)):e::PlanningBorrow<const c::BinaryComparison>(planning_node<c::GreaterThan>(x,y));return compiler.bind_comparison(expression);}
    Expr on(){return compare(a,b,true);}Expr l(){return compare(lv,planning_node<c::Literal>(d::Value::INTEGER(0)));}
    Expr r(){return compare(rv,planning_node<c::Literal>(d::Value::INTEGER(0)));}Expr both(){return compare(lv,rv);}
    std::vector<c::JoinType::Ptr> types(){return {planning_node<c::Inner>(),planning_node<c::Cross>(),planning_node<c::LeftOuter>(),planning_node<c::RightOuter>(),planning_node<c::LeftSemi>(),planning_node<c::LeftAnti>(),planning_node<c::ExistenceJoin>(mark),planning_node<c::LeftSingle>(),planning_node<c::FullOuter>()};}
};

c::ExpressionSet conditions(const Plan &plan){auto p=planning_cast<const c::Filter>(plan);check(bool(p),"expected inferred Filter");return c::ExpressionSet(c::PredicateHelper::split_conjunctive_predicates(p->condition()));}
c::InferFiltersFromConstraintsOptions configured(Fixture &f){c::InferFiltersFromConstraintsOptions options;auto access=c::CurrentAccess::get();using Capture=c::QualifiedNative<lemo::NativePlanningConnection>;options.constraints.null_safe_equality=decltype(options.constraints.null_safe_equality)::make(access,c::qualify_native(f.owner),[](e::PlanningOwnerAccess &,const Capture &capture,const Expr &a,const Expr &b)->e::PlanningBorrow<const c::EqualNullSafe>{lemo::CatalystExpressionCompiler compiler(*capture.get().get(),c::AttributeSeq({}));return planning_cast<const c::EqualNullSafe>(compiler.bind_equality(planning_node<c::EqualNullSafe>(a,b)));});return options;}
Expr number(int value){return planning_node<c::Literal>(d::Value::INTEGER(value));}
void filter_inference(Fixture &f){
    auto rule=planning_node<c::InferFiltersFromConstraints>(configured(f));
    auto literal=f.compare(f.a,number(1),true),equal=f.compare(f.a,f.lv,true);auto original=filter(all({literal,equal}),f.left);
    auto result=rule->apply(original);auto expected=c::ExpressionSet({planning_node<c::IsNotNull>(f.a),planning_node<c::IsNotNull>(f.lv),literal,equal,f.compare(f.lv,number(1),true)});
    check(conditions(result)==expected,"source Filter inference adds non-null keys and substituted constant equality");
    check(rule->apply(result)->fast_equals(*result),"Filter inference is idempotent");
    auto existing=filter(all({planning_node<c::IsNotNull>(f.a),literal}),f.left);auto above=filter(literal,existing);
    check(rule->apply(above)==above,"child constraints and explicit condition are subtracted");
    c::AliasProjectionOptions projection;projection.candidate_limit=23;projection.empty_to_null_ordering_compatible=true;
    auto with_options=planning_node<c::Filter>(equal,f.left,projection);auto copied=planning_cast<const c::Filter>(rule->apply(with_options));
    check(copied->projection_options().candidate_limit==23&&!copied->projection_options().empty_to_null_ordering_compatible,"Filter rewrite preserves native budget and clears stale proof");
    auto disabled=configured(f);disabled.constraints.constraint_propagation_enabled=false;
    check(planning_node<c::InferFiltersFromConstraints>(disabled)->apply(original)==original,"disabled rule returns original tree before traversal or constraints");
}
void join_directions(Fixture &f){
    auto options=configured(f);options.projection.candidate_limit=29;options.projection.empty_to_null_ordering_compatible=true;auto rule=planning_node<c::InferFiltersFromConstraints>(options);
    for(const auto &type:f.types()){
        auto original=join(f.left,f.right,type,f.on(),f.hint);auto result=planning_cast<const c::Join>(rule->apply(original));
        bool l=dynamic_cast<const c::InnerLike *>((&*type))||dynamic_cast<const c::LeftSemi *>((&*type))||dynamic_cast<const c::RightOuter *>((&*type));
        bool r=dynamic_cast<const c::InnerLike *>((&*type))||dynamic_cast<const c::LeftSemi *>((&*type))||dynamic_cast<const c::LeftOuter *>((&*type))||dynamic_cast<const c::LeftAnti *>((&*type));
        if(l){check(conditions(result->left())==c::ExpressionSet({planning_node<c::IsNotNull>(f.a)}),"join type left inference direction");auto p=planning_cast<const c::Filter>(result->left());check(p->child()==f.left&&p->projection_options().candidate_limit==29&&!p->projection_options().empty_to_null_ordering_compatible,"new inferred Filter consumes query native projection settings");}else check(result->left()==f.left,"preserved left side is unchanged");
        if(r)check(conditions(result->right())==c::ExpressionSet({planning_node<c::IsNotNull>(f.b)}),"join type right inference direction");else check(result->right()==f.right,"preserved right side is unchanged");
        check(result->condition()==original->condition()&&result->hint()==f.hint&&*result->join_type()==*type,"condition/type/hint retained");
        check(rule->apply(result)->fast_equals(*result),"join inference does not duplicate already inferred filters");
    }
    auto gt=f.compare(f.a,number(5));auto left=filter(all({planning_node<c::IsNotNull>(f.a),gt}),f.left);
    auto original=join(left,f.right,planning_node<c::LeftOuter>(),f.on(),f.hint);auto result=planning_cast<const c::Join>(rule->apply(original));
    check(result->left()==left&&conditions(result->right())==c::ExpressionSet({planning_node<c::IsNotNull>(f.b),f.compare(f.b,number(5))}),"left-outer source constraint propagates only into null-supplying side");
    auto non_equi=planning_cast<const c::Join>(rule->apply(join(f.left,f.right,planning_node<c::Inner>(),f.both())));
    check(conditions(non_equi->left())==c::ExpressionSet({planning_node<c::IsNotNull>(f.lv)})&&conditions(non_equi->right())==c::ExpressionSet({planning_node<c::IsNotNull>(f.rv)}),"native non-equality condition infers nullable operands without equality substitution");
    auto no_condition=join(f.left,f.right,planning_node<c::Inner>());check(rule->apply(no_condition)->fast_equals(*no_condition),"absent condition and nullable leaves create no filters");
    auto full=join(f.left,f.right,planning_node<c::FullOuter>(),f.on());check(rule->apply(full)==full,"full outer join does not infer side filters");
}
class Unstable final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<Unstable>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr input){return {capture_origin(),prepare_children(access,{input})};}
public:
    Unstable(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic()const override{return false;}d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "InferUnstableFixture";}std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return planning_node<Unstable>(children.at(0));}bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
void guards_and_alias(Fixture &f){
    auto rule=planning_node<c::InferFiltersFromConstraints>(configured(f));
    auto unstable=planning_node<Unstable>(f.l());auto original=join(f.left,f.right,planning_node<c::Inner>(),all({f.on(),unstable,c::Literal::true_literal()}));
    auto result=planning_cast<const c::Join>(rule->apply(original));
    check(conditions(result->left())==c::ExpressionSet({planning_node<c::IsNotNull>(f.a)})&&conditions(result->right())==c::ExpressionSet({planning_node<c::IsNotNull>(f.b)}),"non-deterministic and empty-reference predicates do not enter side filters");
    auto alias=planning_node<c::Alias>(number(2),"two");auto right=planning_node<c::Project>(c::Project::ProjectList{alias},f.right);
    auto aliased=join(f.left,right,planning_node<c::Inner>(),f.compare(f.a,alias->to_attribute(),true));
    auto rewritten=planning_cast<const c::Join>(rule->apply(aliased));
    auto equality=f.compiler.bind_equality(planning_node<c::EqualNullSafe>(f.a,number(2)));
    check(conditions(rewritten->left())==c::ExpressionSet({planning_node<c::IsNotNull>(f.a),equality})&&rewritten->right()==right,"aliased native literal propagates through join equality without changing right Project");
    // A fresh aliased Project with no service must fail, not silently skip inference.
    auto another=planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(number(3),"three")},f.right);
    auto missing=join(f.left,another,planning_node<c::Inner>(),f.compare(f.a,another->output()[0],true));
    rejects([&]{planning_node<c::InferFiltersFromConstraints>()->apply(missing);},"alias constraints require native NULL-safe equality binding");
    auto off=configured(f);off.constraints.constraint_propagation_enabled=false;check(planning_node<c::InferFiltersFromConstraints>(off)->apply(missing)==missing,"disabled rule does not read unavailable native constraint service");
}
void native_type_and_once_guards(Fixture &f){
    auto rule=planning_node<c::InferFiltersFromConstraints>(configured(f));
    auto small=planning_node<c::AttributeReference>("small",d::LogicalType::SMALLINT),wide=planning_node<c::AttributeReference>("wide",d::LogicalType::BIGINT);
    auto left=planning_node<c::LocalRelation>(Attrs{small}),right=planning_node<c::LocalRelation>(Attrs{wide});
    auto cast=f.compiler.bind_cast(planning_node<c::Cast>(small,d::LogicalType::BIGINT));
    auto eq=[&](Expr a,Expr b){return f.compiler.bind_equality(planning_node<c::EqualTo>(a,b));};
    auto five=planning_node<c::Literal>(d::Value::BIGINT(5));
    for(bool reverse:{false,true}){
        auto on=reverse?eq(wide,cast):eq(cast,wide);
        auto selected=filter(eq(wide,five),right);
        auto result=planning_cast<const c::Join>(rule->apply(join(left,selected,planning_node<c::Inner>(),on)));
        check(conditions(result->left())==c::ExpressionSet({planning_node<c::IsNotNull>(small),eq(cast,five)}),"native cast-of-attribute substitution propagates high-type constant into cast expression in either equality orientation");
        auto low=filter(eq(small,planning_node<c::Literal>(d::Value::SMALLINT(5))),left);
        auto conservative=planning_cast<const c::Join>(rule->apply(join(low,right,planning_node<c::Inner>(),on)));
        check(conditions(conservative->right())==c::ExpressionSet({planning_node<c::IsNotNull>(wide)}),"source asymmetric cast inference does not invent inverse-cast constant propagation");
    }
    auto structure=planning_node<c::AttributeReference>("record",d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}}));
    auto field=planning_node<c::GetStructField>(structure,0);auto leaf=planning_node<c::LocalRelation>(Attrs{structure});auto condition=eq(field,number(1));
    check(conditions(rule->apply(filter(condition,leaf)))==c::ExpressionSet({condition,planning_node<c::IsNotNull>(field)}),"nested field inference retains extract-level non-null proof rather than root struct");
    auto alias=planning_node<c::Alias>(f.a,"xa");auto project=planning_node<c::Project>(c::Project::ProjectList{f.a,alias},f.left);
    auto nse=f.compiler.bind_equality(planning_node<c::EqualNullSafe>(alias->to_attribute(),f.a));auto eql=eq(alias->to_attribute(),f.a);
    auto original=filter(all({nse,eql}),project);auto once=rule->apply(original);
    check(conditions(once)==c::ExpressionSet({planning_node<c::IsNotNull>(f.a),planning_node<c::IsNotNull>(alias->to_attribute()),nse,eql}),"SPARK-43095 source candidates exclude reflexive null-safe substitution");
    check(rule->apply(once)->fast_equals(*once),"alias inference remains stable on second application");
}
class InferBatch final:public c::RuleExecutor<c::LogicalPlan> {
    using Stored=c::FieldCodec<c::InferFiltersFromConstraintsOptions>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<InferBatch>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::InferFiltersFromConstraintsOptions options){return {{c::FieldCodec<c::InferFiltersFromConstraintsOptions>::store(access,std::move(options))}};}
public:
    InferBatch(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "InferAndPushDownFiltersSourceBatch";}
    std::vector<Batch>batches()const override{auto access=c::CurrentAccess::get();auto options=c::FieldRead<Stored>::read(access,fields_.get<0>());c::PruneFiltersOptions prune;prune.constraints=options.constraints;return {{"InferAndPushDownFilters",fixed_point(100),{planning_node<c::PushPredicateThroughJoin>(),planning_node<c::PushPredicateThroughNonJoin>(),planning_node<c::InferFiltersFromConstraints>(options),planning_node<c::CombineFilters>(),planning_node<c::SimplifyBinaryComparison>(),planning_node<c::BooleanSimplification>(),planning_node<c::PruneFilters>(prune)}}};}
private:c::PlanningFields<Stored> fields_;
};
void batch_cascade(Fixture &f){
    auto third_attr=planning_node<c::AttributeReference>("third",d::LogicalType::INTEGER);auto third=planning_node<c::LocalRelation>(Attrs{third_attr});
    auto original=join(join(filter(f.compare(f.a,number(5)),f.left),f.right,planning_node<c::Inner>(),f.on()),third,planning_node<c::Inner>(),f.compare(f.b,third_attr,true));
    auto result=planning_node<InferBatch>(configured(f))->execute(original);check(planning_node<InferBatch>(configured(f))->execute(result)->fast_equals(*result),"source seven-rule fixed-point batch converges over multiple joins");
    std::vector<c::ExpressionSet> filters;result->foreach([&](const Plan &p){if(dynamic_cast<const c::LocalRelation *>((&*p)))return;if(const auto *j=dynamic_cast<const c::Join *>((&*p))){if(dynamic_cast<const c::Filter *>((&*j->right())))filters.push_back(conditions(j->right()));}});
    check(filters.size()==2&&filters[0].contains(f.compare(third_attr,number(5)))&&filters[1].contains(f.compare(f.b,number(5))),"constraints propagate across cascading joins in source rule order");
}
class Input final:public e::LeafExecNode {
    using Stored=c::FieldCodec<Attrs>::Stored;
    struct GCArgs{GCBase base;std::tuple<Stored> fields;};friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attrs output){return {{capture_origin(),prepare_children(access,{})},{c::FieldCodec<Attrs>::store(access,std::move(output))}};}
public:
    Input(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{LeafExecNode::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return planning_node<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:c::PlanningFields<Stored> fields_;
};
class Inputs final:public e::SparkStrategy {
public:using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
private:
    using Stored=c::FieldCodec<Bindings>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Inputs>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Bindings values){return {{c::FieldCodec<Bindings>::store(access,std::move(values))}};}
public:
    Inputs(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const Plan &logical)const override{auto access=c::CurrentAccess::get();for(const auto &binding:c::FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};return {};}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner {
    using Stored=c::FieldCodec<std::vector<StrategyPtr>>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,std::vector<StrategyPtr> values){return {{c::FieldCodec<std::vector<StrategyPtr>>::store(access,std::move(values))}};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    std::vector<StrategyPtr> strategies()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Stored> fields_;
};
class Handler final:public c::HintErrorHandler {
    struct GCArgs{};friend struct c::NodeFactory<Handler>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Handler(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:HintErrorHandler(access){}
    void hint_not_recognized(const std::string &,const std::vector<Expr> &)const override{throw std::logic_error("unexpected hint");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)const override{throw std::logic_error("unexpected hint relation");}
    void join_not_found_for_join_hint(const c::HintInfo &)const override{throw std::logic_error("missing hinted join");}
    void join_hint_not_supported(const c::HintInfo &,const std::string &)const override{throw std::logic_error("unsupported join hint");}
    void hint_overridden(const c::HintInfo &)const override{throw std::logic_error("overridden hint");}
};
class Backend final:public e::SparkPlannerBackend {
    struct GCArgs{std::tuple<cppgc::Member<const c::HintErrorHandler>> fields;};friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access){return {{access.member(planning_node<Handler>())}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest)const override{throw std::logic_error("no aggregate in pushdown fixture");}
    Expr normalize_key(const Expr &)const override{throw std::logic_error("no key normalization in pushdown fixture");}
    e::PlanningBorrow<const c::Literal> default_literal(const Expr &key)const override{check(key->data_type()==d::LogicalType::INTEGER,"native fixture integer key");return planning_node<c::Literal>(d::Value::INTEGER(0));}
    bool hash_key_supported(const Expr &key)const override{return key->data_type()==d::LogicalType::INTEGER;}
    bool orderable_keys(const c::Expression::Children &keys)const override{return std::all_of(keys.begin(),keys.end(),[](const Expr &key){return key->data_type()==d::LogicalType::INTEGER;});}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{return c::CurrentAccess::get().local(fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<cppgc::Member<const c::HintErrorHandler>> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}
std::vector<std::string> execute_task(Fixture &f,const Plan &logical,const Plan &left,const Plan &right,const Rows &lrows,const Rows &rrows){
    auto pl=planning_node<Input>(left->output()),pr=planning_node<Input>(right->output());
    auto inputs=planning_node<Inputs>(Inputs::Bindings{{left,pl},{right,pr}});
    e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{planning_node<e::JoinSelection>(config,planning_node<Backend>()),inputs,planning_node<e::BasicOperators>()});
    auto physical=planner->plan(logical).next();
    auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(physical);
    int left_builds=0,right_builds=0;
    auto binder = d::Binder::CreateBinder(*f.connection.context);
    lemo::NativeTaskRegionOptions options;
    options.binder = binder.get();
    options.allocate_index = [&] { return binder->GenerateTableIndex(); };
    lemo::NativeTaskInputBinding l{pl,[&](d::Connection &,const auto &allocate){++left_builds;return native_values(left->output(),lrows,allocate);}};
    lemo::NativeTaskInputBinding r{pr,[&](d::Connection &,const auto &allocate){++right_builds;return native_values(right->output(),rrows,allocate);}};
    auto native=lemo::test::native_rdd::compile_join_fixture(f.connection,prepared,l,r,options);native->ResolveOperatorTypes();
    check(left_builds==1&&right_builds==1,"one closed Task tree builds each source once, without intermediate materialization");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> bag;
    for(size_t row=0;row<result->RowCount();++row){std::string value;for(size_t column=0;column<result->ColumnCount();++column){if(column)value+='|';auto v=result->Collection().GetValue(column,row);value+=v.IsNull()?"NULL":v.ToString();}bag.push_back(std::move(value));}
    std::sort(bag.begin(),bag.end());return bag;
}

std::vector<std::string> sql_join_rows(Fixture &f,const c::JoinType::Ptr &type,const std::string &condition,const Rows &left,const Rows &right){
    const auto source=[](const Rows &rows){
        if(rows.empty())return std::string("SELECT NULL::INTEGER AS k,NULL::INTEGER AS v WHERE false");
        std::string sql="SELECT * FROM (VALUES ";
        for(size_t i=0;i<rows.size();++i){if(i)sql+=',';sql+='('+rows[i][0].ToSQLString()+','+rows[i][1].ToSQLString()+')';}
        return sql+") t(k,v)";
    };
    const auto lhs=source(left),rhs=source(right);
    std::string sql;
    if(dynamic_cast<const c::ExistenceJoin *>(&*type))
        sql="SELECT l.k,l.v,EXISTS(SELECT 1 FROM ("+rhs+") r WHERE "+condition+") FROM ("+lhs+") l";
    else{
        const bool left_only=dynamic_cast<const c::LeftSemi *>(&*type)||dynamic_cast<const c::LeftAnti *>(&*type);
        const std::string kind=dynamic_cast<const c::InnerLike *>(&*type)?"INNER JOIN":
            dynamic_cast<const c::RightOuter *>(&*type)?"RIGHT JOIN":dynamic_cast<const c::FullOuter *>(&*type)?"FULL OUTER JOIN":
            dynamic_cast<const c::LeftSemi *>(&*type)?"SEMI JOIN":dynamic_cast<const c::LeftAnti *>(&*type)?"ANTI JOIN":"LEFT JOIN";
        // Cross has an explicit ON predicate here. LeftSingle's fixed RHS is
        // unique on k, so its scalar-match contract agrees with LEFT JOIN.
        sql="SELECT l.k,l.v"+std::string(left_only?"":",r.k,r.v")+" FROM ("+lhs+") l "+kind+" ("+rhs+") r ON "+condition;
    }
    auto result=f.connection.Query(sql);result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> rows;
    for(d::idx_t i=0;i<result->RowCount();++i){std::string row;
        for(d::idx_t j=0;j<result->ColumnCount();++j){if(j)row+='|';const auto value=result->Collection().GetValue(j,i);row+=value.IsNull()?"NULL":value.ToString();}
        rows.push_back(std::move(row));}
    std::sort(rows.begin(),rows.end());return rows;
}

void native_equivalence(Fixture &f){
    const d::Value null(d::LogicalType::INTEGER);Rows left{{1,10},{1,-5},{2,30},{3,40},{null,50},{4,null}},right{{1,15},{2,-1},{2,25},{5,50},{null,10}};
    auto rule=planning_node<c::InferFiltersFromConstraints>(configured(f));int scenarios=0;
    for(const auto &type:f.types()){
        Rows rrows=right;if(dynamic_cast<const c::LeftSingle *>((&*type)))rrows={{1,15},{2,25},{5,50},{null,10}};
        const std::vector<std::pair<Expr,std::string>> conditions{{f.on(),"l.k=r.k"},
            {all({f.on(),f.compare(f.a,number(1),true)}),"l.k=r.k AND l.k=1"},
            {all({f.on(),f.both()}),"l.k=r.k AND l.v>r.v"}};
        for(const auto &condition:conditions){
            auto original=join(f.left,f.right,type,condition.first,f.hint);auto optimized=rule->apply(original);
            const auto expected=sql_join_rows(f,type,condition.second,left,rrows);
            check(execute_task(f,original,f.left,f.right,left,rrows)==expected && execute_task(f,optimized,f.left,f.right,left,rrows)==expected,
                "original and inferred join Tasks match independent SQL complete bags");++scenarios;
        }
        for(bool empty_left:{false,true}){auto original=join(f.left,f.right,type,f.on(),f.hint);auto optimized=rule->apply(original);auto lrows=empty_left?Rows{}:left;auto rr=empty_left?rrows:Rows{};
            const auto expected=sql_join_rows(f,type,"l.k=r.k",lrows,rr);
            check(execute_task(f,original,f.left,f.right,lrows,rr)==expected && execute_task(f,optimized,f.left,f.right,lrows,rr)==expected,
                "original and inferred empty-side Tasks match independent SQL unmatched semantics");++scenarios;}
    }
    check(scenarios==45,"native inference scenario count");
}
} // namespace

TEST(CatalystInferFilters, FilterInference) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        filter_inference(f);
    });
}

TEST(CatalystInferFilters, JoinDirections) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        join_directions(f);
    });
}

TEST(CatalystInferFilters, GuardsAndAlias) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        guards_and_alias(f);
    });
}

TEST(CatalystInferFilters, NativeTypeAndOnceGuards) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_type_and_once_guards(f);
    });
}

TEST(CatalystInferFilters, BatchCascade) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        batch_cascade(f);
    });
}

TEST(CatalystInferFilters, NativeEquivalence) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_equivalence(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
