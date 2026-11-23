#include "cspark/catalyst/optimizer/combine_unions.hpp"
#include "cspark/catalyst/optimizer/prune_filters.hpp"
#include "cspark/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "cspark/catalyst/optimizer/push_projection_through_union.hpp"
#include "cspark/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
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
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool v,const char *message){if(!v)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected combine unions rejection");}
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER){return std::make_shared<c::AttributeReference>(name,std::move(type));}
auto project(c::Project::ProjectList fields,Plan child,c::AliasProjectionOptions options={}){return std::make_shared<c::Project>(std::move(fields),std::move(child),options);}
auto union_plan(c::LogicalPlan::Children children,bool by_name=false,bool missing=false){return std::make_shared<c::Union>(std::move(children),by_name,missing);}
class Unstable final:public c::UnaryExpression {
public:explicit Unstable(Ptr child):UnaryExpression(std::move(child)){}bool deterministic()const override{return false;}d::LogicalType data_type()const override{return child()->data_type();}
    std::string node_name()const override{return "UnionUnstableFixture";}std::string arg_string(size_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:Ptr copy_with_children(Children children)const override{return std::make_shared<Unstable>(children.at(0));}bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    std::shared_ptr<c::AttributeReference>a=attr("a"),b=attr("b"),c1=attr("c"),d1=attr("d"),e1=attr("e"),f1=attr("f");
    std::shared_ptr<c::LocalRelation>left=std::make_shared<c::LocalRelation>(Attrs{a,b}),right=std::make_shared<c::LocalRelation>(Attrs{c1,d1}),third=std::make_shared<c::LocalRelation>(Attrs{e1,f1});
    Expr coalesce(Expr value,int fallback=0){return std::make_shared<c::Coalesce>(c::Expression::Children{std::move(value),std::make_shared<c::Literal>(d::Value::INTEGER(fallback))});}
};
void basic_flattening(Fixture &f) {
    c::CombineUnions rule;
    auto left=union_plan({union_plan({f.left,f.right}),f.third});auto right=union_plan({f.left,union_plan({f.right,f.third})});
    auto l=std::dynamic_pointer_cast<const c::Union>(rule.apply(left)),r=std::dynamic_pointer_cast<const c::Union>(rule.apply(right));
    check(l->children()==c::LogicalPlan::Children{f.left,f.right,f.third}&&r->children()==l->children(),"left and right nested unions preserve source order");
    auto repeated=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({left,right})));
    check(repeated->children()==c::LogicalPlan::Children{f.left,f.right,f.third,f.left,f.right,f.third},"flattening preserves duplicates rather than deduplicating branches");
    auto named=union_plan({f.left,f.left},true,false),missing=union_plan({f.left,f.left},true,true),position=union_plan({f.left,f.right});
    auto mixed=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({named,missing,position})));
    check(mixed->children()==c::LogicalPlan::Children{named,missing,f.left,f.right},"different byName/allowMissingCol flags are barriers");
    auto named_flat=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({named,named},true,false)));
    check(named_flat->children().size()==4&&named_flat->by_name()&&!named_flat->allow_missing_col(),"same named-resolution flags can flatten");
    auto empty=union_plan({});check(rule.apply(empty)==empty,"empty descriptor is stable");
    auto singleton=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({union_plan({f.left})})));check(singleton->children()==c::LogicalPlan::Children{f.left},"single child union remains a Union descriptor");
}
void distinct_scopes(Fixture &f) {
    c::CombineUnions rule;auto inner=union_plan({f.left,f.right});auto distinct=std::make_shared<c::Distinct>(inner);
    auto all=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({distinct,f.third})));check(dynamic_cast<const c::Distinct *>(all->children()[0].get()),"UNION ALL keeps required inner distinct");
    auto top=std::dynamic_pointer_cast<const c::Distinct>(rule.apply(std::make_shared<c::Distinct>(union_plan({distinct,f.third}))));
    check(std::dynamic_pointer_cast<const c::Union>(top->child())->children()==c::LogicalPlan::Children{f.left,f.right,f.third},"outer distinct allows redundant inner distinct flattening");
    auto full=std::make_shared<c::Deduplicate>(inner->output(),inner);auto partial=std::make_shared<c::Deduplicate>(Attrs{inner->output()[0]},inner);
    auto root=union_plan({full,f.third});auto full_top=std::make_shared<c::Deduplicate>(root->output(),root);
    auto dedup=std::dynamic_pointer_cast<const c::Deduplicate>(rule.apply(full_top));check(std::dynamic_pointer_cast<const c::Union>(dedup->child())->children().size()==3&&dedup->keys()==full_top->keys(),"all-output Deduplicate flattens inner all-output dedup and retains keys");
    auto partial_top=std::make_shared<c::Deduplicate>(Attrs{root->output()[0]},root);auto protected_top=std::dynamic_pointer_cast<const c::Deduplicate>(rule.apply(partial_top));
    check(dynamic_cast<const c::Deduplicate *>(std::dynamic_pointer_cast<const c::Union>(protected_top->child())->children()[0].get()),"partial-key outer dedup does not enable inner duplicate removal");
    auto protected_inner=std::dynamic_pointer_cast<const c::Distinct>(rule.apply(std::make_shared<c::Distinct>(union_plan({partial,f.third}))));
    check(dynamic_cast<const c::Deduplicate *>(std::dynamic_pointer_cast<const c::Union>(protected_inner->child())->children()[0].get()),"partial-key inner dedup remains even below outer Distinct");
    auto differing=std::make_shared<c::Distinct>(union_plan({f.left,f.right},true,false));auto barrier=std::dynamic_pointer_cast<const c::Distinct>(rule.apply(std::make_shared<c::Distinct>(union_plan({differing,f.third}))));
    check(dynamic_cast<const c::Distinct *>(std::dynamic_pointer_cast<const c::Union>(barrier->child())->children()[0].get()),"distinct wrapper does not bypass resolution-flag mismatch");
}
void projection_and_guards(Fixture &f) {
    c::CombineUnions rule;auto inner=union_plan({f.left,f.right});auto alias=std::make_shared<c::Alias>(f.coalesce(f.a),"value",c::ExprId::new_expr_id(),std::vector<std::string>{"q"},c::MetadataBuilder().put("old",true).build());
    c::AliasProjectionOptions options;options.candidate_limit=13;options.empty_to_null_ordering_compatible=true;
    auto p=project({alias},inner,options);auto third=project({std::make_shared<c::Alias>(f.coalesce(f.e1),"value")},f.third);
    auto top=std::make_shared<c::Union>(c::LogicalPlan::Children{p,third},false,false,c::SetOperationOptions{false});
    auto result=std::dynamic_pointer_cast<const c::Union>(rule.apply(top));check(result->children().size()==3&&!result->options().lazy_output,"projection crosses nested Union and outer options survive arity change");
    auto first=std::dynamic_pointer_cast<const c::Project>(result->children()[0]),second=std::dynamic_pointer_cast<const c::Project>(result->children()[1]);
    check(first->project_list()[0]->expr_id()==alias->expr_id()&&second->project_list()[0]->expr_id()!=alias->expr_id()&&second->project_list()[0]->references()==c::AttributeSet(f.c1),"first alias identity survives while later branches receive fresh aliases and positional mapping");
    auto second_alias=std::dynamic_pointer_cast<const c::Alias>(second->project_list()[0]);
    check(second_alias->qualifier().empty()&&!second_alias->explicit_metadata()&&first->projection_options().candidate_limit==13&&!first->projection_options().empty_to_null_ordering_compatible,"shared projection helper resets later optional fields and stale native proof");
    auto lower_alias=std::make_shared<c::Alias>(f.coalesce(f.a),"lower");auto lower=project({lower_alias},inner);
    auto upper_alias=std::make_shared<c::Alias>(f.coalesce(lower_alias->to_attribute(),100),"upper");auto upper=project({upper_alias},lower);
    auto collapsed=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({upper,third})));
    for(size_t i=0;i<2;++i)check(!dynamic_cast<const c::Project *>(std::dynamic_pointer_cast<const c::Project>(collapsed->children()[i])->child().get()),"adjacent projections collapse before pushing through Union");
    auto volatile_p=project({std::make_shared<c::Alias>(std::make_shared<Unstable>(f.a),"v")},inner);
    auto blocked=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({volatile_p,third})));
    check(dynamic_cast<const c::Union *>(std::dynamic_pointer_cast<const c::Project>(blocked->children()[0])->child().get()),"non-deterministic Project is not duplicated");
    auto cast=f.compiler.bind_cast(std::make_shared<c::Cast>(f.a,d::LogicalType::BIGINT));auto expensive=std::make_shared<c::Alias>(cast,"big");
    auto expensive_lower=project({expensive},f.left);auto twice=project({expensive->to_attribute(),expensive->to_attribute()},expensive_lower);
    auto big_leaf=std::make_shared<c::LocalRelation>(Attrs{attr("big1",d::LogicalType::BIGINT),attr("big2",d::LogicalType::BIGINT)});
    c::CollapseProjectOptions force;force.always_inline=true;auto force_result=std::dynamic_pointer_cast<const c::Union>(c::CombineUnions(force).apply(union_plan({twice,big_leaf})));
    check(dynamic_cast<const c::Project *>(std::dynamic_pointer_cast<const c::Project>(force_result->children()[0])->child().get()),"source alwaysInline=false remains authoritative even when general CollapseProject option is true");
    auto query=std::make_shared<c::LocalRelation>(Attrs{attr("scalar")});auto correlated=std::make_shared<c::ScalarSubquery>(query,c::Expression::Children{f.a});
    auto correlated_upper=project({std::make_shared<c::Alias>(correlated,"sub")},project({f.a,f.b},f.left));
    auto corr=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({correlated_upper,third})));
    check(dynamic_cast<const c::Project *>(std::dynamic_pointer_cast<const c::Project>(corr->children()[0])->child().get()),"correlated upper projection prevents collapse");
    auto unused_correlated=project({f.a,std::make_shared<c::Alias>(correlated,"sub")},f.left);auto select_a=project({f.a},unused_correlated);
    auto corr_lower=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({select_a,third})));
    check(dynamic_cast<const c::Project *>(std::dynamic_pointer_cast<const c::Project>(corr_lower->children()[0])->child().get()),"even unused correlated lower projection blocks collapse");
    auto uncorrelated=std::make_shared<c::ScalarSubquery>(query);auto uncorrelated_lower=project({f.a,std::make_shared<c::Alias>(uncorrelated,"sub")},f.left);
    auto allowed=std::dynamic_pointer_cast<const c::Union>(rule.apply(union_plan({project({f.a},uncorrelated_lower),third})));
    check(!dynamic_cast<const c::Project *>(std::dynamic_pointer_cast<const c::Project>(allowed->children()[0])->child().get()),"guard is correlated subqueries, not all subqueries");
}
void projected_distinct_and_casts(Fixture &f) {
    c::CombineUnions rule;
    auto inner=union_plan({f.left,f.right});
    auto third=project({std::make_shared<c::Alias>(f.coalesce(f.e1),"value")},f.third);
    for(bool dedup:{false,true}) {
        Plan barrier=dedup?Plan(std::make_shared<c::Deduplicate>(inner->output(),inner)):Plan(std::make_shared<c::Distinct>(inner));
        auto projected=project({std::make_shared<c::Alias>(f.coalesce(f.a),"value")},barrier);
        auto outer=union_plan({projected,third});
        auto plain=std::dynamic_pointer_cast<const c::Union>(rule.apply(outer));
        check(plain->children()[0]==projected,"plain Union keeps projected duplicate removal scope");
        auto result=std::dynamic_pointer_cast<const c::Distinct>(rule.apply(std::make_shared<c::Distinct>(outer)));
        auto flattened=std::dynamic_pointer_cast<const c::Union>(result->child());
        check(flattened->children().size()==3,"outer Distinct permits projection through inner full duplicate removal");
        for(size_t i=0;i<2;++i) {
            auto p=std::dynamic_pointer_cast<const c::Project>(flattened->children()[i]);
            check(p&&p->child()==(i==0?f.left:f.right),"projected Distinct/Deduplicate becomes per-leaf projection");
            check(p->project_list()[0]->references()==c::AttributeSet(i==0?f.a:f.c1),"duplicate-scope projection remaps by position");
        }
    }
    auto partial=std::make_shared<c::Deduplicate>(Attrs{f.a},inner);
    auto protected_projection=project({std::make_shared<c::Alias>(f.coalesce(f.a),"value")},partial);
    auto protected_result=std::dynamic_pointer_cast<const c::Distinct>(rule.apply(std::make_shared<c::Distinct>(union_plan({protected_projection,third}))));
    check(std::dynamic_pointer_cast<const c::Union>(protected_result->child())->children()[0]==protected_projection,"projected partial-key dedup cannot be removed");
    // SPARK-37915 analyzed shape: native decimal casts inserted between nested Unions.
    std::vector<Plan> leaves;
    for(int scale:{1,2,3})leaves.push_back(std::make_shared<c::LocalRelation>(Attrs{attr("decimal",d::LogicalType::DECIMAL(18,scale))}));
    auto cast_to=[&](Plan child,int width,int scale){
        auto cast=f.compiler.bind_cast(std::make_shared<c::Cast>(child->output()[0],d::LogicalType::DECIMAL(width,scale)));
        return project({std::make_shared<c::Alias>(cast,"decimal")},child);
    };
    for(int mode:{0,1,2}) {
        Plan lower=union_plan({cast_to(leaves[0],19,2),cast_to(leaves[1],19,2)});
        if(mode==1)lower=std::make_shared<c::Distinct>(lower);
        if(mode==2)lower=std::make_shared<c::Deduplicate>(lower->output(),lower);
        Plan root=union_plan({cast_to(lower,20,3),cast_to(leaves[2],20,3)});
        if(mode==1)root=std::make_shared<c::Distinct>(root);
        if(mode==2)root=std::make_shared<c::Deduplicate>(root->output(),root);
        auto optimized=rule.apply(root);
        auto u=std::dynamic_pointer_cast<const c::Union>(mode==0?optimized:optimized->children()[0]);
        check(u&&u->children().size()==3,"decimal coercion projections do not prevent Union flattening");
        for(size_t i=0;i<3;++i) {
            auto p=std::dynamic_pointer_cast<const c::Project>(u->children()[i]);
            check(p&&p->child()==leaves[i]&&p->output()[0]->data_type()==d::LogicalType::DECIMAL(20,3),"decimal casts stay in leaf-native computation with final common type");
            auto alias=std::dynamic_pointer_cast<const c::Alias>(p->project_list()[0]);
            auto outer_cast=std::dynamic_pointer_cast<const c::Cast>(alias->child());
            check(outer_cast&&(i==2||dynamic_cast<const c::Cast *>(outer_cast->child().get())),"nested native cast chain is preserved when adjacent projections collapse");
        }
        check(rule.apply(optimized)->fast_equals(*optimized),"decimal Union combination is stable");
    }
}
class Batches final:public c::RuleExecutor<c::LogicalPlan>{
public:explicit Batches(bool enabled=true):enabled_(enabled){}
protected:std::string name()const override{return "UnionCombinationBatchFixture";}
    std::vector<Batch>batches()const override{return {{"Subqueries",once,{std::make_shared<c::EliminateSubqueryAliases>()}},{"Union Pushdown",fixed_point(5),enabled_?std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>>{std::make_shared<c::CombineUnions>(),std::make_shared<c::PushProjectionThroughUnion>(),std::make_shared<c::PushPredicateThroughNonJoin>(),std::make_shared<c::PruneFilters>()}:std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>>{}}};}
private:const bool enabled_;
};
void batch_and_edge_cases(Fixture &f) {
    auto inner=union_plan({f.left,f.right});auto alias=std::make_shared<c::Alias>(f.a,"chosen");auto p=project({alias},union_plan({inner,f.third}));
    auto optimized=std::dynamic_pointer_cast<const c::Union>(Batches().execute(p));
    check(optimized->children().size()==3&&optimized->duplicate_resolved()&&Batches().execute(optimized)->fast_equals(*optimized),"real batch combines nested unions and pushes projections to stable unique outputs");
    check(Batches(false).execute(p)==p,"excluding optional rules keeps original plan");
    auto aliased=std::make_shared<c::SubqueryAlias>("union_source",union_plan({inner,f.third}));
    auto pass=std::make_shared<c::Filter>(c::Literal::true_literal(),aliased);
    auto passed=std::dynamic_pointer_cast<const c::Union>(Batches().execute(pass));
    check(passed&&passed->children()==c::LogicalPlan::Children{f.left,f.right,f.third},"complete source SetOperationSuite batch removes aliases and true branch filters after flattening");
    auto reject=std::make_shared<c::Filter>(c::Literal::false_literal(),union_plan({inner,f.third}));
    auto rejected=std::dynamic_pointer_cast<const c::Union>(Batches().execute(reject));
    check(rejected&&rejected->children().size()==3,"false filter pushdown retains flattened Union descriptor");
    for(const auto &child:rejected->children())check(dynamic_cast<const c::LocalRelation *>(child.get())&&child->max_rows()==0,"source PruneFilters turns pushed false branch into empty relation");

    auto empty=union_plan({});auto constant=std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value::INTEGER(1)),"one");auto empty_distinct=project({constant},std::make_shared<c::Distinct>(empty));auto other=project({constant},f.third);
    check(c::CombineUnions().apply(std::make_shared<c::Distinct>(union_plan({empty_distinct,other})))!=nullptr,"Project Distinct empty Union retains guarded descriptor");
    auto empty_dedup=project({constant},std::make_shared<c::Deduplicate>(Attrs{},empty));
    rejects([&]{c::CombineUnions().apply(std::make_shared<c::Distinct>(union_plan({empty_dedup,other})));},"requires a child");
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
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const cspark::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=std::make_shared<Input>(leaf->output());auto inputs=std::make_shared<Inputs>();inputs->bindings={{leaf,input_plan}};
    auto planner=std::make_shared<Planner>();planner->configured={inputs,std::make_shared<e::BasicOperators>()};auto prepared=e::exchange::EnsureRequirements().apply(planner->plan(logical).next());
    uint64_t next=1000;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    cspark::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}
void native_projections(Fixture &f) {
    auto inner=union_plan({f.left,f.right});auto lower_alias=std::make_shared<c::Alias>(f.coalesce(f.a),"lower");
    auto upper=project({std::make_shared<c::Alias>(f.coalesce(lower_alias->to_attribute(),100),"result")},project({lower_alias},inner));
    auto third=project({std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value::INTEGER(99)),"result")},f.third);
    auto result=std::dynamic_pointer_cast<const c::Union>(c::CombineUnions().apply(union_plan({upper,third})));
    const Rows rows{{1,2},{d::Value(d::LogicalType::INTEGER),4},{1,2}};const std::vector<Plan> leaves{f.left,f.right,f.third};
    for(size_t branch=0;branch<3;++branch) {
        auto actual=execute_branch(f,result->children()[branch],leaves[branch],rows);std::vector<std::string> expected;
        for(const auto &row:rows){auto oracle=f.connection.Query("SELECT "+(branch==2?std::string("99"):"coalesce(coalesce("+row[0].ToSQLString()+",0),100)"));if(oracle->HasError())oracle->ThrowError();auto values=oracle->Fetch();expected.push_back(values->GetValue(0,0).ToString());}
        check(actual==expected,"combined projection branches differ from independent native SQL oracle with NULL/duplicates");
    }
    // Executed per-branch Tasks only; no native Union/Distinct backend is claimed.
}
} // namespace
int main(){try{Fixture f;basic_flattening(f);distinct_scopes(f);projection_and_guards(f);projected_distinct_and_casts(f);batch_and_edge_cases(f);native_projections(f);std::cout<<"CombineUnions source stack/flags/identity guards and native projection Tasks passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
