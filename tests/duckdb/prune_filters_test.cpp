#include "cspark/catalyst/optimizer/prune_filters.hpp"
#include "cspark/catalyst/optimizer/combine_filters.hpp"
#include "cspark/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "cspark/catalyst/optimizer/push_predicate_through_join.hpp"
#include "cspark/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
auto attr(const char *name){return std::make_shared<c::AttributeReference>(name,d::LogicalType::INTEGER);}
auto filter(Expr condition,Plan child){return std::make_shared<c::Filter>(std::move(condition),std::move(child));}
Expr all(c::Expression::Children parts){auto result=parts.at(0);for(size_t i=1;i<parts.size();++i)result=std::make_shared<c::And>(result,parts[i]);return result;}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    std::shared_ptr<c::AttributeReference>a=attr("a"),b=attr("b"),c1=attr("c"),x=attr("x"),y=attr("y"),z=attr("z");
    Plan left=std::make_shared<c::LocalRelation>(Attrs{a,b,c1}),right=std::make_shared<c::LocalRelation>(Attrs{x,y,z});
    Expr gt(Expr value,int threshold=10){return compiler.bind_comparison(std::make_shared<c::GreaterThan>(value,std::make_shared<c::Literal>(d::Value::INTEGER(threshold))));}
    Expr eq(Expr a,Expr b){return compiler.bind_equality(std::make_shared<c::EqualTo>(a,b));}
};
class Volatile final:public c::UnaryExpression {
public:explicit Volatile(Ptr child):UnaryExpression(std::move(child)){}bool deterministic()const override{return false;}d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "PruneVolatileFixture";}std::string arg_string(size_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:Ptr copy_with_children(Children children)const override{return std::make_shared<Volatile>(children.at(0));}bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
class Optimize final:public c::RuleExecutor<c::LogicalPlan> {
protected:std::string name()const override{return "PruneFiltersSuiteOptimize";}
    std::vector<Batch>batches()const override{return {{"Subqueries",once,{std::make_shared<c::EliminateSubqueryAliases>()}},{"Filter Pushdown and Pruning",fixed_point(1),{std::make_shared<c::CombineFilters>(),std::make_shared<c::PruneFilters>(),std::make_shared<c::PushPredicateThroughNonJoin>(),std::make_shared<c::PushPredicateThroughJoin>()}}};}
};
void constants(Fixture &f) {
    c::PruneFilters rule;
    check(rule.apply(filter(c::Literal::true_literal(),f.left))==f.left,"literal true removes Filter");
    for(const auto &value:{d::Value::BOOLEAN(false),d::Value(d::LogicalType::BOOLEAN),d::Value(d::LogicalType::INTEGER)}) {
        auto empty=std::dynamic_pointer_cast<const c::LocalRelation>(rule.apply(filter(std::make_shared<c::Literal>(value),f.left)));
        check(empty&&empty->max_rows()==0&&empty->output()==f.left->output()&&!empty->is_streaming(),"literal false or any typed NULL produces empty relation preserving output identity");
    }
    auto not_bool=filter(std::make_shared<c::Literal>(d::Value::INTEGER(0)),f.left);
    check(rule.apply(not_bool)==not_bool,"integer zero is not a false Boolean literal");
    auto expression=filter(f.eq(std::make_shared<c::Literal>(d::Value::INTEGER(1)),std::make_shared<c::Literal>(d::Value::INTEGER(1))),f.left);
    check(rule.apply(expression)==expression,"foldable nonliteral is left to ConstantFolding");
    for(bool prune:{false,true}) {
        c::PruneFiltersOptions options;options.can_prune_streaming_subplan=prune;c::PruneFilters configured(options);
        auto stream=std::make_shared<c::LocalRelation>(f.left->output(),nullptr,true);
        check(configured.apply(filter(c::Literal::true_literal(),stream))==stream,"true always preserves original streaming child");
        for(const auto &value:{d::Value::BOOLEAN(false),d::Value(d::LogicalType::BOOLEAN)}) {
            auto original=filter(std::make_shared<c::Literal>(value),stream);auto result=configured.apply(original);
            if(!prune)check(result==original,"default streaming false/null guard keeps Filter and child");
            else {auto empty=std::dynamic_pointer_cast<const c::LocalRelation>(result);check(empty&&empty->is_streaming()&&empty->output()==stream->output()&&empty->max_rows()==0,"explicit compatibility setting preserves streaming flag in empty descriptor");}
        }
    }
}
void constraints_and_batch(Fixture &f) {
    c::PruneFilters rule;
    auto is_null=std::make_shared<c::IsNull>(f.b);auto left=filter(is_null,f.left);
    auto outer=std::make_shared<c::Join>(left,f.right,std::make_shared<c::LeftOuter>());
    check(rule.apply(filter(is_null,outer))==outer,"left-preserved null constraint prunes outer filter");
    check(Optimize().execute(filter(is_null,outer))->fast_equals(*outer),"source four-rule FixedPoint(1) consumes outer-join constraint");
    auto no_prune=filter(std::make_shared<c::IsNotNull>(f.b),outer);check(rule.apply(no_prune)==no_prune,"different predicate is not pruned");
    auto lost=std::make_shared<c::Join>(f.left,filter(std::make_shared<c::IsNull>(f.y),f.right),std::make_shared<c::LeftOuter>());
    auto right_filter=filter(std::make_shared<c::IsNull>(f.y),lost);check(rule.apply(right_filter)==right_filter,"null-extended right side does not export constraints");
    auto union_plan=std::make_shared<c::Union>(c::LogicalPlan::Children{filter(f.gt(f.a),f.left),filter(f.gt(f.x),f.right)});
    check(rule.apply(filter(f.gt(f.a),union_plan))==union_plan,"Union constraints map branches into first output positions");
    auto p1=std::make_shared<c::Or>(f.gt(f.a),f.gt(f.c1));auto p2=f.gt(f.y,100);auto condition=f.eq(f.a,f.x);
    auto join=std::make_shared<c::Join>(filter(p1,f.left),filter(p2,f.right),std::make_shared<c::Inner>(),condition);
    auto redundant=filter(all({p1,p2,f.eq(f.x,f.a)}),join);
    check(rule.apply(redundant)==join,"multiple constraints and reversed native equality prune in one pass");
    check(Optimize().execute(redundant)->fast_equals(*join),"source pruning batch preserves already constrained join");
    auto extra=f.eq(f.a,f.y);c::AliasProjectionOptions projection;projection.candidate_limit=17;projection.empty_to_null_ordering_compatible=true;
    auto mixed=std::make_shared<c::Filter>(all({p1,extra,p2}),join,projection);auto partial=std::dynamic_pointer_cast<const c::Filter>(rule.apply(mixed));
    check(partial&&partial->child()==join&&partial->condition()->semantic_equals(*extra),"partial pruning retains only missing predicate");
    check(partial->projection_options().candidate_limit==17&&!partial->projection_options().empty_to_null_ordering_compatible,"new condition retains native budget and invalidates old proof");
    auto extra2=f.gt(f.c1,30);auto ordered=std::dynamic_pointer_cast<const c::Filter>(rule.apply(filter(all({p1,extra,p2,extra2}),join)));
    check(ordered&&ordered->condition()->fast_equals(*all({extra,extra2})),"multiple remaining predicates preserve original conjunction order");
    auto volatile_condition=std::make_shared<Volatile>(f.gt(f.a));auto unstable=filter(volatile_condition,f.left);auto repeated=filter(volatile_condition,unstable);
    check(rule.apply(repeated)==repeated,"nondeterministic predicate is never removed as an existing constraint");
    // A separate tree captures the disabled query configuration before any lazy constraint read.
    auto fresh_a=attr("fresh"),fresh_b=attr("fresh_b");auto fresh=std::make_shared<c::LocalRelation>(Attrs{fresh_a,fresh_b});
    auto known=filter(f.gt(fresh_a),fresh);auto above=filter(f.gt(fresh_a),known);c::PruneFiltersOptions off;off.constraints.constraint_propagation_enabled=false;
    check(c::PruneFilters(off).apply(above)==above,"disabled constraint propagation preserves redundant predicates");
    check(c::PruneFilters(off).apply(filter(c::Literal::true_literal(),fresh))==fresh,"literal true does not depend on constraint propagation");
    // Missing native service would throw if nondeterministic-only pruning read constraints.
    auto one=std::make_shared<c::Literal>(d::Value::INTEGER(1));auto alias=std::make_shared<c::Alias>(one,"one");
    auto with_alias=std::make_shared<c::Project>(c::Project::ProjectList{alias},f.left);
    auto unstable_alias=filter(std::make_shared<Volatile>(std::make_shared<c::IsNotNull>(alias->to_attribute())),with_alias);
    check(rule.apply(unstable_alias)==unstable_alias,"nondeterministic-only condition short-circuits missing native constraint service");
    auto equality=std::dynamic_pointer_cast<const c::EqualNullSafe>(f.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(alias->to_attribute(),one)));
    auto alias_filter=filter(equality,with_alias);
    auto discarded=std::dynamic_pointer_cast<const c::LocalRelation>(rule.apply(filter(c::Literal::false_literal(),alias_filter)));
    check(discarded&&discarded->max_rows()==0&&discarded->output().size()==1&&discarded->output()[0]->fast_equals(*alias->to_attribute()),"source downward traversal discards false subtree before reading its unavailable constraint service");
    bool rejected=false;
    try { rule.apply(alias_filter); } catch(const std::invalid_argument &error) { rejected=std::string(error.what()).find("alias constraints require native NULL-safe equality binding")!=std::string::npos; }
    check(rejected,"native constraint binding errors propagate rather than silently skipping pruning");
    c::PruneFiltersOptions native_options;native_options.constraints.null_safe_equality=[&](const Expr &left,const Expr &right){return std::dynamic_pointer_cast<const c::EqualNullSafe>(f.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(left,right)));};
    check(c::PruneFilters(native_options).apply(alias_filter)==with_alias,"native service recovers failed lazy constraint computation and prunes alias constraint");
    auto projected=std::make_shared<c::Project>(c::Project::ProjectList{f.a},filter(f.gt(f.a),f.left));
    check(rule.apply(filter(f.gt(f.a),projected))==projected,"Project constraint propagation is consumed by pruning");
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

void native_execution(Fixture &f) {
    const Rows rows{{1,2,3},{11,4,5},{d::Value(d::LogicalType::INTEGER),4,6},{11,4,5},{25,4,6}};
    auto inner=filter(f.gt(f.a),f.left);auto redundant=filter(all({f.gt(f.a),f.gt(f.a,15)}),inner);
    auto optimized=c::PruneFilters().apply(redundant);
    auto before=execute_branch(f,redundant,f.left,rows),after=execute_branch(f,optimized,f.left,rows);
    check(before==after&&after==std::vector<std::string>{"25"},"native whole-Task partial pruning preserves NULL/duplicate semantics");
    auto full=filter(f.gt(f.a),inner);auto full_optimized=c::PruneFilters().apply(full);
    check(execute_branch(f,full,f.left,rows)==execute_branch(f,full_optimized,f.left,rows),"native full pruning preserves duplicate qualifying rows");
    for(const auto &literal:{c::Literal::true_literal(),c::Literal::false_literal()}) {
        auto original=filter(literal,f.left);auto result=c::PruneFilters().apply(original);
        const bool empty=dynamic_cast<const c::LocalRelation *>(result.get())&&result!=f.left;
        auto expected=execute_branch(f,original,f.left,rows);auto actual=execute_branch(f,result,empty?result:f.left,empty?Rows{}:rows);
        check(actual==expected,"constant Filter pruning agrees with native before/after execution");
    }
}
} // namespace
int main(){try{Fixture f;constants(f);constraints_and_batch(f);native_execution(f);std::cout<<"PruneFilters source literals, constraints, streaming guard and native Tasks passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
