#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/prune_filters.hpp"
#include "lemo/catalyst/optimizer/combine_filters.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_non_join.hpp"
#include "lemo/catalyst/optimizer/push_predicate_through_join.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
auto attr(const char *name){return planning_node<c::AttributeReference>(name,d::LogicalType::INTEGER);}
auto filter(Expr condition,Plan child){return planning_node<c::Filter>(std::move(condition),std::move(child));}
Expr all(c::Expression::Children parts){auto result=parts.at(0);for(size_t i=1;i<parts.size();++i)result=planning_node<c::And>(result,parts[i]);return result;}
struct Fixture {
    d::DuckDB database{nullptr};lemo::NativePlanningConnection owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*owner.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference>a=attr("a"),b=attr("b"),c1=attr("c"),x=attr("x"),y=attr("y"),z=attr("z");
    Plan left=planning_node<c::LocalRelation>(Attrs{a,b,c1}),right=planning_node<c::LocalRelation>(Attrs{x,y,z});
    Expr gt(Expr value,int threshold=10){return compiler.bind_comparison(planning_node<c::GreaterThan>(value,planning_node<c::Literal>(d::Value::INTEGER(threshold))));}
    Expr eq(Expr a,Expr b){return compiler.bind_equality(planning_node<c::EqualTo>(a,b));}
};
class Volatile final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<Volatile>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr input){return {capture_origin(),prepare_children(access,{input})};}
public:
    Volatile(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic()const override{return false;}d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "PruneVolatileFixture";}std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return planning_node<Volatile>(children.at(0));}bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
class Optimize final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{};friend struct c::NodeFactory<Optimize>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:Optimize(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:RuleExecutor(access){}
protected:std::string name()const override{return "PruneFiltersSuiteOptimize";}
    std::vector<Batch>batches()const override{return {{"Subqueries",once,{planning_node<c::EliminateSubqueryAliases>()}},{"Filter Pushdown and Pruning",fixed_point(1),{planning_node<c::CombineFilters>(),planning_node<c::PruneFilters>(),planning_node<c::PushPredicateThroughNonJoin>(),planning_node<c::PushPredicateThroughJoin>()}}};}
};
void constants(Fixture &f) {
    auto rule=planning_node<c::PruneFilters>();
    check(rule->apply(filter(c::Literal::true_literal(),f.left))==f.left,"literal true removes Filter");
    for(const auto &value:{d::Value::BOOLEAN(false),d::Value(d::LogicalType::BOOLEAN),d::Value(d::LogicalType::INTEGER)}) {
        auto empty=planning_cast<const c::LocalRelation>(rule->apply(filter(planning_node<c::Literal>(value),f.left)));
        check(empty&&empty->max_rows()==0&&empty->output()==f.left->output()&&!empty->is_streaming(),"literal false or any typed NULL produces empty relation preserving output identity");
    }
    auto not_bool=filter(planning_node<c::Literal>(d::Value::INTEGER(0)),f.left);
    check(rule->apply(not_bool)==not_bool,"integer zero is not a false Boolean literal");
    auto expression=filter(f.eq(planning_node<c::Literal>(d::Value::INTEGER(1)),planning_node<c::Literal>(d::Value::INTEGER(1))),f.left);
    check(rule->apply(expression)==expression,"foldable nonliteral is left to ConstantFolding");
    for(bool prune:{false,true}) {
        c::PruneFiltersOptions options;options.can_prune_streaming_subplan=prune;auto configured=planning_node<c::PruneFilters>(options);
        auto stream=planning_node<c::LocalRelation>(f.left->output(),nullptr,true);
        check(configured->apply(filter(c::Literal::true_literal(),stream))==stream,"true always preserves original streaming child");
        for(const auto &value:{d::Value::BOOLEAN(false),d::Value(d::LogicalType::BOOLEAN)}) {
            auto original=filter(planning_node<c::Literal>(value),stream);auto result=configured->apply(original);
            if(!prune)check(result==original,"default streaming false/null guard keeps Filter and child");
            else {auto empty=planning_cast<const c::LocalRelation>(result);check(empty&&empty->is_streaming()&&empty->output()==stream->output()&&empty->max_rows()==0,"explicit compatibility setting preserves streaming flag in empty descriptor");}
        }
    }
}
void constraints_and_batch(Fixture &f) {
    auto rule=planning_node<c::PruneFilters>();
    auto is_null=planning_node<c::IsNull>(f.b);auto left=filter(is_null,f.left);
    auto outer=planning_node<c::Join>(left,f.right,planning_node<c::LeftOuter>());
    check(rule->apply(filter(is_null,outer))==outer,"left-preserved null constraint prunes outer filter");
    check(planning_node<Optimize>()->execute(filter(is_null,outer))->fast_equals(*outer),"source four-rule FixedPoint(1) consumes outer-join constraint");
    auto no_prune=filter(planning_node<c::IsNotNull>(f.b),outer);check(rule->apply(no_prune)==no_prune,"different predicate is not pruned");
    auto lost=planning_node<c::Join>(f.left,filter(planning_node<c::IsNull>(f.y),f.right),planning_node<c::LeftOuter>());
    auto right_filter=filter(planning_node<c::IsNull>(f.y),lost);check(rule->apply(right_filter)==right_filter,"null-extended right side does not export constraints");
    auto union_plan=planning_node<c::Union>(c::LogicalPlan::Children{filter(f.gt(f.a),f.left),filter(f.gt(f.x),f.right)});
    check(rule->apply(filter(f.gt(f.a),union_plan))==union_plan,"Union constraints map branches into first output positions");
    auto p1=planning_node<c::Or>(f.gt(f.a),f.gt(f.c1));auto p2=f.gt(f.y,100);auto condition=f.eq(f.a,f.x);
    auto join=planning_node<c::Join>(filter(p1,f.left),filter(p2,f.right),planning_node<c::Inner>(),condition);
    auto redundant=filter(all({p1,p2,f.eq(f.x,f.a)}),join);
    check(rule->apply(redundant)==join,"multiple constraints and reversed native equality prune in one pass");
    check(planning_node<Optimize>()->execute(redundant)->fast_equals(*join),"source pruning batch preserves already constrained join");
    auto extra=f.eq(f.a,f.y);c::AliasProjectionOptions projection;projection.candidate_limit=17;projection.empty_to_null_ordering_compatible=true;
    auto mixed=planning_node<c::Filter>(all({p1,extra,p2}),join,projection);auto partial=planning_cast<const c::Filter>(rule->apply(mixed));
    check(partial&&partial->child()==join&&partial->condition()->semantic_equals(*extra),"partial pruning retains only missing predicate");
    check(partial->projection_options().candidate_limit==17&&!partial->projection_options().empty_to_null_ordering_compatible,"new condition retains native budget and invalidates old proof");
    auto extra2=f.gt(f.c1,30);auto ordered=planning_cast<const c::Filter>(rule->apply(filter(all({p1,extra,p2,extra2}),join)));
    check(ordered&&ordered->condition()->fast_equals(*all({extra,extra2})),"multiple remaining predicates preserve original conjunction order");
    auto volatile_condition=planning_node<Volatile>(f.gt(f.a));auto unstable=filter(volatile_condition,f.left);auto repeated=filter(volatile_condition,unstable);
    check(rule->apply(repeated)==repeated,"nondeterministic predicate is never removed as an existing constraint");
    // A separate tree captures the disabled query configuration before any lazy constraint read.
    auto fresh_a=attr("fresh"),fresh_b=attr("fresh_b");auto fresh=planning_node<c::LocalRelation>(Attrs{fresh_a,fresh_b});
    auto known=filter(f.gt(fresh_a),fresh);auto above=filter(f.gt(fresh_a),known);c::PruneFiltersOptions off;off.constraints.constraint_propagation_enabled=false;
    check(planning_node<c::PruneFilters>(off)->apply(above)==above,"disabled constraint propagation preserves redundant predicates");
    check(planning_node<c::PruneFilters>(off)->apply(filter(c::Literal::true_literal(),fresh))==fresh,"literal true does not depend on constraint propagation");
    // Missing native service would throw if nondeterministic-only pruning read constraints.
    auto one=planning_node<c::Literal>(d::Value::INTEGER(1));auto alias=planning_node<c::Alias>(one,"one");
    auto with_alias=planning_node<c::Project>(c::Project::ProjectList{alias},f.left);
    auto unstable_alias=filter(planning_node<Volatile>(planning_node<c::IsNotNull>(alias->to_attribute())),with_alias);
    check(rule->apply(unstable_alias)==unstable_alias,"nondeterministic-only condition short-circuits missing native constraint service");
    auto equality=planning_cast<const c::EqualNullSafe>(f.compiler.bind_equality(planning_node<c::EqualNullSafe>(alias->to_attribute(),one)));
    auto alias_filter=filter(equality,with_alias);
    auto discarded=planning_cast<const c::LocalRelation>(rule->apply(filter(c::Literal::false_literal(),alias_filter)));
    check(discarded&&discarded->max_rows()==0&&discarded->output().size()==1&&discarded->output()[0]->fast_equals(*alias->to_attribute()),"source downward traversal discards false subtree before reading its unavailable constraint service");
    bool rejected=false;
    try { rule->apply(alias_filter); } catch(const std::invalid_argument &error) { rejected=std::string(error.what()).find("alias constraints require native NULL-safe equality binding")!=std::string::npos; }
    check(rejected,"native constraint binding errors propagate rather than silently skipping pruning");
    c::PruneFiltersOptions native_options;auto access=c::CurrentAccess::get();using Capture=c::QualifiedNative<lemo::NativePlanningConnection>;
    native_options.constraints.null_safe_equality=decltype(native_options.constraints.null_safe_equality)::make(access,c::qualify_native(f.owner),[](e::PlanningOwnerAccess &,const Capture &capture,const Expr &left,const Expr &right)->e::PlanningBorrow<const c::EqualNullSafe>{lemo::CatalystExpressionCompiler compiler(*capture.get().get(),c::AttributeSeq({}));return planning_cast<const c::EqualNullSafe>(compiler.bind_equality(planning_node<c::EqualNullSafe>(left,right)));});
    check(planning_node<c::PruneFilters>(native_options)->apply(alias_filter)==with_alias,"native service recovers failed lazy constraint computation and prunes alias constraint");
    auto projected=planning_node<c::Project>(c::Project::ProjectList{f.a},filter(f.gt(f.a),f.left));
    check(rule->apply(filter(f.gt(f.a),projected))==projected,"Project constraint propagation is consumed by pruning");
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
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

Rows execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==logical->output().size(),"native filter output arity");
    for(size_t column=0;column<result->GetTypes().size();++column)
        check(result->GetTypes()[column].EqualsIncludingCollation(logical->output()[column]->data_type()),"native filter output type");
    Rows values;
    for(size_t i=0;i<result->RowCount();++i){std::vector<d::Value> row;for(size_t column=0;column<result->GetTypes().size();++column)row.push_back(result->Collection().GetValue(column,i));values.push_back(std::move(row));}
    return values;
}

bool same_rows(const Rows &actual,const Rows &expected) {
    if(actual.size()!=expected.size())return false;
    std::vector<bool> matched(expected.size(),false);
    for(const auto &row:actual) {
        bool found=false;
        for(size_t i=0;i<expected.size();++i) {
            if(matched[i]||row.size()!=expected[i].size())continue;
            bool equal=true;
            for(size_t column=0;column<row.size();++column)
                if(!row[column].type().EqualsIncludingCollation(expected[i][column].type())||!d::Value::NotDistinctFrom(row[column],expected[i][column])){equal=false;break;}
            if(equal){matched[i]=true;found=true;break;}
        }
        if(!found)return false;
    }
    return true;
}
void native_execution(Fixture &f) {
    const Rows rows{{1,2,3},{11,4,5},{d::Value(d::LogicalType::INTEGER),4,6},{11,4,5},{25,4,6}};
    auto inner=filter(f.gt(f.a),f.left);auto redundant=filter(all({f.gt(f.a),f.gt(f.a,15)}),inner);
    auto optimized=planning_node<c::PruneFilters>()->apply(redundant);
    const Rows partial_expected{{25,4,6}};
    check(same_rows(execute_branch(f,redundant,f.left,rows),partial_expected)&&same_rows(execute_branch(f,optimized,f.left,rows),partial_expected),
        "native partial pruning matches all fixed columns and rejects NULL/nonqualifying rows");
    auto full=filter(f.gt(f.a),inner);auto full_optimized=planning_node<c::PruneFilters>()->apply(full);
    const Rows full_expected{{11,4,5},{11,4,5},{25,4,6}};
    check(same_rows(execute_branch(f,full,f.left,rows),full_expected)&&same_rows(execute_branch(f,full_optimized,f.left,rows),full_expected),
        "native full pruning matches fixed complete rows including duplicate multiplicity");
    for(bool keep:{false,true}) {
        auto literal=keep?c::Literal::true_literal():c::Literal::false_literal();
        auto original=filter(literal,f.left);auto result=planning_node<c::PruneFilters>()->apply(original);
        const bool empty=dynamic_cast<const c::LocalRelation *>((&*result))&&result!=f.left;
        const Rows expected=keep?rows:Rows{};
        check(same_rows(execute_branch(f,original,f.left,rows),expected)&&same_rows(execute_branch(f,result,empty?result:f.left,empty?Rows{}:rows),expected),
            "constant Filter pruning independently preserves every input column/NULL/duplicate or returns no rows");
    }
}
} // namespace

TEST(CatalystPruneFilters, Constants) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        constants(f);
    });
}

TEST(CatalystPruneFilters, ConstraintsAndBatch) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        constraints_and_batch(f);
    });
}

TEST(CatalystPruneFilters, NativeExecution) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_execution(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
