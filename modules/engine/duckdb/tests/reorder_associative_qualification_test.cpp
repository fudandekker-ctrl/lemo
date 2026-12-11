// Exact source-rule qualification witnesses, not a ReorderAssociativeOperator
// implementation. Spark 4.0.1 commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// expressions.scala:238-309 and complete ReorderAssociativeOperatorSuite.
// Every evaluated arithmetic tree uses the real DuckDB binder; no fake native
// provider, unchecked kernel or C++ row-value arithmetic is introduced.
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include "lemo/native_planning/catalyst_arithmetic.hpp"

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include <stdexcept>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected ReorderAssociativeOperator qualification rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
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

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}

using Kind = c::BinaryArithmeticKind;
using Arithmetic = e::PlanningBorrow<const c::BinaryArithmetic>;
Arithmetic binary(Fixture &f, Kind kind, Expr left, Expr right, c::EvalMode mode=c::EvalMode::Ansi) {
    e::PlanningBorrow<const c::BinaryArithmetic> requested;
    if(kind==Kind::Add) requested=planning_node<c::Add>(left,right,mode);
    else if(kind==Kind::Multiply) requested=planning_node<c::Multiply>(left,right,mode);
    else throw std::logic_error("witness only covers source Add and Multiply");
    return lemo::bind_native_binary_arithmetic(f.connection,requested);
}
void same_native_domain(const Arithmetic &original, const Arithmetic &candidate) {
    check(original->resolved() && candidate->resolved() && original->binding_matches_input() && candidate->binding_matches_input(),
        "both trees carry real executable native definitions");
    check(original->deterministic() && candidate->deterministic() && original->data_type().IsIntegral(),
        "the original hits the fixed source deterministic/integral guard");
    check(original->data_type().EqualsIncludingCollation(candidate->data_type()) &&
          original->type_annotations()==candidate->type_annotations(),
        "error/value witnesses preserve the same output type and annotations");
    check(!original->function()->can_reassociate() && !candidate->function()->can_reassociate(),
        "existing native provider correctly withholds blanket checked-integer associativity");
}
d::Value direct(Fixture &f, const Expr &expression, const Attrs &attributes, const std::vector<d::Value> &row) {
    lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq(attributes));
    auto native=compiler.compile(expression);
    d::vector<d::LogicalType> types;for(const auto &a:attributes)types.push_back(a->data_type());
    d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),types);input.SetChildCardinality(1);
    for(size_t i=0;i<row.size();++i)input.data[i].SetValue(0,row[i]);
    d::Value value(native->GetReturnType());
    f.connection.context->RunFunctionInTransaction([&]{
        d::ExpressionExecutor executor(*f.connection.context,*native);d::Vector output(native->GetReturnType());
        executor.ExecuteExpression(input,output);value=output.GetValue(0);
    });
    return value;
}
struct Outcome {
    bool overflow = false;
    std::vector<std::string> values;
};
Outcome task_outcome(Fixture &f, const Expr &expression, const Plan &leaf, const Rows &rows) {
    try { return {false, execute_branch(f,project(expression,leaf),leaf,rows)}; }
    catch (const std::exception &error) {
        if (std::string(error.what()).find("Overflow")==std::string::npos) throw;
        return {true,{}};
    }
}
Outcome sql_outcome(Fixture &f, const std::string &sql) {
    auto result=f.connection.Query(sql);
    if(result->HasError()) {
        check(result->GetError().find("Overflow")!=std::string::npos,"SQL oracle fails only in the expected overflow domain");
        return {true,{}};
    }
    std::vector<std::string> values;
    for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());
    return {false,std::move(values)};
}
void check_task_oracle(Fixture &f, const Expr &original, const Expr &candidate, const Plan &leaf,
        const d::Value &maximum, const char *operation, const std::string &original_sql,
        const std::string &candidate_sql) {
    auto before=task_outcome(f,original,leaf,Rows{{maximum}});
    auto after=task_outcome(f,candidate,leaf,Rows{{maximum}});
    auto expected_before=sql_outcome(f,original_sql), expected_after=sql_outcome(f,candidate_sql);
    check(before.overflow==expected_before.overflow && before.values==expected_before.values,
        "original complete Task agrees with independent SQL including local optimization");
    check(after.overflow==expected_after.overflow && after.values==expected_after.values,
        "candidate complete Task agrees with independent SQL including local optimization");
    std::cout<<operation<<" exact source direct=overflow-to-value; Task original="
             <<(before.overflow?"overflow":before.values.at(0))<<"; candidate="
             <<(after.overflow?"overflow":after.values.at(0))<<'\n';
}
void source_add_repartition_counterexample(Fixture &f) {
    auto x=attr("x",true,d::LogicalType::INTEGER);Plan leaf=planning_node<c::LocalRelation>(Attrs{x});
    // Exact source flatten leaves [x,1,-1], partitions literals [1,-1] and
    // others [x], then creates x + (1 + -1) using the root ANSI mode.
    auto original=binary(f,Kind::Add,binary(f,Kind::Add,x,number(1)),number(-1));
    auto literal_sum=binary(f,Kind::Add,number(1),number(-1));
    auto candidate=binary(f,Kind::Add,x,literal_sum);
    same_native_domain(original,candidate);
    check(planning_cast<const c::Add>(original->left()) &&
          planning_cast<const c::Literal>(original->right()) &&
          original->left()->children()[0]==x && planning_cast<const c::Literal>(original->left()->children()[1]),
        "no inserted cast/barrier prevents this exact source flatten match");
    const auto maximum=d::Value::MaximumValue(d::LogicalType::INTEGER);
    rejects([&]{direct(f,original,{x},{maximum});},"Overflow");
    check(d::Value::NotDistinctFrom(direct(f,candidate,{x},{maximum}),maximum),
        "source literal regrouping removes an original native executor overflow");
    check_task_oracle(f,original,candidate,leaf,maximum,"Add",
        "SELECT (x+CAST(1 AS INTEGER))+CAST(-1 AS INTEGER) FROM (VALUES (CAST(2147483647 AS INTEGER))) t(x)",
        "SELECT x+(CAST(1 AS INTEGER)+CAST(-1 AS INTEGER)) FROM (VALUES (CAST(2147483647 AS INTEGER))) t(x)");
    const Rows safe{{d::Value::INTEGER(-7)},{d::Value::INTEGER(0)},{d::Value::INTEGER(7)},{d::Value(d::LogicalType::INTEGER)}};
    check(execute_branch(f,project(original,leaf),leaf,safe)==execute_branch(f,project(candidate,leaf),leaf,safe),
        "the same source regrouping agrees on safe values and NULL");
    // Source suite FixedPoint(10) runs ConstantFolding before Reorder. Its next
    // iteration folds 1+-1 to 0, then source Add(x,0) returns x. It is not a
    // separately guessed algebraic rewrite.
    check(f.compiler.evaluate_constant(literal_sum)==d::Value::INTEGER(0),"real native evaluator folds source literal aggregate to zero");
    check(execute_branch(f,project(x,leaf),leaf,safe)==execute_branch(f,project(candidate,leaf),leaf,safe),
        "subsequent source zero identity has the same successful/NULL results");
    auto stale=planning_cast<const c::BinaryArithmetic>(original->with_new_children({x,literal_sum}));
    check(!stale->binding_matches_input(),"rebuilding cannot reuse the original literal-sensitive native definition");
    rejects([&]{lemo::restore_native_binary_arithmetic(f.connection,*stale);},"valid native definition provider");
}
void source_multiply_repartition_counterexample(Fixture &f) {
    auto x=attr("x",true,d::LogicalType::INTEGER);Plan leaf=planning_node<c::LocalRelation>(Attrs{x});
    // Exact source flatten [x,2,0] => literals [2,0] and others [x]. literalExpr
    // is initially Multiply(2,0), so source builds x*(2*0), not immediate zero.
    auto original=binary(f,Kind::Multiply,binary(f,Kind::Multiply,x,number(2)),number(0));
    auto literal_product=binary(f,Kind::Multiply,number(2),number(0));
    auto candidate=binary(f,Kind::Multiply,x,literal_product);
    same_native_domain(original,candidate);
    check(planning_cast<const c::Multiply>(original->left()) &&
          original->left()->children()[0]==x && planning_cast<const c::Literal>(original->right()),
        "exact source Multiply flatten has no native Cast barrier");
    const auto maximum=d::Value::MaximumValue(d::LogicalType::INTEGER);
    rejects([&]{direct(f,original,{x},{maximum});},"Overflow");
    check(direct(f,candidate,{x},{maximum})==d::Value::INTEGER(0),"source literal regrouping hides an original multiply overflow");
    check_task_oracle(f,original,candidate,leaf,maximum,"Multiply",
        "SELECT (x*CAST(2 AS INTEGER))*CAST(0 AS INTEGER) FROM (VALUES (CAST(2147483647 AS INTEGER))) t(x)",
        "SELECT x*(CAST(2 AS INTEGER)*CAST(0 AS INTEGER)) FROM (VALUES (CAST(2147483647 AS INTEGER))) t(x)");
    const Rows safe{{d::Value::INTEGER(-7)},{d::Value::INTEGER(0)},{d::Value::INTEGER(7)},{d::Value(d::LogicalType::INTEGER)}};
    check(execute_branch(f,project(original,leaf),leaf,safe)==execute_branch(f,project(candidate,leaf),leaf,safe),
        "multiply source regrouping agrees for safe values and preserves NULL");
    check(f.compiler.evaluate_constant(literal_product)==d::Value::INTEGER(0),"real native evaluator folds the source literal product to zero");
    auto after_folding=binary(f,Kind::Multiply,x,number(0));
    check(candidate->nullable() && after_folding->nullable(),"current native nullability keeps the source nonnullable-zero-elimination guard false");
    check(execute_branch(f,project(after_folding,leaf),leaf,Rows{{d::Value(d::LogicalType::INTEGER)}})==std::vector<std::string>{"NULL"},
        "source nullable x*0 must not become nonnullable literal zero");
}
void identity_and_grouping_controls(Fixture &f) {
    auto x=attr("x",true,d::LogicalType::INTEGER);Plan leaf=planning_node<c::LocalRelation>(Attrs{x});
    const Rows rows{{d::Value::INTEGER(-7)},{d::Value::INTEGER(0)},{d::Value::INTEGER(7)},{d::Value(d::LogicalType::INTEGER)}};
    for(const auto &identity:std::vector<Arithmetic>{binary(f,Kind::Add,x,number(0)),binary(f,Kind::Multiply,x,number(1))})
        check(execute_branch(f,project(identity,leaf),leaf,rows)==execute_branch(f,project(x,leaf),leaf,rows),
            "source +0/*1 identities have real native value and NULL controls");
    auto y=attr("y",true,d::LogicalType::INTEGER);auto both=planning_node<c::LocalRelation>(Attrs{x,y});
    auto gx=binary(f,Kind::Add,x,number(1)),gy=binary(f,Kind::Add,y,number(1));
    auto expression=binary(f,Kind::Add,gx,gy);
    auto aggregate=planning_node<c::Aggregate>(c::LogicalPlan::Expressions{gx,gy},
        c::Aggregate::AggregateList{planning_node<c::Alias>(expression,"sum_groups")},both);
    c::ExpressionSet group_set(aggregate->grouping_expressions());
    check(group_set.contains(gx) && group_set.contains(gy) && group_set.contains(gx->clone()) &&
          !group_set.contains(expression),"real native grouping expressions form source semantic flatten barriers");
    // The fixed algorithm stops at gx/gy, partitions no top-level Literal,
    // and leaves this expression alone. This is a metadata/source-match control,
    // not an execution claim for a nonexistent migrated Reorder rule.
    auto nonnull=attr("nonnull",false,d::LogicalType::INTEGER);
    auto product=binary(f,Kind::Multiply,nonnull,number(0));
    check(product->function()->result_nullable() && product->nullable(),
        "current actual provider remains conservatively nullable even for nonnullable children");
    rejects([&]{binary(f,Kind::Add,x,number(1),c::EvalMode::Legacy);},"Spark legacy binary arithmetic requires native engine support");
}
void literal_context_cast_barrier(Fixture &f) {
    auto x=attr("tiny",true,d::LogicalType::TINYINT);
    auto narrow=binary(f,Kind::Add,x,number(100));
    auto wide=binary(f,Kind::Add,narrow,number(10000));
    check(narrow->data_type()==d::LogicalType::TINYINT && planning_cast<const c::Cast>(narrow->right()),
        "native literal overload preparation inserts an explicit narrow literal Cast");
    check(wide->data_type()==d::LogicalType::INTEGER && planning_cast<const c::Cast>(wide->left()),
        "native widening wraps the nested Add in a source flatten barrier");
    // Therefore x_tiny + (100 + 10000) is NOT the direct fixed-rule candidate:
    // flattenAdd sees Cast(narrow,INTEGER), not Add, and cannot look through it.
    // Do not mislabel a general mixed-domain associativity example as a rule hit.
}
void throwing_zero_boundary(Fixture &f) {
    auto input=attr("text",true,d::LogicalType::VARCHAR);Plan leaf=planning_node<c::LocalRelation>(Attrs{input});
    auto conversion=f.compiler.bind_cast(planning_node<c::Cast>(input,d::LogicalType::INTEGER));
    auto original=binary(f,Kind::Multiply,conversion,number(0));
    check(original->deterministic() && conversion->throwable() && original->nullable(),
        "source deterministic guard does not mean child is nonthrowing; native nullable zero guard remains closed");
    // Source flatten returns [Cast(input),0]; nullable=true forbids removing
    // the Cast. The exact source candidate is still Multiply(Cast(input),0).
    const auto bad=d::Value("reorder_invalid_integer");
    rejects([&]{direct(f,original,{input},{bad});},"Could not convert string");
    auto oracle=f.connection.Query("SELECT CAST(v AS INTEGER)*0 FROM (VALUES ('reorder_invalid_integer')) t(v)");
    bool oracle_error=oracle->HasError();
    if(oracle_error)check(oracle->GetError().find("Could not convert string")!=std::string::npos,"independent SQL zero-product oracle fails only in the conversion domain");
    bool task_error=false;std::vector<std::string> task_values;
    try { task_values=execute_branch(f,project(original,leaf),leaf,Rows{{bad}}); }
    catch(const std::exception &error) {
        if(std::string(error.what()).find("Could not convert string")==std::string::npos)throw;
        task_error=true;
    }
    check(task_error==oracle_error,"complete native zero product agrees with independent SQL error boundary");
    if(!oracle_error)check(task_values==std::vector<std::string>{oracle->Collection().GetValue(0,0).ToString()},"successful Task zero product agrees with independent SQL");
    std::cout<<"throwing-child *0 direct=conversion-error; Task="<<(task_error?"conversion-error":"value")
             <<"; source nonnullable-elimination branch not reached\n";
}
} // namespace
int main() {
    try {
        lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{
            Fixture fixture;
            source_add_repartition_counterexample(fixture);
            source_multiply_repartition_counterexample(fixture);
            identity_and_grouping_controls(fixture);
            literal_context_cast_barrier(fixture);
            throwing_zero_boundary(fixture);
        });
        std::cout<<"Exact ReorderAssociativeOperator qualification witnesses passed; no production rule installed\n";
        return 0;
    } catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
