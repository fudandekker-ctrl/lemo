#include "gtest_runner.hpp"
#include <cmath>
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/local_scalar_binding.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include "lemo/native_planning/catalyst_arithmetic.hpp"

#include "lemo/catalyst/expressions/complex_type_extractors.hpp"

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected UpdateFields rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
class Input final:public e::LeafExecNode{
    using Stored = typename c::FieldCodec<Attrs>::Stored;
    struct GCArgs { GCBase base; c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attrs output) {
        auto base = prepare_base(access);
        auto stored = c::FieldCodec<Attrs>::store(access, output);
        return {std::move(base), c::PlanningFields<Stored>(std::make_tuple(std::move(stored)))};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return planning_node<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:const c::PlanningFields<Stored> fields_;
};
class Inputs final:public e::SparkStrategy{
public:
    using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
private:
    using Stored=typename c::FieldCodec<Bindings>::Stored;
    struct GCArgs { c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Inputs>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const Bindings &bindings){
        return {c::PlanningFields<Stored>(std::make_tuple(c::FieldCodec<Bindings>::store(access,bindings)))};
    }
public:
    Inputs(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
    Candidates apply(const Plan &logical)const override{
        auto access=e::CurrentAccess::get();
        for(const auto &binding:c::FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};
        return {};
    }
private:const c::PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner{
    using Strategies=std::vector<StrategyPtr>;
    using Stored=typename c::FieldCodec<Strategies>::Stored;
    struct GCArgs { c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const Strategies &strategies){
        return {c::PlanningFields<Stored>(std::make_tuple(c::FieldCodec<Strategies>::store(access,strategies)))};
    }
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
    std::vector<StrategyPtr> strategies()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
private:const c::PlanningFields<Stored> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

bool same_values(const std::vector<d::Value> &actual,const std::vector<d::Value> &expected) {
    if(actual.size()!=expected.size())return false;
    for(size_t i=0;i<expected.size();++i) {
        if(!actual[i].type().EqualsIncludingCollation(expected[i].type())||!d::Value::NotDistinctFrom(actual[i],expected[i]))return false;
        if(!actual[i].IsNull()&&(actual[i].type()==d::LogicalType::FLOAT||actual[i].type()==d::LogicalType::DOUBLE)) {
            const double a=actual[i].GetValue<double>(),b=expected[i].GetValue<double>();
            if(a==0&&b==0&&std::signbit(a)!=std::signbit(b))return false;
        }
    }
    return true;
}

std::vector<d::Value> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<d::Value> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i));return values;
}




auto bind_arithmetic(Fixture &f, const e::PlanningBorrow<const c::UnaryArithmeticExpression> &expression) {
    return lemo::bind_native_unary_arithmetic(f.connection, expression);
}
void matrix(Fixture &f) {
    for (const auto &type_name : {"TINYINT","SMALLINT","INTEGER","BIGINT","HUGEINT","UTINYINT","UBIGINT","UHUGEINT","FLOAT","DOUBLE","DECIMAL(18,3)","DECIMAL(38,6)"}) {
        const auto type_sql = std::string(type_name);
        const auto values = "(VALUES (CAST(1 AS " + type_sql + ")),(CAST(NULL AS " + type_sql + ")),(CAST(0 AS " + type_sql + ")),(CAST(1 AS " + type_sql + "))) t(v)";
        auto input = f.connection.Query("SELECT v FROM " + values); check(!input->HasError(), "native input fixture");
        const auto type = input->GetTypes()[0]; auto v = attr("v", true, type);
        Plan leaf = planning_node<c::LocalRelation>(Attrs{v}); Rows rows;
        for (size_t i=0;i<input->RowCount();++i) rows.push_back({input->Collection().GetValue(0,i)});
        std::vector<Expr> expressions{bind_arithmetic(f,planning_node<c::UnaryMinus>(v)),bind_arithmetic(f,planning_node<c::Abs>(v)),planning_node<c::UnaryPositive>(v)};
        const std::vector<std::string> sql{"-v","abs(v)","+v"};
        for (size_t n=0;n<expressions.size();++n) {
            auto oracle = f.connection.Query("SELECT " + sql[n] + " FROM " + values); oracle->Complete();
            if (oracle->HasError()) {
                bool rejected=false; try { execute_branch(f,project(expressions[n],leaf),leaf,rows); }
                catch (const d::Exception &error) { rejected=true; check(d::ErrorData(error).Type()==oracle->GetErrorType(), "native error class agrees with SQL oracle"); }
                check(rejected,"native unary overflow is preserved");
            } else {
                std::vector<d::Value> expected;
                for (size_t i=0;i<oracle->RowCount();++i) expected.push_back(oracle->Collection().GetValue(0,i));
                check(expressions[n]->data_type().EqualsIncludingCollation(oracle->GetTypes()[0]),"native unary result type agrees with SQL");
                check(same_values(execute_branch(f,project(expressions[n],leaf),leaf,rows),expected),"native unary Task values/NULL/duplicates agree with SQL");
            }
            check(execute_branch(f,project(expressions[n],leaf),leaf,{}).empty(),"empty native unary Task");
        }
    }
}
class Lookalike final : public c::NativeUnaryArithmeticDefinition {
    using Fields=c::PlanningFields<cppgc::Member<const c::NativeUnaryArithmeticDefinition>>;
    struct GCArgs{Fields fields;};
    friend struct c::NodeFactory<Lookalike>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::PlanningBorrow<const c::NativeUnaryArithmeticDefinition> original){
        return {Fields(std::make_tuple(access.member(original)))};
    }
    auto original()const{auto access=e::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    Lookalike(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:NativeUnaryArithmeticDefinition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{NativeUnaryArithmeticDefinition::Trace(visitor);fields_.Trace(visitor);}
    c::UnaryArithmeticKind kind() const override { return original()->kind(); }
    bool fail_on_error() const override { return original()->fail_on_error(); }
    bool null_intolerant() const override { return original()->null_intolerant(); }
    std::vector<c::AnnotatedType> input_types() const override { return original()->input_types(); }
    const c::AnnotatedType &result_type() const override { return original()->result_type(); }
    const std::string &debug_name() const override { return original()->debug_name(); }
    bool deterministic() const override { return original()->deterministic(); }
    bool throwable() const override { return original()->throwable(); }
    bool equals(const c::NativeScalarFunction &other) const override { return this == &other; }
    size_t hash_code() const override { return original()->hash_code(); }
private:const Fields fields_;
};
void boundaries(Fixture &f) {
    auto v=attr("v",false);auto raw=planning_node<c::Abs>(v);check(!raw->resolved(),"unbound arithmetic is unresolved");
    auto abs=bind_arithmetic(f,raw);check(abs->resolved()&&abs->nullable()&&abs->null_intolerant()&&abs->deterministic(),"native unary facts");
    check(!abs->fast_equals(*bind_arithmetic(f,planning_node<c::UnaryMinus>(v))),"arithmetic kinds have distinct identities");
    auto stale=planning_cast<const c::UnaryArithmeticExpression>(abs->with_new_children({attr("different",true,d::LogicalType::DOUBLE)}));
    check(!stale->resolved()&&!stale->binding_matches_input(),"changed type invalidates binding");
    rejects([&]{lemo::restore_native_unary_arithmetic(f.connection,*stale);},"valid native definition provider");
    auto legacy=planning_node<c::Abs>(v,false);check(!legacy->fast_equals(*raw),"failOnError participates in identity");
    rejects([&]{bind_arithmetic(f,legacy);},"legacy unary overflow mode");
    check(!planning_node<c::Abs>(v,false,abs->function())->binding_matches_input(),"native error mode cannot be reused for legacy descriptor");
    rejects([&]{bind_arithmetic(f,planning_node<c::UnaryMinus>(attr("text",true,d::LogicalType::VARCHAR)));},"prepared numeric or interval");
    auto alias=planning_node<c::UnaryMinus>(number(3));alias->set_tag_value(c::UnaryMinus::FUNC_ALIAS,std::string("negative"));
    check(alias->sql()=="negative(3)","source alias SQL rendering");
    check(bind_arithmetic(f,alias)->get_tag_value(c::UnaryMinus::FUNC_ALIAS)==std::optional<std::string>("negative"),"binding preserves tags");
    auto positive=planning_node<c::UnaryPositive>(v);check(positive->replacement()==v&&positive->data_type()==v->data_type()&&!positive->nullable(),"source RuntimeReplaceable identity");
    check(positive->canonicalized()->semantic_equals(*v->canonicalized()),"UnaryPositive canonicalizes to child");
    auto fake = planning_node<c::Abs>(v, true, planning_node<Lookalike>(abs->function()));
    check(fake->resolved(), "lookalike can describe public planning facts");
    lemo::CatalystExpressionCompiler matching(f.connection, c::AttributeSeq({v}));
    rejects([&] { matching.compile(fake); }, "valid native definition provider");
    auto negative_zero = f.connection.Query("SELECT '-0.0'::DOUBLE")->Collection().GetValue(0,0);
    check(std::signbit(negative_zero.GetValue<double>()), "native negative-zero fixture");
    auto absolute_zero = f.compiler.evaluate_constant(bind_arithmetic(f, planning_node<c::Abs>(planning_node<c::Literal>(negative_zero))));
    check(!std::signbit(absolute_zero.GetValue<double>()), "native abs clears negative-zero sign");

    for (const auto &type : std::vector<d::LogicalType>{d::LogicalType::TINYINT,d::LogicalType::SMALLINT,d::LogicalType::INTEGER,d::LogicalType::BIGINT}) {
        auto minimum=d::Value::MinimumValue(type);auto literal=planning_node<c::Literal>(minimum);
        auto negated=bind_arithmetic(f,planning_node<c::UnaryMinus>(literal));
        check(dynamic_cast<const c::Cast *>(negated->child().operator->()),"constant minimum negation publishes native widening as LP Cast");
        auto oracle=f.connection.Query("SELECT -CAST("+minimum.ToSQLString()+" AS "+type.ToString()+")");check(!oracle->HasError(),"native constant widening oracle");
        check(negated->data_type().EqualsIncludingCollation(oracle->GetTypes()[0])&&d::Value::NotDistinctFrom(f.compiler.evaluate_constant(negated),oracle->Collection().GetValue(0,0)),"native minimum literal type/value follows engine resolver");
        auto column=attr("minimum",true,type);Plan leaf=planning_node<c::LocalRelation>(Attrs{column});
        for(const auto &expression:std::vector<Expr>{bind_arithmetic(f,planning_node<c::UnaryMinus>(column)),bind_arithmetic(f,planning_node<c::Abs>(column))})
            rejects([&]{execute_branch(f,project(expression,leaf),leaf,Rows{{minimum}});},"Overflow");
    }
    // Replacement of a bound slot by a composite child must not rewrite that
    // child's own input references a second time.
    auto condition=attr("condition",true,d::LogicalType::BOOLEAN);Plan leaf=planning_node<c::LocalRelation>(Attrs{condition,v});
    auto nested=bind_arithmetic(f,planning_node<c::Abs>(planning_node<c::If>(condition,v,number(-5))));
    Rows rows{{d::Value(true),d::Value::INTEGER(-3)},{d::Value(false),d::Value::INTEGER(-3)}};
    check(same_values(execute_branch(f,project(nested,leaf),leaf,rows),{d::Value::INTEGER(3),d::Value::INTEGER(5)}),"composite child uses actual Task input slots");
    auto interval=f.connection.Query("SELECT INTERVAL '-2 days'")->Collection().GetValue(0,0);
    auto interval_literal=planning_node<c::Literal>(interval);
    check(f.compiler.evaluate_constant(planning_node<c::UnaryPositive>(interval_literal))==interval,"source positive replacement supports interval without native plus overload");
    rejects([&]{bind_arithmetic(f,planning_node<c::Abs>(interval_literal));},"No function matches");
    auto negate_interval=bind_arithmetic(f,planning_node<c::UnaryMinus>(interval_literal));
    check(f.compiler.evaluate_constant(negate_interval)==f.connection.Query("SELECT -INTERVAL '-2 days'")->Collection().GetValue(0,0),"native interval negation");
    Expr frozen;{Fixture producer;frozen=bind_arithmetic(producer,planning_node<c::Abs>(number(-2)));}
    Fixture consumer;check(frozen->fast_equals(*bind_arithmetic(consumer,planning_node<c::Abs>(number(-2))))&&consumer.compiler.evaluate_constant(frozen)==d::Value::INTEGER(2),"cross-instance frozen arithmetic restore and identity");
    auto setting=consumer.connection.Query("SET dialect_compatibility_mode='spark'");check(!setting->HasError(),"native arithmetic dialect fixture");
    rejects([&]{lemo::restore_native_unary_arithmetic(consumer.connection,static_cast<const c::UnaryArithmeticExpression &>(*frozen));},"binding environment changed");

    rejects([&]{consumer.compiler.compile(frozen);},"binding environment changed");
}
} // namespace

TEST(CatalystUnaryArithmetic, LocalAbsBindingMatchesSqlAndNativeTask) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        using E = lemo::ExpressionKind;
        using T = lemo::LogicalTypeId;
        const lemo::LogicalType target{T::Decimal, 12, 2};
        const lemo::LogicalSchema schema{{1, "a", target, true}, {2, "b", {T::Decimal, 8, 3}, true},
                                         {3, "flag", {T::Boolean}, true}};
        auto query = lemo::test::scan_query_fixture("scalar_input", lemo::TableDefinition({}, schema));
        query.dialect = lemo::NativeQueryDialect::Postgres174V1;
        const auto policy = query.resolve_policy();
        lemo::configure_binding_dialect(f.connection, policy.profile.id, policy.division);
        lemo::freeze_native_binding_environment(f.connection);
        const auto a = lemo::test::query_column(query, 1, "a");
        const auto b = lemo::test::query_column(query, 1, "b");
        const auto flag = lemo::test::query_column(query, 1, "flag");
        auto node = [&](E kind, std::vector<lemo::Expression> args, std::string name = {}) {
            lemo::BoundExpression value{kind, target, true};
            value.children = std::move(args);
            value.name = std::move(name);
            return std::make_shared<const lemo::BoundExpression>(std::move(value));
        };
        lemo::BoundExpression add{E::Add, {T::Decimal, 38, 0}, true};
        add.children = {a, b};
        auto rounded = lemo::cast_expression(std::make_shared<const lemo::BoundExpression>(add), target);
        auto choice = node(E::Case, {flag, rounded, node(E::Coalesce, {a, rounded})});
        auto root = node(E::Scalar, {choice}, "abs");
        lemo::test::query_outputs(query, {{"v", root}});

        auto oracle = f.connection.Query(
            "SELECT a,b,flag,abs(CASE WHEN flag THEN (a+b)::DECIMAL(12,2) "
            "ELSE coalesce(a,(a+b)::DECIMAL(12,2)) END) FROM (VALUES "
            "(-1.25::DECIMAL(12,2),0.125::DECIMAL(8,3),true),(-1.25,NULL,false),"
            "(NULL,0.125,true),(-2.00,0.125,NULL),(NULL,NULL,false)) t(a,b,flag)");
        if (oracle->HasError()) oracle->ThrowError();
        auto local = lemo::bind_local_scalar_batch(f.connection, {schema}, {root});
        check(local[0]->GetReturnType().EqualsIncludingCollation(oracle->GetTypes()[3]), "local ABS type");
        d::DataChunk input;
        input.Initialize(d::Allocator::DefaultAllocator(),
            {oracle->GetTypes()[0], oracle->GetTypes()[1], oracle->GetTypes()[2]});
        input.SetChildCardinality(oracle->RowCount());
        Rows rows;
        std::vector<d::Value> expected, actual;
        for (size_t i = 0; i < oracle->RowCount(); ++i) {
            rows.emplace_back();
            for (size_t j = 0; j < 3; ++j) {
                rows.back().push_back(oracle->Collection().GetValue(j, i));
                input.data[j].SetValue(i, rows.back().back());
            }
            expected.push_back(oracle->Collection().GetValue(3, i));
        }
        d::ExpressionExecutor executor(*f.connection.context, *local[0]);
        d::Vector output(local[0]->GetReturnType());
        executor.ExecuteExpression(input, output);
        for (size_t i = 0; i < rows.size(); ++i) actual.push_back(output.GetValue(i));
        check(same_values(actual, expected), "local ABS values, rounding and NULLs");
        auto logical = lemo::build_catalyst_query(f.connection, query);
        auto projection = planning_cast<const c::Project>(logical);
        check(bool(projection), "expected Catalyst scalar projection");
        check(same_values(execute_branch(f, logical, projection->child(), rows), expected),
            "Catalyst to native Task ABS types, values, rounding and NULLs");
    });
    host.close();
}

TEST(CatalystUnaryArithmetic, Matrix) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        matrix(f);
    });
    host.close();
}

TEST(CatalystUnaryArithmetic, Boundaries) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        boundaries(f);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
