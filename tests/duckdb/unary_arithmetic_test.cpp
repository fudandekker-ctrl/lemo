#include <cmath>
#include "cspark/native_planning/catalyst_arithmetic.hpp"

#include "cspark/catalyst/expressions/complex_type_extractors.hpp"

#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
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
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected UpdateFields rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return std::make_shared<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return std::make_shared<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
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
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}




auto bind_arithmetic(Fixture &f, const std::shared_ptr<const c::UnaryArithmeticExpression> &expression) {
    return cspark::bind_native_unary_arithmetic(f.connection, expression);
}
void matrix(Fixture &f) {
    for (const auto &type_name : {"TINYINT","SMALLINT","INTEGER","BIGINT","HUGEINT","UTINYINT","UBIGINT","UHUGEINT","FLOAT","DOUBLE","DECIMAL(18,3)","DECIMAL(38,6)"}) {
        const auto type_sql = std::string(type_name);
        const auto values = "(VALUES (CAST(1 AS " + type_sql + ")),(CAST(NULL AS " + type_sql + ")),(CAST(0 AS " + type_sql + ")),(CAST(1 AS " + type_sql + "))) t(v)";
        auto input = f.connection.Query("SELECT v FROM " + values); check(!input->HasError(), "native input fixture");
        const auto type = input->GetTypes()[0]; auto v = attr("v", true, type);
        Plan leaf = std::make_shared<c::LocalRelation>(Attrs{v}); Rows rows;
        for (size_t i=0;i<input->RowCount();++i) rows.push_back({input->Collection().GetValue(0,i)});
        std::vector<Expr> expressions{bind_arithmetic(f,std::make_shared<c::UnaryMinus>(v)),bind_arithmetic(f,std::make_shared<c::Abs>(v)),std::make_shared<c::UnaryPositive>(v)};
        const std::vector<std::string> sql{"-v","abs(v)","+v"};
        for (size_t n=0;n<expressions.size();++n) {
            auto oracle = f.connection.Query("SELECT " + sql[n] + " FROM " + values); oracle->Complete();
            if (oracle->HasError()) {
                bool rejected=false; try { execute_branch(f,project(expressions[n],leaf),leaf,rows); }
                catch (const d::Exception &error) { rejected=true; check(d::ErrorData(error).Type()==oracle->GetErrorType(), "native error class agrees with SQL oracle"); }
                check(rejected,"native unary overflow is preserved");
            } else {
                std::vector<std::string> expected;
                for (size_t i=0;i<oracle->RowCount();++i) expected.push_back(oracle->Collection().GetValue(0,i).ToString());
                check(expressions[n]->data_type().EqualsIncludingCollation(oracle->GetTypes()[0]),"native unary result type agrees with SQL");
                check(execute_branch(f,project(expressions[n],leaf),leaf,rows)==expected,"native unary Task values/NULL/duplicates agree with SQL");
            }
            check(execute_branch(f,project(expressions[n],leaf),leaf,{}).empty(),"empty native unary Task");
        }
    }
}
class Lookalike final : public c::NativeUnaryArithmeticDefinition {
public:
    explicit Lookalike(std::shared_ptr<const c::NativeUnaryArithmeticDefinition> original) : original_(std::move(original)) {}
    c::UnaryArithmeticKind kind() const override { return original_->kind(); }
    bool fail_on_error() const override { return original_->fail_on_error(); }
    bool null_intolerant() const override { return original_->null_intolerant(); }
    std::vector<c::AnnotatedType> input_types() const override { return original_->input_types(); }
    const c::AnnotatedType &result_type() const override { return original_->result_type(); }
    const std::string &debug_name() const override { return original_->debug_name(); }
    bool deterministic() const override { return original_->deterministic(); }
    bool throwable() const override { return original_->throwable(); }
    bool equals(const c::NativeScalarFunction &other) const override { return this == &other; }
    size_t hash_code() const override { return original_->hash_code(); }
private:
    const std::shared_ptr<const c::NativeUnaryArithmeticDefinition> original_;
};
void boundaries(Fixture &f) {
    auto v=attr("v",false);auto raw=std::make_shared<c::Abs>(v);check(!raw->resolved(),"unbound arithmetic is unresolved");
    auto abs=bind_arithmetic(f,raw);check(abs->resolved()&&abs->nullable()&&abs->null_intolerant()&&abs->deterministic(),"native unary facts");
    check(!abs->fast_equals(*bind_arithmetic(f,std::make_shared<c::UnaryMinus>(v))),"arithmetic kinds have distinct identities");
    auto stale=std::dynamic_pointer_cast<const c::UnaryArithmeticExpression>(abs->with_new_children({attr("different",true,d::LogicalType::DOUBLE)}));
    check(!stale->resolved()&&!stale->binding_matches_input(),"changed type invalidates binding");
    rejects([&]{cspark::restore_native_unary_arithmetic(f.connection,*stale);},"valid native definition provider");
    auto legacy=std::make_shared<c::Abs>(v,false);check(!legacy->fast_equals(*raw),"failOnError participates in identity");
    rejects([&]{bind_arithmetic(f,legacy);},"legacy unary overflow mode");
    check(!std::make_shared<c::Abs>(v,false,abs->function())->binding_matches_input(),"native error mode cannot be reused for legacy descriptor");
    rejects([&]{bind_arithmetic(f,std::make_shared<c::UnaryMinus>(attr("text",true,d::LogicalType::VARCHAR)));},"prepared numeric or interval");
    auto alias=std::make_shared<c::UnaryMinus>(number(3));alias->set_tag_value(c::UnaryMinus::FUNC_ALIAS,std::string("negative"));
    check(alias->sql()=="negative(3)","source alias SQL rendering");
    check(bind_arithmetic(f,alias)->get_tag_value(c::UnaryMinus::FUNC_ALIAS)==std::optional<std::string>("negative"),"binding preserves tags");
    auto positive=std::make_shared<c::UnaryPositive>(v);check(positive->replacement()==v&&positive->data_type()==v->data_type()&&!positive->nullable(),"source RuntimeReplaceable identity");
    check(positive->canonicalized()->semantic_equals(*v->canonicalized()),"UnaryPositive canonicalizes to child");
    auto fake = std::make_shared<c::Abs>(v, true, std::make_shared<Lookalike>(abs->function()));
    check(fake->resolved(), "lookalike can describe public planning facts");
    cspark::CatalystExpressionCompiler matching(f.connection, c::AttributeSeq({v}));
    rejects([&] { matching.compile(fake); }, "valid native definition provider");
    auto negative_zero = f.connection.Query("SELECT '-0.0'::DOUBLE")->Collection().GetValue(0,0);
    check(std::signbit(negative_zero.GetValue<double>()), "native negative-zero fixture");
    auto absolute_zero = f.compiler.evaluate_constant(bind_arithmetic(f, std::make_shared<c::Abs>(std::make_shared<c::Literal>(negative_zero))));
    check(!std::signbit(absolute_zero.GetValue<double>()), "native abs clears negative-zero sign");

    for (const auto &type : std::vector<d::LogicalType>{d::LogicalType::TINYINT,d::LogicalType::SMALLINT,d::LogicalType::INTEGER,d::LogicalType::BIGINT}) {
        auto minimum=d::Value::MinimumValue(type);auto literal=std::make_shared<c::Literal>(minimum);
        auto negated=bind_arithmetic(f,std::make_shared<c::UnaryMinus>(literal));
        check(dynamic_cast<const c::Cast *>(negated->child().get()),"constant minimum negation publishes native widening as LP Cast");
        auto oracle=f.connection.Query("SELECT -CAST("+minimum.ToSQLString()+" AS "+type.ToString()+")");check(!oracle->HasError(),"native constant widening oracle");
        check(negated->data_type().EqualsIncludingCollation(oracle->GetTypes()[0])&&d::Value::NotDistinctFrom(f.compiler.evaluate_constant(negated),oracle->Collection().GetValue(0,0)),"native minimum literal type/value follows engine resolver");
        auto column=attr("minimum",true,type);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{column});
        for(const auto &expression:std::vector<Expr>{bind_arithmetic(f,std::make_shared<c::UnaryMinus>(column)),bind_arithmetic(f,std::make_shared<c::Abs>(column))})
            rejects([&]{execute_branch(f,project(expression,leaf),leaf,Rows{{minimum}});},"Overflow");
    }
    // Replacement of a bound slot by a composite child must not rewrite that
    // child's own input references a second time.
    auto condition=attr("condition",true,d::LogicalType::BOOLEAN);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{condition,v});
    auto nested=bind_arithmetic(f,std::make_shared<c::Abs>(std::make_shared<c::If>(condition,v,number(-5))));
    Rows rows{{d::Value(true),d::Value::INTEGER(-3)},{d::Value(false),d::Value::INTEGER(-3)}};
    check(execute_branch(f,project(nested,leaf),leaf,rows)==std::vector<std::string>{"3","5"},"composite child uses actual Task input slots");
    auto interval=f.connection.Query("SELECT INTERVAL '-2 days'")->Collection().GetValue(0,0);
    auto interval_literal=std::make_shared<c::Literal>(interval);
    check(f.compiler.evaluate_constant(std::make_shared<c::UnaryPositive>(interval_literal))==interval,"source positive replacement supports interval without native plus overload");
    rejects([&]{bind_arithmetic(f,std::make_shared<c::Abs>(interval_literal));},"No function matches");
    auto negate_interval=bind_arithmetic(f,std::make_shared<c::UnaryMinus>(interval_literal));
    check(f.compiler.evaluate_constant(negate_interval)==f.connection.Query("SELECT -INTERVAL '-2 days'")->Collection().GetValue(0,0),"native interval negation");
    Expr frozen;{Fixture producer;frozen=bind_arithmetic(producer,std::make_shared<c::Abs>(number(-2)));}
    Fixture consumer;check(frozen->fast_equals(*bind_arithmetic(consumer,std::make_shared<c::Abs>(number(-2))))&&consumer.compiler.evaluate_constant(frozen)==d::Value::INTEGER(2),"cross-instance frozen arithmetic restore and identity");
    auto setting=consumer.connection.Query("SET dialect_compatibility_mode='spark'");check(!setting->HasError(),"native arithmetic dialect fixture");
    rejects([&]{cspark::restore_native_unary_arithmetic(consumer.connection,static_cast<const c::UnaryArithmeticExpression &>(*frozen));},"binding environment changed");

    auto changed=consumer.connection.Query("SET dialect_compatibility_mode='spark'");check(!changed->HasError(),"dialect fixture");
    rejects([&]{consumer.compiler.compile(frozen);},"binding environment changed");
}
} // namespace
int main(){try{Fixture f;matrix(f);boundaries(f);std::cout<<"Unary arithmetic source descriptions and native Tasks passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
