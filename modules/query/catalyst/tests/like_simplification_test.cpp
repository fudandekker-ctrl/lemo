#include "lemo/catalyst/optimizer/optimizer.hpp"
// Real fixed Spark 4.0.1 LikeSimplification Rule tests. Core source:
// expressions.scala:751-837 and complete LikeSimplificationSuite at commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Additional refusal expectations
// follow the explicitly approved deterministic/nonthrowing and UTF16 guards.
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/like_simplification.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/native_planning/catalyst_string_predicate.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/native_planning/catalyst_like.hpp"
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
#include <functional>
#include <stdexcept>
#include <utility>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
template<class T,class... Args>auto make(Args&&... args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const e::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=c::CurrentAccess::get();return Callback::make(access,captures,fn);}

using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected qualified error");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return make<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return make<c::Literal>(std::move(value));}
auto project(Expr value,Plan child){return make<c::Project>(c::Project::ProjectList{make<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*lease.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
class Input final:public e::LeafExecNode{
 using StoredOutput=std::vector<cppgc::Member<const c::Attribute>>;
 struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<StoredOutput>fields;};friend struct c::NodeFactory<Input>;
 static GCArgs prepare(e::PlanningOwnerAccess &access,Attrs output){StoredOutput stored;for(const auto &a:output)stored.push_back(access.member(a));return {capture_origin(),prepare_children(access,{}),{std::move(stored)}};}
public:
 Input(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
 void Trace(cppgc::Visitor *v)const override{LeafExecNode::Trace(v);fields_.Trace(v);}
 Attributes output()const override{auto access=c::CurrentAccess::get();Attributes result;for(const auto &a:fields_.get<0>())result.push_back(access.local(a));return result;}
 c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
 std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(int32_t)const override{return {};}
 std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
 Expressions expression_arguments()const override{return {};}
 Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return make<Input>(output());}
 Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
 bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
 size_t parameter_hash()const override{return fields_.get<0>().size();}
 e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:c::PlanningFields<StoredOutput>fields_;
};
class Inputs final:public e::SparkStrategy{
 using StoredBindings=std::vector<std::pair<cppgc::Member<const c::LogicalPlan>,cppgc::Member<const e::SparkPlan>>>;
 struct GCArgs{std::tuple<StoredBindings>fields;};friend struct c::NodeFactory<Inputs>;
 static GCArgs prepare(e::PlanningOwnerAccess &){return {{StoredBindings{}}};}
public:
 Inputs(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
 void Trace(cppgc::Visitor *v)const override{SparkStrategy::Trace(v);fields_.Trace(v);}
 void set_bindings(const std::vector<std::pair<Plan,e::SparkPlan::Ptr>> &bindings)const{auto access=c::CurrentAccess::get();StoredBindings stored;for(const auto &b:bindings)stored.emplace_back(access.member(b.first),access.member(b.second));fields_.get<0>()=std::move(stored);}
 Candidates apply(const Plan &logical)const override{auto access=c::CurrentAccess::get();for(const auto &b:fields_.get<0>())if(access.local(b.first)==logical)return {access.local(b.second)};return {};}
private:mutable c::PlanningFields<StoredBindings>fields_;
};
class Planner final:public e::SparkPlanner{
 using Strategies=std::vector<cppgc::Member<const c::GenericStrategy<e::SparkPlan>>>;
 struct GCArgs{std::tuple<Strategies>fields;};friend struct c::NodeFactory<Planner>;
 static GCArgs prepare(e::PlanningOwnerAccess &){return {{Strategies{}}};}
public:
 Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
 void Trace(cppgc::Visitor *v)const override{SparkPlanner::Trace(v);fields_.Trace(v);}
 void set_configured(const std::vector<StrategyPtr> &strategies)const{auto access=c::CurrentAccess::get();Strategies stored;for(const auto &s:strategies)stored.push_back(access.member(s));fields_.get<0>()=std::move(stored);}
 std::vector<StrategyPtr>strategies()const override{auto access=c::CurrentAccess::get();std::vector<StrategyPtr>result;for(const auto &s:fields_.get<0>())result.push_back(access.local(s));return result;}
private:mutable c::PlanningFields<Strategies>fields_;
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
    auto input_plan=make<Input>(leaf->output());auto inputs=make<Inputs>();inputs->set_bindings({{leaf,input_plan}});
    auto planner=make<Planner>();planner->set_configured({inputs,make<e::BasicOperators>()});auto prepared=make<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    f.connection.context->RunFunctionInTransaction([&]{
        d::MemoryStream stream;d::BinarySerializer::Serialize(*native,stream);stream.Rewind();
        d::bound_parameter_map_t parameters;native=d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream,*f.connection.context,parameters);native->ResolveOperatorTypes();
    });
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}


using Patterns = c::MultiLikeBase::Patterns;
using LP = c::LogicalPlan::Ptr;
Expr text(const std::string &value) { return literal(d::Value(value)); }
Expr result(const LP &plan) {
    return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();
}
e::PlanningBorrow<const c::MultiLikeBase> multi(int kind, Expr child, Patterns patterns) {
    switch (kind) {
    case 0: return make<c::LikeAll>(child, patterns);
    case 1: return make<c::NotLikeAll>(child, patterns);
    case 2: return make<c::LikeAny>(child, patterns);
    case 3: return make<c::NotLikeAny>(child, patterns);
    }
    throw std::logic_error("invalid MultiLike kind");
}
Expr native_like(Fixture &f, Expr child, Expr pattern, char16_t escape = u'\\') {
    return lemo::bind_native_like(f.connection, make<c::Like>(child, pattern, escape));
}
Expr native_multi(Fixture &f, int kind, Expr child, Patterns patterns) {
    return lemo::bind_native_multi_like(f.connection, multi(kind, child, std::move(patterns)));
}
using LikeValidate=decltype(c::LikeSimplificationBindings::validate_source);
using LikeString=decltype(c::LikeSimplificationBindings::bind_string_predicate);
using LikeLength=decltype(c::LikeSimplificationBindings::bind_length);
using LikeComparison=decltype(c::LikeSimplificationBindings::bind_comparison);
using LikeMulti=decltype(c::LikeSimplificationBindings::bind_multi);
using NativeCaptures=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>>;
c::LikeSimplificationBindings bindings(Fixture &f){
 c::LikeSimplificationBindings b;NativeCaptures captures{c::qualify_native(f.lease)};
 b.validate_source=closure<LikeValidate>(captures,[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const Expr &expression){
  auto connection=std::get<0>(captures).get().get();
  if(auto like=planning_cast<const c::Like>(expression)){(void)lemo::restore_native_like(*connection,*like);return;}
  auto many=planning_cast<const c::MultiLikeBase>(expression);if(!many)throw std::logic_error("unexpected source expression family");(void)lemo::restore_native_multi_like(*connection,*many);
 });
 b.bind_string_predicate=closure<LikeString>(captures,[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const e::PlanningBorrow<const c::StringPredicate> &p){return lemo::bind_native_string_predicate(*std::get<0>(captures).get().get(),p);});
 b.bind_length=closure<LikeLength>(captures,[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const e::PlanningBorrow<const c::Length> &p){return lemo::bind_native_string_unary(*std::get<0>(captures).get().get(),p);});
 b.bind_comparison=closure<LikeComparison>(captures,[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const e::PlanningBorrow<const c::BinaryComparison> &p){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),c::AttributeSeq({})).bind_comparison(p);});
 b.bind_multi=closure<LikeMulti>(captures,[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const e::PlanningBorrow<const c::MultiLikeBase> &p){return lemo::bind_native_multi_like(*std::get<0>(captures).get().get(),p);});
 return b;
}
template<class F> void rejected(F action) {
    try { action(); }
    catch (const std::bad_function_call &) { throw; } // not an explicit unsupported-path decision
    catch (const std::exception &) { return; }
    throw std::runtime_error("required path or collaborator rejection missing");
}
class SourceOnce final:public c::RuleExecutor<c::LogicalPlan>{
 struct GCArgs{std::tuple<c::LikeSimplificationBindingsStored>fields;};friend struct c::NodeFactory<SourceOnce>;
 static GCArgs prepare(e::PlanningOwnerAccess &access,c::LikeSimplificationBindings bindings){return {{c::FieldCodec<c::LikeSimplificationBindings>::store(access,std::move(bindings))}};}
public:
 SourceOnce(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
 void Trace(cppgc::Visitor *v)const override{RuleExecutor<c::LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
 std::string name()const override{return "LikeSimplificationSourceSuite";}
 std::vector<Batch>batches()const override{auto access=c::CurrentAccess::get();return {{"Like Simplification",once,{make<c::LikeSimplification>(c::FieldRead<c::LikeSimplificationBindingsStored>::read(access,fields_.get<0>()))}}};}
private:c::PlanningFields<c::LikeSimplificationBindingsStored>fields_;
};
class Configured final:public c::Optimizer{
 struct GCArgs{BaseGCArgs base;};friend struct c::NodeFactory<Configured>;
 static GCArgs prepare(e::PlanningOwnerAccess &access,c::OptimizerSettings settings){return {prepare_base(access,{},std::move(settings))};}
public:
 Configured(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
 std::vector<Batch>default_batches()const override{return {{"Like Simplification",once,{make<c::LikeSimplification>(service_context()->like_simplification())}}};}
};
class Unassembled final:public c::Optimizer{
 struct GCArgs{BaseGCArgs base;};friend struct c::NodeFactory<Unassembled>;
 static GCArgs prepare(e::PlanningOwnerAccess &access,c::OptimizerSettings settings){return {prepare_base(access,{},std::move(settings))};}
public:Unassembled(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)){}
};
// Metadata fixture only. It is never sent to the compiler or used as a value oracle.
class InputFacts final : public c::LeafExpression {
public:
private:
    struct GCArgs{PreparedOrigin origin;c::LeafLike<c::Expression>::PreparedChildren children;std::tuple<bool,bool,bool>fields;};friend struct c::NodeFactory<InputFacts>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,bool deterministic,bool throwable,bool foldable=false){return {capture_origin(),prepare_children(access,{}),{deterministic,throwable,foldable}};}
public:
    InputFacts(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafExpression::Trace(v);fields_.Trace(v);}
    d::LogicalType data_type() const override { return d::LogicalType::VARCHAR; }
    bool nullable() const override { return true; }
    bool deterministic() const override { return fields_.get<0>(); }
    bool throwable() const override { return fields_.get<1>(); }
    bool foldable() const override { return fields_.get<2>(); }
    std::string node_name() const override { return "LikeInputFacts"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "input facts has no children");
        return make<InputFacts>(fields_.get<0>(), fields_.get<1>(), fields_.get<2>());
    }
    bool same_parameters(const c::Expression &other) const override {
        const auto &o = static_cast<const InputFacts &>(other);
        return fields_.get<0>() == o.fields_.get<0>() && fields_.get<1>() == o.fields_.get<1>() && fields_.get<2>() == o.fields_.get<2>();
    }
    size_t parameter_hash() const override { return size_t(fields_.get<0>()) | (size_t(fields_.get<1>()) << 1) | (size_t(fields_.get<2>()) << 2); }
private:
    c::PlanningFields<bool,bool,bool>fields_;
};
std::vector<Expr> nodes(const Expr &expression) {
    std::vector<Expr> result;
    expression->foreach([&](const Expr &node) { result.push_back(node); });
    return result;
}
std::pair<Expr,Expr> connective_children(const Expr &expression, bool all) {
    if(all) {
        auto node=planning_cast<const c::And>(expression);
        check(bool(node),"source balanced ALL connective is And");
        return {node->left(),node->right()};
    }
    auto node=planning_cast<const c::Or>(expression);
    check(bool(node),"source balanced ANY connective is Or");
    return {node->left(),node->right()};
}
void source_six_leaf_shape(const Expr &expression, int kind) {
    // Fixed predicates.scala:160-185 explicitly specifies the six-leaf shape:
    // ((a op b) op (c op d)) op (e op f), not a left-deep fold.
    const bool all=kind<2;
    const auto root=connective_children(expression,all);
    const auto left=connective_children(root.first,all);
    const auto ab=connective_children(left.first,all);
    const auto cd=connective_children(left.second,all);
    const auto ef=connective_children(root.second,all);
    const std::vector<std::string> names{"StartsWith","EndsWith","And","Contains","EqualTo","EqualTo"};
    std::vector<Expr> leaves{ab.first,ab.second,cd.first,cd.second,ef.first,ef.second};
    for(size_t i=0;i<leaves.size();++i) {
        if(kind%2) {
            auto negation=planning_cast<const c::Not>(leaves[i]);
            check(bool(negation),"source negative MultiLike negates each replacement leaf");
            leaves[i]=negation->child();
        }
        check(leaves[i]->node_name()==names[i],"source balanced reconstruction preserves replacement order and kinds");
    }
    auto empty=planning_cast<const c::EqualTo>(leaves[4]);
    auto abc=planning_cast<const c::EqualTo>(leaves[5]);
    check(empty && abc && planning_cast<const c::Literal>(empty->right())->value().GetValue<std::string>().empty() &&
          planning_cast<const c::Literal>(abc->right())->value().GetValue<std::string>()=="abc",
          "source distinct empty/equality leaves retain their literal identity");
}
std::vector<std::string> sql_like_results(Fixture &f,const Rows &rows,const Patterns &patterns,int kind=-1,char16_t escape=u'\\') {
    const auto term=[&](const std::optional<std::string> &pattern) {
        return pattern ? "like_escape(v,"+d::Value(*pattern).ToSQLString()+",chr("+std::to_string(int(escape))+"))" : std::string("NULL::BOOLEAN");
    };
    std::string expression;
    if(kind<0){check(patterns.size()==1,"single LIKE SQL reference needs one pattern");expression=term(patterns.front());}
    else{
        expression=kind<2?"true":"false";
        for(const auto &pattern:patterns){auto item=term(pattern);if(kind%2)item="NOT ("+item+")";expression="("+expression+(kind<2?" AND ":" OR ")+item+")";}
        expression="CASE WHEN v IS NULL THEN NULL ELSE "+expression+" END";
    }
    std::string sql="SELECT "+expression+" FROM (VALUES ";
    for(size_t i=0;i<rows.size();++i){if(i)sql+=',';sql+='('+rows[i][0].ToSQLString()+')';}
    auto result=f.connection.Query(sql+") t(v)");result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> values;for(d::idx_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}
void single_branches(Fixture &f) {
    auto input = attr("v", true, d::LogicalType::VARCHAR);
    LP leaf = make<c::LocalRelation>(Attrs{input});
    auto without_like=project(text("ordinary expression"),leaf);
    check(make<c::LikeSimplification>()->apply(without_like)==without_like,"non-LIKE plan retains identity without collaborators");
    rejected([&]{make<c::LikeSimplification>()->apply({});});
    const Rows rows{{"abc"},{"abcxyz"},{"xyz"},{"abcdef"},{"abcZZdef"},{"amnb"},{"mn"},
        {""},{"a"},{"aa"},{"aba"},{"中文"},{"中a文"},{"😀"},{"😀x"},{"x😀"},{"a😀b"},
        {d::Value(d::LogicalType::VARCHAR)}};
    struct Example { std::string pattern, node; };
    const std::vector<Example> examples{{"abc%","StartsWith"},{"%xyz","EndsWith"},{"abc%def","And"},
        {"%mn%","Contains"},{"abc","EqualTo"},{"","EqualTo"},{"a%a","And"},{"中%文","And"},
        {"😀%","StartsWith"},{"%😀","EndsWith"},{"%😀%","Contains"},{"😀","EqualTo"}};
    for (const auto &example : examples) {
        auto original = project(native_like(f, input, text(example.pattern)), leaf);
        auto rewritten = make<SourceOnce>(bindings(f))->execute(original);
        check(result(rewritten)->node_name() == example.node, "real Rule follows fixed source branch classification");
        check(planning_cast<const c::Alias>(planning_cast<const c::Project>(rewritten)->project_list()[0])->expr_id() ==
              planning_cast<const c::Alias>(planning_cast<const c::Project>(original)->project_list()[0])->expr_id(),
              "rewriting preserves output ExprId");
        const auto expected=sql_like_results(f,rows,{example.pattern});
        check(execute_branch(f, original, leaf, rows) == expected && execute_branch(f, rewritten, leaf, rows) == expected,
              "real Rule preserves native Task results in source-qualified single-pattern branches");
        check(make<c::LikeSimplification>(bindings(f))->apply(rewritten) == rewritten, "single-pattern result is idempotent");
        if (example.pattern == "abc%def") {
            auto conjunction = planning_cast<const c::And>(result(rewritten));
            auto length_check = conjunction ? planning_cast<const c::GreaterThanOrEqual>(conjunction->left()) : nullptr;
            auto threshold = length_check ? planning_cast<const c::Literal>(length_check->right()) : nullptr;
            check(length_check && threshold && planning_cast<const c::Length>(length_check->left()) &&
                  threshold->value().GetValue<int64_t>() == 6,
                  "prefix/suffix source length threshold is preserved under native integer widening");
        }
    }
    auto null_pattern = project(native_like(f, input, literal(d::Value(d::LogicalType::VARCHAR))), leaf);
    auto null_result = make<SourceOnce>(bindings(f))->execute(null_pattern);
    auto null_literal=planning_cast<const c::Literal>(result(null_result));
    check(null_literal && null_literal->value().IsNull() && result(null_result)->data_type() == d::LogicalType::BOOLEAN,
          "qualified NULL pattern becomes typed BOOLEAN NULL");
    const std::vector<std::string> null_expected(rows.size(),"NULL");
    check(execute_branch(f, null_pattern, leaf, rows) == null_expected && execute_branch(f, null_result, leaf, rows) == null_expected,
          "safe NULL elimination preserves native Task results");
    auto custom = project(native_like(f, input, text("abc%"), u'#'), leaf);
    auto custom_result = make<SourceOnce>(bindings(f))->execute(custom);
    const auto custom_expected=sql_like_results(f,rows,{"abc%"},-1,u'#');
    check(result(custom_result)->node_name() == "StartsWith" &&
          execute_branch(f, custom, leaf, rows) == custom_expected && execute_branch(f, custom_result, leaf, rows) == custom_expected,
          "non-present custom ASCII escape does not inhibit source simplification");
    for (const auto &pattern : std::vector<std::string>{"%", "%%", "a_b", "abc\\%", "\\abc%", "abc%def%xyz"}) {
        auto original = project(native_like(f, input, text(pattern)), leaf);
        check(make<c::LikeSimplification>()->apply(original) == original, "no replacement does not demand native services");
    }
    auto escaped = project(native_like(f, input, text("abc#%"), u'#'), leaf);
    check(make<c::LikeSimplification>()->apply(escaped) == escaped, "present custom escape keeps the exact original plan");
    auto dynamic_pattern = attr("pattern", true, d::LogicalType::VARCHAR);
    auto dynamic_leaf = make<c::LocalRelation>(Attrs{input,dynamic_pattern});
    auto dynamic = project(native_like(f, input, dynamic_pattern), dynamic_leaf);
    check(make<c::LikeSimplification>()->apply(dynamic) == dynamic, "nonliteral pattern is not matched");
    auto nonstring = project(make<c::Like>(input, literal(d::Value::INTEGER(1))), leaf);
    check(make<c::LikeSimplification>()->apply(nonstring) == nonstring, "only exact native string literal patterns are matched");
}
void multi_branches(Fixture &f) {
    auto input = attr("v", true, d::LogicalType::VARCHAR);
    LP leaf = make<c::LocalRelation>(Attrs{input});
    const Rows rows{{"abc"},{"abcdef"},{"abcxyz"},{"abc%"},{"a_b"},{""},{"mn"},{d::Value(d::LogicalType::VARCHAR)}};
    for (int kind = 0; kind != 4; ++kind) {
        const Patterns patterns{"abc%",std::nullopt,"abc\\%","abc%","%a_b%"};
        auto original = project(native_multi(f,kind,input,patterns), leaf);
        auto rewritten = make<SourceOnce>(bindings(f))->execute(original);
        size_t primitive_count=0, residual_count=0;
        for (const auto &node : nodes(result(rewritten))) {
            if (auto p=planning_cast<const c::StartsWith>(node)) {
                check(p->left() == input && p->right()->data_type() == input->data_type(), "generated primitive keeps native child and string type");
                ++primitive_count;
            }
            if (auto residual=planning_cast<const c::MultiLikeBase>(node)) {
                check(residual->node_name()==multi(kind,input,{})->node_name() &&
                      residual->patterns()==Patterns{std::nullopt,"abc\\%","%a_b%"} && residual->binding_matches_input(),
                      "remaining patterns retain NULL/escape/ordering and are freshly natively rebound");
                ++residual_count;
            }
        }
        check(primitive_count==2 && residual_count==1, "duplicate source replacements survive with one residual source family");
        const auto expected=sql_like_results(f,rows,patterns,kind);
        check(execute_branch(f, original, leaf, rows)==expected && execute_branch(f, rewritten, leaf, rows)==expected, "four MultiLike source splits match independent SQL values");
        auto singleton=project(native_multi(f,kind,input,{"abc%"}),leaf);
        auto no_residual=make<SourceOnce>(bindings(f))->execute(singleton);
        auto singleton_result=result(no_residual);
        if(kind%2) {
            auto negated=planning_cast<const c::Not>(singleton_result);
            check(negated && negated->child()->node_name()=="StartsWith", "source no-residual negative branch negates each replacement");
        } else check(singleton_result->node_name()=="StartsWith", "source no-residual positive branch returns replacement");
        const auto singleton_expected=sql_like_results(f,rows,{"abc%"},kind);
        check(execute_branch(f,singleton,leaf,rows)==singleton_expected && execute_branch(f,no_residual,leaf,rows)==singleton_expected, "source singleton/no-residual split matches independent SQL including NULL");
        for(const auto &ps:std::vector<Patterns>{{},{std::nullopt},{std::nullopt,std::nullopt},{"a_b","%"}}) {
            auto unchanged=project(native_multi(f,kind,input,ps),leaf);
            check(make<c::LikeSimplification>()->apply(unchanged)==unchanged,"empty/all-NULL/no-match MultiLike preserves identity without services");
        }
        auto balanced=project(native_multi(f,kind,input,{"abc%","%xyz","abc%def","%mn%","","abc"}),leaf);
        auto combined=make<SourceOnce>(bindings(f))->execute(balanced);
        source_six_leaf_shape(result(combined),kind);
        const auto balanced_expected=sql_like_results(f,rows,{"abc%","%xyz","abc%def","%mn%","","abc"},kind);
        check(execute_branch(f,balanced,leaf,rows)==balanced_expected && execute_branch(f,combined,leaf,rows)==balanced_expected,"all six source normal replacements match independent SQL through balanced predicates");
    }
    // Fixed source SPARK-40228 accepts foldable children, including literals.
    auto constant=project(native_multi(f,2,text("abc"),{"abc%","","ab"}),leaf);
    auto folded=make<SourceOnce>(bindings(f))->execute(constant);
    const std::vector<std::string> constant_expected(rows.size(),"true");
    check(execute_branch(f,constant,leaf,rows)==constant_expected && execute_branch(f,folded,leaf,rows)==constant_expected,"foldable cheap source child matches fixed TRUE on every input row");
}
void approved_qualification_and_no_match(Fixture &f) {
    auto input = attr("v", true, d::LogicalType::VARCHAR);
    LP leaf=make<c::LocalRelation>(Attrs{input});
    auto rule=make<c::LikeSimplification>(bindings(f));
    auto supplementary=project(native_like(f,input,text("😀%x")),leaf);
    check(rule->apply(supplementary)->fast_equals(*supplementary), "supplementary prefix retains its original LIKE");
    auto supplementary_suffix=project(native_like(f,input,text("x%😀")),leaf);
    check(rule->apply(supplementary_suffix)->fast_equals(*supplementary_suffix), "supplementary suffix retains its original LIKE");
    auto integer=f.compiler.bind_cast(make<c::Cast>(text("like_invalid_integer"),d::LogicalType::BIGINT));
    auto throwing=f.compiler.bind_cast(make<c::Cast>(integer,d::LogicalType::VARCHAR));
    check(throwing->deterministic() && throwing->throwable() && c::CollapseProject::is_cheap(throwing),"foldable native Cast can still throw despite source cheap status");
    for(const auto &child:std::vector<Expr>{throwing,make<InputFacts>(false,false)}) {
        for (const auto &pattern : std::vector<Expr>{literal(d::Value(d::LogicalType::VARCHAR)), text("a%b")}) {
            auto original = project(native_like(f, child, pattern), leaf);
            check(rule->apply(original)->fast_equals(*original), "unsafe input retains its original LIKE");
        }
    }
    for(int kind=0;kind!=4;++kind) {
        auto throwing_match = project(native_multi(f, kind, throwing, {"abc%"}), leaf);
        check(rule->apply(throwing_match)->fast_equals(*throwing_match), "throwing input retains its original multi-LIKE");
        auto expensive=make<InputFacts>(false,true);
        check(!c::CollapseProject::is_cheap(expensive),"noncheap source input fixture");
        auto original=project(native_multi(f,kind,expensive,{"abc%"}),leaf);
        check(make<c::LikeSimplification>()->apply(original)==original,"source cheap gate precedes native qualification and service requirements");
        auto no_match=project(native_multi(f,kind,throwing,{std::nullopt,"a_b"}),leaf);
        check(make<c::LikeSimplification>()->apply(no_match)==no_match,"no actual MultiLike split does not over-reject throwable child");
    }
    auto nondeterministic=make<InputFacts>(false,false);
    auto prefix=rule->apply(project(native_like(f,nondeterministic,text("abc%")),leaf));
    check(result(prefix)->node_name()=="StartsWith","nonduplicating single prefix preserves source applicability");
    auto unchanged=project(native_like(f,nondeterministic,text("%")),leaf);
    check(make<c::LikeSimplification>()->apply(unchanged)==unchanged,"no-match single path does not apply duplication guard");
}
class ForeignLike final:public c::NativeLikeDefinition{
 struct GCArgs{std::tuple<cppgc::Member<const c::NativeLikeDefinition>>fields;};friend struct c::NodeFactory<ForeignLike>;
 static GCArgs prepare(e::PlanningOwnerAccess &access,e::PlanningBorrow<const c::NativeLikeDefinition> original){return {{access.member(original)}};}
 e::PlanningBorrow<const c::NativeLikeDefinition>original()const{auto access=c::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
 ForeignLike(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:NativeLikeDefinition(access),fields_(std::move(args.fields)){}
 void Trace(cppgc::Visitor *v)const override{NativeLikeDefinition::Trace(v);fields_.Trace(v);}
 char16_t escape_char()const override{return original()->escape_char();}
 std::vector<c::AnnotatedType>input_types()const override{return original()->input_types();}
 const c::AnnotatedType &result_type()const override{return original()->result_type();}
 const std::string &debug_name()const override{return original()->debug_name();}
 bool result_nullable()const override{return original()->result_nullable();}
 bool deterministic()const override{return original()->deterministic();}
 bool throwable()const override{return original()->throwable();}
 bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}
 size_t hash_code()const override{return original()->hash_code();}
private:c::PlanningFields<cppgc::Member<const c::NativeLikeDefinition>>fields_;
};
void collaborator_and_source_boundaries(Fixture &f) {
    auto input=attr("v",true,d::LogicalType::VARCHAR);LP leaf=make<c::LocalRelation>(Attrs{input});
    const auto original=project(native_like(f,input,text("abc%")),leaf);
    const auto both=project(native_like(f,input,text("abc%def")),leaf);
    const auto equality=project(native_like(f,input,text("abc")),leaf);
    const auto many=project(native_multi(f,0,input,{"abc%",std::nullopt,"abc\\%"}),leaf);
    auto b=bindings(f);
    rejected([&]{make<c::LikeSimplification>()->apply(original);});
    auto bad=b;bad.validate_source={};rejected([&]{make<c::LikeSimplification>(bad)->apply(original);});
    auto raw=project(make<c::Like>(input,text("abc%")),leaf);
    rejected([&]{make<c::LikeSimplification>(b)->apply(raw);});
    auto qualified=planning_cast<const c::Like>(result(original));
    auto foreign=qualified->with_native_definition(make<ForeignLike>(qualified->function()));
    rejected([&]{make<c::LikeSimplification>(b)->apply(project(foreign,leaf));});
    auto stale=project(make<c::Like>(input,text("abc%"),u'#',qualified->function()),leaf);
    rejected([&]{make<c::LikeSimplification>(b)->apply(stale);});
    bad=b;bad.bind_string_predicate={};rejected([&]{make<c::LikeSimplification>(bad)->apply(original);});
    bad=b;bad.bind_string_predicate=closure<LikeString>(std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const e::PlanningBorrow<const c::StringPredicate> &)->e::PlanningBorrow<const c::StringPredicate>{return {};});
    rejected([&]{make<c::LikeSimplification>(bad)->apply(original);});
    bad=b;bad.bind_string_predicate=closure<LikeString>(NativeCaptures{c::qualify_native(f.lease)},[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const e::PlanningBorrow<const c::StringPredicate> &p){return lemo::bind_native_string_predicate(*std::get<0>(captures).get().get(),make<c::EndsWith>(p->left(),p->right()));});
    rejected([&]{make<c::LikeSimplification>(bad)->apply(original);});
    bad=b;bad.bind_string_predicate=closure<LikeString>(NativeCaptures{c::qualify_native(f.lease)},[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const e::PlanningBorrow<const c::StringPredicate> &p){return lemo::bind_native_string_predicate(*std::get<0>(captures).get().get(),make<c::StartsWith>(text("different input"),p->right()));});
    rejected([&]{make<c::LikeSimplification>(bad)->apply(original);});
    bad=b;bad.bind_length={};rejected([&]{make<c::LikeSimplification>(bad)->apply(both);});
    bad=b;bad.bind_length=closure<LikeLength>(std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const e::PlanningBorrow<const c::Length> &)->e::PlanningBorrow<const c::Length>{return {};});rejected([&]{make<c::LikeSimplification>(bad)->apply(both);});
    bad=b;bad.bind_comparison={};rejected([&]{make<c::LikeSimplification>(bad)->apply(equality);});
    bad=b;bad.bind_comparison=closure<LikeComparison>(NativeCaptures{c::qualify_native(f.lease)},[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const e::PlanningBorrow<const c::BinaryComparison> &p){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),c::AttributeSeq({})).bind_comparison(make<c::LessThan>(p->left(),p->right()));});
    rejected([&]{make<c::LikeSimplification>(bad)->apply(equality);});
    bad=b;bad.bind_multi={};rejected([&]{make<c::LikeSimplification>(bad)->apply(many);});
    bad=b;bad.bind_multi=closure<LikeMulti>(std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const e::PlanningBorrow<const c::MultiLikeBase> &)->e::PlanningBorrow<const c::MultiLikeBase>{return {};});rejected([&]{make<c::LikeSimplification>(bad)->apply(many);});
    bad=b;bad.bind_multi=closure<LikeMulti>(NativeCaptures{c::qualify_native(f.lease)},[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const e::PlanningBorrow<const c::MultiLikeBase> &p){return lemo::bind_native_multi_like(*std::get<0>(captures).get().get(),make<c::LikeAny>(p->child(),p->patterns()));});
    rejected([&]{make<c::LikeSimplification>(bad)->apply(many);});
    bad=b;bad.bind_multi=closure<LikeMulti>(NativeCaptures{c::qualify_native(f.lease)},[](e::PlanningOwnerAccess &,const NativeCaptures &captures,const e::PlanningBorrow<const c::MultiLikeBase> &p){return lemo::bind_native_multi_like(*std::get<0>(captures).get().get(),p->with_new_patterns({"different%"}));});
    rejected([&]{make<c::LikeSimplification>(bad)->apply(many);});
    bad=b;bad.bind_comparison=closure<LikeComparison>(std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const e::PlanningBorrow<const c::BinaryComparison> &)->e::PlanningBorrow<const c::BinaryComparison>{throw std::runtime_error("like comparison sentinel");});
    rejects([&]{make<c::LikeSimplification>(bad)->apply(equality);},"like comparison sentinel");
}
void traversal_identity_and_exclusion(Fixture &f) {
    auto input=attr("v",true,d::LogicalType::VARCHAR);LP leaf=make<c::LocalRelation>(Attrs{input});
    c::Origin origin;origin.line=17;
    auto original=c::CurrentOrigin::with_origin(origin,[&]{return project(native_like(f,input,text("abc%")),leaf);});
    const c::TreeNodeTag<std::string> tag{"like-rule-identity"};original->set_tag_value(tag,std::string("kept"));
    const auto old_alias=planning_cast<const c::Alias>(planning_cast<const c::Project>(original)->project_list()[0]);
    old_alias->set_tag_value(tag,std::string("alias kept"));
    auto rewritten=make<SourceOnce>(bindings(f))->execute(original);
    auto new_alias=planning_cast<const c::Alias>(planning_cast<const c::Project>(rewritten)->project_list()[0]);
    check(rewritten->origin().line==17 && rewritten->get_tag_value(tag)==std::optional<std::string>{"kept"} &&
          new_alias->expr_id()==old_alias->expr_id() && new_alias->origin().line==17 &&
          new_alias->get_tag_value(tag)==std::optional<std::string>{"alias kept"},"native/source rewrite preserves outer plan/alias metadata and identity");
    auto inner_input=attr("inner",true,d::LogicalType::VARCHAR);auto inner_leaf=make<c::LocalRelation>(Attrs{inner_input});
    auto inner=project(native_like(f,inner_input,text("abc%")),inner_leaf);auto scalar=make<c::ScalarSubquery>(inner);
    auto mixed=project(make<c::And>(scalar,native_like(f,input,text("abc%"))),leaf);
    auto changed=make<c::LikeSimplification>(bindings(f))->apply(mixed);
    auto conjunction=planning_cast<const c::And>(result(changed));
    auto kept=planning_cast<const c::ScalarSubquery>(conjunction->left());
    check(kept && kept->plan()==inner && result(kept->plan())->node_name()=="Like" &&
          conjunction->right()->node_name()=="StartsWith", "source transform changes outer expression but never enters subquery plan");
    c::OptimizerServices::Arguments service_args;service_args.like_simplification=bindings(f);c::OptimizerSettings settings;settings.services=make<c::OptimizerServices>(std::move(service_args));
    auto optimized=make<Configured>(settings)->execute(original);check(result(optimized)->node_name()=="StartsWith","query-owned OptimizerServices supplies actual Rule");
    using Conf=lemo::sql::internal::SQLConf;auto excluded=Conf::get()->clone();
    excluded->set_conf_string("spark.sql.optimizer.excludedRules","org.apache.spark.sql.catalyst.optimizer.LikeSimplification");
    Conf::with_existing_conf(excluded,[&]{
        check(make<Configured>(settings)->execute(original)==original,"real optional rule exclusion preserves original legal plan");
        auto blocked=project(native_like(f,input,text("😀%x")),leaf);
        check(make<Configured>(settings)->execute(blocked)==blocked &&
              execute_branch(f,blocked,leaf,Rows{{"😀x"}})==std::vector<std::string>{"true"},"excluding the optional rule keeps unsupported-rewrite query legal");
    });
    bool default_rejected=false;
    try { (void)make<Unassembled>(settings)->execute(original); }
    catch (const std::invalid_argument &error) {
        default_rejected = std::string(error.what()) == "EliminateOuterJoin requires native constant evaluation";
        if (!default_rejected) throw;
    }
    check(default_rejected,"real Rule does not open the incomplete full default Optimizer chain");
}
} // namespace
int main() {
    try {
        lemo::test::initialize_planner_conf();
        e::PlanningHeapHost heap;heap.invoke([&](e::PlanningOwnerAccess &){
        Fixture fixture;
        single_branches(fixture);
        multi_branches(fixture);
        approved_qualification_and_no_match(fixture);
        collaborator_and_source_boundaries(fixture);
        traversal_identity_and_exclusion(fixture);
        });
        std::cout<<"LikeSimplification real Rule, native Task and approved qualification contracts passed\n";
        return 0;
    } catch(const std::exception &error) { std::cerr<<error.what()<<'\n'; return 1; }
}
