#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/normalize_floating_numbers.hpp"
#include "lemo/catalyst/optimizer/optimizer_services.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>
#include <cstdint>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using Native=QualifiedNative<lemo::NativePlanningConnection>;
using NormalizeCallback=decltype(c::NormalizeFloatingNumbersBindings::bind_normalize);
using ComparisonCallback=decltype(c::NormalizeFloatingNumbersBindings::bind_comparison);
using StructCallback=decltype(c::NormalizeFloatingNumbersBindings::bind_named_struct);
using NormalizeNode=PlanningBorrow<const c::NormalizeNaNAndZero>;
using ComparisonNode=PlanningBorrow<const c::BinaryComparison>;
using StructNode=PlanningBorrow<const c::CreateNamedStruct>;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NormalizeFloatingNumbers rejection: "+std::string(message));}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return make<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return make<c::Literal>(std::move(value));}
auto project(Expr value,Plan child){return make<c::Project>(c::Project::ProjectList{make<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*lease.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
class Input final:public e::LeafExecNode{
    using Stored=std::vector<cppgc::Member<const c::Attribute>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;};friend struct NodeFactory<Input>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attrs output){return {capture_origin(),prepare_children(access,{}),{FieldCodec<Attrs>::store(access,std::move(output))}};}
public:
    Input(PlanningOwnerAccess &access,GCArgs &&args) noexcept:LeafExecNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafExecNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "NormalizeFloatingTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return make<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:PlanningFields<Stored> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

// Fixed source: NormalizeFloatingNumbers.scala:61-164 and the complete
// NormalizeFloatingPointNumbersSuite. Generic STRUCT/fixed ARRAY remain
// explicit unsupported boundaries; LIST/MAP have a separate qualified branch.
c::NormalizeFloatingNumbersBindings bindings(Fixture &f){
    c::NormalizeFloatingNumbersBindings result;
    result.default_literal=closure<c::DefaultLiteralFactory>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &key)->PlanningBorrow<const c::Literal>{
        if(key->data_type()==d::LogicalType::FLOAT)return make<c::Literal>(d::Value::FLOAT(0.0f));
        if(key->data_type()==d::LogicalType::DOUBLE)return make<c::Literal>(d::Value::DOUBLE(0.0));
        throw std::invalid_argument("fixture default type outside scalar floating keys");
    });
    result.bind_comparison=closure<ComparisonCallback>(qualify_native(f.lease),[](PlanningOwnerAccess &,const Native &native,const ComparisonNode &expression){lemo::CatalystExpressionCompiler compiler(*native.get().get(),c::AttributeSeq({}));return compiler.bind_comparison(expression);});
    result.bind_normalize=closure<NormalizeCallback>(qualify_native(f.lease),[](PlanningOwnerAccess &,const Native &native,const NormalizeNode &expression){return lemo::bind_native_normalize_nan_and_zero(*native.get().get(),expression);});
    return result;
}
auto relation(Attrs attributes){return make<c::LocalRelation>(std::move(attributes));}
auto join(Plan left,Plan right,Expr condition,c::JoinType::Ptr type=make<c::Inner>(),c::JoinHint hint=c::JoinHint::NONE){return make<c::Join>(left,right,std::move(type),std::move(condition),std::move(hint));}
Expr both(Expr left,Expr right){return make<c::And>(std::move(left),std::move(right));}
PlanningBorrow<const c::NormalizeNaNAndZero> normalized(const Expr &expression){
    auto known=cast<const c::KnownFloatingPointNormalized>(expression);
    check(bool(known),"source KnownFloatingPointNormalized wrapper");
    auto native=cast<const c::NormalizeNaNAndZero>(known->child());
    check(native&&native->binding_matches_input(),"actual qualified native normalizer inside wrapper");return native;
}
struct Hint final:c::WindowHint{private:struct GCArgs{};friend struct NodeFactory<Hint>;static GCArgs prepare(PlanningOwnerAccess &){return {};}public:Hint(PlanningOwnerAccess &access,GCArgs &&) noexcept:WindowHint(access){}};
PlanningBorrow<const c::Window> window(Fixture &f,const c::AttributePtr &partition,const c::AttributePtr &order,Plan leaf){
    auto bound_order=f.compiler.bind_order(make<c::SortOrder>(order,c::SortDirection::ascending(),c::NullOrdering::nulls_last()));
    auto frame=make<c::SpecifiedWindowFrame>(c::RowFrame,make<c::UnboundedPreceding>(),make<c::CurrentRow>());
    auto spec=make<c::WindowSpecDefinition>(c::Expression::Children{partition},c::SortOrder::Ordering{bound_order},frame);
    auto rank=lemo::bind_native_ranking_window(f.connection,make<c::RowNumber>());
    auto output=make<c::Alias>(make<c::WindowExpression>(rank,spec),"row_number");
    return make<c::Window>(c::Window::WindowExpressions{output},spec->partition_spec().to_vector(),spec->order_spec().to_vector(),std::move(leaf),make<Hint>());
}
void window_contracts(Fixture &f){
    auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));
    for(const auto &type:{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}){
        auto a=attr("key",true,type),id=attr("id");auto leaf=relation({a,id});
        c::Origin origin;origin.line=41;
        auto original=c::CurrentOrigin::with_origin(origin,[&]{return window(f,a,id,leaf);});
        const c::TreeNodeTag<std::string> tag{"normalization-window"};original->set_tag_value(tag,std::string("kept"));
        auto rewritten=cast<const c::Window>(rule->apply(original));
        check(rewritten&&rewritten!=original&&normalized(rewritten->partition_spec()[0])->child()==a,"only Window partition receives native normalization");
        check(rewritten->window_expressions()==original->window_expressions()&&rewritten->order_spec()==original->order_spec()&&rewritten->hint()==original->hint()&&rewritten->child()==leaf,"Window keeps functions/order/hint/child objects");
        check(rewritten->same_output(*original)&&rewritten->origin().line==41&&rewritten->get_tag_value(tag)==std::optional<std::string>{"kept"},"Window output identity/Origin/tags preserved");
        auto original_function=cast<const c::WindowExpression>(cast<const c::Alias>(original->window_expressions()[0])->child());
        check(original_function->window_spec()->partition_spec()[0]==a,"window expression keeps original row-level input/specification");
        check(rule->apply(rewritten)==rewritten,"Window Known wrapper gives source idempotence");
        auto host=project(literal(d::Value::INTEGER(1)),original);
        auto traversed=cast<const c::Project>(rule->apply(host));
        check(normalized(cast<const c::Window>(traversed->child())->partition_spec()[0])->child()==a,"source transform traverses ordinary plan children");
    }
}
void join_contracts(Fixture &f){
    auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));
    for(const auto &type:{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}){
        auto a=attr("left_key",true,type),b=attr("right_key",true,type),li=attr("li"),ri=attr("ri");
        auto left=relation({a,li}),right=relation({b,ri});auto residual=f.compiler.bind_comparison(make<c::LessThan>(li,ri));
        auto integer_key=f.compiler.bind_comparison(make<c::EqualTo>(li,ri));
        auto hint=c::JoinHint{c::HintInfo{c::BROADCAST},c::HintInfo{c::SHUFFLE_HASH}};
        for(const auto &join_type:std::vector<c::JoinType::Ptr>{make<c::Inner>(),make<c::LeftOuter>(),make<c::RightOuter>(),make<c::FullOuter>(),make<c::LeftSemi>(),make<c::LeftAnti>()}){
            c::Origin origin;origin.line=52;
            auto source=c::CurrentOrigin::with_origin(origin,[&]{return join(left,right,both(both(f.compiler.bind_comparison(make<c::EqualTo>(b,a)),integer_key),residual),join_type,hint);});
            const c::TreeNodeTag<std::string> tag{"normalization-join"};source->set_tag_value(tag,std::string("kept"));
            auto rewritten=cast<const c::Join>(rule->apply(source));
            check(rewritten&&rewritten->join_type()==join_type&&rewritten->hint()==hint&&rewritten->left()==left&&rewritten->right()==right&&rewritten->same_output(*source),"Join type/hint/children/output identity retained");
            auto terms=c::PredicateHelper::split_conjunctive_predicates(*rewritten->condition());
            check(terms.size()==3&&terms.back()==residual,"residual retained after rebuilt key equalities");
            auto floating=cast<const c::EqualTo>(terms[0]),integer=cast<const c::EqualTo>(terms[1]);
            check(floating&&normalized(floating->left())->child()==a&&normalized(floating->right())->child()==b,"reverse equality oriented before both key normalizations");
            check(integer&&integer->left()==li&&integer->right()==ri&&integer->binding_matches_input(),"non-floating extracted keys are rebound without normalization");
            check(rewritten->origin().line==52&&rewritten->get_tag_value(tag)==std::optional<std::string>{"kept"},"Join Origin/tags preserved");
            check(rule->apply(rewritten)==rewritten,"ordinary Join source idempotence");
        }
        auto safe=join(left,right,f.compiler.bind_comparison(make<c::EqualNullSafe>(b,a)));
        auto rewritten=cast<const c::Join>(rule->apply(safe));auto terms=c::PredicateHelper::split_conjunctive_predicates(*rewritten->condition());
        check(terms.size()==2,"NULL-safe equality expands into two collision-safe keys");
        auto zero=cast<const c::EqualTo>(terms[0]),guard=cast<const c::EqualTo>(terms[1]);
        auto lzero=cast<const c::Coalesce>(normalized(zero->left())->child()),rzero=cast<const c::Coalesce>(normalized(zero->right())->child());
        check(lzero&&rzero&&lzero->children()[0]==a&&rzero->children()[0]==b,"NULL-safe normalized key uses oriented Coalesce");
        check(cast<const c::Literal>(lzero->children()[1])->value()==(type==d::LogicalType::FLOAT?d::Value::FLOAT(0.0f):d::Value::DOUBLE(0.0)),"source default zero exact native floating type");
        check(guard&&cast<const c::IsNull>(guard->left())->child()==a&&cast<const c::IsNull>(guard->right())->child()==b,"NULL collision guard retained as ordinary native equality");
        check(rule->apply(rewritten)==rewritten,"NULL-safe expansion idempotence");
        auto floating_residual=f.compiler.bind_comparison(make<c::LessThan>(a,b));
        auto with_floating_residual=join(left,right,both(f.compiler.bind_comparison(make<c::EqualTo>(a,b)),floating_residual));
        auto kept=cast<const c::Join>(rule->apply(with_floating_residual));check(c::PredicateHelper::split_conjunctive_predicates(*kept->condition()).back()==floating_residual,"floating residual predicates retain original values and identity");
        auto nonkey=join(left,right,floating_residual);check(rule->apply(nonkey)==nonkey,"non-equi Join stays unchanged");
        auto same_side=join(left,right,f.compiler.bind_comparison(make<c::EqualTo>(a,a)));check(rule->apply(same_side)==same_side,"same-side equality is not a Join key");
    }
}
void boundaries(Fixture &f){
    auto options=bindings(f);auto rule=make<c::NormalizeFloatingNumbers>(options);auto a=attr("a",true,d::LogicalType::DOUBLE),b=attr("b",true,d::LogicalType::DOUBLE);auto left=relation({a}),right=relation({b});
    c::Origin origin;origin.line=73;
    auto alias=c::CurrentOrigin::with_origin(origin,[&]{return make<c::Alias>(a,"named");});
    const c::TreeNodeTag<std::string> tag{"normalization-alias"};alias->set_tag_value(tag,std::string("kept"));
    auto rewritten=cast<const c::Alias>(rule->normalize(alias));
    check(rewritten&&rewritten->expr_id()==alias->expr_id()&&rewritten->name()==alias->name()&&rewritten->origin().line==73&&rewritten->get_tag_value(tag)==std::optional<std::string>{"kept"},"source Alias identity/Origin/tags preserved");
    check(normalized(rewritten->child())->child()==a&&rule->normalize(rewritten)==rewritten,"Alias child normalized once");
    c::Origin scalar_origin;scalar_origin.line=79;
    auto marked=c::CurrentOrigin::with_origin(scalar_origin,[&]{return attr("marked",true,d::LogicalType::DOUBLE);});marked->set_tag_value(tag,std::string("scalar"));
    auto wrapped=rule->normalize(marked);auto native=normalized(wrapped);check(wrapped->origin().line==79&&native->origin().line==79&&wrapped->get_tag_value(tag)==std::optional<std::string>{"scalar"}&&native->get_tag_value(tag)==std::optional<std::string>{"scalar"},"scalar wrapper/native node inherit source Origin and tags");
    auto known=make<c::KnownFloatingPointNormalized>(a);check(rule->normalize(known)==known,"preexisting Known wrapper short circuits before binder");
    auto scalar=make<c::ScalarSubquery>(project(a,window(f,a,a,left)));auto host=project(scalar,left);
    check(rule->apply(host)==host&&scalar->plan()==cast<const c::ScalarSubquery>(cast<const c::Alias>(host->project_list()[0])->child())->plan(),"ordinary source transform does not enter scalar-subquery plans");
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::VARCHAR,d::LogicalType::LIST(d::LogicalType::INTEGER),d::LogicalType::ARRAY(d::LogicalType::INTEGER,2),d::LogicalType::STRUCT({{"i",d::LogicalType::INTEGER}}),d::LogicalType::MAP(d::LogicalType::DOUBLE,d::LogicalType::INTEGER)}){
        auto input=attr("nonfloating",true,type);check(rule->normalize(input)==input&&make<c::NormalizeFloatingNumbers>()->normalize(input)==input,"nonfloating scalar/complex types bypass missing binder; MAP key floating alone does not qualify");
        auto other=attr("other",true,type);auto source=join(relation({input}),relation({other}),make<c::EqualTo>(input,other));
        check(make<c::NormalizeFloatingNumbers>()->apply(source)==source,"nonfloating complex Join keys require no normalizer or equality rebuild");
        auto win=make<c::Window>(c::Window::WindowExpressions{},c::Expression::Children{input},c::SortOrder::Ordering{},relation({input}));check(make<c::NormalizeFloatingNumbers>()->apply(win)==win,"nonfloating complex Window partition remains unchanged");
    }
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::ARRAY(d::LogicalType::DOUBLE,2),d::LogicalType::STRUCT({{"f",d::LogicalType::DOUBLE}})}){
        auto input=attr("complex_floating",true,type);rejects([&]{rule->normalize(input);},"complex floating key");
        auto other=attr("other",true,type);auto key_join=join(relation({input}),relation({other}),make<c::EqualTo>(input,other));rejects([&]{rule->apply(key_join);},"complex floating key");
        auto nonkey=project(input,relation({input}));check(rule->apply(nonkey)==nonkey,"unsupported floating complex values outside Join/Window keys are untouched");
        auto source=make<c::Window>(c::Window::WindowExpressions{},c::Expression::Children{input},c::SortOrder::Ordering{},relation({input}));rejects([&]{rule->apply(source);},"complex floating key");
    }
    rejects([&]{make<c::NormalizeFloatingNumbers>()->normalize(a);},"normalizer binding");
    auto ordinary=join(left,right,f.compiler.bind_comparison(make<c::EqualTo>(a,b)));
    auto missing=options;missing.bind_comparison={};rejects([&]{make<c::NormalizeFloatingNumbers>(missing)->apply(ordinary);},"equality binding");
    missing=options;missing.bind_normalize={};rejects([&]{make<c::NormalizeFloatingNumbers>(missing)->apply(ordinary);},"normalizer binding");
    auto safe=join(left,right,f.compiler.bind_comparison(make<c::EqualNullSafe>(a,b)));
    missing=options;missing.default_literal={};rejects([&]{make<c::NormalizeFloatingNumbers>(missing)->apply(safe);},"native default Literal factory is required");
    auto wrong_defaults=options;wrong_defaults.default_literal=closure<c::DefaultLiteralFactory>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &)->PlanningBorrow<const c::Literal>{return make<c::Literal>(d::Value::INTEGER(0));});rejects([&]{make<c::NormalizeFloatingNumbers>(wrong_defaults)->apply(safe);},"native default Literal does not preserve join-key type/non-NULL contract");
    auto throwing=options;throwing.bind_normalize=closure<NormalizeCallback>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const NormalizeNode &)->NormalizeNode{throw std::runtime_error("normalizer_binding_failure");});rejects([&]{make<c::NormalizeFloatingNumbers>(throwing)->normalize(a);},"normalizer_binding_failure");
    // Source NormalizeFloatingNumbers.scala:136-147 admits generic arrays/maps.
    // Their previous scalar-slice rejection is replaced by positive same-input
    // normalization/Join/Window checks; STRUCT/fixed ARRAY guards above remain.
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::LIST(d::LogicalType::FLOAT),d::LogicalType::MAP(d::LogicalType::INTEGER,d::LogicalType::FLOAT)}) {
        auto input=attr("collection",true,type),other=attr("other_collection",true,type);
        auto value=rule->normalize(input);
        check(value->resolved() && value->data_type().EqualsIncludingCollation(type) && rule->normalize(value)==value,
            "generic LIST/MAP source normalization preserves resolved type and idempotence");
        auto source=join(relation({input}),relation({other}),make<c::EqualTo>(input,other));
        auto result=rule->apply(source);
        check(result!=source && rule->apply(result)==result,"generic collection Join keys use real native binding and remain idempotent");
        auto source_window=make<c::Window>(c::Window::WindowExpressions{},c::Expression::Children{input},c::SortOrder::Ordering{},relation({input}));
        auto result_window=rule->apply(source_window);
        check(result_window!=source_window && result_window->output()==source_window->output() && rule->apply(result_window)==result_window,
            "generic collection Window changes partition keys while retaining output identity");
    }
    throwing=options;throwing.bind_comparison=closure<ComparisonCallback>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const ComparisonNode &)->ComparisonNode{throw std::runtime_error("comparison_binding_failure");});rejects([&]{make<c::NormalizeFloatingNumbers>(throwing)->apply(ordinary);},"comparison_binding_failure");
    auto invalid=options;invalid.bind_normalize=closure<NormalizeCallback>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const NormalizeNode &)->NormalizeNode{return {};});rejects([&]{make<c::NormalizeFloatingNumbers>(invalid)->normalize(a);},"invalid native normalizer");
    invalid=options;invalid.bind_normalize=closure<NormalizeCallback>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const NormalizeNode &expression)->NormalizeNode{return expression;});rejects([&]{make<c::NormalizeFloatingNumbers>(invalid)->normalize(a);},"invalid native normalizer");
    invalid=options;using WrongCaptures=std::pair<Native,Expr>;invalid.bind_normalize=closure<NormalizeCallback>(WrongCaptures{qualify_native(f.lease),b},[](PlanningOwnerAccess &,const WrongCaptures &captures,const NormalizeNode &){return lemo::bind_native_normalize_nan_and_zero(*captures.first.get().get(),make<c::NormalizeNaNAndZero>(captures.second));});rejects([&]{make<c::NormalizeFloatingNumbers>(invalid)->normalize(a);},"invalid native normalizer");
    invalid=options;invalid.bind_comparison=closure<ComparisonCallback>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const ComparisonNode &)->ComparisonNode{return {};});rejects([&]{make<c::NormalizeFloatingNumbers>(invalid)->apply(ordinary);},"invalid native equality");
    invalid=options;invalid.bind_comparison=closure<ComparisonCallback>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const ComparisonNode &expression)->ComparisonNode{return expression;});rejects([&]{make<c::NormalizeFloatingNumbers>(invalid)->apply(ordinary);},"invalid native equality");
    invalid=options;invalid.bind_comparison=closure<ComparisonCallback>(qualify_native(f.lease),[](PlanningOwnerAccess &,const Native &native,const ComparisonNode &expression){lemo::CatalystExpressionCompiler compiler(*native.get().get(),c::AttributeSeq({}));return compiler.bind_comparison(make<c::EqualNullSafe>(expression->left(),expression->right()));});rejects([&]{make<c::NormalizeFloatingNumbers>(invalid)->apply(ordinary);},"invalid native equality");
    rejects([&]{rule->apply({});},"null plan");rejects([&]{rule->normalize({});},"null expression");
}
class OnceProbe final:public c::Optimizer{
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<OnceProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,c::OptimizerSettings settings){return {prepare_base(access,{},std::move(settings))};}
public:
    OnceProbe(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Optimizer(access,std::move(args.base)){}
    std::vector<Batch> default_batches()const override{return {normalize_floating_numbers_batch()};}
    using c::Optimizer::batches;
};
class FullDefaults final:public c::Optimizer{
    struct GCArgs{BaseGCArgs base;};friend struct NodeFactory<FullDefaults>;
    static GCArgs prepare(PlanningOwnerAccess &access,c::OptimizerSettings settings){return {prepare_base(access,{},std::move(settings))};}
public:FullDefaults(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Optimizer(access,std::move(args.base)){}
};
void once_batch(Fixture &f){
    c::OptimizerServices::Arguments service_args;service_args.normalize_floating_numbers=bindings(f);auto services=make<c::OptimizerServices>(std::move(service_args));c::OptimizerSettings settings;settings.services=services;
    auto probe=make<OnceProbe>(settings);auto groups=probe->batches();check(groups.size()==1&&groups[0].strategy.max_iterations==1&&groups[0].rules.size()==1&&groups[0].rules[0]->rule_name()==make<c::NormalizeFloatingNumbers>()->rule_name(),"real optimizer assembly supplies original single-rule Once batch");
    auto a=attr("a",true,d::LogicalType::DOUBLE),b=attr("b",true,d::LogicalType::DOUBLE);auto source=join(relation({a}),relation({b}),f.compiler.bind_comparison(make<c::EqualTo>(a,b)));
    auto result=probe->execute(source);check(result!=source&&probe->execute(result)==result,"real Once RuleExecutor applies and reapplication is idempotent");
    const auto original_conf=lemo::sql::internal::SQLConf::get();
    auto exclusion_conf=original_conf->clone();
    exclusion_conf->set_conf_string("spark.sql.optimizer.excludedRules",make<c::NormalizeFloatingNumbers>()->rule_name());
    lemo::sql::internal::SQLConf::with_existing_conf(exclusion_conf,[&]{
        check(probe->batches().size()==1&&probe->execute(source)!=source,"source nonExcludable NormalizeFloatingNumbers survives requested optional exclusion");
    });
    check(lemo::sql::internal::SQLConf::get()==original_conf,"non-excludable rule scope restores caller configuration identity");
    rejects([&]{auto defaults=make<FullDefaults>(settings);defaults->default_batches();},"EliminateOuterJoin requires native constant evaluation");
}
std::vector<std::string> bag(d::QueryResult &result){
    result.Complete();if(result.HasError())result.ThrowError();std::vector<std::string> rows;
    for(d::idx_t i=0;i<result.RowCount();++i){std::string row;for(d::idx_t j=0;j<result.ColumnCount();++j){if(j)row+='|';row+=result.Collection().GetValue(j,i).ToString();}rows.push_back(row);}std::sort(rows.begin(),rows.end());return rows;
}
Rows query_rows(Fixture &f,const std::string &sql){
    auto result=f.connection.Query(sql);result->Complete();if(result->HasError())result->ThrowError();Rows rows;
    for(d::idx_t i=0;i<result->RowCount();++i){std::vector<d::Value> row;for(d::idx_t j=0;j<result->ColumnCount();++j)row.push_back(result->Collection().GetValue(j,i));rows.push_back(std::move(row));}return rows;
}
std::vector<std::string> execute_native_plan(Fixture &f,d::unique_ptr<d::LogicalOperator> native){
    native->ResolveOperatorTypes();f.connection.context->RunFunctionInTransaction([&]{d::MemoryStream stream;d::BinarySerializer::Serialize(*native,stream);stream.Rewind();d::bound_parameter_map_t parameters;native=d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream,*f.connection.context,parameters);native->ResolveOperatorTypes();});
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));return bag(*result);
}
void join_tasks(Fixture &f){
    namespace j=e::joins;auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));
    for(const auto &type:{d::LogicalType::FLOAT,d::LogicalType::DOUBLE})for(bool null_safe:{false,true}){
        auto a=attr("left_key",true,type),b=attr("right_key",true,type),li=attr("left_id"),ri=attr("right_id");auto left=relation({a,li}),right=relation({b,ri});
        auto residual=f.compiler.bind_comparison(make<c::LessThan>(li,ri));PlanningBorrow<const c::BinaryComparison> raw;
        if(null_safe)raw=make<c::EqualNullSafe>(a,b);else raw=make<c::EqualTo>(a,b);
        auto source=join(left,right,both(f.compiler.bind_comparison(raw),residual));auto rewritten=cast<const c::Join>(rule->apply(source));
        auto extracted=c::ExtractEquiJoinKeys::unapply(*rewritten,bindings(f).default_literal);check(bool(extracted),"normalized real Join still provides executable extracted keys");
        auto left_input=make<Input>(left->output()),right_input=make<Input>(right->output());
        auto physical=make<j::ShuffledHashJoinExec>(extracted->left_keys,extracted->right_keys,rewritten->join_type(),c::BuildRight,extracted->other_condition,left_input,right_input);
        auto prepared=make<e::exchange::EnsureRequirements>()->apply(physical);
        const std::string name=type==d::LogicalType::FLOAT?"FLOAT":"DOUBLE";
        const auto lvalues="(VALUES ('NaN'::"+name+",1),('NaN'::"+name+",2),('-0.0'::"+name+",3),('0.0'::"+name+",4),(NULL::"+name+",5),(1::"+name+",6))";
        const auto rvalues="(VALUES ('NaN'::"+name+",11),('0.0'::"+name+",12),('-0.0'::"+name+",13),(NULL::"+name+",14),(1::"+name+",15),(2::"+name+",16))";
        auto lrows=query_rows(f,"SELECT * FROM "+lvalues+" l(k,id)"),rrows=query_rows(f,"SELECT * FROM "+rvalues+" r(k,id)");
        uint64_t next=4000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
        lemo::NativeTaskInputBinding l{left_input,[&](d::Connection &,const auto &allocate){return native_values(left->output(),lrows,allocate);}};
        lemo::NativeTaskInputBinding r{right_input,[&](d::Connection &,const auto &allocate){return native_values(right->output(),rrows,allocate);}};
        auto native=lemo::compile_native_task_region(f.connection,prepared,{l,r},options);
        auto actual=execute_native_plan(f,std::move(native));
        auto expected=f.connection.Query("SELECT l.k,l.id,r.k,r.id FROM "+lvalues+" l(k,id) JOIN "+rvalues+" r(k,id) ON l.k "+(null_safe?"IS NOT DISTINCT FROM":"=")+" r.k AND l.id<r.id");
        check(actual==bag(*expected),"rule→extracted keys→ShuffledHashJoinExec→Task→serde matches independent DuckDB SQL NaN/zero/NULL join");
        check(actual.size()==(null_safe?8:7),"fixed source data matches NaN pair, four zero pairs, finite pair and optional NULL pair");
    }
}
void native_windows(Fixture &f){
    auto rule=make<c::NormalizeFloatingNumbers>(bindings(f));
    for(const auto &type:{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}){
        auto key=attr("key",true,type),id=attr("id");auto leaf=relation({key,id});auto source=window(f,key,id,leaf);auto rewritten=cast<const c::Window>(rule->apply(source));
        auto original=cast<const c::WindowExpression>(cast<const c::Alias>(rewritten->window_expressions()[0])->child());
        // Existing native LogicalWindow fixture adapter consumes the logical
        // Window's authoritative partition fields. This is explicitly not a
        // WindowExec Task backend, which this delivery does not implement.
        auto physical_spec=make<c::WindowSpecDefinition>(rewritten->partition_spec(),rewritten->order_spec(),original->window_spec()->frame_specification());
        auto prepared=make<c::WindowExpression>(original->window_function(),physical_spec);
        const std::string name=type==d::LogicalType::FLOAT?"FLOAT":"DOUBLE";
        auto values="(VALUES ('NaN'::"+name+",1),('NaN'::"+name+",2),('-0.0'::"+name+",3),('0.0'::"+name+",4),(NULL::"+name+",5),(NULL::"+name+",6),(1::"+name+",7))";
        auto input_rows=query_rows(f,"SELECT * FROM "+values+" t(k,id)");uint64_t next=8000;auto child=native_values(leaf->output(),input_rows,[&]{return d::TableIndex(next++);});child->ResolveOperatorTypes();const auto columns=child->GetColumnBindings();
        d::unique_ptr<d::Expression> expression=lemo::compile_native_ranking_window_expression(f.connection,*prepared,c::AttributeSeq(leaf->output()));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &reference,auto &node){node=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),columns.at(reference.Index()));});
        auto native=d::make_uniq<d::LogicalWindow>(d::TableIndex(next++));native->expressions.push_back(std::move(expression));native->children.push_back(std::move(child));
        auto actual=execute_native_plan(f,std::move(native));auto expected=f.connection.Query("SELECT k,id,row_number() OVER(PARTITION BY k ORDER BY id ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM "+values+" t(k,id)");
        check(actual==bag(*expected),"rule partitionSpec→existing native LogicalWindow→serde matches independent SQL including NaN/±0/NULL");
    }
}
} // namespace
int main(){try{e::PlanningHeapHost heap;heap.invoke([](PlanningOwnerAccess &){lemo::test::initialize_planner_conf();Fixture f;window_contracts(f);join_contracts(f);boundaries(f);once_batch(f);join_tasks(f);native_windows(f);std::cout<<"NormalizeFloatingNumbers scalar Join/Window/Once contracts passed; Join Task closed; Window uses explicit native fixture adapter\n";});return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
