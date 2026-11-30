// Adapted managed fixture; source/native representative acceptance remains explicit.
// Fixed Spark 4.0.1 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// SparkStrategies.scala:589-595,618-629; AggUtils.scala batch two/four phases.
#include "lemo/catalyst/optimizer/normalize_floating_numbers.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <algorithm>
#include <cstring>
#include <cstdint>
#include <iostream>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace a=e::aggregate;namespace d=duckdb;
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
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Request=a::AggregateExecRequest;
// An observed source/native representative mismatch remains a project-policy
// question. Keep it visible as incomplete acceptance, rather than changing
// either independent oracle to obtain a passing executable.
bool observed_representative_difference=false;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected aggregation normalization rejection: "+std::string(message));}
auto attr(const char *name,const d::LogicalType &type){return make<c::AttributeReference>(name,type);}
template<class Bits,class Number>Bits bits(Number value){static_assert(sizeof(Bits)==sizeof(Number),"IEEE width");Bits result;std::memcpy(&result,&value,sizeof(result));return result;}
struct Fixture{d::DuckDB database{nullptr};lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));std::shared_ptr<d::Connection> connection=lease.get();};
auto query(d::Connection &connection,const std::string &sql){auto result=connection.Query(sql);result->Complete();if(result->HasError())result->ThrowError();return result;}
std::vector<std::string> bag(d::QueryResult &result){result.Complete();if(result.HasError())result.ThrowError();std::vector<std::string> rows;for(d::idx_t i=0;i<result.RowCount();++i){std::string row;for(d::idx_t j=0;j<result.ColumnCount();++j){if(j)row+='|';row+=result.Collection().GetValue(j,i).ToString();}rows.push_back(row);}std::sort(rows.begin(),rows.end());return rows;}
class Input final:public e::LeafExecNode{
    using Stored=std::vector<cppgc::Member<const c::Attribute>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<Stored> fields;};friend struct NodeFactory<Input>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attrs output){return {capture_origin(),prepare_children(access,{}),{FieldCodec<Attrs>::store(access,std::move(output))}};}
public:
    Input(PlanningOwnerAccess &access,GCArgs &&args) noexcept:LeafExecNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafExecNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "TransformValuesTaskInput";}std::string arg_string(int32_t)const override{return {};}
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
class Inputs final:public e::SparkStrategy{
    using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
    using Stored=std::vector<std::pair<cppgc::Member<const c::LogicalPlan>,cppgc::Member<const e::SparkPlan>>>;
    struct GCArgs{std::tuple<Stored> fields;};friend struct NodeFactory<Inputs>;
    static GCArgs prepare(PlanningOwnerAccess &access,Bindings bindings){return {{FieldCodec<Bindings>::store(access,std::move(bindings))}};}
public:
    Inputs(PlanningOwnerAccess &access,GCArgs &&args) noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SparkStrategy::Trace(v);fields_.Trace(v);}
    Candidates apply(const Plan &logical)const override{auto access=CurrentAccess::get();for(const auto &binding:FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};return {};}
private:PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner{
    using Stored=std::vector<cppgc::Member<const c::GenericStrategy<e::SparkPlan>>>;
    struct GCArgs{std::tuple<Stored> fields;};friend struct NodeFactory<Planner>;
    static GCArgs prepare(PlanningOwnerAccess &access,std::vector<StrategyPtr> configured){return {{FieldCodec<std::vector<StrategyPtr>>::store(access,std::move(configured))}};}
public:
    Planner(PlanningOwnerAccess &access,GCArgs &&args) noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SparkPlanner::Trace(v);fields_.Trace(v);}
    std::vector<StrategyPtr> strategies()const override{auto access=CurrentAccess::get();return FieldRead<Stored>::read(access,fields_.get<0>());}
private:PlanningFields<Stored> fields_;
};
e::SparkPlan::Ptr node(Request request){return make<a::SortAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child);}
using Names=a::BaseAggregateExec<>::NamedList;
using Aggregates=a::BaseAggregateExec<>::AggregateList;
class RecordedRequest final : public e::PlanningHeapObject {
    using OptionalExprs=c::FieldCodec<std::optional<e::SparkPlan::Expressions>>::Stored;
    using StoredNames=c::FieldCodec<Names>::Stored;using StoredAggregates=c::FieldCodec<Aggregates>::Stored;using StoredAttrs=c::FieldCodec<e::SparkPlan::Attributes>::Stored;
    struct GCArgs{std::tuple<OptionalExprs,bool,std::optional<int32_t>,StoredNames,StoredAggregates,StoredAttrs,int32_t,StoredNames,cppgc::Member<const e::SparkPlan>> fields;};
    friend struct c::NodeFactory<RecordedRequest>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const a::AggregateExecRequest &r){return {{c::FieldCodec<std::optional<e::SparkPlan::Expressions>>::store(access,r.required_child_distribution_expressions),r.is_streaming,r.num_shuffle_partitions,c::FieldCodec<Names>::store(access,r.grouping_expressions),c::FieldCodec<Aggregates>::store(access,r.aggregate_expressions),c::FieldCodec<e::SparkPlan::Attributes>::store(access,r.aggregate_attributes),r.initial_input_buffer_offset,c::FieldCodec<Names>::store(access,r.result_expressions),access.member(r.child)}};}
public:
    RecordedRequest(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    a::AggregateExecRequest read()const{
        auto access=c::CurrentAccess::get();a::AggregateExecRequest r;
        r.required_child_distribution_expressions=c::FieldRead<OptionalExprs>::read(access,fields_.get<0>());r.is_streaming=fields_.get<1>();r.num_shuffle_partitions=fields_.get<2>();
        r.grouping_expressions=c::FieldRead<StoredNames>::read(access,fields_.get<3>());r.aggregate_expressions=c::FieldRead<StoredAggregates>::read(access,fields_.get<4>());r.aggregate_attributes=c::FieldRead<StoredAttrs>::read(access,fields_.get<5>());r.initial_input_buffer_offset=fields_.get<6>();r.result_expressions=c::FieldRead<StoredNames>::read(access,fields_.get<7>());r.child=access.local(fields_.get<8>());return r;
    }
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<OptionalExprs,bool,std::optional<int32_t>,StoredNames,StoredAggregates,StoredAttrs,int32_t,StoredNames,cppgc::Member<const e::SparkPlan>> fields_;
};
class Log final : public e::PlanningHeapObject {
    using Records=std::vector<cppgc::Member<const RecordedRequest>>;using StoredExprs=c::FieldCodec<c::Expression::Children>::Stored;
    struct GCArgs{};friend struct c::NodeFactory<Log>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    using Ptr=e::PlanningBorrow<const Log>;
    Log(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access),fields_(std::make_tuple(Records{},StoredExprs{})){}
    void append(const a::AggregateExecRequest &r)const{auto access=c::CurrentAccess::get();fields_.get<0>().push_back(access.member(make<RecordedRequest>(r)));}
    std::vector<a::AggregateExecRequest> calls()const{auto access=c::CurrentAccess::get();std::vector<a::AggregateExecRequest> result;for(const auto &record:fields_.get<0>())result.push_back(access.local(record)->read());return result;}
    void clear()const{fields_.get<0>().clear();}
    void normalized(Expr key)const{auto access=c::CurrentAccess::get();fields_.get<1>().push_back(access.member(key));}
    c::Expression::Children normalized_keys()const{auto access=c::CurrentAccess::get();return c::FieldRead<StoredExprs>::read(access,fields_.get<1>());}
    void clear_keys()const{fields_.get<1>().clear();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<Records,StoredExprs> fields_;
};

enum class BackendMode { Normal, NullKey, WrongType };
class Backend final:public e::SparkPlannerBackend {
    struct GCArgs{std::tuple<cppgc::Member<const Log>,cppgc::Member<const c::NormalizeFloatingNumbers>,BackendMode> fields;};
    friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Log::Ptr log,e::PlanningBorrow<const c::NormalizeFloatingNumbers> rule,BackendMode mode=BackendMode::Normal){return {{access.member(log),access.member(rule),mode}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SparkPlannerBackend::Trace(v);fields_.Trace(v);}
    e::SparkPlan::Ptr make_aggregate(Request request)const override{log()->append(request);return node(std::move(request));}
    Expr normalize_key(const Expr &key)const override{
        if(fields_.get<2>()==BackendMode::NullKey)return {};
        if(fields_.get<2>()==BackendMode::WrongType)return make<c::Literal>(d::Value::INTEGER(0));
        log()->normalized(key);return c::CurrentAccess::get().local(fields_.get<1>())->normalize(key);
    }
    e::PlanningBorrow<const c::Literal> default_literal(const Expr &)const override{throw std::logic_error("unused default literal");}
    bool hash_key_supported(const Expr &)const override{throw std::logic_error("unused hash support");}
    bool orderable_keys(const c::Expression::Children &)const override{throw std::logic_error("unused ordering support");}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{return {};}
private:
    Log::Ptr log()const{return c::CurrentAccess::get().local(fields_.get<0>());}
    c::PlanningFields<cppgc::Member<const Log>,cppgc::Member<const c::NormalizeFloatingNumbers>,BackendMode> fields_;
};
struct PreparedStrategy {
    Log::Ptr log;
    e::PlanningBorrow<const c::NormalizeFloatingNumbers> normalizer;
    e::PlanningBorrow<const e::Aggregation> strategy;
    explicit PreparedStrategy(lemo::NativePlanningConnection owner){
        check(bool(owner),"query owns native connection");auto access=c::CurrentAccess::get();c::NormalizeFloatingNumbersBindings bindings;
        bindings.bind_normalize=NormalizeCallback::make(access,c::qualify_native(owner),
            [](e::PlanningOwnerAccess &,const Native &native,const NormalizeNode &expression){return lemo::bind_native_normalize_nan_and_zero(*native.get().get(),expression);});
        normalizer=make<c::NormalizeFloatingNumbers>(std::move(bindings));log=make<Log>();
        strategy=make<e::Aggregation>(make<Backend>(log,normalizer));
    }
};
e::PlanningBorrow<const c::NormalizeNaNAndZero> normalizer(const c::LogicalPlan::Named &key){
    auto alias=cast<const c::Alias>(key);check(bool(alias),"normalized grouping/DISTINCT output is a source Alias");auto known=cast<const c::KnownFloatingPointNormalized>(alias->child());check(bool(known),"source Known wrapper in strategy key");auto native=cast<const c::NormalizeNaNAndZero>(known->child());check(native&&native->binding_matches_input(),"strategy uses real native normalizer definition");return native;
}
d::unique_ptr<d::LogicalOperator> input(d::Connection &connection,const std::string &sql){auto statements=connection.ExtractStatements(sql);d::unique_ptr<d::LogicalOperator> native;connection.context->RunFunctionInTransaction([&]{d::Planner planner(*connection.context);planner.CreatePlan(std::move(statements.at(0)));native=std::move(planner.plan);});return native;}
d::unique_ptr<d::LogicalOperator> task(d::Connection &connection,const e::SparkPlan::Ptr &physical,const e::SparkPlan::Ptr &boundary,const std::string &source){
    uint64_t index=10000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(index++);};
    // No distinct_inputs provider is installed: production currently has no
    // producer of PreparedByPlanner evidence. Do not fabricate that flag.
    lemo::NativeTaskInputBinding binding{boundary,[&](d::Connection &native,const auto &){return input(native,source);}};return lemo::compile_native_task_region(connection,physical,{binding},options);
}
auto execute(d::Connection &connection,d::unique_ptr<d::LogicalOperator> native){native->ResolveOperatorTypes();auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();return result;}
auto execute_restored(d::Connection &producer,d::Connection &consumer,d::unique_ptr<d::LogicalOperator> native){native->ResolveOperatorTypes();d::MemoryStream stream;producer.context->RunFunctionInTransaction([&]{d::BinarySerializer::Serialize(*native,stream);});native.reset();stream.Rewind();consumer.context->RunFunctionInTransaction([&]{d::bound_parameter_map_t parameters;native=d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream,*consumer.context,parameters);});return execute(consumer,std::move(native));}
void canonical_keys(d::QueryResult &result,const d::LogicalType &type){
    bool zero=false,nan=false,null=false;for(d::idx_t i=0;i<result.RowCount();++i){auto key=result.Collection().GetValue(0,i);if(key.IsNull()){null=true;continue;}
        if(type==d::LogicalType::FLOAT){const auto raw=bits<uint32_t>(key.GetValue<float>());if(raw==0U)zero=true;else if(raw==0x7fc00000U)nan=true;else check(raw!=0x80000000U,"source-normalized grouping output must be +0, observable via signbit");}
        else{const auto raw=bits<uint64_t>(key.GetValue<double>());if(raw==0ULL)zero=true;else if(raw==0x7ff8000000000000ULL)nan=true;else check(raw!=0x8000000000000000ULL,"source-normalized grouping output must be +0, observable via signbit");}
    }check(zero&&nan&&null,"expected source canonical zero/Java NaN and NULL grouping outputs");
}
std::string source_values(const d::LogicalType &type){const std::string name=type==d::LogicalType::FLOAT?"FLOAT":"DOUBLE";return "(VALUES ('-0.0'::"+name+",1::INTEGER),('0.0'::"+name+",2),('NaN'::"+name+",3),('NaN'::"+name+",4),(NULL::"+name+",5),(NULL::"+name+",6),(1::"+name+",7)) t(k,v)";}
void ordinary_two_phase(Fixture &f){
    for(const auto &type:{d::LogicalType::FLOAT,d::LogicalType::DOUBLE}){
        auto k=attr("k",type),v=attr("v",d::LogicalType::INTEGER);auto leaf=make<c::LocalRelation>(Attrs{k,v});auto boundary=make<Input>(leaf->output());
        auto count=lemo::bind_native_count_star(*f.connection)->to_aggregate_expression();auto sum=lemo::bind_native_sum(*f.connection,v)->to_aggregate_expression();
        auto logical=make<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{k,make<c::Alias>(count,"n"),make<c::Alias>(sum,"s")},leaf);
        PreparedStrategy prepared(f.lease);auto planner=make<Planner>(std::vector<e::SparkPlanner::StrategyPtr>{make<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,boundary}}),prepared.strategy});
        auto physical=make<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());check(prepared.log->calls().size()==2&&prepared.log->normalized_keys().size()==1,"actual strategy normalizes once before ordinary AggUtils Partial/Final");const auto recorded=prepared.log->calls();const auto &partial=recorded.at(0),&final=recorded.at(1);
        check(partial.aggregate_expressions[0]->mode()==c::AggregateMode::Partial&&final.aggregate_expressions[0]->mode()==c::AggregateMode::Final&&partial.initial_input_buffer_offset==0&&final.initial_input_buffer_offset==1,"source two-phase modes and offsets");
        auto native=normalizer(partial.grouping_expressions[0]);check(native->child()==k&&partial.grouping_expressions[0]->expr_id()==k->expr_id()&&partial.grouping_expressions[0]->name()==k->name(),"ordinary normalized grouping Alias keeps source name/ExprId");
        check(final.grouping_expressions[0]->expr_id()==k->expr_id()&&physical->output()[0]->expr_id()==logical->output()[0]->expr_id(),"normalization identity reaches final output without replacing aggregate input values");
        const auto source="SELECT * FROM "+source_values(type);auto actual=execute_restored(*f.connection,*f.connection,task(*f.connection,physical,boundary,source));canonical_keys(*actual,type);
        const std::string name=type==d::LogicalType::FLOAT?"FLOAT":"DOUBLE";
        // Canonical grouping output is source behavior. Raw native SQL may
        // expose a -0 representative even when the equality/hash classes agree.
        const auto normalized_sql="SELECT CASE WHEN isnan(k) THEN 'NaN'::"+name+" WHEN k=0 THEN 0::"+name+" ELSE k END AS normalized,count(*),sum(v) FROM "+source_values(type)+" GROUP BY 1";
        auto expected=query(*f.connection,normalized_sql);check(bag(*actual)==bag(*expected),"strategy/native Task/serde values match independent SQL with explicit source canonical output");
        auto raw=query(*f.connection,"SELECT signbit(k),count(*),sum(v) FROM "+source_values(type)+" WHERE k=0 GROUP BY k");check(raw->RowCount()==1,"raw SQL zero equality class oracle");std::cout<<name<<" grouping output source-normalized signbit=false; independent raw DuckDB representative signbit="<<raw->Collection().GetValue(0,0).ToString()<<"\n";if(raw->Collection().GetValue(0,0).GetValue<bool>()){observed_representative_difference=true;std::cout<<"OBSERVED: source canonical +0 differs from raw native grouping representative; project output-contract decision remains open, no upstream defect inferred\n";}
        auto empty=execute_restored(*f.connection,*f.connection,task(*f.connection,physical,boundary,"SELECT NULL::"+name+" k,NULL::INTEGER v WHERE false"));check(empty->RowCount()==0,"empty grouped two-phase Task emits no synthetic group");
        Fixture restored;auto cross=execute_restored(*f.connection,*restored.connection,task(*f.connection,physical,boundary,source));canonical_keys(*cross,type);check(bag(*cross)==bag(*expected),"native aggregate and key definitions restore into independent engine");
    }
}
void distinct_planning_boundary(Fixture &f){
    for(const auto &type:{d::LogicalType::FLOAT,d::LogicalType::DOUBLE})for(bool grouped_mix:{false,true}){
        auto g=attr("g",type),k=attr("k",type),v=attr("v",d::LogicalType::INTEGER);auto leaf=make<c::LocalRelation>(Attrs{g,k,v});auto boundary=make<Input>(leaf->output());
        auto distinct=lemo::bind_native_count(*f.connection,k)->to_aggregate_expression(true);auto sum=lemo::bind_native_sum(*f.connection,v)->to_aggregate_expression();
        c::Aggregate::AggregateList results; c::Expression::Children groups;if(grouped_mix){groups.push_back(g);results.push_back(g);}results.push_back(make<c::Alias>(distinct,"distinct_count"));if(grouped_mix)results.push_back(make<c::Alias>(sum,"sum"));
        auto logical=make<c::Aggregate>(groups,results,leaf);PreparedStrategy prepared(f.lease);auto planner=make<Planner>(std::vector<e::SparkPlanner::StrategyPtr>{make<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,boundary}}),prepared.strategy});auto physical=make<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
        check(prepared.log->calls().size()==4&&prepared.log->normalized_keys().size()==(grouped_mix?2U:1U),"single DISTINCT and mixed ordinary aggregate take actual four-phase path");const auto recorded=prepared.log->calls();const auto &first=recorded.at(0),&merge=recorded.at(1),&distinct_partial=recorded.at(2),&final=recorded.at(3);
        check(first.grouping_expressions.size()==(grouped_mix?2U:1U)&&merge.grouping_expressions.size()==first.grouping_expressions.size()&&distinct_partial.grouping_expressions.size()==groups.size()&&final.grouping_expressions.size()==groups.size(),"source DISTINCT dedup keys appear only in first two phase grouping layouts");
        auto normalized=first.grouping_expressions.back();check(normalizer(normalized)->child()==k&&normalized->name()==k->name()&&normalized->expr_id()!=k->expr_id(),"DISTINCT normalization keeps source name but allocates fresh Alias ExprId");
        if(grouped_mix)check(normalizer(first.grouping_expressions.front())->child()==g&&first.grouping_expressions.front()->expr_id()==g->expr_id(),"grouping normalization and DISTINCT normalization keep separate source identity rules");
        check(distinct_partial.aggregate_expressions.back()->mode()==c::AggregateMode::Partial&&distinct_partial.aggregate_expressions.back()->is_distinct()&&final.aggregate_expressions.back()->mode()==c::AggregateMode::Final&&final.aggregate_expressions.back()->is_distinct(),"DISTINCT source marker is retained for explain; not a dedup proof");
        check(distinct_partial.aggregate_attributes.back()->expr_id()==distinct->result_attribute()->expr_id()&&final.aggregate_attributes.back()->expr_id()==distinct->result_attribute()->expr_id(),"original DISTINCT result identity survives fresh phase AggregateExpression ids");
        for(const auto &request:recorded)for(const auto &aggregate:request.aggregate_expressions){auto function=cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());check(function&&function->binding_matches_input(),"canonical DISTINCT argument rewrite retains actual native aggregate definition and exact input types");}
        const auto source="SELECT k AS g,k,v FROM "+source_values(type);
        // This is a deliberate coverage boundary: no source production owner
        // currently supplies PreparedByPlanner. The fixture must not certify
        // deduplication by setting an enum, even though four phases are planned.
        rejects([&]{task(*f.connection,physical,boundary,source);},"DISTINCT requires planner-prepared input domains");
    }
}
void global_empty(Fixture &f){
    auto k=attr("k",d::LogicalType::DOUBLE),v=attr("v",d::LogicalType::INTEGER);auto leaf=make<c::LocalRelation>(Attrs{k,v});auto boundary=make<Input>(leaf->output());
    auto count=lemo::bind_native_count_star(*f.connection)->to_aggregate_expression();auto sum=lemo::bind_native_sum(*f.connection,v)->to_aggregate_expression();auto logical=make<c::Aggregate>(c::Expression::Children{},c::Aggregate::AggregateList{make<c::Alias>(count,"n"),make<c::Alias>(sum,"s")},leaf);
    PreparedStrategy prepared(f.lease);auto planner=make<Planner>(std::vector<e::SparkPlanner::StrategyPtr>{make<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,boundary}}),prepared.strategy});auto physical=make<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());check(prepared.log->normalized_keys().empty()&&prepared.log->calls().size()==2,"global ordinary aggregation requires no invented grouping key");auto actual=execute_restored(*f.connection,*f.connection,task(*f.connection,physical,boundary,"SELECT NULL::DOUBLE k,NULL::INTEGER v WHERE false"));auto expected=query(*f.connection,"SELECT count(*),sum(v) FROM (SELECT NULL::INTEGER v WHERE false) t");check(bag(*actual)==bag(*expected),"global empty native phases retain Count/Sum engine defaults");
}
void owned_normalizer_and_contracts(Fixture &f){
    auto k=attr("k",d::LogicalType::DOUBLE);Plan leaf=make<c::LocalRelation>(Attrs{k});auto count=lemo::bind_native_count_star(*f.connection)->to_aggregate_expression();auto logical=make<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{k,make<c::Alias>(count,"n")},leaf);
    rejects([&]{make<e::Aggregation>(e::SparkPlannerBackend::Ptr{})->apply(logical);},"explicit native aggregate node factory");
    auto plain=make<c::NormalizeFloatingNumbers>();auto log=make<Log>();
    rejects([&]{make<e::Aggregation>(make<Backend>(log,plain,BackendMode::NullKey))->apply(logical);},"resolved type contract");
    rejects([&]{make<e::Aggregation>(make<Backend>(log,plain,BackendMode::WrongType))->apply(logical);},"resolved type contract");
    rejects([&]{make<e::Aggregation>(make<Backend>(log,plain))->apply(logical);},"normalizer binding");
    PreparedStrategy prepared(f.lease);auto normalized=prepared.normalizer->normalize(k);check(prepared.normalizer->normalize(normalized)==normalized,"KnownFloatingPointNormalized scalar key is idempotent before strategy aliasing");
    auto integer=attr("i",d::LogicalType::INTEGER);check(prepared.normalizer->normalize(integer)==integer,"nonfloating keys remain source expressions");
}
void owned_normalizer_lifetime(){
    e::PlanningHeapHost heap;e::PlanningRoot<const e::Aggregation> root;std::weak_ptr<d::Connection> native;
    heap.invoke([&](e::PlanningOwnerAccess &access){Fixture f;native=f.connection;PreparedStrategy prepared(f.lease);root=access.export_root(prepared.strategy);});
    heap.collect();check(!native.expired(),"strategy callback owns native connection and real normalizer after caller/temporary composition release");
    heap.invoke([&](e::PlanningOwnerAccess &access){auto k=attr("k",d::LogicalType::DOUBLE);auto leaf=make<c::LocalRelation>(Attrs{k});auto connection=native.lock();auto count=lemo::bind_native_count_star(*connection)->to_aggregate_expression();auto logical=make<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{k,make<c::Alias>(count,"n")},leaf);check(access.borrow(root)->apply(logical).size()==1,"retained managed normalizer remains executable");});
    root.reset();heap.collect();check(native.expired(),"strategy release reclaims query normalizer/connection; native expression definitions are independent values");heap.close();
}
} // namespace
int main(){try{owned_normalizer_lifetime();e::PlanningHeapHost heap;heap.invoke([](PlanningOwnerAccess &){Fixture f;ordinary_two_phase(f);distinct_planning_boundary(f);global_empty(f);owned_normalizer_and_contracts(f);check(!observed_representative_difference,"source canonical grouping key versus raw native SQL representative differs; resolve project output contract before accepting this adapter");std::cout<<"Aggregation normalization two-phase Task/serde contracts passed; DISTINCT four-phase execution deliberately unproven without production input-domain certificate\n";});return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
