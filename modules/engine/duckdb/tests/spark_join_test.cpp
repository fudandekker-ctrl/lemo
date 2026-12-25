#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/spark_task/join.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/expression/expression_barrier.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <algorithm>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace j=e::joins;namespace d=duckdb;
using lemo::test::physical::make;
using lemo::test::physical::cast;
using Attrs=e::SparkPlan::Attributes;
using Rows=std::vector<std::vector<d::Value>>;
const char *phase="ordinary Join cases";
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
class Input final:public e::LeafExecNode {
    using StoredAttrs=c::FieldCodec<Attrs>::Stored;
    using StoredOrdering=c::FieldCodec<c::SortOrder::Ordering>::Stored;
    struct GCArgs { GCBase base; std::tuple<StoredAttrs,cppgc::Member<const c::Partitioning>,StoredOrdering> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attrs output,c::PartitioningPtr partitioning={},c::SortOrder::Ordering ordering={}) {
        if(!partitioning)partitioning=c::SinglePartition::instance();
        return {{capture_origin(),prepare_children(access,{})},{c::FieldCodec<Attrs>::store(access,output),access.member(partitioning),c::FieldCodec<c::SortOrder::Ordering>::store(access,ordering)}};
    }
public:
    Input(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    Attrs output()const override {auto access=c::CurrentAccess::get();return c::FieldRead<StoredAttrs>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return c::CurrentAccess::get().local(fields_.get<1>());}
    c::SortOrder::Ordering output_ordering()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredOrdering>::read(access,fields_.get<2>());}
    void Trace(cppgc::Visitor *visitor)const override{LeafExecNode::Trace(visitor);fields_.Trace(visitor);}
    std::string node_name()const override{return "NativeJoinInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"fixture leaf");return make<Input>(output(),output_partitioning(),output_ordering());}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"fixture expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &p)const override{
        const auto &other=static_cast<const Input&>(p);
        const auto ordering=output_ordering(),other_ordering=other.output_ordering();
        if(output()!=other.output() || !(*output_partitioning()==*other.output_partitioning()) || ordering.size()!=other_ordering.size())return false;
        for(size_t i=0;i<ordering.size();++i)if(!ordering[i]->fast_equals(*other_ordering[i]))return false;return true;
    }
    size_t parameter_hash()const override{size_t hash=output().size()*31+output_partitioning()->num_partitions();for(const auto &order:output_ordering())hash=hash*31+order->hash_code();return hash;}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("native fixture input supplied by region owner");}
private:c::PlanningFields<StoredAttrs,cppgc::Member<const c::Partitioning>,StoredOrdering> fields_;
};
class HintHandler final:public c::HintErrorHandler {
    struct GCArgs {};friend struct c::NodeFactory<HintHandler>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    HintHandler(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:HintErrorHandler(access){}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &)const override{throw std::logic_error("unexpected hint diagnostic");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)const override{throw std::logic_error("unexpected hint diagnostic");}
    void join_not_found_for_join_hint(const c::HintInfo &)const override{throw std::logic_error("unexpected hint diagnostic");}
    void join_hint_not_supported(const c::HintInfo &,const std::string &)const override{throw std::logic_error("unexpected hint diagnostic");}
    void hint_overridden(const c::HintInfo &)const override{throw std::logic_error("unexpected hint diagnostic");}
};
class Backend final:public e::SparkPlannerBackend {
    using GCArgs=std::tuple<cppgc::Member<const c::HintErrorHandler>>;
    friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access){return {access.member(make<HintHandler>())};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args)){}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest)const override{throw std::logic_error("no aggregate provider in Join fixture");}
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &)const override{throw std::logic_error("no normalizer in Join fixture");}
    e::PlanningBorrow<const c::Literal> default_literal(const c::Expression::Ptr &key)const override{check(key->data_type()==d::LogicalType::INTEGER,"fixture integer default");return make<c::Literal>(d::Value::INTEGER(0));}
    bool hash_key_supported(const c::Expression::Ptr &)const override{return true;}
    bool orderable_keys(const c::Expression::Children &)const override{return true;}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{return c::CurrentAccess::get().local(fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<cppgc::Member<const c::HintErrorHandler>> fields_;
};
auto attr(const char *name,const d::LogicalType &type=d::LogicalType::INTEGER){return make<c::AttributeReference>(name,type);}
d::unique_ptr<d::LogicalOperator> values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &attribute:output)types.push_back(attribute->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"fixture row layout");d::vector<d::unique_ptr<d::Expression>> items;
        for(size_t i=0;i<row.size();++i){auto literal=d::make_uniq<d::BoundConstantExpression>(row[i]);literal->SetReturnType(types[i]);items.push_back(std::move(literal));}
        expressions.push_back(std::move(items));}
    const auto index=allocate();auto result=d::make_uniq<d::LogicalExpressionGet>(index,std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}
auto execute(d::Connection &con,d::unique_ptr<d::LogicalOperator> plan){plan->ResolveOperatorTypes();auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));result->Complete();if(result->HasError())result->ThrowError();return result;}
std::vector<std::string> bag(d::QueryResult &result){std::vector<std::string> rows;for(size_t r=0;r<result.RowCount();++r){std::string row;
    for(size_t c=0;c<result.ColumnCount();++c){if(c)row+='|';auto value=result.Collection().GetValue(c,r);row+=value.IsNull()?"NULL":value.ToString();}rows.push_back(row);}std::sort(rows.begin(),rows.end());return rows;}
void expect(d::QueryResult &result,std::vector<std::string> rows){
    std::sort(rows.begin(),rows.end());auto actual=bag(result);
    if(actual!=rows){std::string message="native join row bag differs: actual ";for(const auto &row:actual)message+="["+row+"]";
        message+=" expected ";for(const auto &row:rows)message+="["+row+"]";throw std::runtime_error(message);}
}
d::unique_ptr<d::LogicalOperator> region(d::Connection &con,e::SparkPlan::Ptr plan,e::SparkPlan::Ptr left,e::SparkPlan::Ptr right,Rows lrows,Rows rrows){
    auto binder=d::Binder::CreateBinder(*con.context);lemo::NativeTaskRegionOptions options;
    options.binder=binder.get();options.allocate_index=[&]{return binder->GenerateTableIndex();};
    lemo::NativeTaskInputBinding l{left,[=](d::Connection &,const auto &allocate){return values(left->output(),lrows,allocate);}};
    lemo::NativeTaskInputBinding r{right,[=](d::Connection &,const auto &allocate){return values(right->output(),rrows,allocate);}};
    return lemo::compile_native_task_region(con,plan,{l,r},options);
}
void run(){
    d::DuckDB db(nullptr);d::Connection con(db);
    phase = "binary string keys and effective collation across profiles";
    for (const auto dialect : {lemo::SqlDialect::Default, lemo::SqlDialect::Spark, lemo::SqlDialect::Postgres}) {
        d::Connection session(db);
        if (dialect != lemo::SqlDialect::Default) lemo::configure_binding_dialect(session, dialect);
        auto x = attr("x", d::LogicalType::VARCHAR), y = attr("y", d::LogicalType::VARCHAR);
        auto lhs = make<Input>(Attrs{x}), rhs = make<Input>(Attrs{y});
        auto join = make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{x}, e::SparkPlan::Expressions{y},
            make<c::Inner>(), c::BuildRight, std::nullopt, lhs, rhs);
        const auto missing = d::Value(d::LogicalType::VARCHAR);
        const Rows strings{{d::Value("A")}, {d::Value("a")}, {d::Value(" a")}, {d::Value("a ")}, {missing}};
        const Rows probe{{d::Value("a")}, {missing}};
        auto rows = execute(session, region(session, join, lhs, rhs, strings, probe));
        expect(*rows, {"a|a"});
        check(!session.Query("SET SESSION default_collation='nocase'")->HasError(), "Join collation fixture");
        auto folded = execute(session, region(session, join, lhs, rhs, strings, probe));
        expect(*folded, {"A|a", "a|a"});
    }
    phase = "ordinary Join cases";
    auto a=attr("a"),lv=attr("lv"),b=attr("b"),rv=attr("rv");
    auto left=make<Input>(Attrs{a,lv}),right=make<Input>(Attrs{b,rv});
    auto null=d::Value(d::LogicalType::INTEGER);
    Rows lrows{{1,10},{1,20},{2,30},{null,40},{3,null}},rrows{{1,15},{1,25},{2,null},{null,50},{4,60}};
    Attrs combined{a,lv,b,rv};lemo::CatalystExpressionCompiler compiler(con,c::AttributeSeq(combined));
    auto condition=compiler.bind_comparison(make<c::LessThan>(lv,rv));
    struct Case{c::JoinType::Ptr type;std::vector<std::string> rows;};
    const std::vector<std::string> matched{"1|10|1|15","1|10|1|25","1|20|1|25"};
    auto lout=matched;lout.insert(lout.end(),{"2|30|NULL|NULL","NULL|40|NULL|NULL","3|NULL|NULL|NULL"});
    auto rout=matched;rout.insert(rout.end(),{"NULL|NULL|2|NULL","NULL|NULL|NULL|50","NULL|NULL|4|60"});
    auto full=lout;full.insert(full.end(),{"NULL|NULL|2|NULL","NULL|NULL|NULL|50","NULL|NULL|4|60"});
    std::vector<Case> cases{{make<c::Inner>(),matched},{make<c::LeftOuter>(),lout},
        {make<c::RightOuter>(),rout},{make<c::FullOuter>(),full},
        {make<c::LeftSemi>(),{"1|10","1|20"}},{make<c::LeftAnti>(),{"2|30","NULL|40","3|NULL"}}};
    for(const auto &test:cases)for(bool merge:{false,true}){
        e::SparkPlan::Ptr plan;
        if(merge)plan=make<j::SortMergeJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},test.type,condition,left,right);
        else plan=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},test.type,c::BuildRight,condition,left,right);
        plan=make<e::exchange::EnsureRequirements>()->apply(plan);
        auto native=region(con,plan,left,right,lrows,rrows);
        if(!plan->output_ordering().empty())check(native->type==d::LogicalOperatorType::LOGICAL_PROJECTION && native->children[0]->type==d::LogicalOperatorType::LOGICAL_ORDER_BY,"native join must restore declared ordering");
        auto result=execute(con,std::move(native));expect(*result,test.rows);
        if(merge && dynamic_cast<const c::Inner *>(&*test.type))
            for(size_t row=1;row<result->RowCount();++row)check(result->Collection().GetValue(0,row-1).GetValue<int>()<=result->Collection().GetValue(0,row).GetValue<int>(),"SMJ output ascending order is actually executed");
    }
    for(const auto &test:cases){
        if(c::LeftExistence::unapply(test.type))continue; // Source disallows building left for these HashJoin modes.
        auto build_left=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},test.type,c::BuildLeft,condition,left,right);
        auto result=execute(con,region(con,build_left,left,right,lrows,rrows));expect(*result,test.rows);
    }
    // Left-only ON must not discard preserved rows. FALSE/NULL are not matches.
    auto false_condition=make<c::Literal>(d::Value::BOOLEAN(false));
    auto make_left=[&](c::Expression::Ptr on){return make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},make<c::LeftOuter>(),c::BuildRight,on,left,right);};
    auto result=execute(con,region(con,make_left(false_condition),left,right,lrows,rrows));
    expect(*result,{"1|10|NULL|NULL","1|20|NULL|NULL","2|30|NULL|NULL","NULL|40|NULL|NULL","3|NULL|NULL|NULL"});
    auto only_left=compiler.bind_comparison(make<c::GreaterThan>(lv,make<c::Literal>(d::Value::INTEGER(15))));
    result=execute(con,region(con,make_left(only_left),left,right,lrows,rrows));
    check(result->RowCount()==6,"left-only ON preserves false and unknown input rows as unmatched");
    auto greater=compiler.bind_comparison(make<c::GreaterThan>(lv,rv));
    auto arbitrary=make<c::Or>(condition,greater);
    result=execute(con,region(con,make_left(arbitrary),left,right,lrows,rrows));
    check(result->RowCount()==7,"arbitrary OR remains part of complete outer ON matching");
    auto projected=make<e::ProjectExec>(e::ProjectExec::NamedList{make<c::Alias>(lv,"value"),rv},make_left(condition));
    auto filtered=make<e::FilterExec>(make<c::IsNotNull>(rv),projected);
    result=execute(con,region(con,filtered,left,right,lrows,rrows));expect(*result,{"10|15","10|25","20|25"});
    auto null_on=make<c::Literal>(d::Value(d::LogicalType::BOOLEAN));
    result=execute(con,region(con,make_left(null_on),left,right,lrows,rrows));check(result->RowCount()==5,"NULL ON preserves left rows");
    for(const auto &test:cases){
        auto plan=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},test.type,c::BuildRight,condition,left,right);
        result=execute(con,region(con,plan,left,right,lrows,{}));
        const bool preserved=dynamic_cast<const c::LeftOuter *>(&*test.type) || dynamic_cast<const c::FullOuter *>(&*test.type) || dynamic_cast<const c::LeftAnti *>(&*test.type);
        check(result->RowCount()==(preserved?5:0),"empty RHS join semantics");
    }
    for(const auto &test:cases){
        auto plan=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},test.type,c::BuildRight,condition,left,right);
        result=execute(con,region(con,plan,left,right,{},rrows));
        const bool preserved=dynamic_cast<const c::RightOuter *>(&*test.type) || dynamic_cast<const c::FullOuter *>(&*test.type);
        check(result->RowCount()==(preserved?5:0),"empty LHS join semantics");
    }
    c::SortOrder::Ordering order{make<c::SortOrder>(a,c::SortDirection::ascending())};
    auto ordered_left=make<e::SortExec>(order,false,left);
    auto ordered_join=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},make<c::Inner>(),c::BuildRight,std::nullopt,ordered_left,right);
    auto ordered_native=region(con,ordered_join,left,right,lrows,rrows);
    check(ordered_native->type==d::LogicalOperatorType::LOGICAL_PROJECTION && ordered_native->children[0]->type==d::LogicalOperatorType::LOGICAL_ORDER_BY,"SHJ streamed ordering gets native output Order");
    result=execute(con,std::move(ordered_native));check(result->RowCount()==5,"ordered SHJ includes ordinary key-two match without residual");
    auto nocase=d::LogicalType::VARCHAR_COLLATION("nocase");auto ck=attr("ck",nocase),dk=attr("dk",nocase);
    auto coll_left=make<Input>(Attrs{ck}),coll_right=make<Input>(Attrs{dk});
    auto coll_join=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{ck},e::SparkPlan::Expressions{dk},make<c::Inner>(),c::BuildRight,std::nullopt,coll_left,coll_right);
    result=execute(con,region(con,coll_join,coll_left,coll_right,{{d::Value("A")},{d::Value("b")}},{{d::Value("a")}}));
    expect(*result,{"A|a"});
    auto exists=make<c::AttributeReference>("exists",d::LogicalType::BOOLEAN,false);
    auto existence_type=make<c::ExistenceJoin>(exists);
    for(bool merge:{false,true}){
        e::SparkPlan::Ptr existence;
        if(merge)existence=make<j::SortMergeJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},existence_type,condition,left,right);
        else existence=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},existence_type,c::BuildRight,condition,left,right);
        existence=make<e::exchange::EnsureRequirements>()->apply(existence);
        result=execute(con,region(con,existence,left,right,lrows,rrows));
        expect(*result,{"1|10|true","1|20|true","2|30|false","NULL|40|false","3|NULL|false"});
        for(size_t row=0;row<result->RowCount();++row)check(!result->Collection().GetValue(2,row).IsNull(),"existence output must be two-valued");
        result=execute(con,region(con,existence,left,right,lrows,{}));
        expect(*result,{"1|10|false","1|20|false","2|30|false","NULL|40|false","3|NULL|false"});
        result=execute(con,region(con,existence,left,right,{},rrows));check(result->RowCount()==0,"empty existence LHS");
    }
    auto filtered_existence=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},existence_type,c::BuildRight,condition,left,right);
    auto semi_from_exists=make<e::ProjectExec>(e::ProjectExec::NamedList{a,lv},make<e::FilterExec>(exists,filtered_existence));
    result=execute(con,region(con,semi_from_exists,left,right,lrows,rrows));expect(*result,{"1|10","1|20"});
    auto anti_from_exists=make<e::ProjectExec>(e::ProjectExec::NamedList{a,lv},make<e::FilterExec>(make<c::Not>(exists),filtered_existence));
    result=execute(con,region(con,anti_from_exists,left,right,lrows,rrows));expect(*result,{"2|30","NULL|40","3|NULL"});
    auto no_condition_exists=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},existence_type,c::BuildRight,std::nullopt,left,right);
    result=execute(con,region(con,no_condition_exists,left,right,lrows,rrows));
    expect(*result,{"1|10|true","1|20|true","2|30|true","NULL|40|false","3|NULL|false"});
    for(auto predicate:{make<c::Literal>(d::Value::BOOLEAN(false)),make<c::Literal>(d::Value(d::LogicalType::BOOLEAN))}){
        auto never_exists=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},existence_type,c::BuildRight,predicate,left,right);
        result=execute(con,region(con,never_exists,left,right,lrows,rrows));
        expect(*result,{"1|10|false","1|20|false","2|30|false","NULL|40|false","3|NULL|false"});
    }
    auto single=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},make<c::LeftSingle>(),c::BuildRight,condition,left,right);
    result=execute(con,region(con,single,left,right,lrows,{{1,15},{2,null},{null,50},{4,60}}));
    expect(*result,{"1|10|1|15","1|20|NULL|NULL","2|30|NULL|NULL","NULL|40|NULL|NULL","3|NULL|NULL|NULL"});
    result=execute(con,region(con,single,left,right,{{1,20}},rrows));expect(*result,{"1|20|1|25"});
    rejects([&]{execute(con,region(con,single,left,right,{{1,10}},rrows));},"More than one row");
    result=execute(con,region(con,single,left,right,lrows,{}));check(result->RowCount()==5,"single with empty RHS preserves every LHS row");
    result=execute(con,region(con,single,left,right,{},rrows));check(result->RowCount()==0,"single empty LHS");
    auto off=con.Query("SET scalar_subquery_error_on_multiple_rows=false");if(off->HasError())off->ThrowError();
    rejects([&]{region(con,single,left,right,lrows,rrows);},"LeftSingle requires native scalar_subquery_error_on_multiple_rows");
    auto on=con.Query("SET scalar_subquery_error_on_multiple_rows=true");if(on->HasError())on->ThrowError();
    phase="broadcast hash Task compilation";
    for(const auto &test:cases){
        if(dynamic_cast<const c::FullOuter *>(&*test.type))continue;
        const auto side=dynamic_cast<const c::RightOuter *>(&*test.type)?c::BuildLeft:c::BuildRight;
        auto probe=make<j::BroadcastHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},test.type,side,condition,left,right);
        const auto build_index=side==c::BuildLeft?0:1;
        auto mode=cast<const c::BroadcastDistribution>(probe->required_child_distribution()[build_index])->mode();
        auto broadcast_input=make<Input>(build_index==0?left->output():right->output(),make<c::BroadcastPartitioning>(mode));
        e::SparkPlan::Ptr l=build_index==0?broadcast_input:make<Input>(left->output(),make<c::UnknownPartitioning>(7));
        e::SparkPlan::Ptr r=build_index==1?broadcast_input:make<Input>(right->output(),make<c::UnknownPartitioning>(9));
        auto plan=make<j::BroadcastHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},test.type,side,condition,l,r);
        result=execute(con,region(con,plan,l,r,lrows,rrows));expect(*result,test.rows);
        const auto &stream=build_index==0?rrows:lrows;Rows first{stream[0],stream[1]},second{stream[2],stream[3],stream[4]};
        std::vector<std::string> accumulated;
        for(const auto &part:std::vector<Rows>{first,second}){
            auto partial=execute(con,region(con,plan,l,r,build_index==0?lrows:part,build_index==1?rrows:part));
            auto values=bag(*partial);accumulated.insert(accumulated.end(),values.begin(),values.end());
        }
        auto expected=test.rows;std::sort(accumulated.begin(),accumulated.end());std::sort(expected.begin(),expected.end());
        check(accumulated==expected,"BHJ streamed partitions remain independently executable");
    }
    for(const auto &type:std::vector<c::JoinType::Ptr>{make<c::LeftSingle>(),existence_type}){
        auto probe=make<j::BroadcastHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},type,c::BuildRight,condition,left,right);
        auto mode=cast<const c::BroadcastDistribution>(probe->required_child_distribution()[1])->mode();
        auto full_right=make<Input>(Attrs{b,rv},make<c::BroadcastPartitioning>(mode));
        auto plan=make<j::BroadcastHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},type,c::BuildRight,condition,left,full_right);
        if(dynamic_cast<const c::LeftSingle *>(&*type)){
            result=execute(con,region(con,plan,left,full_right,{{1,20}},rrows));expect(*result,{"1|20|1|25"});
            rejects([&]{execute(con,region(con,plan,left,full_right,{{1,10}},rrows));},"More than one row");
        }else{result=execute(con,region(con,plan,left,full_right,lrows,rrows));expect(*result,{"1|10|true","1|20|true","2|30|false","NULL|40|false","3|NULL|false"});}
    }
    auto anti_probe=make<j::BroadcastHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},make<c::LeftAnti>(),c::BuildRight,std::nullopt,left,right,true);
    auto anti_mode=cast<const c::BroadcastDistribution>(anti_probe->required_child_distribution()[1])->mode();
    auto anti_right=make<Input>(Attrs{b,rv},make<c::BroadcastPartitioning>(anti_mode));
    auto null_aware=make<j::BroadcastHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},make<c::LeftAnti>(),c::BuildRight,std::nullopt,left,anti_right,true);
    Rows null_aware_left{{1,10},{2,20},{null,30},{3,null}};
    result=execute(con,region(con,null_aware,left,anti_right,null_aware_left,{}));expect(*result,{"1|10","2|20","NULL|30","3|NULL"});
    result=execute(con,region(con,null_aware,left,anti_right,null_aware_left,{{2,100}}));expect(*result,{"1|10","3|NULL"});
    result=execute(con,region(con,null_aware,left,anti_right,null_aware_left,{{null,100}}));check(result->RowCount()==0,"RHS NULL eliminates all null-aware anti output");
    result=execute(con,region(con,null_aware,left,anti_right,null_aware_left,{{2,100},{null,200}}));check(result->RowCount()==0,"mixed RHS NULL also eliminates unmatched keys");
    result=execute(con,region(con,null_aware,left,anti_right,null_aware_left,{{1,100},{1,200}}));expect(*result,{"2|20","3|NULL"});
    phase="logical JoinSelection through native Task";
    {
        e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
        auto strategy=make<e::JoinSelection>(config,make<Backend>());
        auto logical_left=make<c::LocalRelation>(Attrs{a,lv}),logical_right=make<c::LocalRelation>(Attrs{b,rv});
        auto equality=compiler.bind_equality(make<c::EqualTo>(a,b));
        auto logical=make<c::Join>(logical_left,logical_right,make<c::LeftOuter>(),
            make<c::And>(equality,condition),c::JoinHint{{},c::HintInfo{c::BROADCAST}});
        auto candidate=strategy->apply(logical).at(0);
        check(bool(cast<const j::BroadcastHashJoinExec>(candidate)),"explicit LP hint selects BHJ");
        auto prepared=make<e::exchange::EnsureRequirements>()->apply(candidate->with_new_children({left,right}));
        auto input_left=prepared->children()[0],input_right=prepared->children()[1];
        auto result=execute(con,region(con,prepared,input_left,input_right,lrows,rrows));expect(*result,lout);
        auto anti_logical=make<c::Join>(logical_left,logical_right,make<c::LeftAnti>(),
            make<c::Or>(equality,make<c::IsNull>(equality)),c::JoinHint::NONE);
        candidate=strategy->apply(anti_logical).at(0);
        check(cast<const j::BroadcastHashJoinExec>(candidate)->is_null_aware_anti_join(),"LP extractor selects specialized NAAJ");
        prepared=make<e::exchange::EnsureRequirements>()->apply(candidate->with_new_children({left,right}));
        input_left=prepared->children()[0];input_right=prepared->children()[1];
        result=execute(con,region(con,prepared,input_left,input_right,null_aware_left,{}));expect(*result,{"1|10","2|20","NULL|30","3|NULL"});
        result=execute(con,region(con,prepared,input_left,input_right,null_aware_left,{{null,100}}));check(result->RowCount()==0,"selected NAAJ retains NULL-aware native result");
    }
    phase="broadcast nested-loop local partition domains";
    Rows broadcast_lrows{{1,10},{2,20},{null,30}},broadcast_rrows{{10,15},{20,25},{30,5}};
    const auto identity=c::IdentityBroadcastMode::instance();
    auto broadcast_left=make<Input>(Attrs{a,lv},make<c::BroadcastPartitioning>(identity));
    auto broadcast_right=make<Input>(Attrs{b,rv},make<c::BroadcastPartitioning>(identity));
    auto stream_left=make<Input>(Attrs{a,lv},make<c::UnknownPartitioning>(7));
    auto stream_right=make<Input>(Attrs{b,rv},make<c::UnknownPartitioning>(9));
    struct BroadcastCase{c::JoinType::Ptr type;c::BuildSide side;std::vector<std::string> rows;};
    const std::vector<std::string> cross_matches{"1|10|10|15","1|10|20|25","2|20|20|25"};
    auto left_answer=cross_matches;left_answer.push_back("NULL|30|NULL|NULL");
    auto right_answer=cross_matches;right_answer.push_back("NULL|NULL|30|5");
    std::vector<BroadcastCase> broadcast_cases{{make<c::Inner>(),c::BuildLeft,cross_matches},{make<c::Inner>(),c::BuildRight,cross_matches},
        {make<c::LeftOuter>(),c::BuildRight,left_answer},{make<c::RightOuter>(),c::BuildLeft,right_answer},
        {make<c::LeftSemi>(),c::BuildRight,{"1|10","2|20"}},{make<c::LeftAnti>(),c::BuildRight,{"NULL|30"}}};
    for(const auto &test:broadcast_cases){
        const bool build_left=test.side==c::BuildLeft;
        e::SparkPlan::Ptr l=build_left?broadcast_left:stream_left,r=build_left?stream_right:broadcast_right;
        auto plan=make<j::BroadcastNestedLoopJoinExec>(l,r,test.side,test.type,condition);
        std::vector<std::string> accumulated;
        const Rows &stream_rows=build_left?broadcast_rrows:broadcast_lrows;
        const std::vector<Rows> partitions{{stream_rows[0]},{stream_rows[1],stream_rows[2]}};
        for(const auto &partition:partitions){
            auto partial=execute(con,region(con,plan,l,r,build_left?broadcast_lrows:partition,build_left?partition:broadcast_rrows));
            auto part=bag(*partial);accumulated.insert(accumulated.end(),part.begin(),part.end());
        }
        auto expected=test.rows;std::sort(accumulated.begin(),accumulated.end());std::sort(expected.begin(),expected.end());
        check(accumulated==expected,"two independent streamed partitions plus complete broadcast give exact BNLJ result bag");
        auto no_on=make<j::BroadcastNestedLoopJoinExec>(l,r,test.side,test.type,std::nullopt);
        auto no_on_result=execute(con,region(con,no_on,l,r,broadcast_lrows,broadcast_rrows));
        const auto no_on_count=dynamic_cast<const c::LeftSemi *>(&*test.type)?3:dynamic_cast<const c::LeftAnti *>(&*test.type)?0:9;
        check(no_on_result->RowCount()==static_cast<size_t>(no_on_count),"keyless BNLJ without ON preserves its JoinType");
        auto empty_build=execute(con,region(con,no_on,l,r,build_left?Rows{}:broadcast_lrows,build_left?broadcast_rrows:Rows{}));
        const bool preserved=dynamic_cast<const c::LeftOuter *>(&*test.type) || dynamic_cast<const c::RightOuter *>(&*test.type) || dynamic_cast<const c::LeftAnti *>(&*test.type);
        check(empty_build->RowCount()==(preserved?3:0),"BNLJ empty broadcast semantics");
        for(auto predicate:{make<c::Literal>(d::Value::BOOLEAN(false)),make<c::Literal>(d::Value(d::LogicalType::BOOLEAN))}){
            auto no_match=make<j::BroadcastNestedLoopJoinExec>(l,r,test.side,test.type,predicate);
            auto no_match_result=execute(con,region(con,no_match,l,r,broadcast_lrows,broadcast_rrows));
            check(no_match_result->RowCount()==(preserved?3:0),"BNLJ FALSE/UNKNOWN ON is applied inside the join");
        }

    }
    for(const auto &type:std::vector<c::JoinType::Ptr>{make<c::FullOuter>(),make<c::RightOuter>(),make<c::LeftSemi>()}){
        const auto side=dynamic_cast<const c::LeftSemi *>(&*type)?c::BuildLeft:c::BuildRight;
        e::SparkPlan::Ptr l=side==c::BuildLeft?broadcast_left:stream_left,r=side==c::BuildLeft?stream_right:broadcast_right;
        auto global=make<j::BroadcastNestedLoopJoinExec>(l,r,side,type,condition);
        rejects([&]{region(con,global,l,r,broadcast_lrows,broadcast_rrows);},"global build-match coordination");
    }
    for(const auto &type:std::vector<c::JoinType::Ptr>{make<c::LeftSingle>(),existence_type}){
        auto keyless=make<j::BroadcastNestedLoopJoinExec>(stream_left,broadcast_right,c::BuildRight,type,condition);
        if(dynamic_cast<const c::LeftSingle *>(&*type)) {
            rejects([&]{execute(con,region(con,keyless,stream_left,broadcast_right,broadcast_lrows,broadcast_rrows));},"More than one row");
        } else {
            auto actual=execute(con,region(con,keyless,stream_left,broadcast_right,broadcast_lrows,broadcast_rrows));
            expect(*actual,{"1|10|true","2|20|true","NULL|30|false"});
        }
    }
    phase="native Boolean quantified mark truth table";
    auto nullable_mark=make<c::AttributeReference>("membership",d::LogicalType::BOOLEAN,true);
    auto membership=compiler.bind_comparison(make<c::EqualTo>(a,b));
    auto value_join=make<j::BroadcastNestedLoopJoinExec>(stream_left,broadcast_right,c::BuildRight,
        make<c::NullableMarkJoin>(nullable_mark),membership);
    auto value_result=execute(con,region(con,value_join,stream_left,broadcast_right,
        {{1,10},{2,20},{null,30}},{{1,15},{null,25}}));
    expect(*value_result,{"1|10|true","2|20|NULL","NULL|30|NULL"});
    value_result=execute(con,region(con,value_join,stream_left,broadcast_right,
        {{1,10},{null,30}},{}));
    expect(*value_result,{"1|10|false","NULL|30|false"});
    auto row_comparison=make<c::And>(membership,compiler.bind_comparison(make<c::EqualTo>(lv,rv)));
    auto row_join=make<j::BroadcastNestedLoopJoinExec>(stream_left,broadcast_right,c::BuildRight,
        make<c::NullableMarkJoin>(nullable_mark),row_comparison);
    value_result=execute(con,region(con,row_join,stream_left,broadcast_right,
        {{1,10},{2,20},{null,30}},{{1,10},{2,null}}));
    expect(*value_result,{"1|10|true","2|20|NULL","NULL|30|NULL"});
    auto no_broadcast=make<j::BroadcastNestedLoopJoinExec>(stream_left,stream_right,c::BuildRight,make<c::Inner>(),condition);
    rejects([&]{region(con,no_broadcast,stream_left,stream_right,broadcast_lrows,broadcast_rrows);},"unmet physical");
    phase="CartesianProduct without condition";
    auto cross=make<j::CartesianProductExec>(left,right,std::nullopt);
    auto cross_native=region(con,cross,left,right,{{1,10},{2,20},{null,30}},{{10,15},{20,25}});
    check(cross_native->type==d::LogicalOperatorType::LOGICAL_PROJECTION && cross_native->children[0]->type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT,"conditionless Cartesian uses native CrossProduct");
    result=execute(con,std::move(cross_native));check(result->RowCount()==6,"Cartesian row multiplicity includes NULL rows");
    phase="CartesianProduct predicate";
    auto cross_pred=make<j::CartesianProductExec>(left,right,condition);
    result=execute(con,region(con,cross_pred,left,right,{{1,10},{2,20},{null,30}},{{10,15},{20,25}}));
    expect(*result,{"1|10|10|15","1|10|20|25","2|20|20|25"});
    for(auto predicate:{make<c::Literal>(d::Value::BOOLEAN(false)),make<c::Literal>(d::Value(d::LogicalType::BOOLEAN))}){
        auto rejected=make<j::CartesianProductExec>(left,right,predicate);
        result=execute(con,region(con,rejected,left,right,lrows,rrows));check(result->RowCount()==0,"Cartesian FALSE/NULL excludes every pair");
    }
    result=execute(con,region(con,cross,left,right,{},rrows));check(result->RowCount()==0,"empty Cartesian LHS");
    result=execute(con,region(con,cross,left,right,lrows,{}));check(result->RowCount()==0,"empty Cartesian RHS");
    phase="CartesianProduct mixed types";
    auto string_value=attr("string_value",d::LogicalType::VARCHAR);auto string_input=make<Input>(Attrs{string_value});
    auto mixed_cross=make<j::CartesianProductExec>(left,string_input,std::nullopt);
    result=execute(con,region(con,mixed_cross,left,string_input,{{1,10}},{{d::Value("native")}}));expect(*result,{"1|10|native"});
    phase="CartesianProduct generated RHS";
    auto tag=attr("tag"),noise=attr("noise",d::LogicalType::DOUBLE);auto generated=make<Input>(Attrs{tag,noise});
    auto generated_cross=make<j::CartesianProductExec>(left,generated,std::nullopt);
    uint64_t generated_index=3000;lemo::NativeTaskRegionOptions generated_options;generated_options.allocate_index=[&]{return d::TableIndex(generated_index++);};
    lemo::NativeTaskInputBinding original_input{left,[&](d::Connection &,const auto &allocate){return values(left->output(),{{1,10},{2,20},{3,30}},allocate);}};
    lemo::NativeTaskInputBinding generated_input{generated,[&](d::Connection &cx,const auto &allocate)->d::unique_ptr<d::LogicalOperator>{
        d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
        for(int i=0;i<2;++i){
            d::vector<d::unique_ptr<d::Expression>> row;row.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(i)));
            row.push_back(lemo::bind_native_scalar(cx,"main","random",{}));expressions.push_back(std::move(row));
        }
        const auto index=allocate();auto native=d::make_uniq<d::LogicalExpressionGet>(index,d::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::DOUBLE},std::move(expressions));
        native->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return native;
    }};
    result=execute(con,lemo::compile_native_task_region(con,generated_cross,{original_input,generated_input},generated_options));
    check(result->RowCount()==6,"generated Cartesian RHS produces all pairs");
    std::optional<double> first_values[2];int occurrences[2]={0,0};
    for(size_t row=0;row<result->RowCount();++row){
        const auto label=result->Collection().GetValue(2,row).GetValue<int>();const auto value=result->Collection().GetValue(3,row).GetValue<double>();
        check(label>=0 && label<2,"native RHS label preserved");
        if(first_values[label])check(*first_values[label]==value,"non-deterministic RHS row is reused across left rows");else first_values[label]=value;
        ++occurrences[label];
    }
    check(occurrences[0]==3 && occurrences[1]==3,"each generated RHS row reused once for every left row");
    phase="observable Join predicates";
    auto ddl=con.Query("CREATE SEQUENCE fixture_join_sequence START 1");if(ddl->HasError())ddl->ThrowError();
    auto pair_count=con.Query("SELECT l.k FROM (VALUES (1,0),(2,1)) l(k,v) JOIN (VALUES (1),(1),(1)) r(k) ON l.k=r.k AND __internal_barrier(nextval('fixture_join_sequence') + l.v > 0)");
    pair_count->Complete();if(pair_count->HasError())pair_count->ThrowError();check(pair_count->RowCount()==3,"native barrier fixture matches three pairs");
    auto sequence=con.Query("SELECT currval('fixture_join_sequence')");sequence->Complete();if(sequence->HasError())sequence->ThrowError();
    check(sequence->Collection().GetValue(0,0).GetValue<int64_t>()==3,"native observable ON must remain in pair domain through planning and optimizer");
    auto seed=lemo::bind_native_callable(con,"main","setseed",c::AnnotatedType(d::LogicalType::DOUBLE));
    auto double_value=compiler.bind_cast(make<c::Cast>(lv,d::LogicalType::DOUBLE));
    auto seed_call=make<c::ApplyFunctionExpression>(seed,c::Expression::Children{double_value});
    auto volatile_on=make<c::IsNull>(seed_call);
    check(!volatile_on->deterministic(),"setseed ON retains native volatility");
    auto volatile_join=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},make<c::Inner>(),c::BuildRight,volatile_on,left,right);
    auto volatile_native=region(con,volatile_join,left,right,{{1,0}},{{1,10},{1,20},{1,30}});
    const auto &conditions=volatile_native->children[0]->Cast<d::LogicalComparisonJoin>().conditions;
    check(conditions.size()==2 && d::ExpressionBarrier::Contains(conditions[1].GetJoinExpression()),"observable ON carries native optimizer barrier");
    result=execute(con,std::move(volatile_native));check(result->RowCount()==3,"volatile native ON executes with all matching pairs");
    auto message=attr("message",d::LogicalType::VARCHAR);auto error_left=make<Input>(Attrs{a,message});
    auto error_fn=lemo::bind_native_callable(con,"main","error",c::AnnotatedType(d::LogicalType::VARCHAR));
    auto error_call=make<c::ApplyFunctionExpression>(error_fn,c::Expression::Children{message});
    auto error_on=make<c::IsNull>(error_call);
    auto error_join=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},make<c::Inner>(),c::BuildRight,error_on,error_left,right);
    result=execute(con,region(con,error_join,error_left,right,{{1,d::Value("fixture_join_error")}},{{2,30}}));
    check(result->RowCount()==0,"throwing single-side ON is not evaluated outside candidate key matches");
    rejects([&]{execute(con,region(con,error_join,error_left,right,{{1,d::Value("fixture_join_error")}},{{1,30}}));},"fixture_join_error");
    auto ambiguous=make<Input>(Attrs{a,rv});
    auto ambiguous_join=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{a},make<c::Inner>(),c::BuildRight,std::nullopt,left,ambiguous);
    rejects([&]{region(con,ambiguous_join,left,ambiguous,lrows,rrows);},"ambiguous shared ExprIds");
    auto string_key=attr("string_key",d::LogicalType::VARCHAR);auto string_right=make<Input>(Attrs{string_key,rv});
    auto mismatched=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{string_key},make<c::Inner>(),c::BuildRight,std::nullopt,left,string_right);
    rejects([&]{region(con,mismatched,left,string_right,lrows,{{d::Value("1"),15}});},"matching resolved native types");
    auto misplaced=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{b},e::SparkPlan::Expressions{b},make<c::Inner>(),c::BuildRight,std::nullopt,left,right);
    rejects([&]{region(con,misplaced,left,right,lrows,rrows);},"references escape");
    auto stale_order=make<c::SortOrder>(a,c::SortDirection::ascending(),c::NullOrdering::nulls_first(),c::Expression::Children{},c::NativeOrderingBinding{d::LogicalType::INTEGER,d::LogicalType::VARCHAR});
    auto stale_left=make<Input>(Attrs{a,lv},c::SinglePartition::instance(),c::SortOrder::Ordering{stale_order});
    auto stale_join=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},make<c::Inner>(),c::BuildRight,std::nullopt,stale_left,right);
    rejects([&]{region(con,stale_join,stale_left,right,lrows,rrows);},"Native order");
    auto multi_left=make<Input>(Attrs{a,lv},make<c::UnknownPartitioning>(7));
    auto unmet=make<j::ShuffledHashJoinExec>(e::SparkPlan::Expressions{a},e::SparkPlan::Expressions{b},make<c::Inner>(),c::BuildRight,std::nullopt,multi_left,right);
    rejects([&]{region(con,unmet,multi_left,right,lrows,rrows);},"unmet physical");
}
}
int main(){lemo::test::initialize_planner_conf();try{lemo::test::physical::owner_run([]{run();});std::cout<<"Native shuffled join Task compilation passed\n";}catch(const std::exception &error){std::cerr<<phase<<": "<<error.what()<<'\n';return 1;}}
