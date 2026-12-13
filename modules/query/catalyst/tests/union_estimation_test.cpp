#include "gtest_runner.hpp"
#include "planner_conf_fixture.hpp"
#include <utility>
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/union_estimation.hpp"
#include <cmath>
#include <iostream>
#include <limits>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
namespace c=lemo::catalyst;namespace d=duckdb;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected Union statistics error");}
class Source final:public c::LeafNode {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<std::vector<cppgc::Member<const c::Attribute>>,c::StatisticsStored,int,std::vector<bool>,bool> fields;};friend struct lemo::catalyst::NodeFactory<Source>;
    static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,Attributes output,c::Statistics statistics){auto origin=capture_origin();auto children=prepare_children(access,Children{});return {std::move(origin),std::move(children),{c::FieldCodec<Attributes>::store(access,std::move(output)),c::FieldCodec<c::Statistics>::store(access,std::move(statistics)),0,std::vector<bool>{},false}};}
public:
    Source(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=lemo::execution::CurrentAccess::get();return c::FieldRead<std::vector<cppgc::Member<const c::Attribute>>>::read(access,fields_.get<0>());}
    c::Statistics stats(const c::StatisticsOptions &options)const override{++fields_.get<2>();fields_.get<3>().push_back(options.cbo_enabled);if(fields_.get<4>())throw std::runtime_error("child stats failed");auto access=lemo::execution::CurrentAccess::get();return c::FieldRead<c::StatisticsStored>::read(access,fields_.get<1>());}
    std::string node_name()const override{return "UnionStatisticalSource";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    int reads()const{return fields_.get<2>();}const std::vector<bool> &flags()const{return fields_.get<3>();}void fail(bool value)const{fields_.get<4>()=value;}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf");auto access=lemo::execution::CurrentAccess::get();return make_node<Source>(output(),c::FieldRead<c::StatisticsStored>::read(access,fields_.get<1>()));}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf");return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &other)const override{return this==&other;}size_t parameter_hash()const override{return 0;}
private:mutable c::PlanningFields<std::vector<cppgc::Member<const c::Attribute>>,c::StatisticsStored,int,std::vector<bool>,bool> fields_;
};
auto attr(const char *name,const d::LogicalType &type=d::LogicalType::INTEGER,bool nullable=true){return make_node<c::AttributeReference>(name,type,nullable);}
c::ColumnStat bounds(d::Value min,d::Value max,std::optional<c::BigInt> nulls={}){c::ColumnStat s;s.min=std::move(min);s.max=std::move(max);s.null_count=std::move(nulls);s.distinct_count=9;s.avg_len=4;s.max_len=8;s.histogram=c::Histogram{3,{{1,9,3}}};s.version=7;return s;}
auto source(c::AttributePtr a,c::ColumnStat stat,c::BigInt bytes=1024,std::optional<c::BigInt> rows=c::BigInt(2)){
    return make_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(bytes,rows,c::AttributeMap<c::ColumnStat>({{a,stat}}),true));
}
c::StatisticsOptions cbo(){c::StatisticsOptions options;options.cbo_enabled=true;return options;}
c::ColumnStat union_column(const c::Statistics &stats,const c::Attribute &attribute){return stats.attribute_stats.get(attribute).value();}
void source_positions_and_independence(){
    auto a=attr("first",d::LogicalType::INTEGER,false),b=attr("different_name",d::LogicalType::INTEGER,true);
    auto left=source(a,bounds(d::Value::INTEGER(1),d::Value::INTEGER(4),1));
    auto right=source(b,bounds(d::Value::INTEGER(3),d::Value::INTEGER(6),2));
    auto u=make_node<c::Union>(left,right);auto stats=u->stats(cbo());
    c::ColumnStat expected;expected.min=d::Value::INTEGER(1);expected.max=d::Value::INTEGER(6);expected.null_count=3;
    check(stats==c::Statistics(2048,4,c::AttributeMap<c::ColumnStat>({{u->output()[0],expected}})),"source Union sums bytes/rows and merges only positional min/max/nullCount");
    check(u->output()[0]->expr_id()==a->expr_id() && u->output()[0]->name()=="first" && u->output()[0]->nullable(),"merged facts attach to first-child output identity with OR nullability");
    check(!stats.attribute_stats.contains(*b) && !stats.is_runtime,"no RHS identity or runtime leaks");
    auto projected_alias=make_node<c::Alias>(u->output()[0],"projected_union");
    auto projected=make_node<c::Project>(c::Project::ProjectList{projected_alias},u);
    const auto projected_stats=projected->stats(cbo());
    check(projected_stats.size_in_bytes==48 && projected_stats.row_count==4 && projected_stats.attribute_stats.get(*projected_alias->to_attribute()).value()==expected,
        "Union -> Project CBO consumes exact output identity and independently merged facts");
    auto grouped=make_node<c::Aggregate>(c::Expression::Children{projected->output()[0]},c::Aggregate::AggregateList{projected->output()[0]},projected);
    check(grouped->stats(cbo())==c::Statistics(48),"Aggregate cannot fabricate NDV from Union bounds/nullCount and retains source size-only fallback");
    for(bool flag:left->flags())check(flag,"CBO context reaches every repeated child stats read");
    auto by_name=make_node<c::Union>(c::LogicalPlan::Children{left,right},true,false);
    check(by_name->stats(cbo()).attribute_stats.get(*a).value()==expected,"estimator remains positional; byName does not reorder unlowered inputs");
    auto only_null=bounds(d::Value::INTEGER(3),d::Value::INTEGER(6),2);only_null.min.reset();
    auto incomplete=make_node<c::Union>(left,source(b,only_null))->stats(cbo());
    c::ColumnStat nulls;nulls.null_count=3;
    check(incomplete.attribute_stats.get(*a).value()==nulls,"missing one bound removes min/max independently of nullCount");
    auto no_null=bounds(d::Value::INTEGER(3),d::Value::INTEGER(6));
    auto bounded=make_node<c::Union>(left,source(b,no_null))->stats(cbo());expected.null_count.reset();
    check(bounded.attribute_stats.get(*a).value()==expected,"missing nullCount preserves complete min/max only");
    auto unknown=source(b,bounds(d::Value::INTEGER(3),d::Value::INTEGER(6),2),1024,{});
    auto unknown_stats=make_node<c::Union>(left,unknown)->stats(cbo());
    expected.null_count=3;
    check(!unknown_stats.row_count && unknown_stats.attribute_stats.get(*a).value()==expected,"missing rowCount does not prevent column estimation or force fallback");
    auto no_facts=make_node<Source>(c::LogicalPlan::Attributes{b},c::Statistics(1024,2));
    check(make_node<c::Union>(left,no_facts)->stats(cbo()).attribute_stats.size()==0,"missing whole column fact removes both independent summaries");
    auto d1=attr("d1",d::LogicalType::DOUBLE),d2=attr("d2",d::LogicalType::DOUBLE);
    auto reverse=make_node<c::Union>(source(d1,bounds(d::Value::DOUBLE(5),d::Value::DOUBLE(4),2)),source(d2,bounds(d::Value::DOUBLE(2),d::Value::DOUBLE(7),2)))->stats(cbo());
    check(union_column(reverse,*d1).min==d::Value::DOUBLE(2) && union_column(reverse,*d1).max==d::Value::DOUBLE(7),"source reverse min/max input is not rejected or normalized");
}
void native_type_domain(){
    std::vector<d::LogicalType> types{d::LogicalType::TINYINT,d::LogicalType::SMALLINT,d::LogicalType::INTEGER,d::LogicalType::BIGINT,
        d::LogicalType::UTINYINT,d::LogicalType::USMALLINT,d::LogicalType::UINTEGER,d::LogicalType::UBIGINT,d::LogicalType::HUGEINT,d::LogicalType::UHUGEINT,
        d::LogicalType::FLOAT,d::LogicalType::DOUBLE,d::LogicalType::DECIMAL(5,2),d::LogicalType::DECIMAL(38,0),d::LogicalType::DATE,
        d::LogicalType::TIMESTAMP,d::LogicalType::TIMESTAMP_S,d::LogicalType::TIMESTAMP_MS,d::LogicalType::TIMESTAMP_NS,
        d::LogicalType::TIMESTAMP_TZ,d::LogicalType::TIMESTAMP_TZ_NS};
    for(const auto &type:types){
        auto a=attr("a",type),b=attr("b",type);
        auto low=d::Value::Numeric(type,int64_t(1)),four=d::Value::Numeric(type,int64_t(4)),two=d::Value::Numeric(type,int64_t(2)),high=d::Value::Numeric(type,int64_t(6));
        auto stats=make_node<c::Union>(source(a,bounds(low,four)),source(b,bounds(two,high)))->stats(cbo());
        auto column=union_column(stats,*a);check(column.min==low && column.max==high,"native scalar ordering merges typed numerical/date/timestamp/decimal bounds");
    }
    auto a=attr("a",d::LogicalType::INTERVAL),b=attr("b",d::LogicalType::INTERVAL);
    auto interval=make_node<c::Union>(source(a,bounds(d::Value::INTERVAL(0,1,0),d::Value::INTERVAL(0,4,0))),source(b,bounds(d::Value::INTERVAL(0,2,0),d::Value::INTERVAL(0,6,0))))->stats(cbo());
    check(union_column(interval,*a).max==d::Value::INTERVAL(0,6,0),"ANSI interval family is adapted to native interval ordering");
    auto ua=attr("u1",d::LogicalType::UBIGINT),ub=attr("u2",d::LogicalType::UBIGINT);
    auto low=d::Value::UBIGINT(std::numeric_limits<uint64_t>::max()-1),high=d::Value::UBIGINT(std::numeric_limits<uint64_t>::max());
    auto unsigned_stats=make_node<c::Union>(source(ua,bounds(low,low)),source(ub,bounds(high,high)))->stats(cbo());
    check(union_column(unsigned_stats,*ua).min==low && union_column(unsigned_stats,*ua).max==high,"uint64 bound precision is never lost through Double");
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::VARCHAR,d::LogicalType::BOOLEAN,d::LogicalType::TIME}){
        auto x=attr("x",type),y=attr("y",type);c::ColumnStat s;s.null_count=2;
        s.min=d::Value::INTEGER(1);s.max=d::Value::INTEGER(2); // Deliberately unusable min/max, outside type eligibility.
        auto skipped=make_node<c::Union>(source(x,s),source(y,s))->stats(cbo());
        c::ColumnStat expected;expected.null_count=4;
        check(union_column(skipped,*x)==expected,"unsupported min/max type still merges nullCount without comparison");
    }
}
void native_floating_order(){
    auto a=attr("a",d::LogicalType::DOUBLE),b=attr("b",d::LogicalType::DOUBLE);
    auto nan=d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN());
    auto stats=make_node<c::Union>(source(a,bounds(nan,nan)),source(b,bounds(d::Value::DOUBLE(1),d::Value::DOUBLE(2))))->stats(cbo());
    check(union_column(stats,*a).min==d::Value::DOUBLE(1) && std::isnan(union_column(stats,*a).max->GetValue<double>()),"native NaN ordering remains in DuckDB");
    auto zeros=make_node<c::Union>(source(a,bounds(d::Value::DOUBLE(-0.0),d::Value::DOUBLE(-0.0))),source(b,bounds(d::Value::DOUBLE(0.0),d::Value::DOUBLE(0.0))))->stats(cbo());
    check(std::signbit(union_column(zeros,*a).min->GetValue<double>()) && std::signbit(union_column(zeros,*a).max->GetValue<double>()),"strict comparator keeps first equal signed-zero bound");
}
void bigints_empty_and_errors(){
    auto a=attr("a"),b=attr("b"),cattr=attr("c"),dattr=attr("d");c::BigInt huge=c::BigInt(1)<<100;
    c::ColumnStat n;n.null_count=huge;
    auto repeated=source(a,n,huge,huge);
    auto triple=make_node<c::Union>(c::LogicalPlan::Children{repeated,repeated,repeated})->stats(cbo());
    check(triple.size_in_bytes==huge*3 && triple.row_count==huge*3 && union_column(triple,*a).null_count==huge*3,"source repeats every occurrence and preserves BigInt sums");
    auto empty=make_node<c::Union>(c::LogicalPlan::Children{});
    check(c::UnionEstimation::estimate(*empty,cbo()).value()==c::Statistics(0,0),"constructor-domain empty children follow empty sums, not resolved-plan acceptance");
    auto zero_columns=make_node<c::Union>(make_node<Source>(c::LogicalPlan::Attributes{},c::Statistics(0,0)),make_node<Source>(c::LogicalPlan::Attributes{},c::Statistics(0,0)));
    check(zero_columns->stats(cbo())==c::Statistics(0,0),"zero-column/zero-byte Union has no extra minimum-byte clamp");
    auto s1=bounds(d::Value::INTEGER(1),d::Value::INTEGER(4)),s2=bounds(d::Value::BIGINT(2),d::Value::BIGINT(6));
    auto l=make_node<Source>(c::LogicalPlan::Attributes{a,cattr},c::Statistics(100,2,c::AttributeMap<c::ColumnStat>({{a,s1},{cattr,s1}})));
    auto r=make_node<Source>(c::LogicalPlan::Attributes{b,dattr},c::Statistics(100,2,c::AttributeMap<c::ColumnStat>({{b,s2},{dattr,s1}})));
    rejects([&]{make_node<c::Union>(l,r)->stats(cbo());},"bound value type differs");
    check(l->reads()==6 && r->reads()==6,"source filters every column before first native comparison; no opportunistic casts");
    auto missing=make_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(100,2));missing->fail(true);
    rejects([&]{make_node<c::Union>(missing,repeated)->stats(cbo());},"child stats failed");
}
}

TEST(CatalystUnionEstimation, SourcePositionsAndIndependence) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        source_positions_and_independence();
    });
}

TEST(CatalystUnionEstimation, NativeTypeDomain) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        native_type_domain();
    });
}

TEST(CatalystUnionEstimation, NativeFloatingOrder) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        native_floating_order();
    });
}

TEST(CatalystUnionEstimation, BigintsEmptyAndErrors) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        bigints_empty_and_errors();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
