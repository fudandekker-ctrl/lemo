#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/join_estimation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <limits>
#include <cmath>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using c::PlanningOwnerAccess;using c::CurrentAccess;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}

using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Entries=c::AttributeMap<c::ColumnStat>::Entries;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected Join statistics error");}
class EventState final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<std::vector<std::string>>fields;};friend struct c::NodeFactory<EventState>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{std::vector<std::string>{}}};}
public:
    EventState(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void append(std::string value)const{fields_.get<0>().push_back(std::move(value));}
    void clear()const{fields_.get<0>().clear();}
    std::vector<std::string> values()const{return fields_.get<0>();}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
private:mutable c::PlanningFields<std::vector<std::string>>fields_;
};
class Source final:public c::LeafNode {
    using OutputStored=typename c::FieldCodec<Attributes>::Stored;
    using KeysStored=c::StoredDistinctKeys;
    using Values=std::tuple<OutputStored,c::StatisticsStored,KeysStored,int,int,bool,bool,std::string,cppgc::Member<const EventState>>;
    struct GCArgs{PreparedOrigin origin;c::LeafLike<c::LogicalPlan>::PreparedChildren children;Values fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes output,c::Statistics stats,c::DistinctKeys keys={}){
        auto origin=capture_origin();auto children=prepare_children(access,{});
        KeysStored stored_keys;for(const auto &key:keys)stored_keys.insert(c::FieldCodec<c::ExpressionSet>::store(access,key));
        return {std::move(origin),std::move(children),{c::FieldCodec<Attributes>::store(access,std::move(output)),c::FieldCodec<c::Statistics>::store(access,std::move(stats)),std::move(stored_keys),0,0,false,false,{}, {}}};
    }
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();return c::FieldRead<OutputStored>::read(access,fields_.get<0>());}
    c::Statistics stats(const c::StatisticsOptions &)const override{++fields_.get<3>();auto access=CurrentAccess::get();auto events=access.local(fields_.get<8>());if(events)events->append(fields_.get<7>()+".stats");if(fields_.get<5>())throw std::runtime_error(fields_.get<7>()+" statistics failed");return c::FieldRead<c::StatisticsStored>::read(access,fields_.get<1>());}
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions &options)const override{++fields_.get<4>();auto access=CurrentAccess::get();auto events=access.local(fields_.get<8>());if(events)events->append(fields_.get<7>()+".keys");if(fields_.get<6>())throw std::runtime_error(fields_.get<7>()+" keys failed");return options.propagate_distinct_keys_enabled?keys_value():c::DistinctKeys{};}
    void set_events(c::PlanningBorrow<const EventState> events)const{auto access=CurrentAccess::get();fields_.get<8>()=access.member(events);}
    void set_name(std::string name)const{fields_.get<7>()=std::move(name);}
    void set_fail_stats(bool fail)const{fields_.get<5>()=fail;}
    void set_fail_keys(bool fail)const{fields_.get<6>()=fail;}
    std::string node_name()const override{return "JoinStatsSource";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children)const override{auto access=CurrentAccess::get();return make<Source>(output(),c::FieldRead<c::StatisticsStored>::read(access,fields_.get<1>()),keys_value());}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    bool same_parameters(const LogicalPlan &other)const override{return this==&other;}
    size_t parameter_hash()const override{return 0;}
private:
    c::DistinctKeys keys_value()const{auto access=CurrentAccess::get();c::DistinctKeys result;for(const auto &key:fields_.get<2>())result.insert(c::FieldRead<c::ExpressionSetStored>::read(access,key));return result;}
    mutable c::PlanningFields<OutputStored,c::StatisticsStored,KeysStored,int,int,bool,bool,std::string,cppgc::Member<const EventState>>fields_;
};
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER){return make<c::AttributeReference>(name,std::move(type));}
c::ColumnStat column(c::BigInt ndv,int lo,int hi){c::ColumnStat stat;stat.distinct_count=std::move(ndv);stat.min=d::Value::INTEGER(lo);stat.max=d::Value::INTEGER(hi);stat.null_count=0;stat.avg_len=4;stat.max_len=4;return stat;}
auto source(c::BigInt rows,Entries entries,c::DistinctKeys keys={}){c::LogicalPlan::Attributes output;for(const auto &entry:entries)output.push_back(entry.first);return make<Source>(output,c::Statistics(999,rows,c::AttributeMap<c::ColumnStat>(entries),true),std::move(keys));}
c::StatisticsOptions cbo(){c::StatisticsOptions options;options.cbo_enabled=true;options.distinct_keys.default_literal=closure<c::DefaultLiteralFactory>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &){return make<c::Literal>(d::Value::INTEGER(0));});return options;}
auto join(Plan left,Plan right,c::JoinType::Ptr type,std::optional<Expr> condition={}){return make<c::Join>(std::move(left),std::move(right),std::move(type),std::move(condition));}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    Expr eq(Expr left,Expr right,bool safe=false){return compiler.bind_equality(safe?c::PlanningBorrow<const c::BinaryComparison>(make<c::EqualNullSafe>(left,right)):c::PlanningBorrow<const c::BinaryComparison>(make<c::EqualTo>(left,right)));}
    c::Statistics estimate(const c::PlanningBorrow<const c::Join> &plan){auto direct=c::JoinEstimation::estimate(*plan,cbo());check(direct && plan->stats(cbo())==*direct,"Join direct estimate and BasicStats visitor agree");check(!direct->is_runtime,"Join creates nonruntime Statistics");return *direct;}
};
void source_fixtures(Fixture &f){
    auto a=attr("a"),b=attr("b"),c=attr("c"),dcol=attr("d"),e=attr("e");
    const auto ca=column(5,1,5),cb=column(5,5,9),cc=column(2,1,2),cd=column(3,2,4),ce=column(2,2,3);
    auto left=source(5,{{a,ca},{b,cb}}),right=source(3,{{c,cc},{dcol,cd}}),third=source(2,{{c,cc},{e,ce}});
    auto cross=f.estimate(join(left,right,make<c::Cross>()));
    check(cross.row_count==15 && cross.size_in_bytes==360 && cross.attribute_stats.get(*b)==cb,"source keyless cartesian fixture");
    auto disjoint=f.eq(b,dcol);
    auto empty=f.estimate(join(left,right,make<c::Inner>(),disjoint));
    check(empty.row_count==0 && empty.size_in_bytes==1 && empty.attribute_stats.size()==0,"source disjoint Inner clears stats");
    auto lo=f.estimate(join(left,right,make<c::LeftOuter>(),disjoint));
    auto null_right=lo.attribute_stats.get(*c).value();
    check(lo.row_count==5 && lo.size_in_bytes==120 && lo.attribute_stats.get(*a)==ca && null_right.distinct_count==0 && null_right.null_count==5 && !null_right.min && !null_right.max && null_right.avg_len==4 && null_right.max_len==4,"source disjoint LeftOuter pads right null column stats");
    auto ro=f.estimate(join(left,right,make<c::RightOuter>(),disjoint));
    check(ro.row_count==3 && ro.size_in_bytes==72 && ro.attribute_stats.get(*c)==cc && ro.attribute_stats.get(*a)->null_count==3 && ro.attribute_stats.get(*a)->distinct_count==0,"source disjoint RightOuter pads left");
    auto fo=f.estimate(join(left,right,make<c::FullOuter>(),disjoint));
    check(fo.row_count==8 && fo.size_in_bytes==192 && fo.attribute_stats.get(*a)->null_count==3 && fo.attribute_stats.get(*c)->null_count==5 && fo.attribute_stats.get(*a)->distinct_count==5,"source disjoint FullOuter adds opposite-side nulls");
    auto inner=f.estimate(join(left,right,make<c::Inner>(),f.eq(a,c)));
    check(inner.row_count==3 && inner.size_in_bytes==72 && inner.attribute_stats.get(*a)->distinct_count==2 && inner.attribute_stats.get(*a)->min==cc.min && inner.attribute_stats.get(*a)->max==cc.max && inner.attribute_stats.get(*b)->distinct_count==3 && inner.attribute_stats.get(*dcol)==cd,"source inner NDV and non-key scaling fixture");
    auto multi=f.estimate(join(left,third,make<c::Inner>(),make<c::And>(f.eq(a,c),f.eq(b,e))));
    check(multi.row_count==0,"source disjoint second key terminates cardinality");
    auto multi_right=source(2,{{c,cc},{e,ce}});
    auto multi_input=source(5,{{a,ca},{b,column(5,2,6)}});
    auto multi_select=f.estimate(join(multi_input,multi_right,make<c::Inner>(),make<c::And>(f.eq(a,c),f.eq(b,e))));
    check(multi_select.row_count==2 && multi_select.size_in_bytes==48 && multi_select.attribute_stats.get(*a)->distinct_count==2 && multi_select.attribute_stats.get(*b)->distinct_count==2,
        "multi-key cardinality uses minimum estimate, and every intersected key pair is updated");
    auto outer_left=f.estimate(join(third,right,make<c::LeftOuter>(),f.eq(e,dcol)));
    check(outer_left.row_count==2 && outer_left.size_in_bytes==48 && outer_left.attribute_stats.get(*e)==ce && outer_left.attribute_stats.get(*dcol)->max==ce.max,"source partial LeftOuter keeps preserved-side stats");
    auto outer_right=f.estimate(join(right,third,make<c::RightOuter>(),f.eq(dcol,e)));
    check(outer_right.row_count==2 && outer_right.attribute_stats.get(*e)==ce && outer_right.attribute_stats.get(*dcol)->max==ce.max,"source partial RightOuter fixture");
    auto outer_full=f.estimate(join(third,right,make<c::FullOuter>(),f.eq(e,dcol)));
    check(outer_full.row_count==3 && outer_full.size_in_bytes==72 && outer_full.attribute_stats.get(*dcol)==cd && outer_full.attribute_stats.get(*e)==ce,"source partial FullOuter propagates all input stats");
    for(auto type:std::vector<c::JoinType::Ptr>{make<c::LeftSemi>(),make<c::LeftAnti>()}){
        auto stats=f.estimate(join(right,third,type,f.eq(dcol,e)));
        check(stats.row_count==3 && stats.size_in_bytes==48 && stats.attribute_stats.get(*dcol)==cd,"source semi/anti rebuild size using all left rows and facts");
    }
}
void histogram_fixtures(Fixture &f){
    auto run=[&](c::Histogram lh,c::Histogram rh,int minimum,int maximum,int ndv,int rows){
        auto a=attr("left_hist"),b=attr("right_hist");
        auto stat=[&](const c::Histogram &hist){int64_t count=0;for(size_t i=0;i<hist.bins.size();++i)if(i==0 || hist.bins[i].hi!=hist.bins[i-1].hi)count+=hist.bins[i].ndv;auto result=column(count,minimum,maximum);result.histogram=hist;return result;};
        auto left=source(static_cast<int64_t>(lh.height*lh.bins.size()),{{a,stat(lh)}}),right=source(static_cast<int64_t>(rh.height*rh.bins.size()),{{b,stat(rh)}});
        for(bool reverse:{false,true}){
            auto stats=f.estimate(reverse?join(right,left,make<c::Inner>(),f.eq(b,a)):join(left,right,make<c::Inner>(),f.eq(a,b)));
            check(stats.row_count==rows && stats.size_in_bytes==16*rows,"source complete histogram cardinality fixture and reversed sides");
            for(auto key:{a,b}){auto value=stats.attribute_stats.get(*key).value();check(value.distinct_count==ndv && value.min==d::Value::INTEGER(minimum) && value.max==d::Value::INTEGER(maximum) && value.null_count==0 && value.avg_len==4 && value.max_len==4,"source histogram key NDV/range/length");}
            check(stats.attribute_stats.get(*a)->histogram==lh && stats.attribute_stats.get(*b)->histogram==rh,"each side retains its own original histogram");
        }
    };
    run({300,{{10,30,10},{30,60,30}}},{100,{{0,50,50},{50,100,40}}},10,60,38,1200);
    run({300,{{50,60,10},{60,75,3}}},{100,{{0,50,50},{50,100,40}}},50,75,12,1410);
    run({300,{{30,30,1},{30,30,1},{30,60,30}}},{100,{{0,50,50},{50,100,40}}},30,60,29,1800);
    run({300,{{30,30,1},{30,60,30}}},{100,{{0,50,50},{50,50,1}}},30,50,21,2000);
    run({300,{{30,30,1},{30,60,30}}},{150,{{0,30,30},{30,30,1}}},30,30,1,48050);
}
void source_edges(Fixture &f){
    auto a=attr("a"),b=attr("b");
    for(bool lu:{false,true})for(bool ru:{false,true}){
        auto left=source(5,{{a,column(1,1,10)}},lu?c::DistinctKeys{c::ExpressionSet({a})}:c::DistinctKeys{});
        auto right=source(3,{{b,column(1,1,10)}},ru?c::DistinctKeys{c::ExpressionSet({b})}:c::DistinctKeys{});
        auto stats=f.estimate(join(left,right,make<c::Inner>(),f.eq(a,b)));
        const int expected=lu&&ru?3:lu?3:ru?5:15;
        check(stats.row_count==expected,"source initial uniqueness cardinality upper bound");
        const auto no_stats_left = source(5, {{a, {}}}, lu ? c::DistinctKeys{c::ExpressionSet({a})} : c::DistinctKeys{});
        const auto no_stats_right = source(3, {{b, {}}}, ru ? c::DistinctKeys{c::ExpressionSet({b})} : c::DistinctKeys{});
        const auto pair = join(no_stats_left, no_stats_right, make<c::Inner>(), f.eq(a,b));
        check(c::JoinEstimation::has_key_evidence(*pair, cbo()) == (lu || ru),
            "either matching distinct key provides evidence without column counts");
        auto disabled = cbo();
        disabled.distinct_keys.propagate_distinct_keys_enabled = false;
        check(!c::JoinEstimation::has_key_evidence(*pair, disabled), "disabled uniqueness cannot justify a new branch");
    }
    auto left=source(5,{{a,column(5,1,5)}}),right=source(3,{{b,column(2,1,2)}});
    auto safe=f.estimate(join(left,right,make<c::Inner>(),f.eq(a,b,true)));
    check(safe.row_count==15 && safe.attribute_stats.get(*a)==column(5,1,5),"NULL-safe generated keys do not masquerade as AttributeReference statistics keys");
    auto computed_key=make<c::Coalesce>(c::Expression::Children{a,make<c::Literal>(d::Value::INTEGER(0))});
    check(f.estimate(join(left,right,make<c::Inner>(),f.eq(computed_key,b))).row_count==15,"computed join keys remain outside source NDV eligibility");
    auto zero=source(0,{{a,column(0,1,2)}});
    auto keyless=f.estimate(join(zero,right,make<c::LeftOuter>()));
    check(keyless.row_count==0 && keyless.size_in_bytes==1 && keyless.attribute_stats.size()==2,"keyless Outer zero rows still propagate all original stats");
    auto unknown=make<Source>(c::LogicalPlan::Attributes{a},c::Statistics(100));
    auto unknown_right=make<Source>(c::LogicalPlan::Attributes{b},c::Statistics(0));
    auto fallback=join(unknown,unknown_right,make<c::Inner>(),f.eq(a,b));
    check(!c::JoinEstimation::estimate(*fallback,cbo()) && fallback->stats(cbo())==c::Statistics(100),"source missing-row CBO fallback is strictly size-only");
    auto unsupported=join(left,right,make<c::LeftSingle>(),f.eq(a,b));
    check(!c::JoinEstimation::estimate(*unsupported,cbo()) && unsupported->stats(cbo())==c::Statistics(999*999),"unsupported CBO join does not fabricate row count in fallback");
    auto lstat=column(5,1,5),rstat=column(2,1,2);lstat.avg_len=2;lstat.max_len=9;rstat.avg_len=5;rstat.max_len=7;lstat.version=7;rstat.version=8;
    auto lengths=f.estimate(join(source(5,{{a,lstat}}),source(3,{{b,rstat}}),make<c::Inner>(),f.eq(a,b)));
    check(lengths.attribute_stats.get(*a)->avg_len==3 && lengths.attribute_stats.get(*a)->max_len==7 && lengths.attribute_stats.get(*a)->version==2,"source new key statistics intersect lengths and reset catalog version");
    lstat.avg_len.reset();rstat.max_len.reset();
    auto missing_lengths=f.estimate(join(source(5,{{a,lstat}}),source(3,{{b,rstat}}),make<c::Inner>(),f.eq(a,b)));
    check(!missing_lengths.attribute_stats.get(*a)->avg_len && !missing_lengths.attribute_stats.get(*a)->max_len,"either missing side makes the corresponding new length unknown");
    lstat.avg_len=rstat.avg_len=std::numeric_limits<int64_t>::max();
    auto wrapped=f.estimate(join(source(5,{{a,lstat}}),source(3,{{b,rstat}}),make<c::Inner>(),f.eq(a,b)));
    check(wrapped.attribute_stats.get(*a)->avg_len==-1,"Scala Long length sum wraps before division without C++ signed overflow");
    auto events=make<EventState>();left->set_events(events);right->set_events(events);left->set_name("left");right->set_name("right");
    auto semi=join(left,right,make<c::LeftSemi>(),f.eq(a,b));
    c::JoinEstimation::estimate(*semi,cbo());
    check(events->values()==std::vector<std::string>({"left.stats","right.stats","left.stats","left.stats"}),"source CBO semi constructor eagerly reads both sides, then validates and rereads left");
    right->set_fail_stats(true);
    rejects([&]{c::JoinEstimation::estimate(*semi,cbo());},"right statistics failed");
    right->set_fail_stats(false);events->clear();left->set_fail_keys(true);
    auto zero_left=source(0,{{a,column(0,1,2)}});zero_left->set_fail_keys(true);zero_left->set_name("zero");
    rejects([&]{c::JoinEstimation::estimate(*join(zero_left,right,make<c::Inner>(),f.eq(a,b)),cbo());},"zero keys failed");
    left->set_fail_keys(false);left->set_events({});right->set_events({});
    auto unique_left=source(5,{{a,column(5,1,5)}},{c::ExpressionSet({a})});
    right->set_fail_keys(true);right->set_name("right");
    rejects([&]{c::JoinEstimation::estimate(*join(unique_left,right,make<c::Inner>(),f.eq(a,b)),cbo());},"right keys failed");
    right->set_fail_keys(false);
    auto s=attr("s",d::LogicalType::VARCHAR),t=attr("t",d::LogicalType::VARCHAR);auto empty_strings=column(0,0,0);empty_strings.min.reset();empty_strings.max.reset();empty_strings.null_count=3;
    auto stop_left=source(5,{{a,column(2,1,2)},{s,empty_strings}}),stop_right=source(3,{{b,column(2,3,4)},{t,empty_strings}});
    auto early=f.estimate(join(stop_left,stop_right,make<c::Inner>(),make<c::And>(f.eq(a,b),f.eq(s,t))));
    check(early.row_count==0 && early.attribute_stats.size()==0,"disjoint first pair stops before a later pair's undefined NDV quotient");
    rejects([&]{c::JoinEstimation::estimate(*join(stop_left,stop_right,make<c::Inner>(),f.eq(s,t)),cbo());},"division by zero");
    auto repeated=attr("repeated"),first=attr("first"),last=attr("last");
    auto repeated_left=source(10,{{repeated,column(10,1,10)}}),repeated_right=source(5,{{first,column(3,1,3)},{last,column(3,4,6)}});
    auto overwritten=f.estimate(join(repeated_left,repeated_right,make<c::Inner>(),make<c::And>(f.eq(repeated,first),f.eq(repeated,last))));
    check(overwritten.row_count==5 && overwritten.attribute_stats.get(*repeated)->min==d::Value::INTEGER(4) &&
        overwritten.attribute_stats.get(*repeated)->max==d::Value::INTEGER(6) && overwritten.attribute_stats.get(*first)->max==d::Value::INTEGER(3),
        "each pair reads original statistics and repeated left key takes the last structural-map update");
}
void typed_single_rows(Fixture &f){
    std::vector<d::Value> values{d::Value::BOOLEAN(true),d::Value::TINYINT(1),d::Value::SMALLINT(1),d::Value::INTEGER(1),d::Value::BIGINT(1),
        d::Value::FLOAT(1),d::Value::DOUBLE(1),d::Value("1.25").DefaultCastAs(d::LogicalType::DECIMAL(18,2)),d::Value("text"),
        d::Value::BLOB_RAW(std::string("a\0b",3)),d::Value("2020-01-01").DefaultCastAs(d::LogicalType::DATE),
        d::Value("2020-01-01 00:00:01").DefaultCastAs(d::LogicalType::TIMESTAMP)};
    for(const auto &value:values){
        auto left_key=attr("left",value.type()),right_key=attr("right",value.type());
        auto stat=column(1,0,0);stat.min=value;stat.max=value;
        auto stats=f.estimate(join(source(1,{{left_key,stat}}),source(1,{{right_key,stat}}),make<c::Inner>(),f.eq(left_key,right_key)));
        check(stats.row_count==1 && stats.attribute_stats.get(*left_key)==stat && stats.attribute_stats.get(*right_key)==stat,
            "source twelve-type single-row equality matrix retains original Cartesian-equal statistics");
    }
}
void arithmetic(){
    check(c::EstimationUtils::ceil_count_ratio(10,3)==4 && c::EstimationUtils::ceil_count_ratio(-10,3)==-3,"decimal count quotient rounds before ceil with signed source behavior");
    c::BigInt huge=1;for(int i=0;i<400;++i)huge*=10;
    check(c::EstimationUtils::ceil_count_ratio(huge,2)==huge/2,"count quotient never converts numerator through Double");
    c::EstimationUtils::DecimalSum sum;sum.add(1.0);sum.add(1e-17);check(sum.ceil()==2,"histogram term accumulation is decimal, not Double addition");
    c::EstimationUtils::DecimalSum even;even.add(1e34);even.add(5);even.add(-1e34);check(even.ceil()==0,"fixed 34-digit context rounds half-even toward even lower digit");
    c::EstimationUtils::DecimalSum odd;odd.add(1e34);odd.add(15);odd.add(-1e34);check(odd.ceil()==20,"fixed context rounds odd tie upward before later cancellation");
    rejects([&]{c::EstimationUtils::ceil_count_ratio(1,0);},"division by zero");
    rejects([&]{sum.add(std::numeric_limits<double>::infinity());},"non-finite statistics ratio");
    const auto nulls=c::EstimationUtils::null_column_stat(d::LogicalType::VARCHAR,7);
    check(nulls.distinct_count==0 && nulls.null_count==7 && nulls.avg_len==24 && nulls.max_len==24 && !nulls.min && !nulls.histogram,"null column default width comes from native tuple layout");
}
}

TEST(CatalystJoinEstimation, SourceFixtures) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        Fixture fixture;
        source_fixtures(fixture);
    });
}

TEST(CatalystJoinEstimation, HistogramFixtures) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        Fixture fixture;
        histogram_fixtures(fixture);
    });
}

TEST(CatalystJoinEstimation, SourceEdges) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        Fixture fixture;
        source_edges(fixture);
    });
}

TEST(CatalystJoinEstimation, TypedSingleRows) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        Fixture fixture;
        typed_single_rows(fixture);
    });
}

TEST(CatalystJoinEstimation, Arithmetic) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        Fixture fixture;
        arithmetic();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
