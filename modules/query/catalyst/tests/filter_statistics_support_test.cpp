#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/column_stats_map.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/value_interval.hpp"
#include <cmath>
#include <iostream>
#include <limits>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}

namespace c=lemo::catalyst;namespace d=duckdb;
void check(bool b,const char *m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected support-contract error");}
auto attr(const char *name){return make_node<c::AttributeReference>(name,d::LogicalType::INTEGER);}
auto number(int32_t n){return make_node<c::Literal>(d::Value::INTEGER(n));}
void column_map_source_facts(){
    auto a=attr("no_distinct"),b=attr("no_null_count"),cattr=attr("no_bounds"),missing=attr("missing");
    c::ColumnStat no_distinct;no_distinct.min=d::Value::INTEGER(1);no_distinct.max=d::Value::INTEGER(10);no_distinct.null_count=0;
    c::ColumnStat no_null;no_null.distinct_count=2;no_null.min=d::Value::BOOLEAN(false);no_null.max=d::Value::BOOLEAN(true);
    c::ColumnStat no_bounds;no_bounds.distinct_count=1;no_bounds.null_count=1;
    c::ColumnStatsMap map(c::AttributeMap<c::ColumnStat>({{a,no_distinct},{b,no_null},{cattr,no_bounds}}));
    check(!map.has_distinct_count(*a) && map.has_distinct_count(*b) && map.has_distinct_count(*cattr),"source FilterEstimationSuite distinct-count gates");
    check(!map.has_count_stats(*a) && !map.has_count_stats(*b) && map.has_count_stats(*cattr),"source FilterEstimationSuite paired-count gates");
    check(map.has_min_max_stats(*a) && map.has_min_max_stats(*b) && !map.has_min_max_stats(*cattr),"source FilterEstimationSuite min/max gates");
    check(!map.contains(*missing) && !map.get(*missing),"missing key remains unknown");
    rejects([&]{map.at(*missing);},"optional");
    c::ColumnStat erased;map.update(a,erased);
    check(map.contains(*a) && !map.has_min_max_stats(*a) && !map.has_count_stats(*a),"overlay replaces whole stat rather than fieldwise filling from original");
    EXPECT_THROW(map.update(c::AttributePtr{}, erased), std::invalid_argument);
    check(map.at(*a)==erased && map.contains(*b),"rejected null update leaves prior overlay and original facts intact");
}
void column_map_updates_and_scaling(){
    auto a=attr("original"),added=attr("added");
    auto renamed=c::CurrentAccess::get().cast<const c::Attribute>(a->with_name("renamed"));
    c::ColumnStat original;original.distinct_count=50;original.null_count=20;original.min=d::Value::INTEGER(1);original.max=d::Value::INTEGER(100);original.avg_len=4;original.version=7;
    c::ColumnStatsMap map(c::AttributeMap<c::ColumnStat>({{a,original}}));
    auto updated=original;updated.distinct_count=10;updated.null_count=8;updated.min=d::Value::INTEGER(12);updated.avg_len=8;updated.histogram=c::Histogram{2,{{12,30,10}}};
    map.update(renamed,updated);map.update(added,updated);
    check(map.at(*a)==updated && map.get(*renamed)==map.get(*a) && map.contains(*added),"overlay identity is ExprId, including renamed representative and added-only keys");
    auto out=map.output_column_stats(100,33);
    auto scaled=out.get(*a).value();
    check(out.size()==1 && !out.contains(*added) && out.iterator()[0].first==a,"output iterates originals only and retains original Attribute pointer");
    check(scaled.distinct_count==17 && scaled.null_count==7 && scaled.min==d::Value::INTEGER(12) && scaled.avg_len==8 && scaled.histogram==updated.histogram && scaled.version==7,
        "old count numerator drives scaling while updated noncount fields survive");
    check(map.at(*a).distinct_count==10 && map.output_column_stats(100,33).get(*a).value()==scaled,"output scaling never mutates overlay");
    check(map.output_column_stats(100,200).get(*a).value()==updated,"row growth preserves updated facts without scaling");
    check(map.output_column_stats(100,0).size()==1 && map.output_column_stats(100,0).get(*a)->distinct_count==0,"map does not own FilterEstimation's separate zero-output map clearing");
    updated.distinct_count=1;updated.null_count=0;map.update(a,updated);
    check(map.output_column_stats(100,33).get(*a)->distinct_count==1 && map.output_column_stats(100,33).get(*a)->null_count==0,"updated <=1 counts are not rescaled");
    updated.distinct_count.reset();map.update(a,updated);
    check(!map.output_column_stats(100,33).get(*a)->distinct_count,"updated unknown does not refill original NDV");
    c::ColumnStat unknown;unknown.null_count=0;c::ColumnStatsMap unknown_map(c::AttributeMap<c::ColumnStat>({{a,unknown}}));
    updated.distinct_count=10;unknown_map.update(a,updated);
    check(unknown_map.output_column_stats(100,33).get(*a)->distinct_count==10,"missing original numerator leaves updated count unchanged");
}
class UnknownInterval final:public c::ValueInterval {public:bool contains(const c::Literal &)const override{return false;}};
void interval_source_dispatch(){
    using V=c::ValueInterval;using N=c::NumericValueInterval;
    auto strings=V::create({}, {},d::LogicalType::VARCHAR),binary=V::create({}, {},d::LogicalType::BLOB);
    auto empty=V::create({},d::Value::INTEGER(4),d::LogicalType::INTEGER);
    auto numeric=V::create(d::Value::INTEGER(1),d::Value::INTEGER(4),d::LogicalType::INTEGER);
    check(dynamic_cast<const c::DefaultValueInterval *>(strings.get()) && dynamic_cast<const c::DefaultValueInterval *>(binary.get()),"string/binary factory branches precede absent-bound branch");
    check(strings->contains(*number(7)) && strings->contains(*make_node<c::Literal>(d::Value(d::LogicalType::INTEGER))),"Default interval conservatively contains every literal");
    check(dynamic_cast<const c::NullValueInterval *>(empty.get()) && !empty->contains(*number(1)),"one missing numeric bound produces Null interval");
    check(numeric->contains(*number(1)) && numeric->contains(*number(4)) && !numeric->contains(*number(0)) && !numeric->contains(*number(5)),"numeric contains uses inclusive raw bounds");
    check(V::is_intersected(*strings,*empty) && V::is_intersected(*empty,*strings) && !V::is_intersected(*numeric,*empty),"Default takes priority over Null in overlap dispatch");
    auto no_bounds=V::intersect(*strings,*empty,d::LogicalType::INTEGER);check(!no_bounds.first && !no_bounds.second,"Default intersection returns no min/max");
    N a(1,4),touch(4,8),disjoint(5,8),inside(2,3);
    check(V::is_intersected(a,touch) && !V::is_intersected(a,disjoint) && V::is_intersected(a,inside),"inclusive overlap and disjoint source branches");
    auto intersection=V::intersect(a,inside,d::LogicalType::INTEGER);
    check(intersection.first==d::Value::INTEGER(2) && intersection.second==d::Value::INTEGER(3),"intersection restores explicit native type");
    auto invalid_precondition=V::intersect(a,disjoint,d::LogicalType::INTEGER);
    check(invalid_precondition.first==d::Value::INTEGER(5) && invalid_precondition.second==d::Value::INTEGER(4),"intersect retains source caller precondition without adding validation");
    UnknownInterval unknown;
    check(V::is_intersected(*strings,unknown) && !V::is_intersected(*empty,unknown),"Default/Null branches precede unsupported-pair errors");
    rejects([&]{V::is_intersected(unknown,a);},"isIntersected");
    rejects([&]{V::intersect(*empty,a,d::LogicalType::INTEGER);},"intersect");
    rejects([&]{numeric->contains(*make_node<c::Literal>(d::Value("wrong type")));},"unsupported native type");
}
void native_conversion_contract(){
    const std::vector<d::LogicalType> types{d::LogicalType::TINYINT,d::LogicalType::SMALLINT,d::LogicalType::INTEGER,d::LogicalType::BIGINT,
        d::LogicalType::UTINYINT,d::LogicalType::USMALLINT,d::LogicalType::UINTEGER,d::LogicalType::UBIGINT,d::LogicalType::HUGEINT,d::LogicalType::UHUGEINT,
        d::LogicalType::FLOAT,d::LogicalType::DOUBLE,d::LogicalType::DATE,d::LogicalType::TIMESTAMP,d::LogicalType::TIMESTAMP_S,
        d::LogicalType::TIMESTAMP_MS,d::LogicalType::TIMESTAMP_NS,d::LogicalType::TIMESTAMP_TZ,d::LogicalType::TIMESTAMP_TZ_NS};
    for(const auto &type:types){
        auto value=d::Value::Numeric(type,int64_t(4));
        check(c::EstimationUtils::to_double(value,type)==4 && c::EstimationUtils::from_double(4,type)==value,"native numerical/epoch units round trip for qualified scalar types");
    }
    const auto decimal=d::LogicalType::DECIMAL(5,2);auto value=d::Value::DECIMAL(int32_t(123),5,2);
    check(std::abs(c::EstimationUtils::to_double(value,decimal)-1.23)<1e-12 && c::EstimationUtils::from_double(1.239,decimal)==d::Value::DECIMAL(int32_t(124),5,2),"Decimal conversion uses native declared width/scale");
    check(c::EstimationUtils::to_double(d::Value::BOOLEAN(false),d::LogicalType::BOOLEAN)==0 && c::EstimationUtils::to_double(d::Value::BOOLEAN(true),d::LogicalType::BOOLEAN)==1,"Boolean bounds map to zero and one");
    check(c::EstimationUtils::from_double(0.5,d::LogicalType::INTEGER)==d::Value::INTEGER(0) && c::EstimationUtils::from_double(1.6,d::LogicalType::INTEGER)==d::Value::INTEGER(2) && c::EstimationUtils::from_double(-1.6,d::LogicalType::INTEGER)==d::Value::INTEGER(-2),"native rounding replaces Scala truncation at assigned cast boundary");
    check(c::EstimationUtils::from_double(2,d::LogicalType::BOOLEAN)==d::Value::BOOLEAN(true),"native Boolean cast is intentionally not Scala double.toInt==1");
    check(c::EstimationUtils::to_double(d::Value::BIGINT(9007199254740993LL),d::LogicalType::BIGINT)==9007199254740992.0,"source Double interval abstraction remains intentionally approximate");
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::BIGINT,d::LogicalType::UBIGINT,d::LogicalType::HUGEINT,d::LogicalType::UHUGEINT,d::LogicalType::DECIMAL(38,0)}){
        for(const auto &bound:std::vector<d::Value>{d::Value::MinimumValue(type),d::Value::MaximumValue(type)}){
            const auto approximate=c::EstimationUtils::to_double(bound,type);
            check(c::EstimationUtils::from_double(approximate,type)==bound,"rounded legal native endpoints survive Double interval restoration");
        }
    }
    const auto maximum=d::Value::MaximumValue(d::LogicalType::BIGINT);
    const auto rounded_max=c::EstimationUtils::to_double(maximum,d::LogicalType::BIGINT);
    rejects([&]{d::Value::DOUBLE(rounded_max).DefaultCastAs(d::LogicalType::BIGINT);},"range");
    auto full=c::ValueInterval::create(d::Value::MinimumValue(d::LogicalType::BIGINT),maximum,d::LogicalType::BIGINT);
    auto restored=c::ValueInterval::intersect(*full,*full,d::LogicalType::BIGINT);
    check(restored.second==maximum,"full native BIGINT interval does not fail because of Double approximation");
    rejects([&]{c::EstimationUtils::from_double(1e100,d::LogicalType::INTEGER);},"range");
    rejects([&]{c::EstimationUtils::to_double(d::Value::INTEGER(4),d::LogicalType::BIGINT);},"match its native type");
    rejects([&]{c::EstimationUtils::to_double(d::Value(d::LogicalType::INTEGER),d::LogicalType::INTEGER);},"non-NULL");
    rejects([&]{c::EstimationUtils::from_double(1,d::LogicalType::VARCHAR);},"unsupported native type");
}
void floating_interval_language_primitives(){
    using V=c::ValueInterval;using N=c::NumericValueInterval;
    const double nan=std::numeric_limits<double>::quiet_NaN();
    N nans(nan,nan),plus(0.0,0.0),minus(-0.0,-0.0),wide(-0.0,0.0);
    check(!nans.contains(*make_node<c::Literal>(d::Value::DOUBLE(nan))) && V::is_intersected(nans,nans),"raw contains and Scala compareTo intentionally differ for NaN");
    check(plus.contains(*make_node<c::Literal>(d::Value::DOUBLE(-0.0))) && !V::is_intersected(plus,minus) && V::is_intersected(wide,plus),"raw zero equality and compareTo total order remain separate");
    auto zeros=V::intersect(minus,plus,d::LogicalType::DOUBLE);
    check(!std::signbit(zeros.first->GetValue<double>()) && std::signbit(zeros.second->GetValue<double>()),"intersection chooses with raw <= and keeps source tie direction");
    N infinity(0,std::numeric_limits<double>::infinity());check(V::is_intersected(infinity,infinity),"infinite Double interval language primitive");
}
}

TEST(CatalystFilterStatisticsSupport, ColumnMapSourceFacts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { column_map_source_facts(); });
}

TEST(CatalystFilterStatisticsSupport, ColumnMapUpdatesAndScaling) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { column_map_updates_and_scaling(); });
}

TEST(CatalystFilterStatisticsSupport, IntervalSourceDispatch) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { interval_source_dispatch(); });
}

TEST(CatalystFilterStatisticsSupport, NativeConversionContract) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { native_conversion_contract(); });
}

TEST(CatalystFilterStatisticsSupport, FloatingIntervalLanguagePrimitives) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { floating_interval_language_primitives(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
