#include "gtest_runner.hpp"
#include <utility>
#include "lemo/catalyst/plans/logical/stats_estimation/filter_estimation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <cmath>
#include <limits>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
namespace c=lemo::catalyst; namespace d=duckdb;
using Expr=c::Expression::Ptr; using Entries=c::AttributeMap<c::ColumnStat>::Entries;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected statistics error");}
class Source final:public c::LeafNode {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<std::vector<cppgc::Member<const c::Attribute>>,c::StatisticsStored,int> fields;};friend struct lemo::catalyst::NodeFactory<Source>;
    static GCArgs prepare(lemo::execution::PlanningOwnerAccess &access,Attributes output,c::Statistics statistics){auto origin=capture_origin();auto children=prepare_children(access,Children{});return {std::move(origin),std::move(children),{c::FieldCodec<Attributes>::store(access,std::move(output)),c::FieldCodec<c::Statistics>::store(access,std::move(statistics)),0}};}
public:
    Source(lemo::execution::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=lemo::execution::CurrentAccess::get();return c::FieldRead<std::vector<cppgc::Member<const c::Attribute>>>::read(access,fields_.get<0>());}
    c::Statistics stats(const c::StatisticsOptions &options)const override{++fields_.get<2>();auto access=lemo::execution::CurrentAccess::get();return c::FieldRead<c::StatisticsStored>::read(access,fields_.get<1>());}
    std::string node_name()const override{return "FilterStatsSource";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    int reads()const{return fields_.get<2>();}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{auto access=lemo::execution::CurrentAccess::get();return make_node<Source>(output(),c::FieldRead<c::StatisticsStored>::read(access,fields_.get<1>()));}
    Ptr copy_with_expressions(Expressions expressions)const override{return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &other)const override{return this==&other;}size_t parameter_hash()const override{return 0;}
private:mutable c::PlanningFields<std::vector<cppgc::Member<const c::Attribute>>,c::StatisticsStored,int> fields_;
};
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER){return make_node<c::AttributeReference>(name,std::move(type));}
auto literal(d::Value value){return make_node<c::Literal>(std::move(value));}
auto number(int value){return literal(d::Value::INTEGER(value));}
auto both(Expr left,Expr right){return make_node<c::And>(std::move(left),std::move(right));}
auto either(Expr left,Expr right){return make_node<c::Or>(std::move(left),std::move(right));}
auto negate(Expr expr){return make_node<c::Not>(std::move(expr));}
c::ColumnStat column(int ndv=10,int lo=1,int hi=10,int nulls=0){c::ColumnStat stat;stat.distinct_count=ndv;stat.min=d::Value::INTEGER(lo);stat.max=d::Value::INTEGER(hi);stat.null_count=nulls;stat.avg_len=4;stat.max_len=4;stat.version=7;return stat;}
c::StatisticsOptions cbo(){c::StatisticsOptions options;options.cbo_enabled=true;return options;}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};
    lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    Expr cmp(int op,Expr left,Expr right){
        lemo::execution::PlanningBorrow<const c::BinaryComparison> expression;
        switch(op){case 0:expression=make_node<c::EqualTo>(left,right);break;case 1:expression=make_node<c::LessThan>(left,right);break;
        case 2:expression=make_node<c::LessThanOrEqual>(left,right);break;case 3:expression=make_node<c::GreaterThan>(left,right);break;
        case 4:expression=make_node<c::GreaterThanOrEqual>(left,right);break;default:expression=make_node<c::EqualNullSafe>(left,right);break;}
        return compiler.bind_comparison(expression);
    }
    c::Statistics estimate(Expr condition,Entries entries,c::BigInt rows=10){
        c::LogicalPlan::Attributes output;for(const auto &entry:entries)output.push_back(entry.first);
        auto source=make_node<Source>(output,c::Statistics(999,rows,c::AttributeMap<c::ColumnStat>(entries),true));
        auto filter=make_node<c::Filter>(condition,source);
        auto direct=c::FilterEstimation::estimate(*filter,cbo());
        check(direct && filter->stats(cbo())==*direct,"direct estimator and BasicStats visitor agree");
        check(direct->is_runtime,"Filter copies child runtime marker");return *direct;
    }
};
void expect(const c::Statistics &stats,const c::AttributePtr &attribute,int rows,int ndv,int lo,int hi,const char *message){
    auto column=stats.attribute_stats.get(*attribute);check(stats.row_count==rows && stats.size_in_bytes==(rows?12*rows:1),message);
    if(rows==0){check(stats.attribute_stats.size()==0,"zero output clears all column statistics");return;}
    check(column && column->distinct_count==ndv && column->min==d::Value::INTEGER(lo) && column->max==d::Value::INTEGER(hi) && column->null_count==0 && column->version==7 && column->avg_len==4 && column->max_len==4,message);
}
void source_single_and_boolean(Fixture &f){
    auto a=attr("a");auto base=column();
    for(int op:{0,5})expect(f.estimate(f.cmp(op,a,number(2)),{{a,base}}),a,1,1,2,2,"source equality and NULL-safe nonNULL equality");
    expect(f.estimate(f.cmp(0,number(2),a),{{a,base}}),a,1,1,2,2,"source reversed equality");
    expect(f.estimate(f.cmp(0,a,number(0)),{{a,base}}),a,0,0,0,0,"source outside-range equality");
    for(int op:{1,2}){
        expect(f.estimate(f.cmp(op,a,number(3)),{{a,base}}),a,3,3,1,3,"source uniform lower-range estimate");
        expect(f.estimate(f.cmp(op==1?3:4,number(3),a),{{a,base}}),a,3,3,1,3,"source reversed lower-range comparison");
    }
    for(int op:{3,4})expect(f.estimate(f.cmp(op,a,number(6)),{{a,base}}),a,5,5,6,10,"source uniform upper-range estimate");
    expect(f.estimate(f.cmp(1,a,number(10)),{{a,base}}),a,9,9,1,10,"source strict endpoint subtracts one NDV fraction");
    expect(f.estimate(f.cmp(2,a,number(1)),{{a,base}}),a,1,1,1,1,"source inclusive endpoint selects one NDV");
    expect(f.estimate(f.cmp(4,a,number(10)),{{a,base}}),a,1,1,10,10,"source upper inclusive endpoint");
    expect(f.estimate(f.cmp(3,a,number(10)),{{a,base}}),a,0,0,0,0,"source no overlap");
    expect(f.estimate(both(f.cmp(3,a,number(3)),f.cmp(2,a,number(6))),{{a,base}}),a,4,4,3,6,"source ordered AND overlays narrowed range");
    expect(f.estimate(either(f.cmp(0,a,number(3)),f.cmp(0,a,number(6))),{{a,base}}),a,2,2,1,10,"source OR preserves original range");
    expect(f.estimate(negate(both(f.cmp(3,a,number(3)),f.cmp(2,a,number(6)))),{{a,base}}),a,6,6,1,10,"source NOT AND De Morgan empirical estimate");
    expect(f.estimate(negate(either(f.cmp(2,a,number(3)),f.cmp(3,a,number(6)))),{{a,base}}),a,5,5,1,10,"source NOT OR empirical estimate");
    auto null=literal(d::Value(d::LogicalType::BOOLEAN));
    for(Expr condition:{Expr(c::Literal::false_literal()),Expr(null),Expr(negate(null)),Expr(negate(negate(null)))})
        expect(f.estimate(condition,{{a,base}}),a,0,0,0,0,"source false and NULL literal variants");
    expect(f.estimate(c::Literal::true_literal(),{{a,base}}),a,10,10,1,10,"source true literal");
    expect(f.estimate(either(f.cmp(1,a,number(3)),null),{{a,base}}),a,3,3,1,10,"source NULL OR compound");
    expect(f.estimate(negate(both(f.cmp(1,a,number(3)),null)),{{a,base}}),a,8,8,1,10,"source NOT NULL compound AND");
    expect(f.estimate(negate(either(f.cmp(1,a,number(3)),null)),{{a,base}}),a,0,0,0,0,"source NOT NULL compound OR");
    rejects([&]{f.estimate(both(c::Literal::false_literal(),f.cmp(1,a,literal(d::Value(d::LogicalType::INTEGER)))),{{a,base}});},"non-NULL");
}
void in_and_missing(Fixture &f){
    auto a=attr("a");auto base=column();
    auto in=f.compiler.bind_in(make_node<c::In>(a,c::Expression::Children{number(3),number(4),number(5),number(3)}));
    auto set=f.compiler.bind_in_set(make_node<c::InSet>(a,c::LiteralValueSet({d::Value::INTEGER(3),d::Value::INTEGER(4),d::Value::INTEGER(5)})));
    expect(f.estimate(in,{{a,base}}),a,3,3,3,5,"source literal IN uses raw deduplicated values");
    expect(f.estimate(set,{{a,base}}),a,3,3,3,5,"source InSet result");
    expect(f.estimate(negate(set),{{a,base}}),a,7,7,1,10,"source NOT IN does not update range");
    auto cap=f.compiler.bind_in_set(make_node<c::InSet>(a,c::LiteralValueSet({d::Value::INTEGER(1),d::Value::INTEGER(2),d::Value::INTEGER(3),d::Value::INTEGER(4),d::Value::INTEGER(5)})));
    expect(f.estimate(cap,{{a,column(2,1,6)}},2),a,2,2,1,5,"source IN caps NDV while retaining qualifying min/max");
    auto missing_bounds=base;missing_bounds.min.reset();
    expect(f.estimate(set,{{a,missing_bounds}}),a,0,0,0,0,"source numeric IN missing a bound is zero, not unknown");
    auto missing_ndv=base;missing_ndv.distinct_count.reset();
    auto updated=f.estimate(f.cmp(0,a,number(2)),{{a,missing_ndv}});
    auto updated_column=updated.attribute_stats.get(*a).value();
    check(updated.row_count==10 && updated_column.distinct_count==1 && updated_column.min==d::Value::INTEGER(2),"equality updates overlay even when original NDV makes selectivity unknown");
    auto str=attr("s",d::LogicalType::VARCHAR_COLLATION("nocase"));auto cs=base;cs.min.reset();cs.max.reset();cs.avg_len=2;cs.max_len=2;
    auto upper=d::Value("A").WithType(str->data_type()),lower=d::Value("a").WithType(str->data_type());
    auto strings=f.compiler.bind_in_set(make_node<c::InSet>(str,c::LiteralValueSet({upper,lower,d::Value(str->data_type())})));
    auto result=f.estimate(strings,{{str,cs}});
    check(result.row_count==3 && result.size_in_bytes==78 && result.attribute_stats.get(*str)->distinct_count==3 && !result.attribute_stats.get(*str)->min,
        "String IN uses raw size including NULL and collation-equivalent original values");
    auto unknown_range=f.cmp(1,str,literal(upper));
    auto unsupported=f.estimate(negate(both(f.cmp(0,a,number(3)),unknown_range)),{{a,base},{str,cs}});
    check(unsupported.row_count==10 && unsupported.attribute_stats.get(*a)==base,"source NOT AND unsupported defaults conservatively without updating");
    auto supported_or=f.estimate(negate(either(f.cmp(0,a,number(3)),unknown_range)),{{a,base},{str,cs}});
    check(supported_or.row_count==9 && supported_or.attribute_stats.get(*str)->distinct_count==9,"source NOT OR unsupported retains known conjunct estimate");
    auto empty_stats_source=make_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(42,10,{},true));
    auto unknown=make_node<c::Filter>(f.cmp(0,a,number(2)),empty_stats_source)->stats(cbo());
    check(unknown.row_count==10 && unknown.size_in_bytes==120 && unknown.attribute_stats.size()==0 && unknown.is_runtime,"missing whole column uses 100 percent but native output width");
}
void nulls_and_two_columns(Fixture &f){
    auto a=attr("a"),b=attr("b");auto ca=column(),cb=column(10,7,16);
    auto eq=f.estimate(f.cmp(0,a,b),{{a,ca},{b,cb}});
    check(eq.row_count==4 && eq.size_in_bytes==64 && eq.attribute_stats.get(*a)->distinct_count==4 && eq.attribute_stats.get(*a)->min==d::Value::INTEGER(7) &&
        eq.attribute_stats.get(*b)->max==d::Value::INTEGER(10),"source two-column partial equality empirical one third");
    auto lt=f.estimate(f.cmp(1,a,b),{{a,ca},{b,cb}});
    check(lt.row_count==4 && lt.attribute_stats.get(*a)->min==ca.min && lt.attribute_stats.get(*b)->max==cb.max,"two-column partial ordering retains already compatible bounds");
    auto complete=f.estimate(f.cmp(0,a,b),{{a,ca},{b,ca}});
    check(complete.row_count==10 && complete.attribute_stats.get(*a)==ca,"source identical ranges/counts are complete equality");
    auto no_overlap=f.estimate(f.cmp(0,a,b),{{a,ca},{b,column(10,30,39)}});
    check(no_overlap.row_count==0 && no_overlap.size_in_bytes==1 && no_overlap.attribute_stats.size()==0,"source disjoint two-column equality empties all column stats");
    auto with_null=ca;with_null.null_count=3;
    auto partial=f.estimate(f.cmp(0,a,b),{{a,with_null},{b,ca}});
    check(partial.row_count==4 && partial.attribute_stats.get(*a)->null_count==2,"NULL blocks complete overlap; two-column overlay preserves nullCount before final scaling");
    auto null_safe=f.estimate(f.cmp(5,a,b),{{a,with_null},{b,column(10,30,39)}});
    check(null_safe.row_count==4,"NULL-safe disjoint ranges with NULL do not produce zero");
    auto isnull=f.estimate(make_node<c::IsNull>(a),{{a,column(5,1,10,5)}});
    check(isnull.row_count==5 && isnull.attribute_stats.get(*a)->distinct_count==0 && !isnull.attribute_stats.get(*a)->min && isnull.attribute_stats.get(*a)->null_count==3,
        "source null check uses original null numerator in final count scaling");
    check(f.estimate(make_node<c::IsNotNull>(a),{{a,column(5,1,10,15)}}).row_count==0,"invalid high nullCount clamps source null fraction");
    auto negative=f.estimate(make_node<c::IsNotNull>(a),{{a,column(5,1,10,-1)}});
    check(negative.row_count==10 && negative.attribute_stats.get(*a)->null_count==0,"negative nullCount probability bounded after source overlay update");
    auto leaf=make_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(999,10,c::AttributeMap<c::ColumnStat>({{a,column(5,1,10,5)}}),true));
    auto project=make_node<c::Project>(c::Project::ProjectList{a},leaf);
    auto nonleaf=make_node<c::Filter>(make_node<c::IsNull>(a),project)->stats(cbo());
    check(nonleaf.row_count==10 && nonleaf.attribute_stats.get(*a)->null_count==5,"null checks are estimated only for a LeafNode child");
}
void histograms_and_counts(Fixture &f){
    auto a=attr("a");auto cs=column();cs.histogram=c::Histogram{2,{{1,2,2},{2,4,2},{4,6,2},{6,8,2},{8,10,2}}};
    expect(f.estimate(f.cmp(0,a,number(5)),{{a,cs}}),a,1,1,5,5,"source histogram equality");
    expect(f.estimate(f.cmp(3,a,number(6)),{{a,cs}}),a,4,4,6,10,"source histogram open boundary");
    expect(f.estimate(f.cmp(4,a,number(6)),{{a,cs}}),a,5,5,6,10,"source histogram closed boundary");
    auto skew=column(5);skew.histogram=c::Histogram{2,{{1,4,2},{4,5,2},{5,5,1},{5,6,2},{6,10,2}}};
    auto equal=f.estimate(f.cmp(0,a,number(5)),{{a,skew}});
    check(equal.row_count==4 && equal.attribute_stats.get(*a)->distinct_count==1 && equal.attribute_stats.get(*a)->histogram==skew.histogram,"source skew point bins and unchanged histogram metadata");
    auto unknown=make_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(71));auto filter=make_node<c::Filter>(c::Literal::false_literal(),unknown);
    check(!c::FilterEstimation::estimate(*filter,cbo()) && filter->stats(cbo())==c::Statistics(71),"unknown rows return None and source size-only fallback");
    auto huge=c::BigInt(1);for(int i=0;i<400;++i)huge*=10;
    check(c::EstimationUtils::decimal_ratio_to_double(huge,2*huge)==0.5 && c::EstimationUtils::decimal_ratio_to_double(-huge,2*huge)==-0.5,"decimal division does not convert huge operands to infinity");
    check(c::EstimationUtils::decimal_ratio_to_double(1,3)==1.0/3.0,"source decimal context then native double conversion");
    check(c::EstimationUtils::decimal_ratio_to_double(c::BigInt("9007199254740995"),c::BigInt("9007199254740992"))==std::nextafter(1.0,2.0),
        "decimal precision rounds below a binary halfway point before conversion to Double");
    auto precise=attr("precise",d::LogicalType::DOUBLE);auto precise_column=column();
    const c::BigInt ndv("9007199254740993");precise_column.distinct_count=ndv;precise_column.min=d::Value::DOUBLE(0);precise_column.max=d::Value::DOUBLE(1);precise_column.avg_len=8;precise_column.max_len=8;
    auto boundary=f.estimate(f.cmp(2,precise,literal(d::Value::DOUBLE(0))),{{precise,precise_column}},ndv);
    check(boundary.row_count==2 && boundary.attribute_stats.get(*precise)->distinct_count==1,
        "single-column NDV uses Double product before ceil, while output row count uses BigDecimal count product");
    auto many=column(1);many.null_count=huge;
    auto counts=f.estimate(make_node<c::IsNull>(a),{{a,many}},2*huge);
    check(counts.row_count==huge && counts.attribute_stats.get(*a)->null_count==huge/2,"large row count and null fraction remain arbitrary precision");
    rejects([&]{c::EstimationUtils::decimal_ratio_to_double(1,0);},"division by zero");
    auto floating=attr("floating",d::LogicalType::DOUBLE);auto floating_column=column();floating_column.min=d::Value::DOUBLE(0);floating_column.max=d::Value::DOUBLE(1);
    rejects([&]{f.estimate(f.cmp(1,floating,literal(d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()))),{{floating,floating_column}});},"non-finite statistics ratio");
    auto leaf=make_node<Source>(c::LogicalPlan::Attributes{a},c::Statistics(999,10,c::AttributeMap<c::ColumnStat>({{a,column()}})));
    auto selected=make_node<c::Filter>(f.cmp(0,a,number(2)),leaf);
    auto grouped=make_node<c::Aggregate>(c::Expression::Children{a},c::Aggregate::AggregateList{a},selected)->stats(cbo());
    check(grouped.row_count==1 && grouped.size_in_bytes==12 && grouped.attribute_stats.get(*a)->distinct_count==1,
        "real AggregateEstimation consumes Filter row count and narrowed column statistics");
}
void native_typed_statistics(Fixture &f){
    auto boolean=attr("boolean",d::LogicalType::BOOLEAN);auto bool_column=column(2);bool_column.min=d::Value::BOOLEAN(false);bool_column.max=d::Value::BOOLEAN(true);bool_column.avg_len=1;bool_column.max_len=1;
    auto bool_in=f.compiler.bind_in_set(make_node<c::InSet>(boolean,c::LiteralValueSet({d::Value::BOOLEAN(true)})));
    auto selected=f.estimate(bool_in,{{boolean,bool_column}});
    check(selected.row_count==5 && selected.size_in_bytes==45 && selected.attribute_stats.get(*boolean)->distinct_count==1 && selected.attribute_stats.get(*boolean)->min==d::Value::BOOLEAN(true),"source Boolean IN bounds and native row width");
    auto date=attr("date",d::LogicalType::DATE);auto date_column=column();
    const auto day1=d::Value("2017-01-01").DefaultCastAs(d::LogicalType::DATE),day3=d::Value("2017-01-03").DefaultCastAs(d::LogicalType::DATE),day10=d::Value("2017-01-10").DefaultCastAs(d::LogicalType::DATE);
    date_column.min=day1;date_column.max=day10;
    auto date_result=f.estimate(f.cmp(1,date,literal(day3)),{{date,date_column}});
    check(date_result.row_count==3 && date_result.size_in_bytes==36 && date_result.attribute_stats.get(*date)->min==day1 && date_result.attribute_stats.get(*date)->max==day3,"source Date range retains native epoch type");
    const auto decimal_type=d::LogicalType::DECIMAL(18,18);auto decimal=attr("decimal",decimal_type);auto decimal_column=column(4);
    const auto lo=d::Value("0.2").DefaultCastAs(decimal_type),hi=d::Value("0.8").DefaultCastAs(decimal_type),point=d::Value("0.6").DefaultCastAs(decimal_type);
    decimal_column.min=lo;decimal_column.max=hi;decimal_column.avg_len=8;decimal_column.max_len=8;
    auto decimal_result=f.estimate(f.cmp(1,decimal,literal(point)),{{decimal,decimal_column}},4);
    check(decimal_result.row_count==3 && decimal_result.attribute_stats.get(*decimal)->min==lo && decimal_result.attribute_stats.get(*decimal)->max==point,"source Decimal selectivity preserves native precision and scale");
    const auto timestamp_type=d::LogicalType::TIMESTAMP_MS;auto timestamp=attr("timestamp",timestamp_type);auto timestamp_column=column();
    timestamp_column.min=c::EstimationUtils::from_double(0,timestamp_type);timestamp_column.max=c::EstimationUtils::from_double(9000,timestamp_type);timestamp_column.avg_len=8;timestamp_column.max_len=8;
    const auto millis=c::EstimationUtils::from_double(3000,timestamp_type);
    auto timestamp_result=f.estimate(f.cmp(1,timestamp,literal(millis)),{{timestamp,timestamp_column}});
    check(timestamp_result.row_count==4 && timestamp_result.attribute_stats.get(*timestamp)->max==millis,"native timestamp precision uses its own epoch units");
}
}

TEST(CatalystFilterEstimation, SourceSingleAndBoolean) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture fixture;
        source_single_and_boolean(fixture);
    });
}

TEST(CatalystFilterEstimation, InAndMissing) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture fixture;
        in_and_missing(fixture);
    });
}

TEST(CatalystFilterEstimation, NullCountAloneDoesNotProveEmptyEquality) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture f;
        const auto key = attr("key");
        c::ColumnStat stats;
        stats.null_count = 3;
        const auto eq = f.cmp(0, key, number(2));
        const auto result = f.estimate(eq, {{key, stats}});
        EXPECT_EQ(result.row_count, c::BigInt(10));
        EXPECT_EQ(result.attribute_stats.get(*key), stats);
        EXPECT_EQ(f.estimate(make_node<c::IsNull>(key), {{key, stats}}).row_count, c::BigInt(3));
        stats.null_count = 10;
        EXPECT_EQ(f.estimate(eq, {{key, stats}}).row_count, c::BigInt(0));
    });
}

TEST(CatalystFilterEstimation, NullsAndTwoColumns) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture fixture;
        nulls_and_two_columns(fixture);
    });
}

TEST(CatalystFilterEstimation, HistogramsAndCounts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture fixture;
        histograms_and_counts(fixture);
    });
}

TEST(CatalystFilterEstimation, FiniteDateRangeWithoutNdvUsesDaysAndPreservesUnknownCounts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture f;
        const auto date = attr("day", d::LogicalType::DATE);
        const auto day = [](int32_t value) { return d::Value::DATE(d::date_t(value)); };
        c::ColumnStat stats;
        stats.min = day(-4);
        stats.max = day(3);
        stats.null_count = 8;
        const auto lower = f.cmp(1, literal(day(-3)), date);
        const auto upper = f.cmp(2, date, literal(day(1)));
        // Eight days, two non-null rows per day, four days in (-3, 1].
        for (const auto &condition : {both(lower, upper), both(upper, lower)}) {
            const auto result = f.estimate(condition, {{date, stats}}, 24);
            ASSERT_EQ(result.row_count, 8);
            const auto selected = result.attribute_stats.get(*date);
            ASSERT_TRUE(selected);
            EXPECT_EQ(selected->min, day(-2));
            EXPECT_EQ(selected->max, day(1));
            EXPECT_EQ(selected->null_count, 0);
            EXPECT_FALSE(selected->distinct_count);
        }
        stats.null_count.reset();
        EXPECT_EQ(f.estimate(f.cmp(4, date, literal(day(3))), {{date, stats}}, 16).row_count, 2);
        EXPECT_EQ(f.estimate(f.cmp(1, date, literal(day(-4))), {{date, stats}}).row_count, 0);
        EXPECT_EQ(f.estimate(both(lower, f.cmp(1, date, literal(day(-2)))), {{date, stats}}).row_count, 0);
        stats.max = stats.min;
        EXPECT_EQ(f.estimate(upper, {{date, stats}}).row_count, 10);
        EXPECT_EQ(f.estimate(lower, {{date, stats}}).row_count, 0);
        stats.max = day(INT32_MAX);
        EXPECT_EQ(f.estimate(upper, {{date, stats}}).row_count, 10);
        stats.max = day(-5);
        EXPECT_EQ(f.estimate(upper, {{date, stats}}).row_count, 10);
        stats.max.reset();
        EXPECT_EQ(f.estimate(upper, {{date, stats}}).row_count, 10);
        const auto integer = attr("id");
        auto partial = column();
        partial.distinct_count.reset();
        EXPECT_EQ(f.estimate(f.cmp(1, integer, number(3)), {{integer, partial}}).row_count, 10);
    });
}

TEST(CatalystFilterEstimation, NativeTypedStatistics) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](lemo::execution::PlanningOwnerAccess &) {
        Fixture fixture;
        native_typed_statistics(fixture);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
