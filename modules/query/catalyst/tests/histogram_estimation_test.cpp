#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/statistics.hpp"
#include <cmath>
#include <iostream>
#include <limits>
namespace {
using namespace lemo::catalyst;using E=EstimationUtils;using R=E::OverlappedRange;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
void close(double actual,double expected,const char *message){check(std::abs(actual-expected)<1e-12,message);}
template<class F>void rejects(F f,const char *message){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected histogram assertion");}
void range(const R &a,const R &b){close(a.lo,b.lo,"range lower");close(a.hi,b.hi,"range upper");close(a.left_ndv,b.left_ndv,"left NDV");close(a.right_ndv,b.right_ndv,"right NDV");close(a.left_num_rows,b.left_num_rows,"left rows");close(a.right_num_rows,b.right_num_rows,"right rows");}
void ranges(const std::vector<R> &actual,const std::vector<R> &expected){check(actual.size()==expected.size(),"overlap count/order");for(size_t i=0;i<actual.size();++i)range(actual[i],expected[i]);}
void source_join_suite_fixtures(){
    Histogram a{300,{{10,30,10},{30,60,30}}},b{100,{{0,50,50},{50,100,40}}};
    auto t0=E::trim_bin(b.bins[0],100,10,60),t1=E::trim_bin(b.bins[1],100,10,60);
    check(t0.first==HistogramBin{10,50,40} && t0.second==80 && t1.first==HistogramBin{50,60,8} && t1.second==20,"fixed JoinEstimationSuite contained-bin trims");
    ranges(E::get_overlapped_ranges(a,b,10,60),{{10,30,10,20,300,40},{30,50,20,20,200,40},{50,60,10,8,100,20}});
    a={300,{{50,60,10},{60,75,3}}};
    t0=E::trim_bin(b.bins[0],100,50,75);t1=E::trim_bin(b.bins[1],100,50,75);
    check(t0.first==HistogramBin{50,50,1} && t0.second==2 && t1.first==HistogramBin{50,75,20} && t1.second==50,"fixed point-after-trimming fixture");
    ranges(E::get_overlapped_ranges(a,b,50,75),{{50,50,1,1,30,2},{50,60,10,8,300,20},{60,75,3,12,300,30}});
    a={300,{{30,30,1},{30,30,1},{30,60,30}}};
    ranges(E::get_overlapped_ranges(a,b,30,60),{{30,30,1,1,300,2},{30,30,1,1,300,2},{30,50,20,20,200,40},{50,60,10,8,100,20}});
    a={300,{{30,30,1},{30,60,30}}};b={100,{{0,50,50},{50,50,1}}};
    ranges(E::get_overlapped_ranges(a,b,30,50),{{30,30,1,1,300,2},{30,50,20,20,200,40},{50,50,1,1,10,100}});
    b={150,{{0,30,30},{30,30,1}}};
    ranges(E::get_overlapped_ranges(a,b,30,30),{{30,30,1,1,300,5},{30,30,1,1,300,150},{30,30,1,1,10,5},{30,30,1,1,10,150}});
}
void inclusive_edges_and_assertions(){
    std::vector<HistogramBin> bins{{0,5,5},{5,10,5}};
    close(E::num_bins_holding_range(10,true,0,true,bins),2,"full range holds two bins");
    close(E::num_bins_holding_range(10,true,5,true,bins),1.2,"inclusive lower edge retains shared point from lower bin");
    close(E::num_bins_holding_range(10,true,5,false,bins),1,"exclusive lower edge chooses last bin");
    close(E::num_bins_holding_range(5,true,0,true,bins),1.2,"inclusive upper edge retains shared point from higher bin");
    close(E::num_bins_holding_range(5,false,0,true,bins),1,"exclusive upper edge chooses first bin");
    close(E::num_bins_holding_range(5,true,5,true,bins),0.4,"point occurs in both bins with inclusive ends");
    close(E::num_bins_holding_range(5,true,5,false,bins),0.2,"one-inclusive point is allowed");
    close(E::num_bins_holding_range(5,false,5,true,bins),0.2,"other-inclusive point is allowed");
    close(E::num_bins_holding_range(5,true,5,true,{{5,5,100}}),1,"degenerate bin precedes 1/NDV point rule");
    close(E::num_bins_holding_range(4,true,1,true,{{0,10,10}}),0.3,"single-bin ordinary range proration");
    rejects([&]{E::num_bins_holding_range(5,false,5,false,bins);},"invalid range");
    rejects([&]{E::num_bins_holding_range(11,true,0,true,bins);},"Given range does not fit");
    rejects([&]{E::num_bins_holding_range(2,true,2,true,{{0,1,2},{3,4,2}});},"Invalid histogram data");
    try{E::num_bins_holding_range(0,true,0,true,{});throw std::runtime_error("empty bins must fail");}catch(const std::out_of_range &){}
    check(std::isinf(E::num_bins_holding_range(5,true,5,true,{{0,10,0}})),"no new positive-NDV guard changes source IEEE division");
}
void trimming_and_language_counts(){
    auto partial=E::trim_bin({0,10,3},100,1,4);
    check(partial.first==HistogramBin{1,4,1},"partial NDV uses ceil rather than truncate");close(partial.second,30,"trimmed height follows width ratio");
    auto whole=E::trim_bin({3,4,7},120,0,10);check(whole.first==HistogramBin{3,4,7} && whole.second==120,"bin wholly within requested range");
    auto point=E::trim_bin({0,10,5},100,3,3);check(point.first==HistogramBin{3,3,1} && point.second==20,"point trim uses height divided by original NDV");
    auto repeated_point=E::trim_bin({3,3,5},100,0,10);check(repeated_point.first==HistogramBin{3,3,1} && repeated_point.second==20,"degenerate original bin still uses source point trim");
    rejects([&]{E::trim_bin({0,1,1},100,2,3);},"outside trim range");
    const auto max=std::numeric_limits<int64_t>::max();
    auto maximum=E::trim_bin({0,1,max},100,0,1);check(maximum.first.ndv==max,"Double-rounded Long max saturates without C++ overflow");
    const double inf=std::numeric_limits<double>::infinity();
    auto nan=E::trim_bin({-inf,inf,10},100,-inf,inf);
    check(nan.first.ndv==0 && std::isnan(nan.second),"internal NaN Double-to-Long follows source zero conversion");
}
void overlap_cases_and_pair_order(){
    Histogram left{60,{{0,6,6}}},right{120,{{3,9,6}}};
    ranges(E::get_overlapped_ranges(left,right,0,9),{{3,6,3,3,30,60}});
    ranges(E::get_overlapped_ranges(right,left,0,9),{{3,6,3,3,60,30}});
    left={100,{{0,10,10}}};right={50,{{2,8,6}}};
    ranges(E::get_overlapped_ranges(left,right,0,10),{{2,8,6,6,60,50}});
    ranges(E::get_overlapped_ranges(right,left,0,10),{{2,8,6,6,50,60}});
    left={100,{{0,5,5}}};right={50,{{5,10,5}}};
    ranges(E::get_overlapped_ranges(left,right,0,10),{{5,5,1,1,20,10}});
    ranges(E::get_overlapped_ranges(right,left,0,10),{{5,5,1,1,10,20}});
    left={100,{{0,10,10}}};right={50,{{5,5,1}}};
    ranges(E::get_overlapped_ranges(left,right,0,10),{{5,5,0,1,0,50}});
    ranges(E::get_overlapped_ranges(right,left,0,10),{{5,5,1,0,50,0}});
    check(E::get_overlapped_ranges(left,right,20,30).empty(),"filter bins outside query range before trimming");
    check(E::get_overlapped_ranges({100,{}},right,0,10).empty(),"empty histogram product stays empty");
}
}

TEST(CatalystHistogramEstimation, SourceJoinSuiteFixtures) {
    source_join_suite_fixtures();
}

TEST(CatalystHistogramEstimation, InclusiveEdgesAndAssertions) {
    inclusive_edges_and_assertions();
}

TEST(CatalystHistogramEstimation, TrimmingAndLanguageCounts) {
    trimming_and_language_counts();
}

TEST(CatalystHistogramEstimation, OverlapCasesAndPairOrder) {
    overlap_cases_and_pair_order();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
