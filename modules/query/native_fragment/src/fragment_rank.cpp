#include "fragment_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo::native_fragment_detail {
// Exact fixed-phase proof. Business Window expressions never enter these phases.
void rank_same_tree(d::LogicalOperator &actual,d::LogicalOperator &expected) {
    auto &a=offset_carriers(actual), &b=offset_carriers(expected);
    if(&a!=&actual || &b!=&expected){rank_same_tree(a,b);return;}
    if(actual.type!=expected.type || actual.types!=expected.types || actual.children.size()!=expected.children.size() || actual.expressions.size()!=expected.expressions.size())
        throw std::invalid_argument("GlobalRank canonical shape differs: actual="+actual.GetName()+"/"+std::to_string(actual.types.size())+"/"+std::to_string(actual.expressions.size())+" expected="+expected.GetName()+"/"+std::to_string(expected.types.size())+"/"+std::to_string(expected.expressions.size()));
    using O=d::LogicalOperatorType;
    if(actual.type==O::LOGICAL_GET) {
        const auto a=native_fragment_sources(actual), b=native_fragment_sources(expected);
        require(a.size()==1 && b.size()==1 && a[0].port==b[0].port && a[0].types==b[0].types && a[0].identity==b[0].identity,"GlobalRank canonical source differs");
        range_source(actual,a[0].port);range_source(expected,b[0].port);return;
    }
    require(actual.type==O::LOGICAL_PROJECTION || actual.type==O::LOGICAL_WINDOW || actual.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY || actual.type==O::LOGICAL_FILTER || actual.type==O::LOGICAL_CROSS_PRODUCT,"GlobalRank unexpected operator");
    if(actual.type==O::LOGICAL_FILTER)require(actual.Cast<d::LogicalFilter>().projection_map==expected.Cast<d::LogicalFilter>().projection_map,"GlobalRank filter projection");
    if(actual.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        const auto &a=actual.Cast<d::LogicalAggregate>(), &b=expected.Cast<d::LogicalAggregate>();
        require(a.groups.empty() && b.groups.empty() && a.grouping_sets==b.grouping_sets && a.grouping_functions==b.grouping_functions,"GlobalRank count grouping differs");
    }
    if(!actual.expressions.empty()) {
        require(actual.children.size()==1,"GlobalRank expression input arity");
        for(size_t i=0;i<actual.expressions.size();++i)require(offset_same_expression(*actual.expressions[i],*actual.children[0],*expected.expressions[i],*expected.children[0]),"GlobalRank formula/function/frame differs");
    }
    for(size_t i=0;i<actual.children.size();++i)rank_same_tree(*actual.children[i],*expected.children[i]);
}
NativePartitionContract rank_partition(d::LogicalOperator &root,const NativeRankContract &rank,d::LogicalOperator &canonical) {
    require(offset_partition_functions(root)==((rank.role==NativeRankRole::Count || rank.role==NativeRankRole::Apply)?1u:0u),"GlobalRank partition identity callback count");
    rank_same_tree(root,canonical);
    if(rank.role!=NativeRankRole::Prefix) {
        const auto sources=native_fragment_sources(root);
        const auto data=std::find_if(sources.begin(),sources.end(),[&](const auto &s){return s.port==rank.data_port;});
        require(data!=sources.end() && rank.keys.size()==rank.key_types.size(),"GlobalRank data source/key proof");
        for(size_t i=0;i<rank.keys.size();++i)require(rank.keys[i].column_index<rank.data_columns && rank.key_types[i]==range_type_identity(data->types.at(rank.keys[i].column_index)),"GlobalRank computational key type differs");
    }
    NativePartitionContract result{rank.role==NativeRankRole::Prefix?NativePartitionScope::Single:rank.role==NativeRankRole::Apply?NativePartitionScope::MapPipeline:NativePartitionScope::RowLocal,{}};
    if(rank.role==NativeRankRole::Apply){result.probe_port=rank.data_port;result.build_ports={rank.metadata_port};}
    return result;
}

} // namespace lemo::native_fragment_detail
