#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/range.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/struct_vector.hpp>
#include <duckdb/common/vector/unified_vector_format.hpp>
#include <algorithm>

namespace lemo {
namespace d = duckdb;
namespace {
std::string quote(const std::string &name) {
    std::string result="\"";
    for(char c:name){result+=c;if(c=='\"')result+=c;}
    return result+"\"";
}
std::string sort_key(const NativeRangeContract &range,const NativeFragmentSource &source,const std::string &alias="") {
    std::string result="create_sort_key(";
    for(size_t i=0;i<range.keys.size();++i) {
        const auto &key=range.keys[i];
        if(i)result+=",";
        result+=alias+quote(source.names.at(key.column_index))+",'"+
            (key.descending?std::string("DESC"):std::string("ASC"))+" NULLS "+(key.nulls_first?"FIRST":"LAST")+"'";
    }
    // A constant variable-width suffix selects DuckDB's BLOB sort-key
    // representation even for tiny fixed-width keys; it preserves comparison.
    return result+",''::VARCHAR,'ASC NULLS LAST')";
}
}
d::LogicalType native_range_bounds_type(uint32_t buckets) {
    if(buckets<2 || buckets>4096)throw std::invalid_argument("sampled Range bucket budget");
    d::child_list_t<d::LogicalType> children;
    for(uint32_t i=1;i<buckets;++i)children.emplace_back("b"+std::to_string(i),d::LogicalType::BLOB);
    return d::LogicalType::STRUCT(std::move(children));
}
NativeLogicalPlan native_sampled_range_plan(d::Connection &connection,const NativeRangeContract &range,
        const std::vector<NativeFragmentSource> &sources) {
    if(!range.sampled || range.buckets<2 || range.buckets>4096 || range.keys.empty() || range.keys.size()>10000)
        throw std::invalid_argument("sampled Range computation dimensions");
    const auto find=[&](uint32_t port)->const NativeFragmentSource & {
        const auto it=std::find_if(sources.begin(),sources.end(),[&](const auto &s){return s.port==port;});
        if(it==sources.end())throw std::invalid_argument("sampled Range source missing");
        return *it;
    };
    const auto &data=find(range.data_port);
    const auto scan="(SELECT * FROM "+native_source_function(data.port)+"())";
    std::string sql;
    if(range.role==NativeRangeRole::PartialBounds) {
        // Native bounded heap: random priorities sample occurrences, including
        // duplicate/NULL keys; count shares the same aggregate/input traversal.
        sql="SELECT unnest(s) AS __range_sample,n::DOUBLE/least(n,"+
            std::to_string(native_range_sample_size)+") AS __range_weight FROM (SELECT count(*) n,arg_min("+
            sort_key(range,data)+",random(),"+std::to_string(native_range_sample_size)+") s FROM "+scan+") sampled";
    } else if(range.role==NativeRangeRole::FinalBounds) {
        const auto key=quote(data.names.at(0)),weight=quote(data.names.at(1));
        const auto b=std::to_string(range.buckets);
        sql="SELECT struct_pack(";
        for(uint32_t i=1;i<range.buckets;++i){if(i>1)sql+=",";
            sql+="b"+std::to_string(i)+":=list_extract(bounds,"+std::to_string(i)+")";}
        sql+=") AS __range_bounds,coalesce(list_count(bounds),0)::BIGINT AS __range_candidates FROM "
            "(SELECT list(k ORDER BY k) FILTER (WHERE floor(c*"+b+"/t)>floor((c-w)*"+b+
            "/t) AND c-w<t*("+b+"-1)/"+b+") AS bounds FROM "
            "(SELECT k,w,sum(w) OVER (ORDER BY k ROWS UNBOUNDED PRECEDING) c,sum(w) OVER () t FROM "
            "(SELECT "+key+" k,sum("+weight+") w FROM "+scan+" GROUP BY "+key+") g) weighted) selected";
    } else if(range.role==NativeRangeRole::Route) {
        const auto &bounds=find(range.bounds_port);
        sql="SELECT d.*,"+sort_key(range,data,"d.")+" AS __range_key,b."+quote(bounds.names.at(0))+
            " AS __range_bounds FROM "+scan+" d CROSS JOIN "+"(SELECT * FROM "+native_source_function(bounds.port)+"()) b";
    } else throw std::invalid_argument("unsupported sampled Range phase");
    d::Parser parser(*connection.context);parser.ParseQuery(sql);
    NativeLogicalPlan result;
    connection.context->RunFunctionInTransaction([&]{
        auto binder=d::Binder::CreateBinder(*connection.context);
        auto bound=binder->Bind(*parser.statements.front());
        result.root=std::move(bound.plan);result.root->ResolveOperatorTypes();
        result.types=result.root->types;result.names=std::move(bound.names);
    });
    return result;
}
void route_native_sampled_range_batch(d::DataChunk &input,size_t width,uint32_t buckets,d::Vector &partitions) {
    if(input.ColumnCount()!=width+2 || input.data[width].GetType()!=d::LogicalType::BLOB ||
        input.data[width+1].GetType()!=native_range_bounds_type(buckets))
        throw std::invalid_argument("sampled Range batch types");
    if(!input.size())return;
    d::UnifiedVectorFormat keys;
    input.data[width].ToUnifiedFormat(input.size(),keys);
    const auto *key_data=d::UnifiedVectorFormat::GetData<d::string_t>(keys);
    auto &entries=d::StructVector::GetEntries(input.data[width+1]);
    std::vector<d::UnifiedVectorFormat> bounds(entries.size());
    for(size_t i=0;i<entries.size();++i)entries[i].ToUnifiedFormat(input.size(),bounds[i]);
    // The proven Route is a cross product with exactly one final Bounds row.
    // Borrow its native strings once per batch; do not scan all B boundaries
    // for every data row or turn them into scalar Value/serialized envelopes.
    std::vector<d::string_t> selected;
    bool trailing=false;
    for(auto &v:bounds) {
        const auto index=v.sel->get_index(0);
        if(!v.validity.RowIsValid(index)){trailing=true;continue;}
        const auto value=d::UnifiedVectorFormat::GetData<d::string_t>(v)[index];
        if(trailing || (!selected.empty() && !(selected.back()<value)))
            throw std::invalid_argument("sampled Range boundaries are not strictly ordered");
        selected.push_back(value);
    }
    auto *output=d::FlatVector::GetDataMutable<int64_t>(partitions);
    for(d::idx_t row=0;row<input.size();++row) {
        const auto k=keys.sel->get_index(row);
        if(!keys.validity.RowIsValid(k))throw std::invalid_argument("sampled Range NULL encoded key");
        output[row]=std::lower_bound(selected.begin(),selected.end(),key_data[k])-selected.begin();
    }
}
} // namespace lemo
