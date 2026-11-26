#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/rank.hpp"
#include "lemo/native_planning/offset.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <stdexcept>

namespace lemo {
namespace d = duckdb;
namespace {
std::string quoted(const std::string &name) {
    std::string result="\"";
    for(char c:name) { result+=c; if(c=='"')result+='"'; }
    return result+'"';
}
std::string field(const NativeFragmentSource &source,size_t i,const char *alias) {
    return std::string(alias)+'.'+quoted(source.names.at(i));
}
std::string ordering(const NativeRankContract &contract,const NativeFragmentSource &data,bool reverse=false) {
    std::string result;
    for(const auto &key:contract.keys) {
        if(!result.empty())result+=',';
        result+=field(data,key.column_index,"d")+((key.descending!=reverse)?" DESC":" ASC")+
            ((key.nulls_first!=reverse)?" NULLS FIRST":" NULLS LAST");
    }
    return result.empty()?"":"ORDER BY "+result;
}
}
NativeLogicalPlan native_rank_plan(d::Connection &connection,const NativeRankContract &contract,
                                  const std::vector<NativeFragmentSource> &sources) {
    register_native_offset_functions(connection);
    const auto find=[&](uint32_t port)->const NativeFragmentSource & {
        for(const auto &source:sources)if(source.port==port)return source;
        throw std::invalid_argument("global rank source missing");
    };
    const auto &data=find(contract.data_port);
    const auto scan=native_source_function(data.port)+"()";
    const auto identity="__cspark_task_partition_id_v1()";
    const auto m=contract.data_columns;
    std::string sql;
    if(contract.role==NativeRankRole::Local) {
        if(data.types.size()!=m)throw std::invalid_argument("global rank local data width");
        sql="SELECT ";
        for(size_t i=0;i<m;++i)sql+=field(data,i,"d")+',';
        const auto order=ordering(contract,data), reverse=ordering(contract,data,true);
        sql+="row_number() OVER ("+order+") AS __rank_row,rank() OVER ("+order+") AS __rank_value,";
        sql+="dense_rank() OVER ("+order+") AS __rank_dense,";
        sql+="count(*) OVER ()-rank() OVER ("+reverse+")+1 AS __rank_peer_end FROM "+scan+" d";
    } else if(contract.role==NativeRankRole::Count) {
        if(data.types.size()!=m+4)throw std::invalid_argument("global rank count data width");
        sql="SELECT "+std::string(identity)+" AS __rank_partition,count(*) AS __rank_rows,";
        sql+="coalesce(max("+field(data,m+2,"d")+"),0::BIGINT) AS __rank_groups FROM (SELECT * FROM "+scan+") d";
    } else if(contract.role==NativeRankRole::Prefix) {
        if(data.types.size()!=3)throw std::invalid_argument("global rank prefix data width");
        const auto id=field(data,0,"d"), rows=field(data,1,"d"), groups=field(data,2,"d");
        const auto prefix=" OVER (ORDER BY "+id+" ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)";
        sql="SELECT "+id+" AS __rank_partition,CAST(coalesce(sum(CAST("+rows+" AS HUGEINT))"+prefix+",0::HUGEINT) AS BIGINT) AS __rank_before_rows,";
        sql+="CAST(coalesce(sum(CAST("+groups+" AS HUGEINT))"+prefix+",0::HUGEINT) AS BIGINT) AS __rank_before_groups,";
        sql+="CAST(sum(CAST("+rows+" AS HUGEINT)) OVER () AS BIGINT) AS __rank_total FROM "+scan+" d";
    } else if(contract.role==NativeRankRole::Apply) {
        const auto &metadata=find(contract.metadata_port);
        if(data.types.size()!=m+4 || metadata.types.size()!=4)throw std::invalid_argument("global rank apply widths");
        const auto before=field(metadata,1,"p"), groups=field(metadata,2,"p"), total=field(metadata,3,"p");
        const auto global_row="(CAST("+field(data,m,"d")+" AS HUGEINT)+CAST("+before+" AS HUGEINT))";
        const auto global_rank=contract.keys.empty()?"1::HUGEINT":"(CAST("+field(data,m+1,"d")+" AS HUGEINT)+CAST("+before+" AS HUGEINT))";
        sql="SELECT ";
        for(size_t i=0;i<m;++i)sql+=field(data,i,"d")+',';
        for(size_t i=0;i<contract.functions.size();++i) {
            if(i)sql+=',';
            const auto &call=contract.functions[i]; std::string value;
            switch(call.kind) {
            case NativeRankKind::RowNumber:value="CAST("+global_row+" AS BIGINT)";break;
            case NativeRankKind::Rank:value="CAST("+global_rank+" AS BIGINT)";break;
            case NativeRankKind::DenseRank:value=contract.keys.empty()?"1::BIGINT":"CAST(CAST("+field(data,m+2,"d")+" AS HUGEINT)+CAST("+groups+" AS HUGEINT) AS BIGINT)";break;
            case NativeRankKind::PercentRank:value="CASE WHEN "+total+"<=1 THEN 0::DOUBLE ELSE (CAST("+global_rank+" AS DOUBLE)-1::DOUBLE)/CAST(("+total+"-1) AS DOUBLE) END";break;
            case NativeRankKind::CumeDist:value=contract.keys.empty()?"1::DOUBLE":"CAST(CAST("+before+" AS HUGEINT)+CAST("+field(data,m+3,"d")+" AS HUGEINT) AS DOUBLE)/CAST("+total+" AS DOUBLE)";break;
            case NativeRankKind::Ntile: {
                if(!call.tiles || call.tiles>uint64_t(INT64_MAX))throw std::invalid_argument("global rank NTILE constant");
                const auto tiles=std::to_string(call.tiles)+"::HUGEINT";
                const auto count="CAST("+total+" AS HUGEINT)", quotient="("+count+"//"+tiles+")", remainder="("+count+"%"+tiles+")";
                const auto boundary="(("+quotient+"+1)*"+remainder+")";
                value="CAST(CASE WHEN "+tiles+">="+count+" THEN "+global_row+" WHEN "+global_row+"<="+boundary+
                    " THEN (("+global_row+"-1)//("+quotient+"+1))+1 ELSE (("+global_row+"-"+boundary+"-1)//"+quotient+")+"+remainder+"+1 END AS BIGINT)";break;
            }
            }
            sql+=value+" AS __global_rank_"+std::to_string(i);
        }
        sql+=" FROM (SELECT * FROM "+scan+") d CROSS JOIN (SELECT * FROM "+native_source_function(metadata.port)+"() WHERE "+
            quoted(metadata.names.at(0))+"="+identity+") p";
    } else throw std::invalid_argument("global rank role");
    d::Parser parser(*connection.context); parser.ParseQuery(sql);
    NativeLogicalPlan result;
    connection.context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*connection.context);
        auto bound=binder->Bind(*parser.statements.front());
        result.root=std::move(bound.plan); result.root->ResolveOperatorTypes();
        result.types=result.root->types; result.names=std::move(bound.names);
    });
    return result;
}
}
