#include "cspark/master/planning.hpp"
#include <stdexcept>
#include <tuple>

namespace cspark {
std::optional<NativeJoinDecision> select_native_join_build(const NativeJoinFacts &facts) {
    if(!facts.buckets || !facts.sides[0].port || !facts.sides[1].port || facts.sides[0].port==facts.sides[1].port)
        throw std::invalid_argument("native Join policy requires distinct ports and nonzero buckets");
    constexpr uint64_t max_bytes=8ULL*1024*1024,max_rows=100000,max_transfer_bytes=64ULL*1024*1024;
    std::optional<size_t> build;
    for(size_t side=0;side<facts.sides.size();++side) {
        const auto &candidate=facts.sides[side];const auto &hint=candidate.statistics;
        if(!candidate.build_allowed || !hint || !hint->rows_known || !hint->data_bytes_known ||
            hint->data_bytes>max_bytes || hint->rows>max_rows || hint->data_bytes>max_transfer_bytes/facts.buckets)continue;
        if(!build || std::tie(hint->data_bytes,hint->rows)<
            std::tie(facts.sides[*build].statistics->data_bytes,facts.sides[*build].statistics->rows))build=side;
    }
    if(!build)return {};
    const auto &chosen=facts.sides[*build];const auto &size=*chosen.statistics;
    return NativeJoinDecision{chosen.port,"auto MapJoin build="+std::to_string(*build)+" port="+std::to_string(chosen.port)+
        " stored_bytes="+std::to_string(size.data_bytes)+" rows_upper="+std::to_string(size.rows)+
        " limits=8388608_stored_bytes,100000_rows,67108864_estimated_transfer_bytes; preserve probe distribution"};
}
} // namespace cspark
