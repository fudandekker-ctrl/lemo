#pragma once
#include <algorithm>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <vector>

namespace cspark {
// Immutable physical pieces of one logical byte stream, ordered by logical offset.
struct FileSegment {
    uint64_t logical_offset=0,offset=0,bytes=0;
};
using FileSegmentList=std::shared_ptr<const std::vector<FileSegment>>;
inline uint64_t validate_file_segments(const std::vector<FileSegment> &parts,uint64_t physical_bytes) {
    if(parts.empty() || parts.size()>1000000)throw std::invalid_argument("invalid file segment count");
    uint64_t end=0;
    for(const auto &part:parts) {
        if(!part.bytes || part.logical_offset!=end || part.bytes>uint64_t(INT64_MAX)-end ||
            part.offset>physical_bytes || part.bytes>physical_bytes-part.offset)
            throw std::invalid_argument("invalid file segment coverage/bounds");
        end+=part.bytes;
    }
    return end;
}
template<class Read> void visit_file_segments(const std::vector<FileSegment> &parts,
        uint64_t offset,uint64_t bytes,Read read) {
    if(!bytes)return;
    auto found=std::upper_bound(parts.begin(),parts.end(),offset,
        [](uint64_t value,const auto &part){return value<part.logical_offset;});
    if(found==parts.begin())throw std::out_of_range("logical file read outside segments");
    --found;uint64_t copied=0;
    while(bytes) {
        if(found==parts.end() || offset<found->logical_offset || offset-found->logical_offset>=found->bytes)
            throw std::out_of_range("logical file read outside segments");
        const auto within=offset-found->logical_offset;
        const auto count=std::min(bytes,found->bytes-within);
        read(found->offset+within,count,copied);
        bytes-=count;offset+=count;copied+=count;++found;
    }
}
} // namespace cspark
