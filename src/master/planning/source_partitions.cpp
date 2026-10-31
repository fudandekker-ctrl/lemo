#include "cspark/master/planning.hpp"
#include "cspark/storage/uri.hpp"
#include <algorithm>
#include <map>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok,const char *message) {
    if(!ok)throw std::invalid_argument(std::string("RDD planning: ")+message);
}
}
NativeScanPartitionPlan plan_source_partitions(const TableDefinition &source,const ScanPlanningOptions &scan) {
    scan.validate();
    std::vector<PlanInput> files;
    for(const auto &file:source.files) {require(!file.empty(),"empty source file");files.push_back({std::filesystem::absolute(file).lexically_normal(),{}});}
    for(const auto &uri:source.object_uris){validate_object_uri(uri);files.push_back({{},{},uri});}
    require(source.files.empty() || source.object_uris.empty(),"mixed file/object source");
    if(source.empty_source){require(files.empty(),"empty source carries files");files.push_back({{},{},{},true});}
    require(!files.empty(),"source has no ranges");
    const auto target=scan_target_bytes(files,scan,source.file_statistics);
    NativeScanPartitionPlan result;result.target_bytes=target;
    if(scan.max_partition_bytes!=128ULL*1024*1024 || scan.open_cost_bytes!=4ULL*1024*1024 || scan.minimum_partitions)
        result.reason="target_bytes="+std::to_string(target)+" max_bytes="+std::to_string(scan.max_partition_bytes)+
            " open_cost_bytes="+std::to_string(scan.open_cost_bytes)+" minimum_partitions="+std::to_string(scan.minimum_partitions);
    bool ordinal_collision=false;
    for(const auto &field:source.schema) {
        auto name=field.name;
        for(auto &c:name)if(c>='A' && c<='Z')c=char(c-'A'+'a');
        ordinal_collision|=name=="file_row_number";
    }
    std::vector<PlanInput> whole_files;
    std::vector<std::vector<PlanInput>> splits;
    for(const auto &file:files) {
        const auto identity=file.uri.empty()?file.file.string():file.uri;
        const auto metadata=source.file_row_groups.find(identity);
        const auto statistics=source.file_statistics.find(identity);
        if(ordinal_collision || file.empty || metadata==source.file_row_groups.end() ||
            metadata->second.size()<2 || statistics==source.file_statistics.end() || !statistics->second.rows_known || !statistics->second.data_bytes_known || statistics->second.data_bytes<target) {
            whole_files.push_back(file);continue;
        }
        uint64_t next_row=0,begin=0,bytes=0;
        std::vector<std::vector<PlanInput>> ranges;
        const auto flush=[&] {
            if(begin==next_row)return;
            auto input=file;input.range=ParquetReadRange{begin,next_row};ranges.push_back({std::move(input)});
            begin=next_row;bytes=0;
        };
        for(const auto &group:metadata->second) {
            require(group.row_start==next_row && group.rows<=uint64_t(INT64_MAX)-next_row,"invalid fixed row-group coverage");
            if(!group.rows)continue;
            if(begin!=next_row && (group.compressed_bytes>target || bytes>target-group.compressed_bytes))flush();
            next_row+=group.rows;
            bytes=group.compressed_bytes>UINT64_MAX-bytes?UINT64_MAX:bytes+group.compressed_bytes;
        }
        flush();
        require(next_row==statistics->second.rows,"row groups differ from fixed file statistics");
        // Preserve whole-file fallback for unsplittable/small compressed
        // content or plans whose ranges would exceed metadata bounds.
        if(ranges.size()<2 || splits.size()+ranges.size()+files.size()>10000)whole_files.push_back(file);
        else for(auto &range:ranges)splits.push_back(std::move(range));
    }
    auto groups=group_source_inputs(whole_files,target,scan.open_cost_bytes,source.file_statistics);
    for(auto &split:splits)groups.push_back(std::move(split));
    result.groups=std::move(groups);return result;
}

} // namespace cspark
