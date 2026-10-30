#include "cspark/native_planning/stage.hpp"

namespace cspark {
std::vector<std::vector<PlanInput>> native_source_partition_groups(const NativeSourceFiles &source) {
    if(source.partitions)return source.partitions->groups;
    std::vector<std::vector<PlanInput>> groups;
    for(const auto &file:source.files){PlanInput input;input.file=file;groups.push_back({std::move(input)});}
    for(const auto &uri:source.object_uris){PlanInput input;input.uri=uri;groups.push_back({std::move(input)});}
    if(groups.empty()){PlanInput input;input.empty=true;groups.push_back({std::move(input)});}
    return groups;
}
} // namespace cspark
