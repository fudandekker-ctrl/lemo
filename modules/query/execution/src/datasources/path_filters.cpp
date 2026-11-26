// Spark 4.0.1 pathFilters.scala. Apache License 2.0.
#include "lemo/execution/datasources/path_filters.hpp"
#include <cstring>
namespace lemo::execution::datasources {
PathFilters::GCArgs PathFilters::prepare(PlanningOwnerAccess &access,const std::map<std::string,std::string> &options,
        const std::string &default_zone,PathFilterProvider::Ptr provider) {
    catalyst::CaseInsensitiveStringMap map(options);
    auto zone = map.get("timeZone").value_or(default_zone);
    PathGlobMatcher::Ptr glob; std::optional<int64_t> before,after;
    if (auto pattern = map.get("pathglobfilter")) {
        if (!provider) throw std::logic_error("native filesystem glob provider unavailable");
        glob = provider->compile_glob(*pattern);
        if (!glob) throw std::logic_error("native filesystem glob provider returned no matcher");
    }
    if (auto value = map.get("modifiedbefore")) {
        if (!provider) throw std::logic_error("native modified-before timestamp provider unavailable");
        before = provider->parse_timestamp_micros(*value,zone,"modifiedBefore");
    }
    if (auto value = map.get("modifiedafter")) {
        if (!provider) throw std::logic_error("native modified-after timestamp provider unavailable");
        after = provider->parse_timestamp_micros(*value,zone,"modifiedAfter");
    }
    return {Fields({access.member(glob),before,after,std::move(zone),access.member(provider)})};
}
namespace {
int64_t source_long(uint64_t bits) { int64_t value; std::memcpy(&value,&bits,sizeof(value)); return value; }
}
bool PathFilters::accept(const FileStatusWithMetadata &file) const {
    auto access = catalyst::CurrentAccess::get();
    if (auto glob = access.local(fields_.get<0>()); glob && !glob->accept(file.path)) return false;
    if (!fields_.get<1>() && !fields_.get<2>()) return true;
    auto provider = access.local(fields_.get<4>());
    const auto micros = source_long(static_cast<uint64_t>(file.modification_time_ms) * uint64_t{1000});
    const auto local = provider->from_utc_time_micros(micros,fields_.get<3>());
    if (fields_.get<1>() && source_long(static_cast<uint64_t>(*fields_.get<1>())-static_cast<uint64_t>(local)) <= 0) return false;
    if (fields_.get<2>() && source_long(static_cast<uint64_t>(local)-static_cast<uint64_t>(*fields_.get<2>())) <= 0) return false;
    return true;
}
}
