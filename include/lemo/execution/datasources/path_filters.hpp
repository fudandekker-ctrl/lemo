// Spark 4.0.1 pathFilters.scala. Apache License 2.0.
#pragma once
#include "lemo/execution/datasources/file_index.hpp"
namespace lemo::execution::datasources {
class PathGlobMatcher : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const PathGlobMatcher>;
    virtual bool accept(const std::string &qualified_path) const = 0;
protected:
    explicit PathGlobMatcher(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class PathFilterProvider : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const PathFilterProvider>;
    virtual PathGlobMatcher::Ptr compile_glob(const std::string &) const = 0;
    virtual int64_t parse_timestamp_micros(const std::string &,const std::string &time_zone_id,
        const std::string &strategy) const = 0;
    virtual int64_t from_utc_time_micros(int64_t utc,const std::string &time_zone_id) const = 0;
protected:
    explicit PathFilterProvider(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class PathFilters final : public PlanningHeapObject {
    using Fields = catalyst::PlanningFields<cppgc::Member<const PathGlobMatcher>,std::optional<int64_t>,
        std::optional<int64_t>,std::string,cppgc::Member<const PathFilterProvider>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<PathFilters>;
    static GCArgs prepare(PlanningOwnerAccess &,const std::map<std::string,std::string> &,
        const std::string &default_time_zone,PathFilterProvider::Ptr = {});
public:
    using Ptr = PlanningBorrow<const PathFilters>;
    PathFilters(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    bool accept(const FileStatusWithMetadata &) const;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
}
