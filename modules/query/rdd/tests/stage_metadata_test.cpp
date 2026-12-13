#include "gtest_runner.hpp"
#include "lemo/scheduler/stage_info.hpp"
#include <chrono>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <type_traits>
namespace {
namespace s=lemo::scheduler;
namespace r=lemo::rdd;
using Info=lemo::storage::RDDInfo;
using Level=lemo::storage::StorageLevel;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch (const std::logic_error &error) { if (std::string(error.what()).find(text)!=std::string::npos) return;throw; }
    throw std::runtime_error("expected unsupported metadata operation");
}
int64_t now() { return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count(); }
void locations() {
    // TaskSetManagerSuite.scala:1248-1253, plus source parser boundary cases.
    static_assert(std::is_abstract<s::TaskLocation>::value);
    check(s::TaskLocation::create("host1")->equals(s::HostTaskLocation("host1")),"source host location");
    check(s::TaskLocation::create("hdfs_cache_host1")->equals(s::HDFSCacheTaskLocation("host1")),"source HDFS cache location");
    check(s::TaskLocation::create("executor_host1_3")->equals(s::ExecutorCacheTaskLocation("host1","3")),"source executor cache location");
    auto many=s::TaskLocation::create("executor_some.host1_executor_task_3");
    check(many->equals(s::ExecutorCacheTaskLocation("some.host1","executor_task_3")) && many->to_string()=="executor_some.host1_executor_task_3","executor id preserves all underscores after first separator");
    auto direct=s::TaskLocation::create("node","executor_9");
    check(direct->host()=="node" && direct->to_string()=="executor_node_executor_9" && s::TaskLocation::create(direct->to_string())->equals(*direct),"direct source constructor and parser agree");
    check(!s::HostTaskLocation("node").equals(s::HDFSCacheTaskLocation("node")) && !s::ExecutorCacheTaskLocation("node","1").equals(s::ExecutorCacheTaskLocation("node","2")),"case identity includes source subtype and executor");
    check(s::TaskLocation::create("")->to_string().empty() && s::TaskLocation::create("hdfs_cache_")->host().empty(),"source does not invent nonempty-host validation");
    check(s::TaskLocation::create("executor_host_")->equals(s::ExecutorCacheTaskLocation("host","")) && s::TaskLocation::create("executor__")->equals(s::ExecutorCacheTaskLocation("","")),"positive split limit retains empty trailing fields");
    check(s::TaskLocation::create("hdfs_cache_executor_host_id")->equals(s::HDFSCacheTaskLocation("executor_host_id")),"source HDFS prefix takes precedence");
    for (const auto &text : {std::string("executor_"),std::string("executor_host")})
        rejects([&] { s::TaskLocation::create(text); },"Illegal executor location format: "+text);
}
void rdd_info() {
    Info info(1,"one",100,Level::none(),true,{1,6,8},"callsite",{},r::DeterministicLevel::INDETERMINATE);
    check(info.id==1 && info.name=="one" && info.num_partitions==100 && info.storage_level==Level::none() && info.is_barrier && info.parent_ids==std::vector<int32_t>({1,6,8}) && info.call_site=="callsite" && !info.scope && info.output_deterministic_level==r::DeterministicLevel::INDETERMINATE,"JsonProtocolSuite source constructor fields retained without a JSON codec");
    check(!info.is_cached() && info.num_cached_partitions==0 && info.mem_size==0 && info.disk_size==0,"zero cache observations are independent of storage intent");
    info.mem_size=100;check(!info.is_cached(),"bytes alone do not prove cached partitions");
    info.num_cached_partitions=1;check(info.is_cached(),"positive bytes plus cached partition count");
    info.mem_size=0;info.disk_size=7;check(info.is_cached(),"disk cache observation");
    info.disk_size=0;check(!info.is_cached(),"partitions alone do not prove cached bytes");
    info.mem_size=std::numeric_limits<int64_t>::max();info.disk_size=1;check(!info.is_cached(),"source Long overflow wraps rather than C++ UB");
    info.mem_size=std::numeric_limits<int64_t>::min();info.disk_size=-1;check(info.is_cached(),"negative-source input still follows wrapping sum");
    info.name="renamed";info.storage_level=Level::disk_only();
    Info other(2,"other",0,Level::none(),false,{});check(info.compare(other)==-1 && other.compare(info)==1,"source ID comparison");
    Info high(std::numeric_limits<int32_t>::max(),"high",0,{},false,{}),low(-1,"low",0,{},false,{});
    check(high.compare(low)==std::numeric_limits<int32_t>::min(),"source Int compare subtraction wrap preserved");
    Info explicit_null_scope(3,"scope",0,Level::none(),false,{},"",Info::Scope{std::shared_ptr<const r::RDDOperationScope>{}});
    check(explicit_null_scope.scope.has_value() && !*explicit_null_scope.scope,"None and Some(null) scope remain distinct");
    check(int(r::DeterministicLevel::DETERMINATE)==0 && int(r::DeterministicLevel::UNORDERED)==1 && int(r::DeterministicLevel::INDETERMINATE)==2,"complete source enum order, no inferred RDD property");
    rejects([&] { info.to_string(); },"Utils.bytesToString");
}
void stage_info() {
    auto rdd=std::make_shared<Info>(1,"one",100,Level::none(),false,std::vector<int32_t>{});
    auto preferred=s::TaskLocation::create("executor_node_3");
    s::StageInfo info(1,1,"me-stage",2,{rdd},{1,2,3},"details",{},{{preferred},{}},0,7);
    check(info.stage_id==1 && info.attempt_number()==1 && info.name=="me-stage" && info.num_tasks==2 && info.rdd_infos==std::vector<Info::Ptr>{rdd} && info.parent_ids==std::vector<int32_t>({1,2,3}) && info.details=="details" && !info.task_metrics && info.task_locality_preferences.size()==2 && info.task_locality_preferences[0][0]==preferred && info.shuffle_dep_id==0 && info.resource_profile_id==7,"full StageInfo constructor preserves owned snapshots and source nullable metrics");
    check(!info.submission_time && !info.completion_time && !info.failure_reason && info.accumulables.empty() && !info.is_shuffle_push_enabled && info.shuffle_merger_count==0 && info.get_status_string()=="running","initial StageInfo needs no fabricated TaskMetrics or completion facts");
    info.failure_reason="reason without completion";check(info.get_status_string()=="running","failure reason alone is not terminal");
    info.completion_time=0;check(info.get_status_string()=="failed","Some zero completion is defined and source failure field is honored");
    info.failure_reason.reset();check(info.get_status_string()=="succeeded","completion without reason means succeeded");
    info.submission_time=12;info.set_push_based_shuffle_enabled(true);info.set_shuffle_merger_count(-1);
    const auto before=now();info.stage_failed("");const auto after=now();
    check(info.failure_reason=="" && info.completion_time && *info.completion_time>=before && *info.completion_time<=after && info.submission_time==12 && info.get_status_string()=="failed","stageFailed records exact empty reason and wall-clock milliseconds without erasing submission");
    check(info.is_shuffle_push_enabled && info.shuffle_merger_count==-1,"source metadata setters do not invent backend validation or execution");
    rdd->num_cached_partitions=2;check(info.rdd_infos[0]->num_cached_partitions==2,"source RDDInfo object reference identity retained");
    s::StageInfo initial(9,0,"skipped",0,{}, {},"details",{}, {},{},0);
    check(initial.attempt_number()==0 && !initial.task_metrics && initial.get_status_string()=="running","DAGScheduler SPARK-32920 initial/skipped-stage null-metrics oracle");
}
} // namespace

TEST(StageMetadata, Locations) {
    locations();
}

TEST(StageMetadata, RddInfo) {
    rdd_info();
}

TEST(StageMetadata, StageInfo) {
    stage_info();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
