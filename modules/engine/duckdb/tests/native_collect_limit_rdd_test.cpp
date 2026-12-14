#include "gtest_runner.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "native_rdd_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/table/parquet.hpp"
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
#include <cstdlib>
#include <exception>
namespace {
using namespace lemo;namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace fs=std::filesystem;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("missing Limit refusal: "+text);}
struct Directory {
    fs::path path;
    Directory() {
        auto pattern=(fs::temp_directory_path()/"lemo-collect-limit-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("CollectLimit fixture directory");
        path=created;
    }
    ~Directory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"retained CollectLimit metadata fixture: "<<path<<'\n';return;
        }
        std::error_code error;fs::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove CollectLimit metadata fixture "<<path<<": "<<error.message();
    }
};
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(bool nocase=false) : database_(nullptr), connection_(database_) {
        if(nocase) {
            auto result=connection_.Query("SET default_collation = 'nocase'");
            if(result->HasError())result->ThrowError();
        }
    }
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_; d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<Services> create(std::shared_ptr<NativeSparkContext> context) {
        if(!NativeSparkContext::is_native_safe(context))throw std::invalid_argument("uncertified native phase Context");
        auto value=std::shared_ptr<Services>(new Services(std::move(context)));value->owner_=value;return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if(!value)throw std::invalid_argument("missing native phase services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner) || !NativeSparkContext::is_native_safe(value->context_))
            throw std::invalid_argument("foreign native phase services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; return std::make_unique<Compile>(nocase);
    }
    mutable int compilations = 0;
    bool nocase=false;
private: explicit Services(std::shared_ptr<NativeSparkContext> context):context_(std::move(context)){}
    std::weak_ptr<Services> owner_;const std::shared_ptr<NativeSparkContext> context_;
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::Services>> {
    static std::shared_ptr<::Services> prepare(std::shared_ptr<::Services> value){validate(value);return value;}
    static void validate(const std::shared_ptr<::Services> &value){::Services::validate(value);}
};
}
namespace {
using Counter=test::native_rdd::Counter;
e::PlanningBorrow<const e::datasources::v2::BatchScanExec> physical_scan(const TableDefinition &fixed,
        Counter splits) {
    BoundRelation relation{9,"orders","o",fixed};
    relation.definition.files.clear(); relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear(); relation.definition.file_row_groups.clear();
    auto access=e::CurrentAccess::get();
    using Capture=std::tuple<c::QualifiedNative<Counter>>;
    auto split=NativeFixedSplitProvider::make(access,Capture{c::qualify_native(splits)},
        [](e::PlanningOwnerAccess &,const Capture &capture,physical::SourcePartitionDomain domain){
            std::get<0>(capture).get().increment();return physical::fixed_source_domain_partitions(domain);
        });
    auto table=test::native_rdd::make<NativeQueryTable>(relation,make_native_fixed_read_builder(access,{{"orders",fixed}},split));
    auto logical = c::DataSourceV2Relation::create(access,table);
    auto optimized = test::native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(logical);
    auto scan = test::native_rdd::cast<c::DataSourceV2ScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return test::native_rdd::make<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}

void exercise(const TableDefinition &fixed,const fs::path &) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([]{return util::CallSite{"CollectLimit fixture","actual original internal RDD phases"};},
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create();auto scan=physical_scan(fixed,splits);scan->bind_rdd_backend(backend);
        auto node=test::native_rdd::make<e::CollectLimitExec>(5,scan,2);node->bind_rdd_backend(backend);
        auto final=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(node->execute());
        auto shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(final->parent());
        auto candidate=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(shuffle->parent());
        auto source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(candidate->parent());
        check(final && shuffle && candidate && source && splits.value()==1,"Collect doExecute did not retain its actual child RDD chain");
        check(final->region()->fast_equals(*node) && candidate->region()->fast_equals(*node) &&
            !test::native_rdd::cast<e::BaseLimitExec>(candidate->region()) &&
            !test::native_rdd::cast<e::exchange::ShuffleExchangeExec>(shuffle->region()),"Collect forged physical phases or Exchange");
        check(candidate->phase_binding()->scope()==NativeCollectLimitScope::Candidate && candidate->phase_binding()->count()==std::optional<uint64_t>{5} &&
            candidate->phase_binding()->skip()==0 && final->phase_binding()->count()==std::optional<uint64_t>{3} &&
            final->phase_binding()->skip()==2,"Collect normalized upper bound/offset more than once");
        check(candidate->phase_binding()->input_layout()->owner()==source && final->phase_binding()->input_layout()->owner()==shuffle,
            "Collect phases did not retain actual computed input owner layouts");
        check(*candidate->partitions()==*source->partitions() && final->get_num_partitions()==1 && shuffle->collect_origin()->fast_equals(*node),
            "Collect actual partition domains changed");
        check(shuffle->dependency() && shuffle->handle(),"Collect retains its dependency and handle");
        check(dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()) &&
            shuffle->dependency()->rdd()==candidate->core() && shuffle->dependency()->rdd()->get_num_partitions()==source->get_num_partitions(),"Collect internal Shuffle lost actual producer domain");
        shuffle->handle()->validate(shuffle->dependency());
        auto local=compile_native_rdd_region(*candidate);auto result=compile_native_rdd_region(*final);auto read=compile_native_rdd_region(*shuffle);
        check((local.computation->fragment().format_version==39 || local.computation->fragment().format_version==40) &&
            local.computation->fragment().partitioning.scope==NativePartitionScope::RowLocal,"Collect Candidate did not retain existing local codec");
        check(result.computation->fragment().format_version!=39 && result.computation->fragment().format_version!=40 &&
            result.computation->fragment().partitioning.scope==NativePartitionScope::Single && read.computation,
            "Collect Final did not retain complete Single codec");
        check(local.output_layout->owner()==candidate && result.output_layout->owner()==final,"Collect output layouts lost actual phase owners");
        // A genuine one-bucket Exchange is already the actual complete child;
        // it is not this Collect's internal Candidate Gather.
        for (const bool hash : {false, true}) {
            c::PartitioningPtr distribution=c::SinglePartition::instance();
            if (hash) distribution=test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{scan->output().at(0)},1);
            auto exchange=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(distribution,scan);
            auto reader=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(exchange,source));
            auto after_exchange=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(backend->collect_limit(
                test::native_rdd::make<e::CollectLimitExec>(4,reader->region(),1),reader));
            check(after_exchange && after_exchange->parent()==reader && reader->get_num_partitions()==1 &&
                !reader->collect_origin() && after_exchange->phase_binding()->count()==std::optional<uint64_t>{3} &&
                compile_native_rdd_region(*after_exchange).computation,
                "Collect rejected its actual ordinary Single/Hash1 computed child");
        }
        auto forged_origin=test::native_rdd::make<e::CollectLimitExec>(6,scan,2);
        rejects([&]{test::native_rdd::make<NativeCollectLimitBinding>(forged_origin,
            NativeCollectLimitScope::Final,shuffle);},"actual internal Single Shuffle");
        // Matching the reader's visible PP is insufficient: it contains the
        // old Candidate rows, before the old Final's nonzero offset.
        auto nested_wrong_origin=test::native_rdd::make<e::CollectLimitExec>(1,shuffle->region());
        rejects([&]{backend->collect_limit(nested_wrong_origin,shuffle);},"actual internal Single Shuffle");
        auto offset_node=test::native_rdd::make<e::CollectLimitExec>(-1,scan,4);
        auto offset=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(backend->collect_limit(offset_node,source));
        auto offset_shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(offset->parent());
        check(offset_shuffle && offset_shuffle->parent()==source && !offset->phase_binding()->count() && offset->phase_binding()->skip()==4 &&
            compile_native_rdd_region(*offset).computation,"offset-only Collect inserted a Candidate or lost drop");
        auto projected=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(test::native_rdd::make<e::ProjectExec>(
            e::ProjectExec::NamedList{source->region()->output().at(1)},source->region()),source));
        auto order=test::native_rdd::make<c::SortOrder>(projected->region()->output().at(0),c::SortDirection::ascending());
        auto sorted=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(test::native_rdd::make<e::SortExec>(
            c::SortOrder::Ordering{order},false,projected->region()),projected));
        auto after_sort=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(backend->collect_limit(
            test::native_rdd::make<e::CollectLimitExec>(4,sorted->region(),1),sorted));
        auto sorted_shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(after_sort->parent());
        auto sorted_candidate=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(sorted_shuffle->parent());
        check(sorted_candidate->parent()==sorted && sorted_candidate->phase_binding()->input_layout()->owner()==sorted &&
            sorted_candidate->task_inputs().at(0).owner==sorted && compile_native_rdd_region(*sorted_candidate).computation,
            "Collect Candidate recompiled file source instead of actual Project/Sort computed output");
        auto one=discover_parquet_table({fixed.files.at(0)});
        auto single_scan=physical_scan(one,splits);auto single_source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(single_scan));
        auto single_node=test::native_rdd::make<e::CollectLimitExec>(5,single_scan,2);
        auto single=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(backend->collect_limit(single_node,single_source));
        check(single->parent()==single_source && single->get_num_partitions()==1 && compile_native_rdd_region(*single).computation,
            "single-partition Collect inserted Shuffle or Candidate");
        auto zero=test::native_rdd::cast<NativeEmptyPlanningRDD>(backend->collect_limit(
            test::native_rdd::make<e::CollectLimitExec>(0,scan),source));
        check(zero && zero->get_num_partitions()==1 && zero->dependencies()->empty() &&
            compile_native_rdd_region(*zero).computation,
            "CollectLimit(0) did not retain Spark's independent single empty partition");
        for(const auto skip:std::vector<int32_t>{2,3}) {
            auto empty=test::native_rdd::cast<NativeEmptyPlanningRDD>(backend->collect_limit(
                test::native_rdd::make<e::CollectLimitExec>(2,scan,skip),source));
            check(empty && empty->get_num_partitions()==1 && empty->dependencies()->empty() &&
                compile_native_rdd_region(*empty).computation,"Collect slice past upper bound was not empty");
        }
        rejects([&]{test::native_rdd::make<e::CollectLimitExec>(0,scan,-1);},"CollectLimit requires");
        auto foreign=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(scan));
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0],foreign,{},
            NativeRDDRegionInputRole::SourceComputationOutput}}});},"exact actual phase input owner");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0],source,{}}}});},"computed output input role");
        check(splits.value()==2,"Collect phase compilation re-split its original source");
    });
    heap.collect();heap.close();
}
}

TEST(NativeCollectLimitRdd, CollectLimitFromFixedParquetPartitions) {
    lemo::test::initialize_planner_conf();
    auto root=util::ThreadContext::bind_root();
    Directory fixture;const auto &directory=fixture.path;
    DuckDBExecutor writer((directory/"writer").string());
    auto first=directory/"a.parquet",second=directory/"b.parquet";
    writer.query("COPY (SELECT i::BIGINT k,i::BIGINT v FROM range(17)t(i)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT i::BIGINT k,NULL::BIGINT v FROM range(4)t(i)) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    exercise(discover_parquet_table({first,second}),directory);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
