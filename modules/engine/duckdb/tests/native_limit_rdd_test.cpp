#include <algorithm>
#include "gtest_runner.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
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
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/table/parquet.hpp"
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
namespace {
using namespace lemo;namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace fs=std::filesystem;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("missing Limit refusal: "+text);}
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
        if(!NativeSparkContext::is_native_safe(context))throw std::invalid_argument("uncertified fixture Context");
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
    static void validate(const std::shared_ptr<::Services>&value){::Services::validate(value);}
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
    auto table=test::native_rdd::make<NativeQueryTable>(relation,make_native_fixed_read_builder(access,{{std::string("orders"),fixed}},split));
    auto logical = c::DataSourceRelation::create(access,table);
    auto optimized = test::native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(logical);
    auto scan = test::native_rdd::cast<c::DataSourceScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return test::native_rdd::make<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}

void exercise(const TableDefinition &fixed,const fs::path &directory) {
    e::PlanningHeapHost heap;
    std::vector<std::function<void()>> native_actions;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([]{return util::CallSite{"BaseLimit fixture","actual original local/global phase metadata"};},
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create();auto scan=physical_scan(fixed,splits);
        scan->bind_rdd_backend(backend);
        auto local_node=test::native_rdd::make<e::LocalLimitExec>(3,scan);local_node->bind_rdd_backend(backend);
        auto local=test::native_rdd::cast<NativeNarrowPlanningRDD>(local_node->execute());
        auto source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(local->parent());
        check(source && local->limit_binding() && !local->sort_binding() && splits.value()==1,"BaseLimit do_execute lost actual parent or typed proof");
        check(local->limit_binding()->scope()==NativeLimitScope::Local && local->limit_binding()->upper_bound()==3 &&
            local->limit_binding()->count()==std::optional<uint64_t>{3} && local->limit_binding()->skip()==0 &&
            local->limit_binding()->input_layout()->owner()==source,"LocalLimit bound normalization or owner changed");
        auto dep=std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(local->dependencies()->front());
        check(dep && dep->rdd()==source->core() && local->partitions()->size()==source->partitions()->size(),"Limit has no actual one-to-one dependency");
        for(size_t i=0;i<source->partitions()->size();++i)
            check(local->partitions()->at(i)==source->partitions()->at(i) && dep->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},"Limit changed source partition identity");
        auto compiled=compile_native_rdd_region(*local);
        check(compiled.computation->fragment().partitioning.scope==NativePartitionScope::RowLocal &&
            compiled.computation->fragment().format_version==39,"positive LocalLimit must use actual local pipeline codec even with a single source");
        auto source_schema=prepare_native_rdd_output_schema(*source);
        auto source_cut=compile_native_rdd_region(NativeRDDRegionSelection{local,{{local->region()->children()[0],source,source_schema,
            NativeRDDRegionInputRole::SourceComputationOutput}}});
        check(source_cut.computation && source_cut.computation->fragment().format_version==39,"Limit actual Source computation output cutoff failed");
        check(source->partitions()->size()==2,"fixed per-file LocalLimit test assumes its two genuine input partitions");
        for(size_t i=0;i<source->partitions()->size();++i) {
            const auto part=std::dynamic_pointer_cast<const NativeSourceRDDPartition>(source->partitions()->at(i));
            auto engine=std::make_shared<DuckDBExecutor>((directory/("local-"+std::to_string(i))).string());
            auto uri=native_fixed_uri_input(*source->source_partitions()[i],compiled.source_port);StorageScanSession lease(*engine,uri.selected_uris());
            auto files=uri.resolve_locations([&](const std::string &selected){return lease.location(selected);});
            auto checked=compiled.computation;DuckDBPlan plan{[checked,files](d::Connection &worker){return restore_native_task(worker,checked->fragment(),{files},{},checked);}};
            auto stream=NativeQueryStream::open(engine,plan);size_t rows=0;
            std::vector<int64_t> keys;
            while(auto batch=stream->fetch()) {
                for(d::idx_t row=0;row<batch->size();++row) {
                    const auto key=batch->GetValue(0,row), payload=batch->GetValue(1,row);
                    check(!key.IsNull(), "local Limit invented NULL key");
                    const auto value=key.GetValue<int64_t>();
                    check(value>=0 && value<(i==0?17:4) &&
                        (i==0 ? (!payload.IsNull() && payload.GetValue<int64_t>()==value) : payload.IsNull()),
                        "local Limit output is a complete legal input row including payload/NULL");
                    check(std::find(keys.begin(),keys.end(),value)==keys.end(), "local Limit duplicated an input row");
                    keys.push_back(value);
                }
                rows+=batch->size();
            }
            stream->close();
            check(rows==3,"actual local Limit did not take three rows from each independently larger input partition");
        }
        auto exchange_node=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),local->region());
        auto shuffled=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(exchange_node,local));
        auto global_node=test::native_rdd::make<e::GlobalLimitExec>(5,shuffled->region(),2);
        auto global=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(global_node,shuffled));
        check(global->get_num_partitions()==1 && global->limit_binding()->scope()==NativeLimitScope::Global &&
            global->limit_binding()->count()==std::optional<uint64_t>{3} && global->limit_binding()->skip()==2,
            "source slice(offset,upper) was not normalized exactly once");
        auto global_code=compile_native_rdd_region(*global);
        check(global_code.computation->fragment().partitioning.scope==NativePartitionScope::Single &&
            global_code.computation->fragment().format_version!=39 && global_code.computation->fragment().format_version!=40,
            "GlobalLimit offset must retain complete Single codec, not local candidate");
        auto offset_node=test::native_rdd::make<e::GlobalLimitExec>(-1,shuffled->region(),4);
        auto offset=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(offset_node,shuffled));
        check(!offset->limit_binding()->count() && offset->limit_binding()->skip()==4 && compile_native_rdd_region(*offset).computation,
            "offset-only lost its unlimited upper bound or native codec");
        auto another_global=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(test::native_rdd::make<e::GlobalLimitExec>(2,global->region()),global));
        check(another_global->parent()==global && another_global->get_num_partitions()==1,"already-Single child was replaced with another Shuffle");
        auto whole_single=compile_native_rdd_region(*another_global);
        check(whole_single.computation->fragment().partitioning.scope==NativePartitionScope::Single &&
            whole_single.computation->fragment().format_version!=39 && whole_single.computation->fragment().format_version!=40,
            "whole genuine Single GlobalLimit chain was mistaken for an independent local candidate");
        auto single_local=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(test::native_rdd::make<e::LocalLimitExec>(5,shuffled->region()),shuffled));
        check(compile_native_rdd_region(*single_local).computation->fragment().format_version==39,
            "independent LocalCandidate over actual Single must still use local codec");
        auto single_order=test::native_rdd::make<c::SortOrder>(single_local->region()->output()[0],c::SortDirection::ascending());
        auto single_sorted=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{single_order},false,single_local->region()),single_local));
        auto complete_global=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(test::native_rdd::make<e::GlobalLimitExec>(5,single_sorted->region(),2),single_sorted));
        auto complete_code=compile_native_rdd_region(*complete_global);
        check(complete_code.computation->fragment().partitioning.scope==NativePartitionScope::Single &&
            complete_code.computation->fragment().format_version!=39 && complete_code.computation->fragment().format_version!=40,
            "real Single whole-region Global slice/local take/Sort combination must retain generic complete-domain codec");
        auto actual_global_cut=compile_native_rdd_region(NativeRDDRegionSelection{another_global,{{another_global->region()->children()[0],global,prepare_native_rdd_output_schema(*global)}}});
        check(bool(actual_global_cut.computation),"actual preceding Global phase cutoff failed");
        rejects([&]{backend->limit(test::native_rdd::make<e::GlobalLimitExec>(3,source->region()),source);},"physical requirements");
        auto zero_limit=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(test::native_rdd::make<e::LocalLimitExec>(0,source->region()),source));
        check(zero_limit->get_num_partitions()==source->get_num_partitions() && zero_limit->limit_binding()->count()==std::optional<uint64_t>(0),
            "LocalLimit0 changed parent partitions or its native zero bound");
        auto zero_code=compile_native_rdd_region(*zero_limit);
        check(zero_code.computation->fragment().format_version==67 &&
            native_task_validation_class(zero_code.computation->fragment())==83,"LocalLimit0 lost its required restore capability");
        auto zero_engine=std::make_shared<DuckDBExecutor>((directory/"zero-limit").string());
        auto zero_uri=native_fixed_uri_input(*source->source_partitions()[0],zero_code.source_port);
        StorageScanSession zero_lease(*zero_engine,zero_uri.selected_uris());
        auto zero_files=zero_uri.resolve_locations([&](const std::string &selected){return zero_lease.location(selected);});
        auto downgraded=zero_code.computation->fragment();downgraded.format_version=39;
        rejects([&]{
            DuckDBPlan bad{[downgraded,zero_files](d::Connection &worker){
                return restore_native_task(worker,downgraded,{zero_files});}};
            auto stream=NativeQueryStream::open(zero_engine,bad);
            while(stream->fetch()){}stream->close();
        },"Limit bounds/role");
        auto zero=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{},source->region()),source));
        auto zero_limited=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(
            test::native_rdd::make<e::LocalLimitExec>(2,zero->region()),zero));
        auto zero_layout=prepare_native_rdd_output_layout(zero_limited);
        check(zero_layout->business_attributes().empty() && zero_layout->row_carrier_ordinal()==std::optional<uint32_t>{0} &&
            compile_native_rdd_region(*zero_limited).computation,"zero-business Limit lost its actual row domain");
        auto other_services=Services::create(host);auto other=test::native_rdd::backend(other_services);
        rejects([&]{other->limit(local_node,source);},"same-query");
        auto changed=test::native_rdd::make<e::LocalLimitExec>(4,source->region());
        rejects([&]{local->limit_binding()->validate(*changed,*source);},"immutable actual phase");
        auto replacement=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(scan));
        rejects([&]{local->limit_binding()->validate(*local_node,*replacement);},"actual RDD owner/physical schema");
        // Exactly one local Limit plus local Order is the existing format39 shape.
        auto key=test::native_rdd::make<c::SortOrder>(local->region()->output()[0],c::SortDirection::ascending());
        auto sorted=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{key},false,local->region()),local));
        auto local_order_code=compile_native_rdd_region(*sorted);
        check(local_order_code.computation->fragment().format_version==39,"valid local Order/one Limit codec combination was rejected");
        auto upper=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(test::native_rdd::make<e::LocalLimitExec>(1,local->region()),local));
        rejects([&]{compile_native_rdd_region(*upper);},"preceding Limit cutoff");
        auto split_code=compile_native_rdd_region(NativeRDDRegionSelection{upper,{{upper->region()->children()[0],local,prepare_native_rdd_output_schema(*local)}}});
        check(split_code.computation->fragment().format_version==39,"multiple real local phases could not use their actual computed cutoff");
        auto after_offset=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(test::native_rdd::make<e::LocalLimitExec>(1,offset->region()),offset));
        rejects([&]{compile_native_rdd_region(*after_offset);},"GlobalLimit computed cutoff");
        auto offset_cut=compile_native_rdd_region(NativeRDDRegionSelection{after_offset,{{after_offset->region()->children()[0],offset,prepare_native_rdd_output_schema(*offset)}}});
        check(offset_cut.computation->fragment().format_version==39,"local phase after real global offset cutoff lost local capability");
        auto substitute=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(local_node,source));
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{upper->region()->children()[0],substitute,prepare_native_rdd_output_schema(*local)}}});},"actual owner/physical child occurrence");
        check(splits.value()==1,"Limit compilation and foreign-owner checks must not resplit the actual Scan");
    });
    heap.collect();heap.close();
    for(auto &action:native_actions)action();
}
}

TEST(NativeLimitRdd, LimitFromFixedParquetPartitions) {
    lemo::test::initialize_planner_conf();
    auto root=util::ThreadContext::bind_root();
    std::string pattern=(fs::temp_directory_path()/"lemo-base-limit-XXXXXX").string();
    if(!mkdtemp(pattern.data()))throw std::runtime_error("Limit fixture directory");
    const fs::path directory=pattern;
    struct Cleanup {
        fs::path path;
        ~Cleanup() { std::error_code error; fs::remove_all(path,error); if(error) ADD_FAILURE() << "fixture cleanup: " << error.message(); }
    } cleanup{directory};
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
