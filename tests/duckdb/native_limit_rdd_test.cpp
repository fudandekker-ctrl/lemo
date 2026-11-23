#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/executor/native_plan.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/rdd/native_spark_context.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/table/parquet.hpp"
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
namespace {
using namespace cspark;namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace fs=std::filesystem;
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
    explicit Services(std::shared_ptr<SparkContext> context) : context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; return std::make_unique<Compile>(nocase);
    }
    mutable int compilations = 0;
    bool nocase=false;
private: const std::shared_ptr<SparkContext> context_;
};
std::shared_ptr<e::datasources::v2::BatchScanExec> physical_scan(const TableDefinition &fixed,
        const std::shared_ptr<std::atomic<int>> &splits) {
    BoundRelation relation{9,"orders","o",fixed};
    relation.definition.files.clear(); relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear(); relation.definition.file_row_groups.clear();
    auto table = std::make_shared<NativeQueryTable>(relation,make_native_fixed_read_builder({{"orders",fixed}},
        [splits](physical::SourcePartitionDomain domain) {
            ++*splits; return physical::fixed_source_domain_partitions(domain);
        }));
    auto logical = c::DataSourceV2Relation::create(table);
    auto optimized = e::datasources::v2::V2ScanRelationPushDown().apply(logical);
    auto scan = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return std::make_shared<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}

void exercise(const TableDefinition &fixed,const fs::path &directory) {
    auto host=std::make_shared<NativeSparkContext>([]{return util::CallSite{"BaseLimit fixture","actual original local/global phase metadata"};},
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(host);auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    auto splits=std::make_shared<std::atomic<int>>(0);auto scan=physical_scan(fixed,splits);
    scan->bind_rdd_backend(backend);
    auto local_node=std::make_shared<e::LocalLimitExec>(3,scan);local_node->bind_rdd_backend(backend);
    auto local=std::dynamic_pointer_cast<NativeNarrowRDD>(local_node->execute());
    auto source=std::dynamic_pointer_cast<NativeDataSourceRDD>(local->parent());
    check(source && local->limit_binding() && !local->sort_binding() && *splits==1,"BaseLimit do_execute lost actual parent or typed proof");
    check(local->limit_binding()->scope()==NativeLimitScope::Local && local->limit_binding()->upper_bound()==3 &&
        local->limit_binding()->count()==std::optional<uint64_t>{3} && local->limit_binding()->skip()==0 &&
        local->limit_binding()->input_layout()->owner()==source,"LocalLimit bound normalization or owner changed");
    auto dep=std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(local->dependencies()->front());
    check(dep && dep->rdd()==source && local->partitions()->size()==source->partitions()->size(),"Limit has no actual one-to-one dependency");
    for(size_t i=0;i<source->partitions()->size();++i)
        check(local->partitions()->at(i)==source->partitions()->at(i) && dep->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},"Limit changed source partition identity");
    auto compiled=compile_native_rdd_region(*local);
    check(compiled.computation->fragment().partitioning.scope==NativePartitionScope::RowLocal &&
        compiled.computation->fragment().format_version==39,"positive LocalLimit must use actual local pipeline codec even with a single source");
    auto source_schema=native_rdd_task_output_schema(*source);
    auto source_cut=compile_native_rdd_region(NativeRDDRegionSelection{local,{{local->region()->children()[0],source,source_schema,
        NativeRDDRegionInputRole::SourceComputationOutput}}});
    check(source_cut.computation && source_cut.computation->fragment().format_version==39,"Limit actual Source computation output cutoff failed");
    check(source->partitions()->size()==2,"fixed per-file LocalLimit test assumes its two genuine input partitions");
    for(size_t i=0;i<source->partitions()->size();++i) {
        const auto part=std::dynamic_pointer_cast<const NativeSourceRDDPartition>(source->partitions()->at(i));
        auto engine=std::make_shared<DuckDBExecutor>((directory/("local-"+std::to_string(i))).string());
        auto uri=native_fixed_uri_input(*part->input(),compiled.source_port);StorageScanSession lease(*engine,uri.selected_uris());
        auto files=uri.resolve_locations([&](const std::string &selected){return lease.location(selected);});
        auto checked=compiled.computation;DuckDBPlan plan{[checked,files](d::Connection &worker){return restore_native_task(worker,checked->fragment(),{files},{},checked);}};
        auto stream=NativeQueryStream::open(engine,plan);size_t rows=0;
        while(auto batch=stream->fetch())rows+=batch->size();stream->close();
        check(rows==3,"actual local Limit did not take three rows from each independently larger input partition");
    }
    auto exchange_node=std::make_shared<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),local->region());
    auto shuffled=std::dynamic_pointer_cast<NativeShuffledRDD>(backend->shuffle_exchange(exchange_node,local));
    auto global_node=std::make_shared<e::GlobalLimitExec>(5,shuffled->region(),2);
    auto global=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->limit(global_node,shuffled));
    check(global->get_num_partitions()==1 && global->limit_binding()->scope()==NativeLimitScope::Global &&
        global->limit_binding()->count()==std::optional<uint64_t>{3} && global->limit_binding()->skip()==2,
        "source slice(offset,upper) was not normalized exactly once");
    auto global_code=compile_native_rdd_region(*global);
    check(global_code.computation->fragment().partitioning.scope==NativePartitionScope::Single &&
        global_code.computation->fragment().format_version!=39 && global_code.computation->fragment().format_version!=40,
        "GlobalLimit offset must retain complete Single codec, not local candidate");
    auto offset_node=std::make_shared<e::GlobalLimitExec>(-1,shuffled->region(),4);
    auto offset=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->limit(offset_node,shuffled));
    check(!offset->limit_binding()->count() && offset->limit_binding()->skip()==4 && compile_native_rdd_region(*offset).computation,
        "offset-only lost its unlimited upper bound or native codec");
    auto another_global=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->limit(std::make_shared<e::GlobalLimitExec>(2,global->region()),global));
    check(another_global->parent()==global && another_global->get_num_partitions()==1,"already-Single child was replaced with another Shuffle");
    auto whole_single=compile_native_rdd_region(*another_global);
    check(whole_single.computation->fragment().partitioning.scope==NativePartitionScope::Single &&
        whole_single.computation->fragment().format_version!=39 && whole_single.computation->fragment().format_version!=40,
        "whole genuine Single GlobalLimit chain was mistaken for an independent local candidate");
    auto single_local=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->limit(std::make_shared<e::LocalLimitExec>(5,shuffled->region()),shuffled));
    check(compile_native_rdd_region(*single_local).computation->fragment().format_version==39,
        "independent LocalCandidate over actual Single must still use local codec");
    auto single_order=std::make_shared<c::SortOrder>(single_local->region()->output()[0],c::SortDirection::ascending());
    auto single_sorted=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->sort(std::make_shared<e::SortExec>(c::SortOrder::Ordering{single_order},false,single_local->region()),single_local));
    auto complete_global=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->limit(std::make_shared<e::GlobalLimitExec>(5,single_sorted->region(),2),single_sorted));
    auto complete_code=compile_native_rdd_region(*complete_global);
    check(complete_code.computation->fragment().partitioning.scope==NativePartitionScope::Single &&
        complete_code.computation->fragment().format_version!=39 && complete_code.computation->fragment().format_version!=40,
        "real Single whole-region Global slice/local take/Sort combination must retain generic complete-domain codec");
    auto actual_global_cut=compile_native_rdd_region(NativeRDDRegionSelection{another_global,{{another_global->region()->children()[0],global,native_rdd_task_output_schema(*global)}}});
    check(bool(actual_global_cut.computation),"actual preceding Global phase cutoff failed");
    rejects([&]{backend->limit(std::make_shared<e::GlobalLimitExec>(3,source->region()),source);},"physical requirements");
    rejects([&]{backend->limit(std::make_shared<e::LocalLimitExec>(0,source->region()),source);},"positive bound");
    auto zero=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->project(std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{},source->region()),source));
    rejects([&]{backend->limit(std::make_shared<e::LocalLimitExec>(2,zero->region()),zero);},"zero-business Limit");
    auto other_services=std::make_shared<Services>(host);NativeSparkPlanRDDBackend other(other_services);
    rejects([&]{other.limit(local_node,source);},"same-query");
    auto changed=std::make_shared<e::LocalLimitExec>(4,source->region());
    rejects([&]{local->limit_binding()->validate(*changed,*source);},"immutable actual phase");
    auto replacement=std::dynamic_pointer_cast<NativeDataSourceRDD>(backend->data_source(scan));
    rejects([&]{local->limit_binding()->validate(*local_node,*replacement);},"actual RDD owner/physical schema");
    // Exactly one local Limit plus local Order is the existing format39 shape.
    auto key=std::make_shared<c::SortOrder>(local->region()->output()[0],c::SortDirection::ascending());
    auto sorted=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->sort(std::make_shared<e::SortExec>(c::SortOrder::Ordering{key},false,local->region()),local));
    auto local_order_code=compile_native_rdd_region(*sorted);
    check(local_order_code.computation->fragment().format_version==39,"valid local Order/one Limit codec combination was rejected");
    auto upper=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->limit(std::make_shared<e::LocalLimitExec>(1,local->region()),local));
    rejects([&]{compile_native_rdd_region(*upper);},"preceding Limit cutoff");
    auto split_code=compile_native_rdd_region(NativeRDDRegionSelection{upper,{{upper->region()->children()[0],local,native_rdd_task_output_schema(*local)}}});
    check(split_code.computation->fragment().format_version==39,"multiple real local phases could not use their actual computed cutoff");
    auto after_offset=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->limit(std::make_shared<e::LocalLimitExec>(1,offset->region()),offset));
    rejects([&]{compile_native_rdd_region(*after_offset);},"GlobalLimit computed cutoff");
    auto offset_cut=compile_native_rdd_region(NativeRDDRegionSelection{after_offset,{{after_offset->region()->children()[0],offset,native_rdd_task_output_schema(*offset)}}});
    check(offset_cut.computation->fragment().format_version==39,"local phase after real global offset cutoff lost local capability");
    auto substitute=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->limit(local_node,source));
    rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{upper->region()->children()[0],substitute,native_rdd_task_output_schema(*local)}}});},"actual owner/physical child occurrence");
    check(*splits==1,"Limit compilation and foreign-owner checks must not resplit the actual Scan");
}
}
int main(){try{
    auto root=util::ThreadContext::bind_root();std::string pattern=(fs::temp_directory_path()/"cspark-base-limit-XXXXXX").string();
    if(!mkdtemp(pattern.data()))throw std::runtime_error("Limit fixture directory");const fs::path directory=pattern;
    DuckDBExecutor writer((directory/"writer").string());auto first=directory/"a.parquet",second=directory/"b.parquet";
    writer.query("COPY (SELECT i::BIGINT k,i::BIGINT v FROM range(17)t(i)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT i::BIGINT k,NULL::BIGINT v FROM range(4)t(i)) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    exercise(discover_parquet_table({first,second}),directory);std::error_code error;fs::remove_all(directory,error);
    std::cout<<"Native BaseLimit RDD metadata/codec and local Task contracts passed\n";
}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
