#include "gtest_runner.hpp"
#include "native_rdd_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/metrics_source.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
// Spark 4.0.1 / 29434ea LocalTableScanExec.scala:54-60 uses
// min(rowCount, leafNodeDefaultParallelism), not a forced one-slice fallback.
// DuckDB 2.0.0 owns collection Slice/Copy, plan serialization and execution.
namespace {
using namespace lemo;
namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace fs=std::filesystem;
void check(bool condition,const char *message){if(!condition)throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text){
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw std::runtime_error("expected LocalTableScan refusal '" + text + "', got: " + error.what());
    }
    throw std::runtime_error("missing LocalTableScan refusal: "+text);
}
std::shared_ptr<NativeSparkContext> make_host() {
    return NativeSparkContext::create_native_safe(
        [] { return util::CallSite{"native LocalTableScan test", "LocalTableScan fixture"}; },
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
}
class Context : public TaskContextImpl {
public:
    explicit Context(int32_t partition=0) : TaskContextImpl(1,0,partition,700,0,1,{},std::make_shared<LocalProperties>(),{},{},1){}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override{throw std::logic_error("no metrics fixture service");}
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override{throw std::logic_error("no accumulator fixture service");}
};
class Compile final : public NativeRDDCompileSession {
public:d::Connection &connection() override{return connection_;}
private:d::DuckDB database_{nullptr};d::Connection connection_{database_};
};
class Planning final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<Planning> create() { auto value=std::shared_ptr<Planning>(new Planning); value->owner_=value; return value; }
    static void validate(const std::shared_ptr<Planning> &value) {
        if(!value)throw std::invalid_argument("missing Local planning services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner))
            throw std::invalid_argument("foreign Local planning services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override{return host_;}
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override{return std::make_unique<Compile>();}
private: Planning()=default;std::weak_ptr<Planning> owner_;const std::shared_ptr<NativeSparkContext> host_ = make_host();
};
class Services final : public NativeRDDTaskServices {
public:
    static std::shared_ptr<Services> create(fs::path root) { auto value=std::shared_ptr<Services>(new Services(std::move(root)));value->owner_=value;return value; }
    static void validate(const std::shared_ptr<Services> &value) {
        if(!value)throw std::invalid_argument("missing Local Task services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner))
            throw std::invalid_argument("foreign Local Task services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override{return host_;}
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override{
        ++compilations; if(fail_compile)throw std::runtime_error("compile owner failure");return std::make_unique<Compile>();
    }
    std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &) const override{
        if(fail_executor)throw std::runtime_error("executor owner failure");
        auto result=std::make_unique<DuckDBExecutor>((root_/std::to_string(executors++)).string());return result;
    }
    std::unique_ptr<NativeRDDInputLease> open_input_lease(const std::vector<std::string> &,std::shared_ptr<DuckDBExecutor>) const override{
        ++leases;throw std::logic_error("inline collection must never request an input lease");
    }
    mutable int executors=0,leases=0,compilations=0;
    bool fail_compile=false,fail_executor=false;
private: explicit Services(fs::path root):root_(std::move(root)){}
    std::weak_ptr<Services> owner_;const fs::path root_;const std::shared_ptr<NativeSparkContext> host_ = make_host();
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::Services>> {
    static std::shared_ptr<::Services> prepare(std::shared_ptr<::Services> value){validate(value);return value;}
    static void validate(const std::shared_ptr<::Services>&value){::Services::validate(value);}
};
template<> struct NativeQualification<std::shared_ptr<::Planning>> {
    static std::shared_ptr<::Planning> prepare(std::shared_ptr<::Planning> value){validate(value);return value;}
    static void validate(const std::shared_ptr<::Planning>&value){::Planning::validate(value);}
};
}
namespace {
e::PlanningBorrow<const c::LocalRelationData> snapshot(const NativePlanningConnection &connection,const std::string &sql){
    auto result=connection.get()->Query(sql);if(result->HasError())result->ThrowError();
    std::vector<d::unique_ptr<d::DataChunk>> chunks;while(auto chunk=result->Fetch())chunks.push_back(std::move(chunk));
    std::vector<std::reference_wrapper<d::DataChunk>> refs;for(auto &chunk:chunks)refs.emplace_back(*chunk);
    return catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(connection,result->GetTypes(),refs));
}
c::LogicalPlan::Attributes attrs(){return {test::native_rdd::make<c::AttributeReference>("k",d::LogicalType::INTEGER,true),
    test::native_rdd::make<c::AttributeReference>("v",d::LogicalType::VARCHAR,true)};}
using Rows=std::vector<std::vector<std::string>>;
Rows drain(const std::shared_ptr<Iterator<d::DataChunk>> &iterator){
    Rows result;while(iterator->has_next()){const auto chunk=iterator->next();for(d::idx_t i=0;i<chunk->size();++i){
        std::vector<std::string> row;for(d::idx_t j=0;j<chunk->ColumnCount();++j)row.push_back(chunk->GetValue(j,i).ToString());result.push_back(std::move(row));}}
    return result;
}
class Foreign final : public c::LocalRelationData {
    friend struct c::NodeFactory<Foreign>;
    using GCArgs=d::vector<d::LogicalType>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {d::LogicalType::INTEGER,d::LogicalType::VARCHAR};}
public:
    Foreign(e::PlanningOwnerAccess &access,GCArgs &&types) noexcept:LocalRelationData(access),types_(std::move(types)){}
    uint64_t row_count() const override{return 1;}
    const d::vector<d::LogicalType> &types() const override{return types_;}
    bool equals(const LocalRelationData &other) const override{return this==&other;}
private:const d::vector<d::LogicalType> types_;
};
void exercise(const fs::path &root){
    e::PlanningHeapHost heap;
    auto services=Services::create(root);
    std::vector<std::function<void()>> native_actions;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        d::DuckDB database(nullptr);auto owner=NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        const auto output=attrs();const auto one=snapshot(owner,"SELECT 7::INTEGER k,NULL::VARCHAR v");
        const auto three=snapshot(owner,"SELECT * FROM (VALUES (1::INTEGER,'x'::VARCHAR),(NULL,NULL),(1,'x')) t(k,v)");
        auto backend=test::native_rdd::backend(services);
        for(const auto &item:std::vector<std::pair<e::PlanningBorrow<const c::LocalRelationData>,int32_t>>{{one,3},{three,1}}){
            auto logical=test::native_rdd::make<c::LocalRelation>(output,item.first);
            const auto candidates=test::native_rdd::make<e::BasicOperators>(item.second)->apply(logical);
            auto scan=test::native_rdd::cast<e::LocalTableScanExec>(candidates.at(0));
            check(scan && scan->leaf_node_default_parallelism()==item.second &&
                test::native_rdd::cast<c::UnknownPartitioning>(scan->output_partitioning()),
                "BasicOperators must carry actual leaf parallelism without changing Spark UnknownPartitioning");
            auto copied=test::native_rdd::cast<e::LocalTableScanExec>(scan->clone());
            check(copied->leaf_node_default_parallelism()==item.second && copied->rows()==item.first,"clone lost query setting/data owner");
            scan->bind_rdd_backend(backend);
            auto rdd=test::native_rdd::cast<NativeLocalTablePlanningRDD>(scan->execute());
            check(rdd && rdd->dependencies()->empty() && rdd->get_num_partitions()==1 && rdd->slice_offset()==0 &&
                rdd->slice_count()==item.first->row_count() && rdd->native_data()==native_local_relation_data(*item.first) &&
                rdd->task_inputs().empty(),"actual LocalRDD changed original collection slice or fabricated external inputs");
            rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{rdd,{{rdd->region(),rdd,{}}}});},"declared cutoffs");
            auto compiled=compile_native_rdd_region(*rdd);
            check(compiled.source_port==0 && compiled.ports.empty() && compiled.computation->fragment().sources.empty() &&
                compiled.output_layout->business_attributes().size()==2,"inline local compilation fabricated a source proxy");
            const auto before_compile=services->compilations;
            auto core=test::native_rdd::export_core<NativeLocalTableRDD>(rdd);
            check(services->compilations==before_compile+1,"Local direct computation was not sealed once on owner");
            test::native_rdd::export_core<NativeLocalTableRDD>(rdd);
            check(services->compilations==before_compile+1,"Local repeated export recompiled");
            services->fail_compile=true;
            rejects([&]{test::native_rdd::export_core<NativeLocalTableRDD>(backend->local_table_scan(scan));},"compile owner failure");
            services->fail_compile=false;
            const Rows expected=item.second==3?Rows{{"7","NULL"}}:Rows{{"1","x"},{"NULL","NULL"},{"1","x"}};
            native_actions.push_back([core,services,expected] {
                const auto compiled_count=services->compilations;
                auto task=std::make_shared<Context>();auto iterator=core->iterator(*core->partitions()->front(),*task);
                check(drain(iterator)==expected,"actual native LocalRDD lost NULLs/duplicates/cardinality");
                task->mark_task_completed();iterator.reset();check(services->leases==0,"LocalRDD requested a fake input lease");
                NativeLocalTableRDDPartition foreign(0,0,core->slice_count());auto wrong=std::make_shared<Context>();
                rejects([&]{core->compute(foreign,*wrong);},"foreign partition");wrong->mark_task_completed();
                auto wrong_context=std::make_shared<Context>(1);
                rejects([&]{core->compute(*core->partitions()->front(),*wrong_context);},"foreign partition");wrong_context->mark_task_completed();
                auto cancelled=std::make_shared<Context>();cancelled->mark_interrupted("cancel inline collection");
                rejects([&]{core->compute(*core->partitions()->front(),*cancelled);},"cancel inline collection");cancelled->mark_task_completed();
                auto failed=std::make_shared<Context>();services->fail_executor=true;
                rejects([&]{core->compute(*core->partitions()->front(),*failed);},"executor owner failure");
                services->fail_executor=false;failed->mark_task_completed();
                check(services->compilations==compiled_count,"Local Task entered planning compiler");
            });
        }
        auto make_scan=[&](e::PlanningBorrow<const c::LocalRelationData> data,std::optional<int32_t> p){
            return test::native_rdd::make<e::LocalTableScanExec>(output,std::move(data),e::PlanningBorrow<const c::SparkDataStream>{},p);
        };
        rejects([&]{backend->local_table_scan(make_scan(one,{}));},"leafNodeDefaultParallelism");
        rejects([&]{make_scan(one,0);},"must be positive");
        // Spark ParallelCollectionSplitSuite: non-equal slices of 10 into 3
        // are [0,3), [3,6), [6,10); replay each real Partition after owner close.
        auto ten=snapshot(owner,"SELECT i::INTEGER k,'x'::VARCHAR v FROM range(10)t(i)");
        auto multi=test::native_rdd::cast<NativeLocalTablePlanningRDD>(backend->local_table_scan(make_scan(ten,3)));
        const auto check_collection_domain=[&](const NativeTaskFragment &fragment) {
            check(fragment.collection_partitions>1 && !fragment.values && fragment.sources.empty() &&
                fragment.partitioning.scope==NativePartitionScope::RowLocal,
                "partition input was misclassified as complete-domain VALUES");
            const auto decoded=decode_native_task_fragment(encode_native_task_fragment(fragment));
            check(same_native_task_fragment(decoded,fragment),"collection capability changed in its actual payload round-trip");
            auto verify=services->open_compile_session();
            auto plan=restore_native_task_plan(verify->connection(),decoded);
            const bool pipeline=fragment.format_version==70, limits=fragment.format_version==74;
            auto &scan=native_collection_partition_scan(*plan.root,fragment.collection_partitions,pipeline,limits)
                .Cast<d::LogicalColumnDataGet>();
            check(scan.GetColumnIds()==d::vector<d::column_t>{0,1},"collection payload lost its complete positional input");
            // The same native constant collection outside a proved partition
            // input retains the generic Single VALUES capability.
            auto generic=serialize_native_fragment(verify->connection(),plan);
            check(generic.values && generic.partitioning && generic.partitioning->scope==NativePartitionScope::Single,
                "ordinary constant collections lost their complete VALUES domain");
            generic.values=false;
            rejects([&]{restore_native_fragment(verify->connection(),generic,{});},"VALUES graph capability mismatch");
            auto unproved=decoded;unproved.collection_partitions=0;unproved.format_version=1;
            unproved.partitioning={NativePartitionScope::Single,{}};
            rejects([&]{restore_native_task_plan(verify->connection(),unproved);},"VALUES graph capability mismatch");
            // ColumnDataGet can project/reorder columns upstream, but our Task
            // recipe must retain the complete original collection layout.
            scan.SetColumnIds({1,0});
            rejects([&]{serialize_native_collection_fragment(verify->connection(),plan,fragment.collection_partitions,pipeline,limits);},
                "input column order differs");
            scan.SetColumnIds({0});
            rejects([&]{native_collection_partition_scan(scan, fragment.collection_partitions);},
                "scan every input column");
        };
        rejects([&]{backend->limit(test::native_rdd::make<e::GlobalLimitExec>(2,multi->region()),multi);},
            "unmet physical requirements");
        const auto hash_exchange = test::native_rdd::make<e::exchange::ShuffleExchangeExec>(
            test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{multi->region()->output()[0]}, 3),
            multi->region());
        const auto shuffled = test::native_rdd::cast<NativeShuffledPlanningRDD>(
            backend->shuffle_exchange(hash_exchange, multi));
        check(shuffled && shuffled->parent() == multi && shuffled->hash_binding() &&
              shuffled->get_num_partitions() == 3,
            "Hash Shuffle retains the complete local table parent and bucket count");
        const auto unsupported_exchange = test::native_rdd::make<e::exchange::ShuffleExchangeExec>(
            test::native_rdd::make<c::RoundRobinPartitioning>(1), multi->region());
        rejects([&]{backend->shuffle_exchange(unsupported_exchange, multi);}, "native Shuffle requires Single");
        const auto compiled=compile_native_rdd_region(*multi);
        check_collection_domain(compiled.computation->fragment());
        check(compiled.computation->fragment().collection_partitions==3 &&
            native_task_validation_class(compiled.computation->fragment())==84,"collection lost its shared partition contract");
        {
            d::Connection restore(database);
            auto invalid=compiled.computation->fragment();invalid.collection_partitions=11;
            rejects([&]{restore_native_task_plan(restore,invalid);},"partition domain");
            rejects([&]{restore_native_task(restore,compiled.computation->fragment(),{});},"missing or foreign Partition");
            rejects([&]{restore_native_task(restore,compiled.computation->fragment(),{},{},{},3);},"missing or foreign Partition");
        }
        auto multi_core=test::native_rdd::export_core<NativeLocalTableRDD>(multi);
        native_actions.push_back([multi_core] {
            const auto parts=multi_core->partitions();
            check(parts->size()==3,"collection did not create three real Partitions");
            const uint64_t starts[]={0,3,6}, counts[]={3,3,4};
            for(size_t i=0;i<parts->size();++i) {
                auto part=std::dynamic_pointer_cast<const NativeLocalTableRDDPartition>(parts->at(i));
                check(part && part->index()==int32_t(i) && part->offset()==starts[i] && part->count()==counts[i],
                    "collection Partition differs from Spark positions");
                Rows expected;
                for(uint64_t row=starts[i];row<starts[i]+counts[i];++row)expected.push_back({std::to_string(row),"x"});
                for(int attempt=0;attempt<2;++attempt) {
                    auto task=std::make_shared<Context>(int32_t(i));
                    auto iterator=multi_core->iterator(*part,*task);
                    check(drain(iterator)==expected,"collection retry executed the wrong Partition");
                    task->mark_task_completed();
                }
                auto wrong=std::make_shared<Context>(int32_t((i+1)%parts->size()));
                rejects([&]{multi_core->compute(*part,*wrong);},"TaskContext");wrong->mark_task_completed();
            }
        });
        auto input=test::native_rdd::cast<NativeLocalTablePlanningRDD>(backend->local_table_scan(make_scan(three,3)));
        auto filtered=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->filter(
            test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(input->region()->output()[0]),input->region()),input));
        auto projected=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->project(
            test::native_rdd::make<e::ProjectExec>(c::Project::ProjectList{
                test::native_rdd::make<c::Alias>(filtered->region()->output()[0],"renamed"),filtered->region()->output()[1]},filtered->region()),filtered));
        check(*projected->partitions()==*input->partitions() && projected->dependencies()->size()==1,
            "P/F did not preserve the actual parent Partition vector and narrow dependency");
        auto collect_zero=test::native_rdd::cast<NativeEmptyPlanningRDD>(backend->collect_limit(
            test::native_rdd::make<e::CollectLimitExec>(0,projected->region()),projected));
        check(collect_zero && collect_zero->get_num_partitions()==1,"CollectLimit zero must own one real empty partition");
        for(int bound:{0,1,2}) {
            auto limited=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->limit(
                test::native_rdd::make<e::LocalLimitExec>(bound,projected->region()),projected));
            check(*limited->partitions()==*input->partitions(),"LocalLimit changed parent partitions");
            auto compiled=compile_native_rdd_region(*limited);
            check_collection_domain(compiled.computation->fragment());
            check(compiled.computation->fragment().format_version==74 && native_task_validation_class(compiled.computation->fragment())==89,
                "collection Limit lost its distinct Worker capability");
            auto old=compiled.computation->fragment();old.format_version=70;
            auto verify=services->open_compile_session();
            rejects([&]{restore_native_task_plan(verify->connection(),old);},"standalone native scan");
            auto core=test::native_rdd::export_core<NativeBatchRDD>(limited);
            native_actions.push_back([core,bound] {
                const std::vector<Rows> expected=bound?std::vector<Rows>{{{"1","x"}},{},{{"1","x"}}}:std::vector<Rows>(3);
                for(size_t i=0;i<expected.size();++i) for(int attempt=0;attempt<2;++attempt) {
                    auto task=std::make_shared<Context>(int32_t(i));auto stream=core->iterator(*core->partitions()->at(i),*task);
                    check(drain(stream)==expected[i],"collection LocalLimit crossed a partition or ran before Filter");task->mark_task_completed();
                }
            });
        }
        auto final=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(backend->collect_limit(
            test::native_rdd::make<e::CollectLimitExec>(2,projected->region(),1),projected));
        auto gathered=test::native_rdd::cast<NativeShuffledPlanningRDD>(final->parent());
        auto candidate=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(gathered->parent());
        check(final->get_num_partitions()==1 && candidate->get_num_partitions()==3 &&
            candidate->phase_binding()->count()==std::optional<uint64_t>{2} && candidate->phase_binding()->skip()==0 &&
            final->phase_binding()->count()==std::optional<uint64_t>{1} && final->phase_binding()->skip()==1,
            "Collect changed Spark's local upper bound or global offset");
        check_collection_domain(compile_native_rdd_region(*candidate).computation->fragment());
        check(compile_native_rdd_region(*candidate).computation->fragment().format_version==74,
            "collection Collect candidate lost its partition evaluator");
        auto empty_topk_input=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->local_table_scan(make_scan(
            snapshot(owner,"SELECT 1::INTEGER k,'x'::VARCHAR v WHERE FALSE"),3)));
        const auto unordered = test::native_rdd::make<e::TakeOrderedAndProjectExec>(
            2, c::SortOrder::Ordering{}, e::TakeOrderedAndProjectExec::NamedList{empty_topk_input->region()->output()[0]},
            empty_topk_input->region());
        const auto unordered_result = test::native_rdd::cast<NativeBatchPlanningRDD>(
            backend->take_ordered(unordered, empty_topk_input));
        check(unordered_result && unordered_result->get_num_partitions() == 1 &&
              unordered_result->region()->output_ordering().empty(),
            "unordered TakeOrdered over an empty local table retains the single unordered output");
        auto descending=test::native_rdd::make<c::SortOrder>(multi->region()->output()[0],c::SortDirection::descending());
        auto topk=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(
            test::native_rdd::make<e::TakeOrderedAndProjectExec>(3,c::SortOrder::Ordering{descending},
                e::TakeOrderedAndProjectExec::NamedList{test::native_rdd::make<c::Alias>(multi->region()->output()[1],"payload")},multi->region(),1),multi));
        auto topk_shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(topk->parent());
        auto topk_candidate=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(topk_shuffle->parent());
        auto topk_fragment=compile_native_rdd_region(*topk_candidate).computation->fragment();
        check(topk_fragment.format_version==78 && !topk_fragment.values && native_task_validation_class(topk_fragment)==91 &&
            topk_fragment.output_schema.size()==2 && topk->phase_binding()->output_attributes().size()==1,
            "TopK Candidate lost its hidden key/full payload or Worker gate");
        auto old_topk=topk_fragment;old_topk.format_version=74;auto topk_verify=services->open_compile_session();
        rejects([&]{restore_native_task_plan(topk_verify->connection(),old_topk);},"standalone native scan");
        auto topk_plan=restore_native_task_plan(topk_verify->connection(),topk_fragment);
        topk_plan.root->Cast<d::LogicalTopN>().offset=1;
        rejects([&]{serialize_native_collection_fragment(topk_verify->connection(),topk_plan,3,false,true,true);},"without offset");
        auto topk_core=test::native_rdd::export_core<NativeBatchRDD>(topk_candidate);
        native_actions.push_back([topk_core] {
            const std::vector<Rows> expected{{{"2","x"},{"1","x"},{"0","x"}},
                {{"5","x"},{"4","x"},{"3","x"}},{{"9","x"},{"8","x"},{"7","x"}}};
            for(size_t i=0;i<expected.size();++i)for(int attempt=0;attempt<2;++attempt) {
                auto task=std::make_shared<Context>(int32_t(i));auto stream=topk_core->iterator(*topk_core->partitions()->at(i),*task);
                check(drain(stream)==expected[i],"TopK crossed source partitions or applied global projection/offset early");task->mark_task_completed();
            }
        });
        auto single_topk_input=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->local_table_scan(make_scan(ten,1)));
        auto single_order=test::native_rdd::make<c::SortOrder>(single_topk_input->region()->output()[0],c::SortDirection::descending());
        auto single_topk=backend->take_ordered(test::native_rdd::make<e::TakeOrderedAndProjectExec>(4,c::SortOrder::Ordering{single_order},
            e::TakeOrderedAndProjectExec::NamedList{single_topk_input->region()->output()[1]},single_topk_input->region(),1),single_topk_input);
        auto single_topk_core=test::native_rdd::export_core<NativeBatchRDD>(single_topk);
        native_actions.push_back([single_topk_core] {
            auto task=std::make_shared<Context>();auto stream=single_topk_core->iterator(*single_topk_core->partitions()->front(),*task);
            check(drain(stream)==Rows{{"x"},{"x"},{"x"}},"single TopK did not project/drop keys after final offset");task->mark_task_completed();
        });
        auto sort_input=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->local_table_scan(make_scan(ten,3)));
        auto sort_key=test::native_rdd::make<c::SortOrder>(sort_input->region()->output()[0],c::SortDirection::descending());
        auto sorted=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->sort(
            test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{sort_key},false,sort_input->region()),sort_input));
        check(*sorted->partitions()==*sort_input->partitions() && sorted->get_num_partitions()==3,
            "LocalTable Sort lost its original Partition objects");
        auto sorted_fragment=compile_native_rdd_region(*sorted).computation->fragment();
        check(sorted_fragment.format_version==80 && !sorted_fragment.values && native_task_validation_class(sorted_fragment)==92,
            "LocalTable Sort lost its separate collection/Worker capability");
        auto old_sort=sorted_fragment;old_sort.format_version=74;auto sort_verify=services->open_compile_session();
        rejects([&]{restore_native_task_plan(sort_verify->connection(),old_sort);},"standalone native scan");
        auto missing_sort=compile_native_rdd_region(*sort_input).computation->fragment();missing_sort.format_version=80;
        rejects([&]{restore_native_task_plan(sort_verify->connection(),missing_sort);},"missing its explicit local Order");
        auto sorted_core=test::native_rdd::export_core<NativeBatchRDD>(sorted);
        native_actions.push_back([sorted_core] {
            const std::vector<Rows> expected{{{"2","x"},{"1","x"},{"0","x"}},
                {{"5","x"},{"4","x"},{"3","x"}},{{"9","x"},{"8","x"},{"7","x"},{"6","x"}}};
            for(size_t i=0;i<expected.size();++i)for(int attempt=0;attempt<2;++attempt) {
                auto task=std::make_shared<Context>(int32_t(i));auto stream=sorted_core->iterator(*sorted_core->partitions()->at(i),*task);
                check(drain(stream)==expected[i],"collection Sort crossed a partition or lost order on retry");task->mark_task_completed();
            }
        });
        auto candidate_core=test::native_rdd::export_core<NativeBatchRDD>(candidate);
        native_actions.push_back([candidate_core] {
            const std::vector<Rows> expected{{{"1","x"}},{},{{"1","x"}}};
            for(size_t i=0;i<expected.size();++i) {
                auto task=std::make_shared<Context>(int32_t(i));auto stream=candidate_core->iterator(*candidate_core->partitions()->at(i),*task);
                check(drain(stream)==expected[i],"Collect applied offset before its Single Shuffle");task->mark_task_completed();
            }
        });
        auto pipeline=compile_native_rdd_region(*projected);
        check_collection_domain(pipeline.computation->fragment());
        check(pipeline.computation->fragment().format_version==70,"Local P/F lost its pipeline proof");
        auto old=pipeline.computation->fragment();old.format_version=68;
        auto verify=services->open_compile_session();
        rejects([&]{restore_native_task_plan(verify->connection(),old);},"standalone native scan");
        auto projected_core=test::native_rdd::export_core<NativeBatchRDD>(projected);
        native_actions.push_back([projected_core] {
            const std::vector<Rows> expected{{{"1","x"}},{},{{"1","x"}}};
            for(size_t i=0;i<expected.size();++i)for(int attempt=0;attempt<2;++attempt) {
                auto task=std::make_shared<Context>(int32_t(i));
                auto stream=projected_core->iterator(*projected_core->partitions()->at(i),*task);
                check(drain(stream)==expected[i],"P/F evaluated the wrong parent slice or lost NULL filtering");
                task->mark_task_completed();
            }
        });
        check(backend->local_table_scan(make_scan({},3))->core()->get_num_partitions()==0,"empty LocalTableScan invented a partition");
        rejects([&]{backend->local_table_scan(make_scan(test::native_rdd::make<Foreign>(),3));},"unported LocalRelation");
        check(backend->local_table_scan(test::native_rdd::make<e::LocalTableScanExec>(c::LogicalPlan::Attributes{},e::PlanningBorrow<const c::LocalRelationData>{},e::PlanningBorrow<const c::SparkDataStream>{},3))->core()->get_num_partitions()==0,"zero-column empty relation invented a row");
        auto strict_output=output;strict_output[0]=output[0]->with_nullability(false);
        auto strict_scan=test::native_rdd::make<e::LocalTableScanExec>(strict_output,one,e::PlanningBorrow<const c::SparkDataStream>{},3);
        check(bool(backend->local_table_scan(strict_scan)),"native validity proof rejected actual non-NULL data");
        rejects([&]{backend->local_table_scan(test::native_rdd::make<e::LocalTableScanExec>(strict_output,three,e::PlanningBorrow<const c::SparkDataStream>{},1));},"non-null output declaration");
        auto scalar_annotations=output;
        scalar_annotations[0]=test::native_rdd::cast<c::AttributeReference>(output[0])->with_type_annotations(c::TypeAnnotations::native_empty(d::LogicalType::INTEGER));
        check(bool(backend->local_table_scan(test::native_rdd::make<e::LocalTableScanExec>(scalar_annotations,one,e::PlanningBorrow<const c::SparkDataStream>{},3))),
            "native empty annotations must retain their exact type contract");
        auto nested=snapshot(owner,"SELECT {'n':1::INTEGER} AS record");
        const auto nested_type=native_local_relation_data(*nested)->types()[0];
        const auto annotations=c::TypeAnnotations::struct_type(nested_type,{{"n",d::LogicalType::INTEGER,false,{},{}}});
        auto nested_attribute=test::native_rdd::make<c::AttributeReference>("record",nested_type,true);
        const c::LogicalPlan::Attributes nested_output{nested_attribute->with_type_annotations(annotations)};
        rejects([&]{backend->local_table_scan(test::native_rdd::make<e::LocalTableScanExec>(nested_output,nested,e::PlanningBorrow<const c::SparkDataStream>{},3));},"nested annotations");
        auto oversized=snapshot(owner,"SELECT i::INTEGER k,'x'::VARCHAR v FROM range(5001) t(i)");
        rejects([&]{backend->local_table_scan(make_scan(oversized,1));},"fragment cell budget");
        auto planning=Planning::create();auto metadata=test::native_rdd::backend(planning);
        auto local=test::native_rdd::cast<NativeLocalTablePlanningRDD>(metadata->local_table_scan(make_scan(one,3)));
        check(compile_native_rdd_region(*local).ports.empty(),"planning-only services cannot compile native collection");
        auto local_core=test::native_rdd::export_core<NativeLocalTableRDD>(local);
        native_actions.push_back([local_core] {
            auto context=std::make_shared<Context>();
            rejects([&]{local_core->compute(*local_core->partitions()->front(),*context);},"task-local execution services");
            context->mark_task_completed();
    });
    check(services->leases==0,"failure paths requested a fake input lease");
    });
    heap.collect();
    for(auto &action:native_actions)action();
    native_actions.clear();
    std::shared_ptr<const TaskComputationBase> frozen;
    std::weak_ptr<d::Connection> original_connection;
    {
        d::DuckDB source_database(nullptr);
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto thread_root=util::ThreadContext::bind_root();
            auto source_owner=NativePlanningConnection::create(std::make_unique<d::Connection>(source_database));
            auto backend=test::native_rdd::backend(services);
            auto output=attrs();
            original_connection=source_owner.get();
            auto data=snapshot(source_owner,"SELECT 19::INTEGER k,'detached'::VARCHAR v");
            auto physical=test::native_rdd::make<e::LocalTableScanExec>(output,data,e::PlanningBorrow<const c::SparkDataStream>{},3);
            auto actual=test::native_rdd::cast<NativeLocalTablePlanningRDD>(backend->local_table_scan(physical));
            frozen=compile_native_rdd_region(*actual).computation;
        });
        heap.collect();
    }
    check(original_connection.expired(),"serialized local computation retained the source collection connection");
    d::DuckDB detached_database(nullptr);d::Connection detached(detached_database);
    auto restored=detached.Query(d::make_uniq<d::LogicalPlanStatement>(restore_native_task(detached,frozen->fragment(),{},{},frozen)));
    restored->Complete();if(restored->HasError())restored->ThrowError();
    check(restored->RowCount()==1 && restored->Collection().GetValue(0,0).GetValue<int32_t>()==19 &&
        restored->Collection().GetValue(1,0).GetValue<std::string>()=="detached",
        "original DuckDB collection payload did not restore across connection/database lifetime");
    heap.close();
}
}

static int run_contract() {
    std::string pattern=(fs::temp_directory_path()/"lemo-native-local-rdd-XXXXXX").string();
    if(!mkdtemp(pattern.data()))return 1;
    try{lemo::test::initialize_planner_conf();exercise(pattern);fs::remove_all(pattern);std::cout<<"Native Spark-partitioned LocalTableScan contracts passed\n";return 0;}
    catch(const std::exception &error){ADD_FAILURE() <<error.what()<<"\nfixture retained: "<<pattern<<'\n';return 1;}
    return 0;
}

TEST(NativeLocalTableRdd, PartitionedLocalTableScan) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
