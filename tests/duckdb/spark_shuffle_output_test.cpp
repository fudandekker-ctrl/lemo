#include "../planning_fixture.hpp"
#include "../execution/managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "../rdd/context_fixture.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/spark_task/local_table_scan.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/worker/duckdb_shuffle_writer.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/executor/native_plan.hpp"
#include "cspark/task_backend/native_iterator.hpp"
#include "cspark/rdd/rdd.hpp"
#include "cspark/common/fingerprint.hpp"
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <filesystem>
#include <iostream>
#include <cstdlib>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// ShuffleExchangeExec.prepareShuffleDependency and ShuffleWriteProcessor.write.
// Real native Task/engine/Parquet handoff, composed by this test only. No Worker
// dependency on global Spark PP, installed backend, scheduler or publication.
namespace {
namespace c=cspark::catalyst;
namespace e=cspark::execution;
namespace d=duckdb;
namespace fs=std::filesystem;
using cspark::test::planning_node;using cspark::test::planning_cast;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
struct Directory {
    fs::path path;
    Directory() {
        auto pattern=(fs::temp_directory_path()/"cspark-spark-shuffle-XXXXXX").string();
        auto *created=mkdtemp(pattern.data());if (!created) throw std::runtime_error("cannot create private Task IO fixture");path=created;
    }
    ~Directory() { std::error_code error;fs::remove_all(path,error); }
    uint64_t cleanup() {
        uint64_t bytes=0;
        for (const auto &entry:fs::recursive_directory_iterator(path))
            if (entry.is_regular_file()) bytes+=entry.file_size();
        fs::remove_all(path);check(!fs::exists(path),"private Task fixture cleanup completes");return bytes;
    }
};
class Planner final : public e::SparkPlanner {
    struct GCArgs{};friend struct c::NodeFactory<Planner>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:SparkPlanner(access){}
    std::vector<StrategyPtr> strategies() const override { return {planning_node<e::BasicOperators>()}; }
};
class Context final : public cspark::TaskContextImpl {
public:
    explicit Context(int32_t map) : TaskContextImpl(3,0,map,9001+map,0,3,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<cspark::metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("not connected in lifecycle fixture"); }
    void register_accumulator(std::shared_ptr<cspark::util::AccumulatorV2Node>) override { throw std::logic_error("not connected in lifecycle fixture"); }
};
class DriverContext final : public cspark::test::RDDProvenanceContext {
public:
    int32_t new_rdd_id() override { return next_++; }
private:
    int32_t next_=0;
};
class Slice final : public cspark::rdd::Partition {
public:
    explicit Slice(int32_t index) : index_(index) {}
    int32_t index() const override { return index_; }
private:
    const int32_t index_;
};
// The fixture supplies real Task compute providers; the production RDD owns
// iterator/checkpoint selection. No new production RDD subtype or Task wire.
class TaskRDD final : public cspark::rdd::RDD<d::DataChunk> {
public:
    using Compute=std::function<IteratorPtr(const cspark::rdd::Partition &,cspark::TaskContext &)>;
    TaskRDD(std::shared_ptr<DriverContext> context,Compute compute) : RDD(std::move(context),{}),compute_(std::move(compute)) {}
    IteratorPtr compute(const cspark::rdd::Partition &split,cspark::TaskContext &context) const override { return compute_(split,context); }
protected:
    Partitions get_partitions() const override { return {std::make_shared<Slice>(0),std::make_shared<Slice>(1),std::make_shared<Slice>(2)}; }
private:
    const Compute compute_;
};
constexpr int64_t input_rows=19003;
const std::string input_sql="SELECT CASE WHEN i%5=0 THEN NULL ELSE i END::BIGINT AS k, "
    "CASE WHEN i%11=0 THEN NULL ELSE repeat('payload-'||i::VARCHAR,12) END AS v FROM range(19003) t(i)";
const cspark::Schema schema{{1,"key",{},false},{2,"payload",{cspark::TypeKind::Varchar},true}};
// Explicit external roots only. Native Task closures never own local Borrows.
struct PlanHandles {
    e::PlanningRoot<const e::SparkPlan> task;
    e::PlanningRoot<const e::LocalTableScanExec> scan;
    PlanHandles(e::PlanningRoot<const e::SparkPlan> task_root,e::PlanningRoot<const e::LocalTableScanExec> scan_root)
        :task(std::move(task_root)),scan(std::move(scan_root)){}
};
using Plans=std::shared_ptr<const PlanHandles>;
Plans plans(const cspark::NativePlanningConnection &source) {
    auto result=source.get()->Query(input_sql);result->Complete();if (result->HasError()) result->ThrowError();
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    while (auto chunk=result->Fetch()) chunks.push_back(std::move(chunk));
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    for (auto &chunk:chunks) refs.emplace_back(*chunk);
    auto data=cspark::catalyst_local_relation_data(std::make_shared<cspark::NativeLocalRelationData>(source,result->GetTypes(),refs));
    auto k=planning_node<c::AttributeReference>("k",d::LogicalType::BIGINT,true);
    auto v=planning_node<c::AttributeReference>("v",d::LogicalType::VARCHAR,true);
    auto relation=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{k,v},data);
    auto filtered=planning_node<c::Filter>(planning_node<c::IsNotNull>(k),relation);
    auto key=planning_node<c::Alias>(k,"key");auto payload=planning_node<c::Alias>(v,"payload");
    auto projected=planning_node<c::Project>(c::Project::ProjectList{key,payload},filtered);
    auto sorted=planning_node<c::Sort>(c::SortOrder::Ordering{planning_node<c::SortOrder>(key->to_attribute(),c::SortDirection::descending())},false,projected);
    auto limited=planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(5000)),sorted);
    auto repartition=planning_node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{key->to_attribute()},limited,4);
    auto planner=planning_node<Planner>();auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(repartition).next());
    auto exchange=planning_cast<const e::exchange::ShuffleExchangeExec>(prepared);
    check(exchange && exchange->output_partitioning()->num_partitions()==4 && exchange->shuffle_origin()==e::exchange::ShuffleOrigin::REPARTITION_BY_NUM,
        "real LP/Planner retains the explicitly requested four-way Exchange");
    auto task=exchange->child();e::PlanningBorrow<const e::LocalTableScanExec> scan;
    task->foreach([&](const e::SparkPlan::Ptr &node) { if (auto found=planning_cast<const e::LocalTableScanExec>(node)) scan=found; });
    check(bool(scan),"real source scan planned inside native Task");
    auto access=c::CurrentAccess::get();return std::make_shared<PlanHandles>(access.export_root(task),access.export_root(scan));

}
cspark::DuckDBPlan task_plan(const Plans &plans,int64_t offset,int64_t count,int &binds) {
    return {[plans,offset,count,&binds](d::Connection &connection) {
        auto access=c::CurrentAccess::get();auto task=access.borrow(plans->task);auto scan=access.borrow(plans->scan);
        uint64_t next=100;cspark::NativeTaskRegionOptions options;options.allocate_index=[&] { return d::TableIndex(next++); };
        cspark::NativeTaskInputBinding input{scan,[&](d::Connection &target,const cspark::NativeTaskIndexAllocator &allocate) {
            return cspark::compile_native_local_table_scan(target,*scan,offset,count,allocate());
        }};
        auto tree=cspark::compile_native_task_region(connection,task,{input},options);++binds;
        auto *cursor=tree.get();
        for (auto kind : {d::LogicalOperatorType::LOGICAL_PROJECTION,d::LogicalOperatorType::LOGICAL_LIMIT,
                d::LogicalOperatorType::LOGICAL_ORDER_BY,d::LogicalOperatorType::LOGICAL_PROJECTION,d::LogicalOperatorType::LOGICAL_FILTER}) {
            check(cursor->type==kind && cursor->children.size()==1,"local operators form one uninterrupted native tree");cursor=cursor->children[0].get();
        }
        check(cursor->type==d::LogicalOperatorType::LOGICAL_CHUNK_GET,"only the selected native source slice enters the Task");return tree;
    }};
}
std::string scan_sql(const std::vector<fs::path> &files) {
    std::string sql="read_parquet([";
    for (const auto &file:files) { if (sql.back()!='[') sql+=',';sql+=cspark::sql_string(file.string()); }
    return sql+"])";
}
int64_t scalar(cspark::DuckDBExecutor &executor,const std::string &sql) {
    int64_t value=-1;auto stats=executor.query(sql,[&](duckdb_data_chunk handle) {
        auto &chunk=*reinterpret_cast<d::DataChunk *>(handle);value=chunk.GetValue(0,0).GetValue<int64_t>();return true;
    });check(stats.rows==1,"reference query returns one scalar");return value;
}
void success(const Directory &directory,const Plans &plans,std::vector<fs::path> &closed) {
    int binds=0;std::string expected;
    struct Slot { std::shared_ptr<cspark::DuckDBExecutor> executor;std::shared_ptr<Context> context; };
    std::vector<Slot> slots(3);
    auto rdd=std::make_shared<TaskRDD>(std::make_shared<DriverContext>(),[&](const cspark::rdd::Partition &split,cspark::TaskContext &context) {
        const auto index=split.index();auto &slot=slots.at(index);
        check(slot.context.get()==&context && context.partition_id()==index,"RDD compute retains the selected TaskContext and partition");
        const auto begin=input_rows*index/3,end=input_rows*(index+1)/3;
        return cspark::task_backend::NativeTaskIterator::open(slot.executor,task_plan(plans,begin,end-begin,binds),slot.context);
    });
    check(rdd->get_num_partitions()==3 && rdd->get_storage_level()->equals(*cspark::storage::StorageLevel::none()),"one real RDD retains three independent native Task partitions");
    for (int64_t map=0;map<3;++map) {
        const auto begin=input_rows*map/3,end=input_rows*(map+1)/3;
        const auto task=directory.path/("map-"+std::to_string(map));fs::create_directories(task/"candidate");
        auto executor=std::make_shared<cspark::DuckDBExecutor>((task/"spill").string());
        cspark::TaskOutputPort port{9,cspark::OutputLayout::Hash,4,0,1};
        cspark::DuckDBShuffleWriter writer(*executor,schema,port,task/"candidate",task/"candidate");
        auto context=std::make_shared<Context>(map);
        slots.at(map)={executor,context};
        auto iterator=rdd->iterator(*rdd->partitions()->at(map),*context);
        auto native=std::dynamic_pointer_cast<cspark::task_backend::NativeTaskIterator>(iterator);
        check(bool(native),"production RDD iterator selects native compute without cache or global gather");
        while (iterator->has_next()) { auto chunk=iterator->next();writer.append(reinterpret_cast<duckdb_data_chunk>(chunk.get())); }
        const auto stats=native->stats();
        check(stats.rows==5000 && stats.batches>1,"each independent native Task produces multiple output batches");
        std::vector<std::string> hashes;std::vector<cspark::MaterializedShuffleBlock> blocks;
        const auto files=writer.finish(&hashes,&blocks);check(files.size()==4 && hashes.size()==4 && blocks.size()==4,"real writer closes every bucket receipt");
        uint64_t total=0;
        for (size_t bucket=0;bucket<files.size();++bucket) {
            const auto &file=files[bucket];auto fingerprint=cspark::fingerprint_local_file(file.path);
            check(file.partition==bucket && file.port==9 && file.bytes==fingerprint.bytes && hashes[bucket]==fingerprint.sha256 &&
                blocks[bucket].sha256==fingerprint.sha256,"closed file coordinates/bytes/digest match actual native Parquet output");
            check(scalar(*executor,"SELECT count(*) FROM "+scan_sql({file.path}))==int64_t(file.rows),"receipt row count matches file");
            check(scalar(*executor,"SELECT count(*) FROM "+scan_sql({file.path})+" WHERE key IS NULL OR hash(key)%4<>"+std::to_string(bucket))==0,
                "every native hash bucket contains only its selected partition domain");
            total+=file.rows;closed.push_back(file.path);
        }
        check(total==5000,"all output buckets together cover the Task exactly");
        if (!expected.empty()) expected+=" UNION ALL ";
        expected+="(SELECT k AS key,v AS payload FROM ("+input_sql+") source WHERE k>="+std::to_string(begin)+" AND k<"+std::to_string(end)+" ORDER BY k DESC LIMIT 5000)";
        context->mark_task_completed();
    }
    check(binds==3,"one native plan construction per explicitly selected Task");
    cspark::DuckDBExecutor verifier((directory.path/"verifier-spill").string());
    check(scalar(verifier,"WITH actual AS (SELECT * FROM "+scan_sql(closed)+"), expected AS ("+expected+") SELECT count(*) FROM "
        "((SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)) diff")==0,
        "three Task outputs exactly match native SQL reference including nullable long strings and duplicate-preserving comparison");
}
void empty_output(const Directory &directory,const Plans &plans) {
    const auto task=directory.path/"filtered-empty";fs::create_directories(task/"candidate");
    cspark::DuckDBExecutor executor((task/"spill").string());int binds=0;
    cspark::DuckDBShuffleWriter writer(executor,schema,{9,cspark::OutputLayout::Hash,4,0,1},task/"candidate",task/"candidate");
    auto stats=executor.query(task_plan(plans,0,1,binds),[&](duckdb_data_chunk chunk) { writer.append(chunk);return true; });
    check(stats.rows==0 && stats.batches==0 && binds==1,"real native predicate eliminates the selected NULL-key input");
    const auto files=writer.finish();check(files.size()==4,"empty Task preserves the requested bucket layout");
    for (const auto &file:files)
        check(file.rows==0 && scalar(executor,"SELECT count(*) FROM "+scan_sql({file.path}))==0,"native empty Parquet output remains readable with zero rows");
}
void failures(const Directory &directory,const Plans &plans,const std::vector<fs::path> &closed) {
    std::vector<std::string> fingerprints;for (const auto &file:closed) fingerprints.push_back(cspark::fingerprint_local_file(file).sha256);
    for (bool pull:{false,true}) for (bool cancelled:{false,true}) {
        const auto task=directory.path/((pull?"pull-":"callback-")+std::string(cancelled?"cancelled-attempt":"failed-attempt"));fs::create_directories(task/"candidate");
        auto executor=std::make_shared<cspark::DuckDBExecutor>((task/"spill").string());int binds=0;bool original=false,stopped=false;
        auto context=std::make_shared<Context>(0);
        {
            cspark::DuckDBShuffleWriter writer(*executor,schema,{9,cspark::OutputLayout::Hash,4,0,1},task/"candidate",task/"candidate");
            std::shared_ptr<cspark::task_backend::NativeTaskIterator> iterator;
            std::exception_ptr failure;
            try {
                if (pull) {
                    iterator=cspark::task_backend::NativeTaskIterator::open(executor,task_plan(plans,0,6334,binds),context);
                    while (iterator->has_next()) {
                        auto chunk=iterator->next();writer.append(reinterpret_cast<duckdb_data_chunk>(chunk.get()));
                        if (cancelled) context->mark_interrupted("native Task cancelled");
                        else throw std::runtime_error("injected output consumer failure");
                    }
                } else {
                    executor->query(task_plan(plans,0,6334,binds),[&](duckdb_data_chunk chunk) {
                        writer.append(chunk);if (cancelled) return false;throw std::runtime_error("injected output consumer failure");
                    });
                }
            } catch (...) {
                failure=std::current_exception();
                try { std::rethrow_exception(failure); }
                catch (const cspark::TaskKilledException &) { original=pull && cancelled; }
                catch (const cspark::Cancelled &) { original=!pull && cancelled; }
                catch (const std::runtime_error &error) { original=!cancelled && std::string(error.what())=="injected output consumer failure"; }
            }
            writer.request_stop();
            if (failure) context->mark_task_failed(failure);
            context->mark_task_completed(failure);
            try { writer.finish(); } catch (const cspark::Cancelled &) { stopped=true; }
        }
        check(original && stopped && binds==1,"fetch cancellation/consumer failure survives and stopped writer cannot finalize receipts");
        check(executor->query("SELECT 42").rows==1,"failed native Task did not leave its engine query active");
        fs::remove_all(task/"candidate"); // Caller owns unpublished Attempt cleanup.
        check(!fs::exists(task/"candidate"),"only the failed Attempt candidates are reclaimed");
    }
    for (size_t i=0;i<closed.size();++i) check(cspark::fingerprint_local_file(closed[i]).sha256==fingerprints[i],"failed Attempt cleanup preserves sibling closed outputs");
}
} // namespace
int main() {
    try {
        cspark::test::initialize_planner_conf();cspark::test::physical::owner_run([]{
            Directory directory;
            {
                d::DuckDB database(nullptr);auto source=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto physical=plans(source);
                std::vector<fs::path> closed;success(directory,physical,closed);empty_output(directory,physical);failures(directory,physical,closed);
            }
            std::cout<<"Reclaimed Task fixture bytes: "<<directory.cleanup()<<'\n';
        });
        std::cout<<"Spark native Task to existing Shuffle Parquet handoff passed\n";return 0;
    } catch (const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
