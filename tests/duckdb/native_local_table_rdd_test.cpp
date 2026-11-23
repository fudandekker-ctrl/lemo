#include "../rdd/context_fixture.hpp"
#include "cspark/rdd/task_context.hpp"
#include "cspark/rdd/metrics_source.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/execution/spark_strategies.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/protocol/task.hpp"
#include <duckdb.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
// Spark 4.0.1 / 29434ea LocalTableScanExec.scala:54-60 uses
// min(rowCount, leafNodeDefaultParallelism), not a forced one-slice fallback.
// DuckDB 2.0.0 owns collection Slice/Copy, plan serialization and execution.
namespace {
using namespace cspark;
namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace fs=std::filesystem;
void check(bool condition,const char *message){if(!condition)throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text){
    try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}
    throw std::runtime_error("missing LocalTableScan refusal: "+text);
}
class Host final : public test::RDDProvenanceContext {
public:int32_t new_rdd_id() override{return next_++;}
private:std::atomic<int32_t> next_{0};
};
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
class Planning : public NativeRDDPlanningServices {
public:
    std::shared_ptr<SparkContext> spark_context() const override{return host_;}
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override{return std::make_unique<Compile>();}
private:const std::shared_ptr<Host> host_=std::make_shared<Host>();
};
class Services final : public NativeRDDTaskServices {
public:
    explicit Services(fs::path root):root_(std::move(root)){}
    std::shared_ptr<SparkContext> spark_context() const override{return host_;}
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override{
        if(fail_compile)throw std::runtime_error("compile owner failure");return std::make_unique<Compile>();
    }
    std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &) const override{
        if(fail_executor)throw std::runtime_error("executor owner failure");
        auto result=std::make_unique<DuckDBExecutor>((root_/std::to_string(executors++)).string());return result;
    }
    std::unique_ptr<NativeRDDInputLease> open_input_lease(const std::vector<std::string> &,std::shared_ptr<DuckDBExecutor>) const override{
        ++leases;throw std::logic_error("inline collection must never request an input lease");
    }
    mutable int executors=0,leases=0;
    bool fail_compile=false,fail_executor=false;
private:const fs::path root_;const std::shared_ptr<Host> host_=std::make_shared<Host>();
};
std::shared_ptr<const c::LocalRelationData> snapshot(const std::shared_ptr<d::Connection> &connection,const std::string &sql){
    auto result=connection->Query(sql);if(result->HasError())result->ThrowError();
    std::vector<d::unique_ptr<d::DataChunk>> chunks;while(auto chunk=result->Fetch())chunks.push_back(std::move(chunk));
    std::vector<std::reference_wrapper<d::DataChunk>> refs;for(auto &chunk:chunks)refs.emplace_back(*chunk);
    return catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(connection,result->GetTypes(),refs));
}
c::LogicalPlan::Attributes attrs(){return {std::make_shared<c::AttributeReference>("k",d::LogicalType::INTEGER,true),
    std::make_shared<c::AttributeReference>("v",d::LogicalType::VARCHAR,true)};}
using Rows=std::vector<std::vector<std::string>>;
Rows drain(const std::shared_ptr<Iterator<d::DataChunk>> &iterator){
    Rows result;while(iterator->has_next()){const auto chunk=iterator->next();for(d::idx_t i=0;i<chunk->size();++i){
        std::vector<std::string> row;for(d::idx_t j=0;j<chunk->ColumnCount();++j)row.push_back(chunk->GetValue(j,i).ToString());result.push_back(std::move(row));}}
    return result;
}
class Foreign final : public c::LocalRelationData {
public:uint64_t row_count() const override{return 1;}
    const d::vector<d::LogicalType> &types() const override{return types_;}
    bool equals(const LocalRelationData &other) const override{return this==&other;}
private:const d::vector<d::LogicalType> types_{d::LogicalType::INTEGER,d::LogicalType::VARCHAR};
};
void exercise(const fs::path &root){
    d::DuckDB database(nullptr);auto owner=std::make_shared<d::Connection>(database);
    const auto output=attrs();const auto one=snapshot(owner,"SELECT 7::INTEGER k,NULL::VARCHAR v");
    const auto three=snapshot(owner,"SELECT * FROM (VALUES (1::INTEGER,'x'::VARCHAR),(NULL,NULL),(1,'x')) t(k,v)");
    auto services=std::make_shared<Services>(root);auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    for(const auto &item:std::vector<std::pair<std::shared_ptr<const c::LocalRelationData>,int32_t>>{{one,3},{three,1}}){
        auto logical=std::make_shared<c::LocalRelation>(output,item.first);
        const auto candidates=e::BasicOperators(item.second).apply(logical);
        auto scan=std::dynamic_pointer_cast<const e::LocalTableScanExec>(candidates.at(0));
        check(scan && scan->leaf_node_default_parallelism()==item.second &&
            std::dynamic_pointer_cast<const c::UnknownPartitioning>(scan->output_partitioning()),
            "BasicOperators must carry actual leaf parallelism without changing Spark UnknownPartitioning");
        auto copied=std::dynamic_pointer_cast<const e::LocalTableScanExec>(scan->clone());
        check(copied->leaf_node_default_parallelism()==item.second && copied->rows()==item.first,"clone lost query setting/data owner");
        scan->bind_rdd_backend(backend);
        auto rdd=std::dynamic_pointer_cast<NativeLocalTableRDD>(scan->execute());
        check(rdd && rdd->dependencies()->empty() && rdd->get_num_partitions()==1 && rdd->slice_offset()==0 &&
            rdd->slice_count()==item.first->row_count() && rdd->native_data()==native_local_relation_data(*item.first) &&
            rdd->task_inputs().empty(),"actual LocalRDD changed original collection slice or fabricated external inputs");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{rdd,{{rdd->region(),rdd,{}}}});},"declared cutoffs");
        auto compiled=compile_native_rdd_region(*rdd);
        check(compiled.source_port==0 && compiled.ports.empty() && compiled.computation->fragment().sources.empty() &&
            compiled.output_layout->business_attributes().size()==2,"inline local compilation fabricated a source proxy");
        auto task=std::make_shared<Context>();auto iterator=rdd->iterator(*rdd->partitions()->front(),*task);
        const Rows expected=item.second==3?Rows{{"7","NULL"}}:Rows{{"1","x"},{"NULL","NULL"},{"1","x"}};
        check(drain(iterator)==expected,"actual native LocalRDD lost NULLs/duplicates/cardinality");
        task->mark_task_completed();iterator.reset();check(services->leases==0,"LocalRDD requested a fake input lease");
        NativeLocalTableRDDPartition foreign(rdd->slice_count());auto wrong=std::make_shared<Context>();
        rejects([&]{rdd->compute(foreign,*wrong);},"foreign partition");wrong->mark_task_completed();
        auto wrong_context=std::make_shared<Context>(1);
        rejects([&]{rdd->compute(*rdd->partitions()->front(),*wrong_context);},"foreign partition");wrong_context->mark_task_completed();
        auto cancelled=std::make_shared<Context>();cancelled->mark_interrupted("cancel inline collection");
        rejects([&]{rdd->compute(*rdd->partitions()->front(),*cancelled);},"cancel inline collection");cancelled->mark_task_completed();
        auto failed=std::make_shared<Context>();services->fail_compile=true;
        rejects([&]{rdd->compute(*rdd->partitions()->front(),*failed);},"compile owner failure");
        services->fail_compile=false;failed->mark_task_completed();
        failed=std::make_shared<Context>();services->fail_executor=true;
        rejects([&]{rdd->compute(*rdd->partitions()->front(),*failed);},"executor owner failure");
        services->fail_executor=false;failed->mark_task_completed();
    }
    auto make_scan=[&](std::shared_ptr<const c::LocalRelationData> data,std::optional<int32_t> p){
        return std::make_shared<e::LocalTableScanExec>(output,std::move(data),nullptr,p);
    };
    rejects([&]{backend->local_table_scan(make_scan(one,{}));},"leafNodeDefaultParallelism");
    rejects([&]{make_scan(one,0);},"must be positive");
    rejects([&]{backend->local_table_scan(make_scan(three,3));},"multiple slices");
    rejects([&]{backend->local_table_scan(make_scan({},3));},"empty/zero-partition");
    rejects([&]{backend->local_table_scan(make_scan(std::make_shared<Foreign>(),3));},"unported LocalRelation");
    rejects([&]{backend->local_table_scan(std::make_shared<e::LocalTableScanExec>(c::LogicalPlan::Attributes{},nullptr,nullptr,3));},"zero-column");
    auto strict_output=output;strict_output[0]=output[0]->with_nullability(false);
    auto strict_scan=std::make_shared<e::LocalTableScanExec>(strict_output,one,nullptr,3);
    check(bool(backend->local_table_scan(strict_scan)),"native validity proof rejected actual non-NULL data");
    rejects([&]{backend->local_table_scan(std::make_shared<e::LocalTableScanExec>(strict_output,three,nullptr,1));},"non-null output declaration");
    auto scalar_annotations=output;
    scalar_annotations[0]=std::dynamic_pointer_cast<const c::AttributeReference>(output[0])->with_type_annotations(c::TypeAnnotations::native_empty(d::LogicalType::INTEGER));
    check(bool(backend->local_table_scan(std::make_shared<e::LocalTableScanExec>(scalar_annotations,one,nullptr,3))),
        "native empty annotations must retain their exact type contract");
    auto nested=snapshot(owner,"SELECT {'n':1::INTEGER} AS record");
    const auto nested_type=native_local_relation_data(*nested)->types()[0];
    const auto annotations=c::TypeAnnotations::struct_type(nested_type,{{"n",d::LogicalType::INTEGER,false,{},{}}});
    auto nested_attribute=std::make_shared<c::AttributeReference>("record",nested_type,true);
    const c::LogicalPlan::Attributes nested_output{nested_attribute->with_type_annotations(annotations)};
    rejects([&]{backend->local_table_scan(std::make_shared<e::LocalTableScanExec>(nested_output,nested,nullptr,3));},"nested annotations");
    auto oversized=snapshot(owner,"SELECT i::INTEGER k,'x'::VARCHAR v FROM range(5001) t(i)");
    rejects([&]{backend->local_table_scan(make_scan(oversized,1));},"fragment cell budget");
    auto planning=std::make_shared<Planning>();NativeSparkPlanRDDBackend metadata(planning);
    auto local=std::dynamic_pointer_cast<NativeLocalTableRDD>(metadata.local_table_scan(make_scan(one,3)));
    check(compile_native_rdd_region(*local).ports.empty(),"planning-only services cannot compile native collection");
    auto context=std::make_shared<Context>();rejects([&]{local->compute(*local->partitions()->front(),*context);},"task-local execution services");context->mark_task_completed();
    check(services->leases==0,"failure paths requested a fake input lease");
    std::shared_ptr<const TaskComputationBase> frozen;
    std::weak_ptr<d::Connection> original_connection;
    {
        d::DuckDB source_database(nullptr);auto source_owner=std::make_shared<d::Connection>(source_database);
        original_connection=source_owner;
        auto data=snapshot(source_owner,"SELECT 19::INTEGER k,'detached'::VARCHAR v");
        auto physical=std::make_shared<e::LocalTableScanExec>(output,data,nullptr,3);
        auto actual=std::dynamic_pointer_cast<NativeLocalTableRDD>(backend->local_table_scan(physical));
        frozen=compile_native_rdd_region(*actual).computation;
    }
    check(original_connection.expired(),"serialized local computation retained the source collection connection");
    d::DuckDB detached_database(nullptr);d::Connection detached(detached_database);
    auto restored=detached.Query(d::make_uniq<d::LogicalPlanStatement>(restore_native_task(detached,frozen->fragment(),{},{},frozen)));
    restored->Complete();if(restored->HasError())restored->ThrowError();
    check(restored->RowCount()==1 && restored->Collection().GetValue(0,0).GetValue<int32_t>()==19 &&
        restored->Collection().GetValue(1,0).GetValue<std::string>()=="detached",
        "original DuckDB collection payload did not restore across connection/database lifetime");
}
}
int main(){
    std::string pattern=(fs::temp_directory_path()/"cspark-native-local-rdd-XXXXXX").string();
    if(!mkdtemp(pattern.data()))return 1;
    try{exercise(pattern);fs::remove_all(pattern);std::cout<<"Native single-slice LocalTableScan contracts passed\n";return 0;}
    catch(const std::exception &error){std::cerr<<error.what()<<"\nfixture retained: "<<pattern<<'\n';return 1;}
}
