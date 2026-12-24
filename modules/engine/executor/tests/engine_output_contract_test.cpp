#include "gtest_runner.hpp"
#include "lemo/executor/output_writer.hpp"
#include "lemo/executor/result_stream.hpp"
#include "lemo/common/fingerprint.hpp"
#include <duckdb.hpp>
#include <duckdb/common/file_system.hpp>
#include <filesystem>
#include <fstream>
#include <set>
#include <unistd.h>
namespace {
namespace d=duckdb;
namespace fs=std::filesystem;
using namespace lemo;
class EngineOutput : public testing::Test {
protected:
    fs::path root;
    std::shared_ptr<DuckDBInstance> instance;
    std::unique_ptr<DuckDBExecutor> db;
    const StorageSchema schema{{1,"k",{StorageTypeId::BigInt},false},{2,"s",{StorageTypeId::Varchar},true}};
    void SetUp() override {
        auto pattern=(fs::temp_directory_path()/"lemo-engine-output-XXXXXX").string();
        const auto created=mkdtemp(pattern.data());
    ASSERT_NE(created,nullptr);root=created;
        instance=std::make_shared<DuckDBInstance>((root/"spill").string(),ExecutorResources{});
        db=std::make_unique<DuckDBExecutor>(instance);
    }
    void TearDown() override {
        db.reset();instance.reset();
        if(!HasFailure()) {std::error_code error;fs::remove_all(root,error);}
    }
    std::vector<fs::path> files(unsigned n) {
        std::vector<fs::path> result;
        for(unsigned i=0;i<n;++i) result.push_back(root/("p"+std::to_string(i)+".parquet"));
        return result;
    }
    void append(ParquetOutputWriter &writer,unsigned rows=5000) {
        db->query("SELECT i::BIGINT k, CASE WHEN i%7=0 THEN NULL ELSE 'v'||i::VARCHAR END s FROM range("+
            std::to_string(rows)+") t(i) ORDER BY i",[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
    }
    uint64_t scalar(const std::string &sql) {
        uint64_t result=0;db->query(sql,[&](duckdb_data_chunk chunk){result=reinterpret_cast<d::DataChunk *>(chunk)->GetValue(0,0).GetValue<uint64_t>();return true;});return result;
    }
};
TEST_F(EngineOutput, LayoutRejectionsDoNotCreateFiles) {
    const auto paths=files(2);
    EXPECT_THROW(ParquetOutputWriter(*db,schema,{}),std::invalid_argument);
    EXPECT_THROW(ParquetOutputWriter(*db,schema,paths),std::invalid_argument);
    EXPECT_THROW(ParquetOutputWriter(*db,schema,paths,2),std::invalid_argument);
    EXPECT_THROW(ParquetOutputWriter(*db,schema,paths,0,false,false,PartitionWriteMode::Immediate,{1}),std::invalid_argument);
    EXPECT_THROW(ParquetOutputWriter(*db,schema,paths,{},false,true,PartitionWriteMode::Immediate,{0,1}),std::invalid_argument);
    EXPECT_THROW(ParquetOutputWriter(*db,schema,files(1),{},false,false,static_cast<PartitionWriteMode>(99)),std::invalid_argument);
    for(const auto &p:paths) EXPECT_FALSE(fs::exists(p));
    ParquetOutputWriter healthy(*db,schema,files(1));append(healthy,3);
    EXPECT_EQ(healthy.finish()[0].rows,3u);
}
TEST_F(EngineOutput, LoadedParquetSkipsRepeatedLoadAndBindsEachWriterIndependently) {
    db->query("CALL enable_logging('QueryLog')");
    db->query("LOAD parquet");
    const auto loads = "SELECT count(*) FROM duckdb_logs WHERE type='QueryLog' "
                       "AND starts_with(lower(message), 'load parquet')";
    const auto initial_loads = scalar(loads);
    ASSERT_GT(initial_loads, 0u);

    DuckDBExecutor sibling(instance);
    const auto paths = files(2);
    const StorageSchema single{{1, "value", {StorageTypeId::BigInt}, false}};
    ParquetOutputWriter first(*db, schema, {paths[0]});
    ParquetOutputWriter second(sibling, single, {paths[1]});
    append(first, 3);
    sibling.query("SELECT 42::BIGINT AS value", [&](duckdb_data_chunk chunk) {
        second.append(chunk);
        return true;
    });
    ASSERT_EQ(second.finish().at(0).rows, 1u);
    ASSERT_EQ(first.finish().at(0).rows, 3u);
    EXPECT_EQ(scalar(loads), initial_loads);
    EXPECT_EQ(scalar("SELECT count(s) FROM read_parquet(" + sql_string(paths[0].string()) + ")"), 2u);
    EXPECT_EQ(scalar("SELECT value FROM read_parquet(" + sql_string(paths[1].string()) + ")"), 42u);
}
TEST_F(EngineOutput, FinalOutputContainsExactValuesAndClosedReceipt) {
    ParquetOutputWriter writer(*db,schema,files(1));append(writer);
    const auto result=writer.finish();
    ASSERT_EQ(result.size(),1u);
    EXPECT_EQ(result[0].rows,5000u);
    EXPECT_EQ(result[0].bytes,fs::file_size(result[0].file));
    EXPECT_EQ(result[0].sha256,fingerprint_local_file(result[0].file).sha256);
    ParquetResultStream reader(instance,result[0].file.string(),logical_scalar_schema(schema));
    unsigned n=0;
    while(auto row=reader.next()) {ASSERT_EQ(row->size(),2u);
    EXPECT_EQ((*row)[0],std::to_string(n));
        if(n%7) EXPECT_EQ((*row)[1],"v"+std::to_string(n)); else EXPECT_FALSE((*row)[1]);++n;}
    EXPECT_EQ(n,5000u);
    EXPECT_FALSE(reader.next());
    EXPECT_THROW(writer.finish(),std::logic_error);
    EXPECT_THROW(append(writer,1),std::logic_error);
    EXPECT_THROW(writer.set_file_metadata({{"late","x"}}),std::logic_error);
    EXPECT_THROW(writer.encode_required_fields(),std::logic_error);
}
TEST_F(EngineOutput, EmptyOutputRetainsReadableSchema) {
    ParquetOutputWriter writer(*db,schema,files(1));const auto output=writer.finish();
    ASSERT_EQ(output.size(),1u);
    EXPECT_EQ(output[0].rows,0u);
    EXPECT_GT(output[0].bytes,0u);
    ParquetResultStream reader(instance,output[0].file.string(),logical_scalar_schema(schema));
    EXPECT_FALSE(reader.next());
}
TEST_F(EngineOutput, MetadataAndRequiredFieldsMustPrecedeWrites) {
    ParquetOutputWriter writer(*db,schema,files(1),{},true);
    EXPECT_THROW(writer.set_file_metadata({}),std::invalid_argument);
    EXPECT_THROW(writer.set_file_metadata({{"","bad"}}),std::invalid_argument);
    writer.encode_required_fields();writer.set_file_metadata({{"source","unit"}});
    EXPECT_THROW(writer.set_file_metadata({{"again","x"}}),std::logic_error);
    append(writer,3);const auto result=writer.finish();
    const auto path=sql_string(result[0].file.string());
    EXPECT_EQ(scalar("SELECT count(*)::UBIGINT FROM parquet_kv_metadata("+path+") WHERE key='source'::BLOB AND value='unit'::BLOB"),1u);
    EXPECT_EQ(scalar("SELECT count(*)::UBIGINT FROM parquet_schema("+path+") WHERE name='k' AND repetition_type='REQUIRED' AND field_id=1"),1u);
}
TEST_F(EngineOutput, SchemaFailureHasNoOutputAndWriterCanStillFinish) {
    ParquetOutputWriter writer(*db,schema,files(1));
    EXPECT_THROW(db->query("SELECT NULL::BIGINT k,'bad'::VARCHAR s",[&](duckdb_data_chunk c){writer.append(c);return true;}),std::runtime_error);
    EXPECT_FALSE(fs::exists(files(1)[0]));
    EXPECT_THROW(db->query("SELECT 1::INTEGER k,'bad'::VARCHAR s",[&](duckdb_data_chunk c){writer.append(c);return true;}),std::runtime_error);
    append(writer,3);
    EXPECT_EQ(writer.finish()[0].rows,3u);
}
class EnginePartitionedOutput : public EngineOutput, public testing::WithParamInterface<bool> {};
TEST_P(EnginePartitionedOutput, HashRoutingPreservesCompleteBagAcrossNativeBatches) {
    const auto paths=files(3);
    ParquetOutputWriter writer(*db,schema,paths,0,false,false,GetParam()?PartitionWriteMode::Buffered:PartitionWriteMode::Immediate);
    append(writer);const auto result=writer.finish();
    ASSERT_EQ(result.size(),3u);
    std::set<int64_t> seen;uint64_t total=0;
    for(const auto &part:result) {
        ParquetResultStream reader(instance,part.file.string(),logical_scalar_schema(schema));uint64_t count=0;
        while(auto row=reader.next()) {ASSERT_TRUE((*row)[0]);auto n=std::stoll(*(*row)[0]);
    EXPECT_TRUE(seen.insert(n).second);
            if(n%7) EXPECT_EQ((*row)[1],"v"+std::to_string(n));else EXPECT_FALSE((*row)[1]);++count;}
        EXPECT_EQ(count,part.rows);total+=count;
    }
    EXPECT_EQ(total,5000u);
    ASSERT_EQ(seen.size(),5000u);
    EXPECT_EQ(*seen.begin(),0);
    EXPECT_EQ(*seen.rbegin(),4999);
}
INSTANTIATE_TEST_SUITE_P(Modes,EnginePartitionedOutput,testing::Bool());
TEST_F(EngineOutput, SidecarRoutingRejectsInvalidIdsBeforeWritingAndRemainsReusable) {
    const auto paths=files(3);ParquetOutputWriter writer(*db,schema,paths,{},false,true);
    d::DataChunk batch;batch.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::BIGINT,d::LogicalType::VARCHAR});
    batch.SetCardinality(3);
    for(unsigned n=0;n<3;++n){batch.SetValue(0,n,d::Value::BIGINT(n));batch.SetValue(1,n,d::Value("x"));}
    d::Vector ids(d::LogicalType::BIGINT);ids.SetValue(0,d::Value::BIGINT(0));ids.SetValue(1,d::Value::BIGINT(3));ids.SetValue(2,d::Value::BIGINT(1));
    auto handle=reinterpret_cast<duckdb_data_chunk>(&batch);
    EXPECT_THROW(writer.append_partitioned(handle,ids),std::exception);
    for(const auto &path:paths) EXPECT_FALSE(fs::exists(path));
    ids.SetValue(1,d::Value(d::LogicalType::BIGINT));
    EXPECT_THROW(writer.append_partitioned(handle,ids),std::invalid_argument);
    ids.SetValue(1,d::Value::BIGINT(2));writer.append_partitioned(handle,ids);
    const auto output=writer.finish();
    for(unsigned bucket=0;bucket<3;++bucket) {EXPECT_EQ(output[bucket].rows,1u);
        EXPECT_EQ(scalar("SELECT k::UBIGINT FROM read_parquet("+sql_string(paths[bucket].string())+")"),bucket==0?0u:bucket==1?2u:1u);}
}
TEST_F(EngineOutput, SparseDirectOutputOmitsOnlyUnusedBuckets) {
    const auto paths=files(3);ParquetOutputWriter writer(*db,schema,paths,{},false,true,PartitionWriteMode::Buffered,{}, {},true);
    const auto output=writer.finish();
    ASSERT_EQ(output.size(),3u);
    for(unsigned i=0;i<3;++i) {EXPECT_EQ(output[i].rows,0u);
    EXPECT_EQ(output[i].bytes,0u);
    EXPECT_TRUE(output[i].file.empty());
    EXPECT_FALSE(fs::exists(paths[i]));
        EXPECT_EQ(output[i].sha256,"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");}
}
TEST_F(EngineOutput, WriterStopDoesNotStopSiblingExecutor) {
    ParquetOutputWriter writer(*db,schema,files(1));writer.request_stop();
    EXPECT_THROW(append(writer,1),Cancelled);
    EXPECT_THROW(writer.finish(),Cancelled);
    EXPECT_FALSE(fs::exists(files(1)[0]));
    EXPECT_EQ(scalar("SELECT 42::UBIGINT"),42u);
}
TEST_F(EngineOutput, ResourceUpdatesConvergeAndInvalidUpdatesPreserveBudget) {
    auto target=instance->resources();target.threads=1;target.memory_bytes=96000000;target.max_temp_bytes=0;target.process_partial=true;
    instance->configure(target);
    EXPECT_EQ(db->resources().threads,1u);
    EXPECT_EQ(db->resources().memory_bytes,96000000u);
    EXPECT_EQ(db->resources().max_temp_bytes,0u);
    EXPECT_TRUE(db->resources().process_partial);
    EXPECT_EQ(scalar("SELECT current_setting('threads')::UBIGINT"),1u);
    target.threads=0;
    EXPECT_THROW(instance->configure(target),std::invalid_argument);
    EXPECT_EQ(db->resources().threads,1u);
    EXPECT_EQ(db->resources().memory_bytes,96000000u);
    target.threads=2;target.max_temp_bytes.reset();target.process_partial=false;instance->configure(target);
    EXPECT_EQ(db->resources().threads,2u);
    EXPECT_FALSE(db->resources().max_temp_bytes);
    EXPECT_FALSE(db->resources().process_partial);
    EXPECT_EQ(scalar("SELECT 42::UBIGINT"),42u);
}
TEST_F(EngineOutput, PartialSchedulingAndThreadsFollowInstanceAcrossConnections) {
    DuckDBExecutor sibling(instance);
    auto target = instance->resources();
    for (const bool partial : {false, true, false}) {
        target.process_partial = partial;
        target.threads = partial ? 1 : 2;
        instance->configure(target);
        const auto sql = std::string("SELECT 1 WHERE current_setting('scheduler_process_partial') = ") +
            (partial ? "true" : "false") + " AND current_setting('threads') = " + std::to_string(target.threads);
        EXPECT_EQ(db->query(sql).rows, 1u);
        EXPECT_EQ(sibling.query(sql).rows, 1u);
        EXPECT_EQ(scalar("SELECT sum(i)::UBIGINT FROM range(100000) t(i)"), 4999950000ULL);
    }
}

TEST_F(EngineOutput, FailedMemoryShrinkPreservesConfigBufferPoolAndData) {
    auto target = instance->resources();
    target.memory_bytes = 64ULL << 20;
    target.max_temp_bytes = 0;
    target.threads = 1;
    instance->configure(target);
    db->query("CREATE TABLE retained AS SELECT hash(i) AS v FROM range(1000000) t(i)");
    ASSERT_GT(instance->memory_used(), 1ULL << 20);
    target.memory_bytes = 1ULL << 20;
    try {
        instance->configure(target);
        FAIL() << "shrink succeeded despite live data and disabled spill";
    } catch (const std::runtime_error &error) {
        EXPECT_NE(std::string(error.what()).find("updating memory_limit:"), std::string::npos) << error.what();
    }
    EXPECT_EQ(instance->resources().memory_bytes, 64ULL << 20);
    EXPECT_EQ(scalar("SELECT (current_setting('memory_limit') = '64.0 MiB')::UBIGINT"), 1u);
    EXPECT_EQ(scalar("SELECT (memory_limit = '64.0 MiB')::UBIGINT FROM pragma_database_size()"), 1u);
    EXPECT_EQ(scalar("SELECT count(*)::UBIGINT FROM retained"), 1000000u);
    target.memory_bytes = 32ULL << 20;
    instance->configure(target);
    EXPECT_EQ(scalar("SELECT (memory_limit = '32.0 MiB')::UBIGINT FROM pragma_database_size()"), 1u);
}

TEST_F(EngineOutput, PositiveSpillLimitExhaustionReleasesTemporaryBlocks) {
    auto target = instance->resources();
    ASSERT_FALSE(target.max_temp_bytes);
    target.threads = 1;
    target.memory_bytes = 4000000;
    target.max_temp_bytes = 256ULL << 10;
    instance->configure(target);
    db->query("SET force_compression='uncompressed'");
    try {
        db->query("CREATE TABLE too_large AS SELECT hash(i) AS v FROM range(1000000) t(i)");
        FAIL() << "spill exceeded the configured limit";
    } catch (const DuckDBQueryError &error) {
        EXPECT_NE(std::string(error.what()).find("failed to offload data block"), std::string::npos) << error.what();
    }
    EXPECT_EQ(scalar("SELECT coalesce(sum(size), 0)::UBIGINT FROM duckdb_temporary_files()"), 0u);
    EXPECT_EQ(scalar("SELECT count(*)::UBIGINT FROM duckdb_tables() WHERE table_name='too_large'"), 0u);
    target.max_temp_bytes.reset();
    instance->configure(target);
    EXPECT_EQ(scalar("SELECT 42::UBIGINT"), 42u);
}

TEST_F(EngineOutput, SharedInitializationIsOncePerInstanceAndFailureRetryable) {
    DuckDBExecutor sibling(instance);unsigned calls=0;
    EXPECT_THROW(db->initialize_shared("retry",[&]{++calls;throw std::runtime_error("initializer");}),std::runtime_error);
    sibling.initialize_shared("retry",[&]{++calls;});db->initialize_shared("retry",[&]{++calls;});
    EXPECT_EQ(calls,2u);
    sibling.initialize_shared("other",[&]{++calls;});
    EXPECT_EQ(calls,3u);
}
TEST_F(EngineOutput, SqlQuotingRejectsNulAndPreservesLiteralBytes) {
    const std::string input="a'b\\c";std::string result;
    db->query("SELECT "+sql_string(input),[&](duckdb_data_chunk chunk){result=reinterpret_cast<d::DataChunk *>(chunk)->GetValue(0,0).GetValue<std::string>();return true;});
    EXPECT_EQ(result,input);
    EXPECT_THROW(sql_string(std::string("a\0b",3)),std::invalid_argument);
    EXPECT_THROW(DuckDBExecutor(std::shared_ptr<DuckDBInstance>{}),std::invalid_argument);
}
struct MemoryOutputFactory final : BlockSinkFactory {
    struct Sink final : BlockSink {
        std::string bytes;
        bool fail_append, fail_seal;
        std::shared_ptr<std::atomic<bool>> injected;
        Sink(bool append,bool seal,std::shared_ptr<std::atomic<bool>> observed)
            :fail_append(append),fail_seal(seal),injected(std::move(observed)) {}
        void append(const void *source,uint64_t count) override {
            if(fail_append) {injected->store(true);throw std::runtime_error("fixture append failure");}
            bytes.append(static_cast<const char *>(source),count);
        }
        std::shared_ptr<const ManagedBuffer> seal() override {
            if(fail_seal) {injected->store(true);throw std::runtime_error("fixture seal failure");}
            return std::make_shared<MemoryManagedBuffer>(std::move(bytes));
        }
    };
    bool fail_append=false,fail_seal=false;
    std::shared_ptr<std::atomic<bool>> injected=std::make_shared<std::atomic<bool>>(false);
    std::unique_ptr<BlockSink> create(const std::string &) override {
        return std::make_unique<Sink>(fail_append,fail_seal,injected);
    }
};
TEST_F(EngineOutput, EncodedMemorySinkProducesImmutableReadableParquet) {
    auto factory=std::make_shared<MemoryOutputFactory>();
    ParquetOutputWriter writer(*db,schema,files(1),{},false,false,PartitionWriteMode::Immediate,{}, {},false,factory);
    append(writer,100);const auto output=writer.finish();
    ASSERT_EQ(output.size(),1u);
    ASSERT_TRUE(output[0].buffer);
    EXPECT_TRUE(output[0].file.empty());
    EXPECT_EQ(output[0].bytes,output[0].buffer->size());
    EXPECT_FALSE(fs::exists(files(1)[0]));
    std::string bytes(output[0].bytes,' ');
    output[0].buffer->read(0,bytes.data(),bytes.size());
    ASSERT_GT(bytes.size(),8u);
    EXPECT_EQ(bytes.substr(0,4),"PAR1");
    EXPECT_EQ(bytes.substr(bytes.size()-4),"PAR1");
    EXPECT_EQ(output[0].sha256,fingerprint_bytes(bytes).sha256);
    const auto file=root/"fixture-copy.parquet";
    {std::ofstream stream(file,std::ios::binary);stream.write(bytes.data(),bytes.size());}
    EXPECT_EQ(scalar("SELECT count(*)::UBIGINT FROM read_parquet("+sql_string(file.string())+")"),100u);
}
TEST_F(EngineOutput, SinkFailuresNeverReturnSuccessAndPathsRetireAfterDestruction) {
    for (bool seal : {false,true}) {
        auto factory=std::make_shared<MemoryOutputFactory>();
        factory->fail_append=!seal;factory->fail_seal=seal;
        {
            ParquetOutputWriter writer(*db,schema,files(1),{},false,false,PartitionWriteMode::Immediate,{}, {},false,factory);
            try {
                append(writer,100);writer.finish();
                FAIL() << "failed sink returned success";
            } catch(const std::exception &error) {
                // Asynchronous DuckDB IO can report either the sink diagnostic or the
                // failed close receipt. The writer contract promises no successful
                // receipt; it does not promise which asynchronous error wins.
                EXPECT_TRUE(factory->injected->load());
                EXPECT_FALSE(std::string(error.what()).empty());
            }
        }
        ParquetOutputWriter healthy(*db,schema,files(1),{},false,false,PartitionWriteMode::Immediate,{}, {},false,std::make_shared<MemoryOutputFactory>());
        append(healthy,3);
        EXPECT_EQ(healthy.finish()[0].rows,3u);
    }
}
TEST_F(EngineOutput, ActiveFingerprintPathsAreExclusiveAndRetireOnAbandonment) {
    {
        ParquetOutputWriter first(*db,schema,files(1));
        EXPECT_THROW(ParquetOutputWriter(*db,schema,files(1)),std::runtime_error);
    }
    ParquetOutputWriter second(*db,schema,files(1));
    append(second,3);
    EXPECT_EQ(second.finish()[0].rows,3u);
}
TEST_F(EngineOutput, ConsolidatedSegmentsReconstructEachPartition) {
    const auto paths=files(3);const auto container=root/"container";
    ParquetOutputWriter writer(*db,schema,paths,0,false,false,PartitionWriteMode::Buffered,{},container);
    append(writer,5000);const auto output=writer.finish();
    uint64_t total=0;
    for(unsigned bucket=0;bucket<output.size();++bucket) {
        const auto &part=output[bucket];
        EXPECT_TRUE(part.segmented);
        ASSERT_TRUE(part.segments);
        EXPECT_EQ(part.file,container);
        const auto restored=root/("restored"+std::to_string(bucket)+".parquet");
        std::ifstream input(container,std::ios::binary);std::ofstream out(restored,std::ios::binary);
        uint64_t bytes=0;
        for(const auto &segment:*part.segments) {
            std::string buffer(segment.bytes,' ');input.seekg(segment.offset);input.read(buffer.data(),buffer.size());
            ASSERT_EQ(uint64_t(input.gcount()),segment.bytes);
            out.write(buffer.data(),buffer.size());bytes+=buffer.size();
        }
        out.close();
        EXPECT_EQ(bytes,part.bytes);
        EXPECT_EQ(part.sha256,fingerprint_local_file(restored).sha256);
        EXPECT_EQ(scalar("SELECT count(*)::UBIGINT FROM read_parquet("+sql_string(restored.string())+")"),part.rows);
        total+=part.rows;
    }
    EXPECT_EQ(total,5000u);
}
TEST_F(EngineOutput, ManagedStatisticsAndFieldIdsRejectInvalidLayouts) {
    EXPECT_THROW(ParquetOutputWriter(*db,schema,files(1),{},false,false,PartitionWriteMode::Immediate,{}, {},false,{},false,{1}),std::invalid_argument);
    EXPECT_THROW(ParquetOutputWriter(*db,schema,files(1),{},true,false,PartitionWriteMode::Immediate,{}, {},false,{},false,{0}),std::invalid_argument);
    auto invalid=schema;invalid[0].id=uint32_t(INT32_MAX)+1;
    EXPECT_THROW(ParquetOutputWriter(*db,invalid,files(1),{},true),std::invalid_argument);
    ParquetOutputWriter valid(*db,schema,files(1),{},true,false,PartitionWriteMode::Immediate,{}, {},false,{},false,{1});
    append(valid,3);
    EXPECT_EQ(valid.finish()[0].rows,3u);
}
TEST_F(EngineOutput, FileSystemRegistrationRetainsSingleInstanceOwnedSubsystem) {
    auto first=d::FileSystem::CreateLocal();
    auto *identity=first.get();
    std::unique_ptr<d::FileSystem> native(first.release());
    auto &registered=db->register_file_system("fixture-local",std::move(native));
    EXPECT_EQ(&registered,identity);
    DuckDBExecutor sibling(instance);
    auto replacement=d::FileSystem::CreateLocal();
    std::unique_ptr<d::FileSystem> other(replacement.release());
    EXPECT_EQ(&sibling.register_file_system("fixture-local",std::move(other)),identity);
    EXPECT_EQ(scalar("SELECT 42::UBIGINT"),42u);
}
TEST_F(EngineOutput, DetachQuotesDatabaseAliasAndPreservesOtherConnections) {
    db->query("ATTACH ':memory:' AS \"task'alias\"");
    db->detach_task_database("task'alias");
    EXPECT_EQ(scalar("SELECT count(*)::UBIGINT FROM duckdb_databases() WHERE database_name='task''alias'"),0u);
    EXPECT_EQ(scalar("SELECT 42::UBIGINT"),42u);
}
TEST_F(EngineOutput, CompositeHashRoutesEqualKeysTogetherWithoutDroppingDuplicates) {
    const auto paths=files(3);
    ParquetOutputWriter writer(*db,schema,paths,{},false,false,PartitionWriteMode::Buffered,{0,1});
    db->query("SELECT (i%5)::BIGINT k,CASE WHEN i%5=0 THEN NULL ELSE 'v'||(i%5)::VARCHAR END s FROM range(100) t(i)",
        [&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
    const auto output=writer.finish();
    std::map<int64_t,unsigned> bucket_for_key,counts;
    for(unsigned bucket=0;bucket<output.size();++bucket) {
        ParquetResultStream reader(instance,output[bucket].file.string(),logical_scalar_schema(schema));
        while(auto row=reader.next()) {
            const auto key=std::stoll(*(*row)[0]);
            const auto inserted=bucket_for_key.emplace(key,bucket);
            EXPECT_EQ(inserted.first->second,bucket);
            ++counts[key];
            if(key==0) EXPECT_FALSE((*row)[1]);else EXPECT_EQ((*row)[1],"v"+std::to_string(key));
        }
    }
    ASSERT_EQ(counts.size(),5u);
    for(int64_t key=0;key<5;++key) EXPECT_EQ(counts[key],20u);
}
TEST_F(EngineOutput, DirectBucketColumnIsValidatedBeforeFilesOpen) {
    const auto paths=files(3);
    ParquetOutputWriter writer(*db,schema,paths,0,false,true);
    EXPECT_THROW(db->query("SELECT 4::BIGINT k,'x'::VARCHAR s",[&](duckdb_data_chunk batch){writer.append(batch);return true;}),std::exception);
    for(const auto &file:paths) EXPECT_FALSE(fs::exists(file));
    append(writer,3);const auto output=writer.finish();
    for(unsigned bucket=0;bucket<3;++bucket) {
        EXPECT_EQ(output[bucket].rows,1u);
        EXPECT_EQ(scalar("SELECT k::UBIGINT FROM read_parquet("+sql_string(paths[bucket].string())+")"),bucket);
    }
}
TEST_F(EngineOutput, InstanceMemoryAccountingSurvivesManagementConnectionLifetime) {
    db->query("CREATE TABLE retained AS SELECT i,repeat('z',64) s FROM range(10000) t(i)");
    EXPECT_GT(instance->memory_used(),0u);
    db.reset();
    EXPECT_GT(instance->memory_used(),0u);
    db=std::make_unique<DuckDBExecutor>(instance);
    EXPECT_EQ(scalar("SELECT count(*)::UBIGINT FROM retained"),10000u);
    db->query("DROP TABLE retained");
}
} // namespace
int main(int argc,char **argv) {lemo::test::initialize_googletest(argc,argv);return RUN_ALL_TESTS();}
