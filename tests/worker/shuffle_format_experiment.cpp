#include "cspark/executor/executor.hpp"
#include "cspark/executor/output_writer.hpp"
#include "cspark/worker/block_store.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/transport/client.hpp"
#include <duckdb.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/main/client_context.hpp>
#include <chrono>
#include <fstream>
#include <iostream>
#include <unistd.h>

// Deliberately an isolated experiment: the native frame scanner is not a new
// production wire protocol. DuckDB owns all values, vector serde and execution.
namespace {
namespace d=duckdb;
namespace fs=std::filesystem;
using namespace cspark;
using Clock=std::chrono::steady_clock;
uint64_t micros(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now()-start).count();
}
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
void query(d::Connection &connection,const std::string &sql) {
    auto result=connection.Query(sql);if(result->HasError())throw std::runtime_error(result->GetError());
}
struct Info : d::TableFunctionInfo {
    std::string path;
    d::vector<d::LogicalType> types;
    d::vector<d::Identifier> names;
};
struct Bind : d::FunctionData {
    std::shared_ptr<Info> info;
    explicit Bind(std::shared_ptr<Info> value):info(std::move(value)) {}
    d::unique_ptr<d::FunctionData> Copy() const override {return d::make_uniq<Bind>(info);}
    bool Equals(const d::FunctionData &other) const override {return info==other.Cast<Bind>().info;}
};
struct Scan : d::GlobalTableFunctionState {
    std::ifstream input;
    d::DataChunk chunk;
    explicit Scan(const std::string &path):input(path,std::ios::binary) {check(bool(input),"native frame source missing");}
    d::idx_t MaxThreads() const override {return 1;}
};
void register_scan(d::Connection &connection,const std::shared_ptr<Info> &info) {
    auto bind=[](d::ClientContext &,d::TableFunctionBindInput &input,d::vector<d::LogicalType> &types,d::vector<d::Identifier> &names) -> d::unique_ptr<d::FunctionData> {
        auto value=std::make_shared<Info>(input.info->Cast<Info>());
        types=value->types;names=value->names;return d::make_uniq<Bind>(std::move(value));
    };
    auto init=[](d::ClientContext &,d::TableFunctionInitInput &input) -> d::unique_ptr<d::GlobalTableFunctionState> {
        return d::make_uniq<Scan>(input.bind_data->Cast<Bind>().info->path);
    };
    auto scan=[](d::ClientContext &context,d::TableFunctionInput &input,d::DataChunk &output) {
        context.InterruptCheck();auto &state=input.global_state->Cast<Scan>();
        uint64_t length=0;state.input.read(reinterpret_cast<char *>(&length),sizeof(length));
        if(state.input.gcount()==0 && state.input.eof())return;
        check(state.input.gcount()==sizeof(length) && length && length<=16*1024*1024,"invalid native experiment frame length");
        std::string bytes(length,'\0');state.input.read(bytes.data(),length);
        check(state.input.gcount()==static_cast<std::streamsize>(length),"short native experiment frame");
        d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(bytes.data()),bytes.size());
        d::BinaryDeserializer decoder(stream);decoder.Begin();state.chunk.Destroy();state.chunk.Deserialize(decoder);decoder.End();
        const auto &expected=input.bind_data->Cast<Bind>().info->types;
        check(stream.GetPosition()==length && state.chunk.ColumnCount()==expected.size() && state.chunk.size()<=STANDARD_VECTOR_SIZE,
            "native experiment frame shape differs");
        for(size_t i=0;i<expected.size();++i)check(state.chunk.data[i].GetType().EqualsIncludingCollation(expected[i]),"native experiment type differs");
        output.Reference(state.chunk);
    };
    connection.context->RunFunctionInTransaction([&] {
        d::TableFunction function(d::Identifier("cspark_native_experiment"),{},scan,bind,init);
        function.function_info=d::make_shared_ptr<Info>(*info);
        d::CreateTableFunctionInfo definition(std::move(function));
        definition.on_conflict=d::OnCreateConflict::REPLACE_ON_CONFLICT;
        d::Catalog::GetSystemCatalog(*connection.context).CreateTableFunction(*connection.context,definition);
    });
}
}
int main() {
    const auto root=fs::temp_directory_path()/("cspark-format-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);
        check(std::string(d::DuckDB::LibraryVersion())=="v2.0.0","experiment requires pinned DuckDB");
        DuckDBExecutor producer((root/"producer-spill").string(),ExecutorResources{1,256000000});
        d::DBConfig config;config.SetOptionByName("threads",d::Value::BIGINT(1));
        config.SetOptionByName("memory_limit",d::Value("256MB"));
        d::DuckDB database(nullptr,&config);d::Connection consumer(database);
        NetworkServer server({"127.0.0.1",0},"127.0.0.1",root/"server");server.start();
        auto store=std::make_shared<ShuffleBlockStore>(root/"blocks",128*1024*1024,0);
        const Schema schema{{1,"item",{},true},{2,"date",{},true},{3,"warehouse",{},true},{4,"quantity",{},true},{5,"text",{TypeKind::Varchar},true}};
        for(bool wide:{false,true}) {
            const std::string source="SELECT (i%18000)::BIGINT item,(i%730)::BIGINT date,(i%5)::BIGINT warehouse,"
                "CASE WHEN i%17=0 THEN NULL ELSE i%1000 END::BIGINT quantity,"+
                std::string(wide?"CASE WHEN i%19=0 THEN NULL ELSE repeat('inventory-',20)||i::VARCHAR END":"''")+
                "::VARCHAR text FROM range(120000) t(i)";
            auto expected=consumer.Query(source);check(!expected->HasError(),"experiment source rejected");
            auto info=std::make_shared<Info>();info->types=expected->GetTypes();
            info->names=expected->GetNames();
            // First pair warms each implementation. ABBA/BAAB order thereafter;
            // report every sample and do not select the fastest one.
            for(unsigned round=0;round<5;++round)for(unsigned position=0;position<2;++position) {
                const bool native=(position^(round%2))!=0;
                const auto total=Clock::now();const auto started=Clock::now();
                std::shared_ptr<const ManagedBuffer> payload;
                if(native) {
                    auto sink=store->create("native-batches");
                    producer.query(source,[&](duckdb_data_chunk handle) {
                        auto &chunk=*reinterpret_cast<d::DataChunk *>(handle);
                        d::MemoryStream stream;d::BinarySerializer encoder(stream);encoder.Begin();chunk.Serialize(encoder,true);encoder.End();
                        const uint64_t bytes=stream.GetPosition();check(bytes<=16*1024*1024,"native experiment frame too large");
                        sink->append(&bytes,sizeof(bytes));sink->append(stream.GetData(),bytes);return true;
                    });
                    payload=sink->seal();
                } else {
                    ParquetOutputWriter writer(producer,schema,{root/"virtual.parquet"},std::nullopt,false,false,
                        PartitionWriteMode::Immediate,{},std::nullopt,false,store);
                    producer.query(source,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
                    payload=writer.finish().at(0).buffer;
                }
                const auto encode_us=micros(started);const auto transfer=Clock::now();
                server.publish_buffer("candidate",payload);
                const auto downloaded=root/(native?"input.native":"input.parquet");
                RpcClient(server.endpoint(),30000).download("candidate",payload->size(),downloaded);
                const auto transfer_us=micros(transfer);const auto read=Clock::now();
                std::string relation;
                if(native){info->path=downloaded.string();register_scan(consumer,info);relation="cspark_native_experiment()";}
                else relation="read_parquet("+sql_string(downloaded.string())+")";
                auto actual=consumer.Query("SELECT count(*),sum(item),sum(quantity),sum(length(text)) FROM "+relation);
                check(!actual->HasError(),"candidate SQL consumer failed");
                const auto consume_us=micros(read),total_us=micros(total);
                auto oracle=consumer.Query("SELECT count(*),sum(item),sum(quantity),sum(length(text)) FROM ("+source+") s");
                check(actual->Equals(*oracle),"candidate aggregate differs from source");
                auto difference=consumer.Query("SELECT count(*) FROM ((SELECT * FROM "+relation+" EXCEPT ALL "+source+") UNION ALL ("+source+" EXCEPT ALL SELECT * FROM "+relation+"))");
                check(!difference->HasError(),"candidate row comparison failed");
                auto difference_rows=difference->Fetch();
                check(difference_rows && difference_rows->GetValue(0,0).GetValue<int64_t>()==0,"candidate row bag differs");
                std::cout<<"FORMAT_SAMPLE {\"wide\":"<<(wide?"true":"false")<<",\"warmup\":"<<(round==0?"true":"false")
                    <<",\"round\":"<<round<<",\"position\":"<<position<<",\"format\":\""<<(native?"duckdb-native":"parquet")
                    <<"\",\"rows\":120000,\"bytes\":"<<payload->size()<<",\"encode_us\":"<<encode_us<<",\"transfer_us\":"<<transfer_us
                    <<",\"consume_us\":"<<consume_us<<",\"total_us\":"<<total_us<<",\"oracle\":true}"<<std::endl;
                check(server.erase_artifacts("candidate"),"experiment reader retained after consumption");
                payload.reset();fs::remove(downloaded);check(store->memory_used()==0 && store->disk_used()==0,"experiment payload quota retained");
            }
        }
        server.stop();server.join();fs::remove_all(root);return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';fs::remove_all(root);return 1;}
}
