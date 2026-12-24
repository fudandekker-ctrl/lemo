#include "lemo/executor/output_writer.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <algorithm>
#include <duckdb/common/types/data_chunk.hpp>
#include <filesystem>
#include <iostream>
#include <memory>
#include <future>
#include <fstream>
#include <stdexcept>
#include <unistd.h>

using namespace lemo;
namespace fs = std::filesystem;
namespace {
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
uint64_t temporary_bytes(DuckDBExecutor &observer) {
    uint64_t bytes = 0;
    observer.query("SELECT coalesce(sum(size),0)::UBIGINT FROM duckdb_temporary_files()",[&](duckdb_data_chunk chunk) {
        bytes = *static_cast<uint64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;
    });
    return bytes;
}
std::string fields(const std::string &i) {
    return i+"::BIGINT id,CASE WHEN "+i+"%11=0 THEN NULL ELSE "+i+"%997 END::BIGINT k,"
        "CASE WHEN "+i+"%17=0 THEN NULL ELSE repeat(md5(("+i+"%65521)::VARCHAR),16) END s,"
        "("+i+"-65536)::DECIMAL(38,2) d,18446744073709551615::UBIGINT-"+i+"::UBIGINT u,"
        "from_hex(lpad(hex("+i+"),8,'0')) b";
}
const StorageSchema schema{{1,"id",{},false},{2,"k",{},true},{3,"s",{StorageTypeId::Varchar},true},
    {4,"d",{StorageTypeId::Decimal,38,2},false},{5,"u",{StorageTypeId::UBigInt},false},{6,"b",{StorageTypeId::Blob},false}};
void run_case(const fs::path &root, const std::string &name, uint64_t rows, uint64_t memory,
              uint64_t spill, bool expect_spill, bool deny_spill, bool cancel, bool skew = false, bool consolidated = false, unsigned bucket_count = 7, bool shuffle_output = false) {
    const auto directory = root/name; fs::create_directory(directory);
    auto instance = std::make_shared<DuckDBInstance>((directory/"spill").string(),ExecutorResources{1,memory,spill});
    DuckDBExecutor executor(instance), observer(instance);
    std::vector<fs::path> files;
    for (unsigned i=0;i<bucket_count;++i) files.push_back(directory/("bucket-"+std::to_string(i)+".parquet"));
    auto source = "SELECT "+fields("i")+" FROM range("+std::to_string(rows)+") t(i)";
    if (skew) source = "SELECT id,0::BIGINT k,s,d,u,b FROM ("+source+") t";
    uint64_t peak_temp = 0, completed = 0; bool failed=false, cancelled=false,streamed=false;
    std::string failure_message;
    require(temporary_bytes(observer)==0,"fresh instance already has temporary data");
    {
        ParquetOutputWriter writer(executor,schema,files,1,false,false,shuffle_output ? PartitionWriteMode::Immediate : PartitionWriteMode::Buffered,{},
            consolidated ? std::optional<fs::path>{directory/"container.data"} : std::nullopt,false,{},shuffle_output);
        try {
            executor.query(source,[&](duckdb_data_chunk chunk) {
                writer.append(chunk);
                ++completed;
                if (completed%8==0) peak_temp=std::max(peak_temp,temporary_bytes(observer));
                if(consolidated)require(std::none_of(files.begin(),files.end(),[](const auto &path){return fs::exists(path);}),
                    "consolidated append opened interleaved bucket files");
                if(consolidated && fs::exists(directory/"container.data") && fs::file_size(directory/"container.data")>8)streamed=true;
                if (cancel) writer.request_stop();
                return true;
            });
            peak_temp=std::max(peak_temp,temporary_bytes(observer));
            const auto output = writer.finish();
            uint64_t written=0;for(const auto &file:output)written+=file.rows;
            require(written==rows,"buffered drain lost rows");
            for (size_t i=0;i<files.size();++i) {
                if(consolidated) {
                    require(!fs::exists(files[i]) && output[i].segmented,"container retained duplicate bucket payload");
                    require(bool(output[i].segments),"container omitted logical segment index");
                    const auto receipt=fingerprint_local_segments(output[i].file,*output[i].segments);
                    require(receipt.sha256==output[i].sha256,"container segment fingerprint changed");
                    // Extract only for the fixture's ordinary Parquet oracle.
                    std::ifstream input(output[i].file,std::ios::binary);
                    std::ofstream target(files[i],std::ios::binary);char buffer[65536];
                    visit_file_segments(*output[i].segments,0,output[i].bytes,[&](uint64_t physical,uint64_t left,uint64_t) {
                        input.seekg(static_cast<std::streamoff>(physical));
                        while(left){const auto n=std::min<uint64_t>(left,sizeof(buffer));input.read(buffer,n);target.write(buffer,n);left-=n;}
                    });
                    require(bool(input) && bool(target),"fixture segment extraction failed");
                }
                const auto receipt=fingerprint_local_file(files[i]);
                require(output[i].bytes==receipt.bytes && output[i].sha256==receipt.sha256,
                    "streamed buffered fingerprint differs from finalized bytes");
            }
        } catch(const Cancelled &) {cancelled=true;}
        catch(const std::exception &error) {if(!deny_spill)throw;failed=true;failure_message=error.what();}
        if (cancel) {
            bool stopped=false;
            try {writer.finish();}catch(const Cancelled &){stopped=true;}
            require(cancelled && stopped,"cancelled buffered writer finalized output");
        }
    }
    require(temporary_bytes(observer)==0,"buffered writer retained spill quota after release");
    require(observer.query("SELECT 42").rows==1,"buffered failure damaged instance");
    if (deny_spill || cancel) {
        require(deny_spill ? (failed && completed>=(shuffle_output?1U:16U)) : cancelled,"expected buffer failure did not occur after input was consumed");
        if (deny_spill && shuffle_output)
            require(failure_message.find("Out of Memory")!=std::string::npos ||
                    failure_message.find("max_temp_directory_size")!=std::string::npos,
                    ("Shuffle spill denial failed for an unrelated reason: "+failure_message).c_str());
        require(std::none_of(files.begin(),files.end(),[](const auto &path){return fs::exists(path);}),
            "failed buffered append published payload");
        std::cout<<"PASS buffered "<<name<<" batches="<<completed<<" peak_temp_bytes="<<peak_temp<<'\n';return;
    }
    if(consolidated)require(streamed,"Consolidated retained all native row groups until finish");
    else require(expect_spill ? peak_temp>0 : peak_temp==0,"buffered spill scenario did not reach its intended boundary");
    std::string paths="[";
    for(size_t i=0;i<files.size();++i) {
        if(i)paths+=',';paths+=sql_string(files[i].string());
        require(executor.query("SELECT * FROM read_parquet("+sql_string(files[i].string())+") WHERE hash(k)%"+std::to_string(bucket_count)+"<>"+
            std::to_string(i)).rows==0,"buffered output changed Hash routing");
    }
    paths+=']'; const auto actual="read_parquet("+paths+")";
    require(executor.query("WITH a AS MATERIALIZED (SELECT id FROM "+actual+"),"
        "e AS MATERIALIZED (SELECT i::BIGINT id FROM range("+std::to_string(rows)+") t(i)) "
        "(SELECT * FROM a EXCEPT ALL SELECT * FROM e) UNION ALL (SELECT * FROM e EXCEPT ALL SELECT * FROM a)").rows==0,
        "buffered output changed row multiplicity");
    // Values are deterministic functions of id; compare each column without
    // retaining the wide payload in a second full-stage hash table.
    require(executor.query("SELECT * FROM "+actual+" a WHERE k IS DISTINCT FROM "+std::string(skew?"0::BIGINT ":"(CASE WHEN id%11=0 THEN NULL ELSE id%997 END)::BIGINT ")+
        "OR s IS DISTINCT FROM (CASE WHEN id%17=0 THEN NULL ELSE repeat(md5((id%65521)::VARCHAR),16) END) "
        "OR d IS DISTINCT FROM (id-65536)::DECIMAL(38,2) OR u IS DISTINCT FROM (18446744073709551615::UBIGINT-id::UBIGINT) "
        "OR b IS DISTINCT FROM from_hex(lpad(hex(id),8,'0'))").rows==0,"buffered spill changed NULLs or typed payload");
    std::cout<<"PASS buffered "<<name<<" rows="<<rows<<" peak_temp_bytes="<<peak_temp<<'\n';
}
// Exercise the pinned engine's file lifecycle before adapting it to the
// worker's one-logical-block-per-bucket contract.
void native_partitioned_copy_contract(const fs::path &root) {
    const auto directory = root/"native-partitioned-copy";
    DuckDBExecutor executor((root/"native-copy-spill").string(),
                            ExecutorResources{2,64ULL*1024*1024,256ULL*1024*1024});
    executor.query("SET partitioned_write_max_open_files=4");
    executor.query("SET partitioned_write_flush_threshold=2048");
    const std::string source = "SELECT i::BIGINT id,(i%16)::INTEGER bucket,"
        "CASE WHEN i%17=0 THEN NULL ELSE md5(i::VARCHAR) END payload "
        "FROM range(131072) t(i)";
    executor.query("COPY ("+source+") TO "+sql_string(directory.string())+
                   " (FORMAT PARQUET, PARTITION_BY(bucket), ROW_GROUP_SIZE 2048, ROW_GROUPS_PER_FILE 1)");
    const auto files = sql_string((directory/"**"/"*.parquet").string());
    const auto actual = "SELECT id,bucket::INTEGER bucket,payload FROM read_parquet("+files+
                        ", hive_partitioning=true)";
    require(executor.query("SELECT bucket FROM read_parquet("+files+
        ", hive_partitioning=true, filename=true) GROUP BY bucket HAVING count(DISTINCT filename)>1").rows>0,
        "native partitioned COPY fixture did not reopen a bucket");
    require(executor.query("WITH a AS ("+actual+"), e AS ("+source+") "
        "(SELECT * FROM a EXCEPT ALL SELECT * FROM e) UNION ALL "
        "(SELECT * FROM e EXCEPT ALL SELECT * FROM a)").rows==0,
        "native partitioned COPY changed routing, NULLs or row multiplicity");
}

void required_parquet_fields(const fs::path &root) {
    DuckDBExecutor executor((root / "required-fields-spill").string(), ExecutorResources{1, 128ULL * 1024 * 1024});
    const auto path = root / "position-deletes.parquet";
    const StorageSchema fields{{2147483546, "file_path", {StorageTypeId::Varchar}, false},
        {2147483545, "pos", {}, false}};
    ParquetOutputWriter writer(executor, fields, {path}, {}, true);
    writer.encode_required_fields();
    writer.set_file_metadata({{"fixture", "position-delete"}});
    executor.query("SELECT 'file:///data.parquet'::VARCHAR file_path, 1::BIGINT pos",
        [&](duckdb_data_chunk chunk) { writer.append(chunk); return true; });
    require(writer.finish().front().rows == 1, "required Parquet output lost its row");
    require(executor.query("SELECT name FROM parquet_schema(" + sql_string(path.string()) +
        ") WHERE repetition_type = 'REQUIRED' AND ((name = 'file_path' AND field_id = 2147483546) OR "
        "(name = 'pos' AND field_id = 2147483545))").rows == 2,
        "Parquet rebind lost required fields or Iceberg field IDs");
}

void native_row_group_contract(const fs::path &root) {
    DuckDBExecutor executor((root/"row-group-spill").string(),ExecutorResources{1,128ULL*1024*1024});
    const StorageSchema fields{{1,"k",{},false},{2,"v",{},false}};
    const std::string source="SELECT 0::BIGINT k,i::BIGINT v FROM range(280000) t(i)";
    const auto oracle=root/"native-row-groups.parquet";
    executor.query("COPY ("+source+") TO "+sql_string(oracle.string())+" (FORMAT PARQUET)");
    const std::vector<fs::path> files{root/"group-0.parquet",root/"group-1.parquet",root/"group-2.parquet"};
    ParquetOutputWriter writer(executor,fields,files,0,false,false,PartitionWriteMode::Buffered);
    executor.query(source,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
    require(std::any_of(files.begin(),files.end(),[](const auto &path){return fs::exists(path) && fs::file_size(path)>4;}),
        "Direct buffered writer retained complete row groups until finish");
    const auto written=writer.finish();size_t bucket=0;
    while(bucket<written.size() && !written[bucket].rows)++bucket;
    require(bucket<written.size() && written[bucket].rows==280000,"row-group fixture lost rows");
    const auto groups=[&](const fs::path &path) {
        std::vector<int64_t> result;
        executor.query("SELECT DISTINCT row_group_id,row_group_num_rows::BIGINT FROM parquet_metadata("+
            sql_string(path.string())+") ORDER BY row_group_id",[&](duckdb_data_chunk chunk) {
            const auto values=static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,1)));
            for(size_t row=0;row<duckdb_data_chunk_get_size(chunk);++row)result.push_back(values[row]);return true;
        });return result;
    };
    const auto actual=groups(files[bucket]), expected=groups(oracle);
    require(actual==expected && actual.size()>1 && actual.front()>2048,
        "buffered row groups differ from pinned native COPY boundaries");
    require(executor.query("SELECT * FROM read_parquet("+sql_string(files[bucket].string())+") WHERE k<>0 OR v<0 OR v>=280000").rows==0,
        "native batch slicing changed values");
}
void concurrent_fingerprints(const fs::path &root) {
    auto instance=std::make_shared<DuckDBInstance>((root/"concurrent-spill").string(),ExecutorResources{8,512ULL*1024*1024});
    std::vector<std::future<void>> tasks;
    for(unsigned worker=0;worker<8;++worker)tasks.push_back(std::async(std::launch::async,[&,worker] {
        DuckDBExecutor db(instance);const StorageSchema fields{{1,"k",{},false}};
        for(unsigned round=0;round<8;++round) {
            std::vector<fs::path> files;
            for(unsigned bucket=0;bucket<3;++bucket)files.push_back(root/("concurrent-"+std::to_string(worker)+"-"+std::to_string(round)+"-"+std::to_string(bucket)+".parquet"));
            ParquetOutputWriter writer(db,fields,files,0);
            db.query("SELECT i::BIGINT k FROM range(8192) t(i)",[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
            const auto result=writer.finish();uint64_t rows=0;
            for(size_t i=0;i<files.size();++i) {
                const auto receipt=fingerprint_local_file(files[i]);
                require(result[i].sha256==receipt.sha256 && result[i].bytes==receipt.bytes,"concurrent output fingerprint mismatch");
                rows+=db.query("SELECT * FROM read_parquet("+sql_string(files[i].string())+")").rows;
            }
            require(rows==8192,"concurrent writer release changed readable output");
        }
    }));
    for(auto &task:tasks)task.get();
    // A single incompressible payload spans multiple async drain requests.
    DuckDBExecutor db(instance);const auto file=root/"large-stream.parquet";
    ParquetOutputWriter writer(db,{{1,"v",{StorageTypeId::Varchar},false}},{file});
    db.query("SELECT md5(i::VARCHAR)||md5((i+999999)::VARCHAR) v FROM range(1048576) t(i)",
        [&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
    const auto output=writer.finish();const auto receipt=fingerprint_local_file(file);
    require(output[0].rows==1048576 && output[0].bytes>16ULL*1024*1024 && output[0].bytes==receipt.bytes && output[0].sha256==receipt.sha256,
        "multi-request async output fingerprint mismatch");

}
void range_and_failure(const fs::path &root) {
    DuckDBExecutor executor((root/"range-spill").string());
    const StorageSchema fields{{1,"p",{},false},{2,"v",{StorageTypeId::Varchar},true}};
    std::vector<fs::path> paths;
    for(unsigned i=0;i<5;++i)paths.push_back(root/("range-"+std::to_string(i)+".parquet"));
    ParquetOutputWriter writer(executor,fields,paths,0,false,true,PartitionWriteMode::Buffered);
    executor.query("SELECT (i%3)::BIGINT p,CASE WHEN i%7=0 THEN NULL ELSE 'v-'||(i%33) END v FROM range(5000) t(i)",
        [&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
    const auto result=writer.finish();uint64_t count=0;
    for(unsigned i=0;i<5;++i) {
        const auto actual="SELECT * FROM read_parquet("+sql_string(paths[i].string())+")";
        const auto expected="SELECT (i%3)::BIGINT p,CASE WHEN i%7=0 THEN NULL ELSE 'v-'||(i%33) END v FROM range(5000) t(i) WHERE i%3="+std::to_string(i);
        require(executor.query("WITH a AS MATERIALIZED ("+actual+"),e AS MATERIALIZED ("+expected+") "
            "(SELECT * FROM a EXCEPT ALL SELECT * FROM e) UNION ALL (SELECT * FROM e EXCEPT ALL SELECT * FROM a)").rows==0,
            "buffered Range output changed rows or empty buckets");
        require(result[i].sha256==fingerprint_local_file(paths[i]).sha256,"Range/empty output fingerprint mismatch");
        count+=result[i].rows;
    }
    require(count==5000,"buffered Range lost rows");
    bool failed=false;
    try {
        ParquetOutputWriter bad(executor,{{1,"k",{},false}},{root/"partial.parquet",root/"missing"/"partial.parquet"},0,false,false,PartitionWriteMode::Buffered);
        executor.query("SELECT i::BIGINT k FROM range(1000) t(i)",[&](duckdb_data_chunk chunk){bad.append(chunk);return true;});
        bad.finish();
    }catch(const std::exception &){failed=true;}
    require(failed && executor.query("SELECT 42").rows==1,"buffered file failure damaged compute connection");
}
}
void composite_hash(const fs::path &root) {
    DuckDBExecutor executor((root/"tuple-temp").string());
    executor.query("CREATE TABLE tuple_input AS SELECT " + fields("i") +
        ",CASE WHEN i%5=0 THEN NULL WHEN i%5=1 THEN 'NaN'::DOUBLE WHEN i%5=2 THEN -0.0::DOUBLE ELSE 0.0::DOUBLE END n FROM range(4096) t(i)");
    auto tuple_schema=schema;tuple_schema.push_back({7,"n",{StorageTypeId::Double},true});
    executor.query("UPDATE tuple_input SET k=0");
    for (auto mode : {PartitionWriteMode::Immediate, PartitionWriteMode::Buffered}) {
        const auto directory=root/(mode==PartitionWriteMode::Immediate?"tuple-immediate":"tuple-buffered");
        fs::create_directory(directory);
        std::vector<fs::path> files;
        for (unsigned i=0;i<17;++i) files.push_back(directory/(std::to_string(i)+".parquet"));
        ParquetOutputWriter writer(executor,tuple_schema,files,std::nullopt,false,false,mode,{1,1,2,3,4,5,6});
        executor.query("SELECT id,0::BIGINT k,s,d,u,b,n FROM tuple_input",[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
        const auto written=writer.finish();
        uint64_t rows=0;unsigned nonempty=0;
        for (unsigned i=0;i<17;++i) {
            rows+=written[i].rows;nonempty+=written[i].rows!=0;
            executor.query("SELECT count(*)::UBIGINT FROM read_parquet("+sql_string(files[i].string())+
                ") WHERE hash(k,k,s,d,u,b,n)%17<>"+std::to_string(i),[&](duckdb_data_chunk chunk) {
                require(*static_cast<uint64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)))==0,
                    "tuple writer differs from pinned DuckDB SQL hash");return true;
            });
        }
        require(rows==4096 && nonempty==17,"constant first key collapsed tuple distribution or lost rows");
    }
}
void slice_wrapper_contract(const fs::path &root) {
    DuckDBExecutor executor((root/"slice-temp").string());
    executor.query("CREATE TABLE slice_input AS SELECT "+fields("i")+" FROM range(4103) t(i)");
    const std::string source="SELECT id,(id%3)::BIGINT k,s,d,u,b FROM slice_input";
    for(bool direct:{false,true}) for(auto mode:{PartitionWriteMode::Immediate,PartitionWriteMode::Buffered}) {
        const auto directory=root/(std::string(direct?"slice-range-":"slice-hash-")+
            (mode==PartitionWriteMode::Immediate?"immediate":"buffered"));
        fs::create_directory(directory);std::vector<fs::path> files;
        for(unsigned i=0;i<5;++i)files.push_back(directory/(std::to_string(i)+".parquet"));
        ParquetOutputWriter writer(executor,schema,files,1,false,direct,mode);
        unsigned batches=0;
        executor.query(source,[&](duckdb_data_chunk handle) {
            auto &input=*reinterpret_cast<duckdb::DataChunk *>(handle);
            duckdb::SelectionVector reverse(input.size());
            for(duckdb::idx_t i=0;i<input.size();++i)reverse.set_index(i,input.size()-1-i);
            duckdb::DataChunk dictionary;dictionary.InitializeEmpty(input.GetTypes());
            dictionary.Slice(input,reverse,input.size());
            require(dictionary.data[0].GetVectorType()==duckdb::VectorType::DICTIONARY_VECTOR,
                "slice fixture did not exercise dictionary input");
            writer.append(reinterpret_cast<duckdb_data_chunk>(&dictionary));++batches;return true;
        });
        const auto output=writer.finish();uint64_t rows=0;unsigned nonempty=0;
        for(unsigned i=0;i<5;++i) {
            rows+=output[i].rows;nonempty+=output[i].rows!=0;
            const auto route=direct?"k":"hash(k)%5";
            const auto expected="SELECT * FROM ("+source+") t WHERE "+route+"="+std::to_string(i);
            const auto actual="SELECT * FROM read_parquet("+sql_string(files[i].string())+")";
            require(executor.query("WITH a AS MATERIALIZED ("+actual+"),e AS MATERIALIZED ("+expected+") "
                "(SELECT * FROM a EXCEPT ALL SELECT * FROM e) UNION ALL (SELECT * FROM e EXCEPT ALL SELECT * FROM a)").rows==0,
                "reused bucket wrapper changed rows, NULLs, payloads or routing");
        }
        require(batches>=2 && rows==4103 && nonempty>=2,"slice fixture did not cover multiple batches and buckets");
    }
}
int main(int argc,char **argv) {
    if(argc>2 || (argc==2 && std::string(argv[1])!="--slices-only"))return 2;
    const bool slices_only=argc==2;

    const auto root=fs::temp_directory_path()/("lemo-partitioned-output-"+std::to_string(getpid()));
    try {
        require(fs::create_directory(root),"buffer test root exists");
        slice_wrapper_contract(root);
        if(!slices_only) {
            // The default Shuffle entry must release per-bucket pins under one
            // shared budget; output bags/routing/fingerprints use the same oracle.
            run_case(root,"shuffle-many-buckets",32768,64ULL*1024*1024,256ULL*1024*1024,true,false,false,false,false,256,true);
            run_case(root,"shuffle-many-buckets-denied",32768,64ULL*1024*1024,0,false,true,false,false,false,256,true);
            run_case(root,"shuffle-many-buckets-cancel",8192,64ULL*1024*1024,256ULL*1024*1024,false,false,true,false,false,256,true);
            run_case(root,"in-memory",8192,128ULL*1024*1024,256ULL*1024*1024,false,false,false);
            run_case(root,"spill",131072,32ULL*1024*1024,256ULL*1024*1024,true,false,false);
            run_case(root,"skew-stream",131072,32ULL*1024*1024,256ULL*1024*1024,false,false,false,true);
            run_case(root,"spill-denied",131072,32ULL*1024*1024,0,false,true,false);
            run_case(root,"cancel",8192,128ULL*1024*1024,256ULL*1024*1024,false,false,true);
            run_case(root,"container-stream",131072,32ULL*1024*1024,256ULL*1024*1024,true,false,false,false,true);
            run_case(root,"container-cancel",8192,128ULL*1024*1024,256ULL*1024*1024,false,false,true,false,true);
            range_and_failure(root);
            composite_hash(root);
            native_row_group_contract(root);
            required_parquet_fields(root);
            native_partitioned_copy_contract(root);
            concurrent_fingerprints(root);
        }
        fs::remove_all(root);
    }catch(const std::exception &error){std::cerr<<error.what()<<" artifacts="<<root<<'\n';return 1;}
}
