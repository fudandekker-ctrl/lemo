#include "../src/native_preparation_result_read.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/duckdb/planning_connection.hpp"
#include <iostream>
#include <unistd.h>

namespace {
namespace d=duckdb;
using namespace lemo;
void check(bool value,const char *message) {if(!value)throw std::runtime_error(message);}
struct Directory {
    std::filesystem::path path;
    Directory() {
        auto pattern=(std::filesystem::temp_directory_path()/"lemo-preparation-read-XXXXXX").string();
        if(!mkdtemp(pattern.data()))throw std::runtime_error("preparation read fixture directory");
        path=pattern;
    }
    ~Directory(){std::error_code ignored;std::filesystem::remove_all(path,ignored);}
};
void contracts() {
    Directory directory;
    const auto selected=directory.path/"selected'file.parquet",other=directory.path/"other.parquet";
    d::DuckDB writer_database(nullptr);d::Connection writer(writer_database);
    for(const auto &path:{selected,other}) {
        auto result=writer.Query("COPY (SELECT 7::BIGINT v UNION ALL SELECT NULL::BIGINT UNION ALL SELECT 7::BIGINT) TO "+
            sql_string(path.string())+" (FORMAT PARQUET)");
        if(result->HasError())result->ThrowError();
    }
    auto runtime=NativePlanningRuntime::create_native_safe();d::Connection planner(runtime->database());
    const auto read_sql=[](const auto &path){return "SELECT * FROM read_parquet("+sql_string(path.string())+")";};
    check(planner.Query(read_sql(selected))->HasError(),"planning runtime must initially reject file reads");
    DeliveredQueryResult delivered;delivered.artifact=selected;
    std::shared_ptr<const NativeLocalRelationData> backing;
    {
        native_preparation_detail::ResultReader reader(delivered);
        auto rows=reader.read();
        check(rows->GetTypes()==d::vector<d::LogicalType>{d::LogicalType::BIGINT},"reader changed delivered types");
        std::vector<d::unique_ptr<d::DataChunk>> chunks;
        std::vector<std::reference_wrapper<d::DataChunk>> views;
        while(auto chunk=rows->Fetch()){views.emplace_back(*chunk);chunks.push_back(std::move(chunk));}
        auto owner=NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
        backing=std::make_shared<NativeLocalRelationData>(owner,rows->GetTypes(),views);
        check(reader.connection().Query(read_sql(other))->HasError(),"reader accepted another file in the same directory");
        check(reader.connection().Query("SET enable_external_access=true")->HasError(),"reader may not enable unrestricted access");
        check(reader.connection().Query("SET allowed_paths=[]")->HasError(),"reader configuration must remain locked");
        check(reader.connection().Query("SET SESSION dialect_compatibility_mode='SPARK'")->HasError(),
            "reader dialect configuration must remain locked");
        check(planner.Query(read_sql(selected))->HasError(),"reader changed shared planning access policy");
    }
    check(backing->has_controlled_native_owner() && backing->row_count()==3,"local collection lost its controlled connection");
    size_t nulls=0,values=0;
    backing->for_each_chunk([&](const d::DataChunk &chunk) {
        for(d::idx_t row=0;row<chunk.size();++row) {
            auto value=chunk.GetValue(0,row);
            if(value.IsNull())++nulls;else {check(value.GetValue<int64_t>()==7,"collection changed values");++values;}
        }
    });
    check(values==2 && nulls==1,"reader or retained collection changed NULL/duplicate row bag");
    DeliveredQueryResult empty;empty.sealed_empty=true;
    native_preparation_detail::ResultReader empty_reader(empty);
    check(empty_reader.connection().Query(read_sql(selected))->HasError(),"sealed-empty reader granted a file");
    for(int kind=0;kind<3;++kind) {
        auto invalid=delivered;
        if(kind==0)invalid.artifact.clear();
        if(kind==1)invalid.remote_files.emplace_back();
        if(kind==2)invalid.sealed_empty=true;
        bool rejected=false;
        try{native_preparation_detail::ResultReader reader(invalid);}catch(const std::invalid_argument &){rejected=true;}
        check(rejected,"reader accepted missing, remote or conflicting sealed output");
    }
    auto missing=delivered;missing.artifact=directory.path/"missing.parquet";
    bool failed=false;
    try{native_preparation_detail::ResultReader reader(missing);(void)reader.read();}catch(const std::exception &){failed=true;}
    check(failed,"missing preparation file silently succeeded");
    native_preparation_detail::ResultReader replay(delivered);
    check(!replay.read()->HasError() && planner.Query(read_sql(selected))->HasError(),"failed read leaked access or prevented next result");
}
}
int main() {
    try {contracts();return 0;}
    catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
