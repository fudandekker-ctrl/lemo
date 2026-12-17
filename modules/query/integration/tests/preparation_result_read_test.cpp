#include "../src/native_preparation_result_read.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/duckdb/planning_connection.hpp"
#include <duckdb/main/client_context.hpp>
#include <future>
#include <iostream>
#include <unistd.h>

namespace {
namespace d=duckdb;
using namespace lemo;
using native_preparation_detail::ResultReader;
using native_preparation_detail::ResultReaderPool;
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
void exclusive_leases(const DeliveredQueryResult &first, const DeliveredQueryResult &second) {
    ResultReaderPool pool;
    d::weak_ptr<d::DatabaseInstance> database;
    d::weak_ptr<d::ClientContext> context;
    {
        ResultReader reader(pool, first);
        database = reader.connection().context->db;
        context = reader.connection().context;
        check(!reader.read()->HasError(), "first lease cannot read its file");
    }
    check(!database.expired() && context.expired(), "pool must retain the instance only");
    {
        ResultReader reader(pool, second);
        check(database.lock().get() == reader.connection().context->db.get(), "warm lease missed idle instance");
        const auto other_sql = "SELECT * FROM read_parquet(" + sql_string(first.artifact.string()) + ")";
        check(reader.connection().Query(other_sql)->HasError(), "warm lease inherited previous grant");
        auto overlap = std::async(std::launch::async, [&] {
            ResultReader concurrent(pool, first);
            check(concurrent.connection().context->db.get() != database.lock().get(), "shared active instance");
            const auto denied = "SELECT * FROM read_parquet(" + sql_string(second.artifact.string()) + ")";
            check(concurrent.connection().Query(denied)->HasError(), "concurrent lease can read peer file");
            check(!concurrent.read()->HasError(), "concurrent reader lost its own file");
        });
        overlap.get();
        check(!reader.read()->HasError(), "concurrent cleanup revoked active grant");
        check(reader.connection().Query(other_sql)->HasError(), "peer grant leaked to active lease");
    }
    check(database.expired(), "more than one idle instance retained");
}

void discard_unconfirmed(const DeliveredQueryResult &file) {
    ResultReaderPool pool;
    d::weak_ptr<d::DatabaseInstance> database;
    {
        ResultReader reader(pool, file);
        database = reader.connection().context->db;
        auto &config = d::DBConfig::GetConfig(*reader.connection().context->db);
        check(config.RemoveAllowedPath(reader.path().string()), "could not revoke exact grant");
        check(!config.RemoveAllowedPath(reader.path().string()), "missing grant reported revoked");
    }
    check(database.expired(), "unconfirmed revocation returned an instance");
    {
        CancellationSource source;
        ResultReader reader(pool, file, CancellationContext{}.with(source.token()));
        database = reader.connection().context->db;
        source.cancel();
        bool cancelled = false;
        try { (void)reader.read(); } catch (const Cancelled &) { cancelled = true; }
        check(cancelled, "cancelled lease executed");
    }
    check(database.expired(), "interrupted instance returned to pool");
    {
        d::shared_ptr<d::ClientContext> retained;
        {
            ResultReader reader(pool, file);
            database = reader.connection().context->db;
            retained = reader.connection().context;
        }
        check(d::DBConfig::GetConfig(*retained).GetAllowedPaths().empty(),
            "retained context still has its old grant");
        retained.reset();
        check(database.expired(), "reader with a retained context was reissued");
    }
    CancellationSource previous;
    {
        ResultReader reader(pool, file, CancellationContext{}.with(previous.token()));
        database = reader.connection().context->db;
        check(!reader.read()->HasError(), "recovery after cancellation failed");
    }
    {
        ResultReader next(pool, file);
        previous.cancel();
        check(database.lock().get() == next.connection().context->db.get() && !next.read()->HasError(),
            "late cancellation reached a later lease");
    }
    try {
        ResultReader reader(pool, file);
        database = reader.connection().context->db;
        throw Cancelled();
    } catch (const Cancelled &) {}
    check(database.expired(), "unwinding lease returned to pool");
}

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
    ResultReaderPool pool;
    DeliveredQueryResult delivered;delivered.artifact=selected;
    DeliveredQueryResult second;
    second.artifact = other;
    exclusive_leases(delivered, second);
    discard_unconfirmed(delivered);
    std::shared_ptr<const NativeLocalRelationData> backing;
    {
        ResultReader reader(pool, delivered);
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
    {
        ResultReader empty_reader(pool, empty);
        check(empty_reader.connection().Query(read_sql(selected))->HasError(),"sealed-empty reader granted a file");
    }
    for(int kind=0;kind<3;++kind) {
        auto invalid=delivered;
        if(kind==0)invalid.artifact.clear();
        if(kind==1)invalid.remote_files.emplace_back();
        if(kind==2)invalid.sealed_empty=true;
        bool rejected=false;
        try{ResultReader reader(pool, invalid);}catch(const std::invalid_argument &){rejected=true;}
        check(rejected,"reader accepted missing, remote or conflicting sealed output");
    }
    auto missing=delivered;missing.artifact=directory.path/"missing.parquet";
    bool failed=false;
    d::weak_ptr<d::DatabaseInstance> failed_instance;
    {
        ResultReader reader(pool, missing);
        failed_instance = reader.connection().context->db;
        try { (void)reader.read(); } catch (const std::exception &) { failed = true; }
    }
    check(failed_instance.expired(), "caught Parquet error returned instance to pool");
    check(failed,"missing preparation file silently succeeded");
    ResultReader replay(pool, delivered);
    check(!replay.read()->HasError() && planner.Query(read_sql(selected))->HasError(),"failed read leaked access or prevented next result");
}
}
int main() {
    try {contracts();return 0;}
    catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
