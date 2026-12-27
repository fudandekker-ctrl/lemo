#include "lemo/catalog/managed_types.hpp"
#include <nlohmann/json.hpp>
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "warehouse_fixture.hpp"
#include "view_publication.hpp"
#include "sqlite_write_transaction.hpp"
#include "../src/catalog_manager.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/transport/grpc.hpp"
#include "../src/metadata_wire.hpp"
#include <filesystem>
#include <transport.grpc.pb.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include "../src/iceberg/provider.hpp"
#include <iostream>
#include <sqlite3.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <thread>
#include <future>
#include <condition_variable>
#include <chrono>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <fcntl.h>
extern char **environ;
#include "lemo/storage/immutable_file.hpp"
#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/writer.h>
#include <iceberg/arrow/arrow_io_internal.h>
#include <iceberg/partition_spec.h>
#include <iceberg/table_metadata.h>
#include <iceberg/transform.h>
#include <iceberg/expression/manifest_evaluator.h>
#include <iceberg/expression/expressions.h>
#include <iceberg/manifest/manifest_list.h>
#include <iceberg/schema.h>
#include <iceberg/schema_field.h>
using namespace lemo;
namespace fs = std::filesystem;
namespace {
const LogicalSchema logical_x{{1, "x", {LogicalTypeId::BigInt}, true}};
void check(bool ok, const char *message) {
    if (!ok) throw std::runtime_error(message);
}
// Only the test database schema is changed: the INSERT commits normally, then
// the reload SELECT raises SQLite's integer-overflow error at a chosen row.
void catalog_fault_sql(const fs::path &database, const std::string &statement) {
    sqlite3 *db = nullptr;
    check(sqlite3_open(database.c_str(), &db) == SQLITE_OK, "open catalog fault database");
    const auto code = sqlite3_exec(db, statement.c_str(), nullptr, nullptr, nullptr);
    sqlite3_close(db);
    check(code == SQLITE_OK, "configure catalog reload fault");
}
void install_catalog_reload_fault(const fs::path &database, int fail_row) {
    catalog_fault_sql(database,
        "ALTER TABLE ice_catalogs RENAME TO catalog_rows;"
        "CREATE TABLE reload_fault(enabled INTEGER); INSERT INTO reload_fault VALUES(0);"
        "CREATE VIEW ice_catalogs AS SELECT id, CASE WHEN (SELECT enabled FROM reload_fault)=1 "
        "AND rowid >= " + std::to_string(fail_row) +
        " THEN abs(-9223372036854775808) ELSE name END AS name,configuration_version,managed "
        "FROM catalog_rows ORDER BY rowid;"
        "CREATE TRIGGER insert_catalog INSTEAD OF INSERT ON ice_catalogs BEGIN "
        "INSERT INTO catalog_rows VALUES(NEW.id,NEW.name,NEW.configuration_version,NEW.managed);"
        "UPDATE reload_fault SET enabled=1; END;");
}
void remove_catalog_reload_fault(const fs::path &database) {
    catalog_fault_sql(database,
        "DROP VIEW ice_catalogs; ALTER TABLE catalog_rows RENAME TO ice_catalogs; DROP TABLE reload_fault;");
}
template <class F> void rejects_catalog_cache(F fn) {
    try { fn(); }
    catch (const metadata::CatalogStorageError &) { return; }
    throw std::runtime_error("invalid catalog cache remained usable");
}
void catalog_reload_contract(const fs::path &root) {
    for (const int fail_row : {1, 2}) {
        const auto database = root / (fail_row == 1 ? "first-row.db" : "second-row.db");
        metadata::CatalogManager catalogs(database);
        const auto original = catalogs.get("local");
        catalogs.create("existing");
        install_catalog_reload_fault(database, fail_row);
        bool unknown = false;
        try { catalogs.manage("create-new", "create-payload", "catalog-create", "new", "", {}); }
        catch (const metadata::ManagementUnknown &) { unknown = true; }
        check(unknown, "committed management reload fault was not reported");
        rejects_catalog_cache([&] { catalogs.list(); });
        rejects_catalog_cache([&] { catalogs.get("local"); });
        rejects_catalog_cache([&] { catalogs.create("direct"); });
        rejects_catalog_cache([&] { catalogs.manage("blocked", "blocked-payload", "catalog-create", "blocked", "", {}); });
        check(!catalogs.manage("create-new", "different-payload", "catalog-create", "other", "", {}),
              "conflicting receipt changed after reload failure");
        remove_catalog_reload_fault(database);
        // Removing the storage fault must not silently authorize a stale cache.
        rejects_catalog_cache([&] { catalogs.list(); });
        check(catalogs.manage("create-new", "create-payload", "catalog-create", "new", "", {}),
              "original management replay did not recover");
        check(catalogs.list().size() == 3 && catalogs.get("local").id == original.id &&
              !catalogs.get("new").id.empty(), "replay lost committed catalogs or accepted blocked mutation");
        const auto created = catalogs.get("new");
        check(catalogs.manage("create-new", "create-payload", "catalog-create", "new", "", {}) &&
              catalogs.get("new").id == created.id, "replay changed catalog identity");
        metadata::CatalogManager restarted(database);
        check(restarted.list().size() == 3 && restarted.get("new").id == created.id,
              "restart did not preserve committed catalog");
    }
}
template <class F> void rejects(MetadataErrorCode code, F fn) {
    try { fn(); }
    catch (const MetadataError &e) { check(e.code == code, e.what()); return; }
    throw std::runtime_error("request unexpectedly accepted");
}
int64_t scalar(const fs::path &root, const std::string &statement);

// Hold an actual table publication lock, then fill the remaining control
// thread with an observation. A peer must progress BEFORE publication resumes.
void metadata_observation_cancellation_contract(const fs::path &root) {
    using namespace std::chrono_literals;
    fs::create_directories(root);
    std::atomic<bool> armed{false}, publication_released{false};
    std::promise<void> entered, resume;
    auto resumed = resume.get_future().share();
    metadata::ServiceFixture service(root, [&](bool published) {
        if (!published && armed.exchange(false)) {
            entered.set_value();
            if (resumed.wait_for(20s) != std::future_status::ready)
                throw std::runtime_error("publication fixture release expired");
            publication_released = true;
        }
    });
    ServerOptions options; options.rpc_threads = 2;
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root,options);
    service.install_rpc(server); server.start();
    MetadataClient client(server.endpoint());
    const LogicalSchema schema{{1,"x",{LogicalTypeId::BigInt},true}};
    const MetadataTable blocked{"local","default","blocked"};
    const MetadataTable peer{"local","default","peer"};
    client.create(peer,"cancel-peer",schema);
    const auto base=client.create(blocked,"cancel-base",schema);
    const MetadataAddColumn add{blocked,"cancel-publisher",base.table_id,base.metadata,
        base.schema_id,"note",{LogicalTypeId::Varchar}};
    auto stub = wire::Metadata::NewStub(grpc::CreateChannel(server.endpoint().str(), grpc::InsecureChannelCredentials()));
    std::vector<std::future<grpc::Status>> observations;
    std::vector<std::future<bool>> peers;
    std::future<MetadataTableInfo> pending_read;
    armed = true;
    auto publisher = std::async(std::launch::async,[&] {return client.add_nullable_column(add);});
    // Declared after futures so failure always unblocks them before destruction.
    struct Release {
        std::promise<void> &resume;
        bool released = false;
        void release() { if (!released) { released=true; resume.set_value(); } }
        ~Release() { release(); }
    } release{resume};
    check(entered.get_future().wait_for(2s)==std::future_status::ready,"publisher did not hold table lock");
    for (int kind=0; kind<7; ++kind) {
        auto context = std::make_shared<grpc::ClientContext>();
        // Exercise traced cancellation and deadline expiry while the writer owns the table lock.
        if (kind >= 5) context->AddMetadata("traceparent", "00-11111111111111111111111111111111-2222222222222222-01");
        context->set_deadline(std::chrono::system_clock::now() + ((kind==4 || kind==6) ? 2s : 10s));
        observations.push_back(std::async(std::launch::async,[&,context,kind] {
            wire::MetadataTable table=protobuf::to_wire(blocked);
            wire::MetadataTableDescription response;
            if (kind>=5) {
                wire::MetadataBeginReadTransactionRequest request;*request.mutable_table()=table;
                request.set_transaction_id("cancel-lock-read-"+std::to_string(kind));
                request.set_revision(base.revision);request.set_expected_table_id(base.table_id);
                request.set_snapshot_only(true);
                wire::MetadataRead read;
                return stub->BeginReadTransaction(context.get(),request,&read);
            }
            if (kind==1) {
                wire::MetadataDescribeVersionRequest request; *request.mutable_table()=table;
                request.set_metadata_uri("unread-version.metadata.json");
                return stub->DescribeTableVersion(context.get(),request,&response);
            }
            if (kind==2) {
                wire::MetadataLayoutRequest request; *request.mutable_table()=table;
                request.set_metadata_uri("unread-layout.metadata.json");
                return stub->DescribeLayout(context.get(),request,&response);
            }
            if (kind==3) { wire::BoolResponse exists; return stub->TableExists(context.get(),table,&exists); }
            return stub->DescribeTable(context.get(),table,&response);
        }));
        const auto started_by = std::chrono::steady_clock::now()+1s;
        while (server.connection_stats().active != 2 && std::chrono::steady_clock::now()<started_by)
            std::this_thread::sleep_for(1ms);
        check(server.connection_stats().active==2,"observation did not occupy second control thread");
        peers.push_back(std::async(std::launch::async,[&] {return client.table_exists(peer);}));
        check(peers.back().wait_for(100ms)==std::future_status::timeout,"peer bypassed saturated control pool");
        if (kind!=4 && kind!=6) context->TryCancel();
        check(observations.back().wait_for(3s)==std::future_status::ready,"cancelled observation did not complete");
        const auto status=observations.back().get();
        check(status.error_code()==((kind==4 || kind==6) ? grpc::StatusCode::DEADLINE_EXCEEDED : grpc::StatusCode::CANCELLED),
              "observation cancellation changed RPC status");
        check(peers.back().wait_for(2s)==std::future_status::ready && peers.back().get(),
              "cancelled lock waiter retained control thread");
        check(!publication_released,"peer progress depended on releasing the table writer");
    }
    // A surviving observer must remain blocked across multiple cancellation
    // checks, then see the published schema without a new request.
    pending_read = std::async(std::launch::async, [&] {
        return MetadataClient(server.endpoint()).describe_table(blocked);
    });
    const auto until = std::chrono::steady_clock::now() + 1s;
    while (server.connection_stats().active != 2 && std::chrono::steady_clock::now() < until)
        std::this_thread::sleep_for(1ms);
    check(server.connection_stats().active == 2 && pending_read.wait_for(50ms) == std::future_status::timeout,
        "description bypassed the active table writer");
    release.release(); publisher.get();
    check(pending_read.wait_for(2s) == std::future_status::ready && pending_read.get().schema.size() == 2,
        "waiting description failed to observe the published schema");
    check(client.describe_table(blocked).schema.size()==2,"cancelled lock waiter disturbed publication");
    check(scalar(root,"SELECT count(*) FROM ice_reads")==0,"cancelled lock waiter created a durable pin");
    // A rejected admission has not created a durable pin. Same-identity
    // cancellation still installs its existing tombstone and fences a late Begin.
    for(int kind=5;kind<7;++kind) {
        const auto id="cancel-lock-read-"+std::to_string(kind);
        client.cancel_read_acquisition(blocked,id);
        rejects(MetadataErrorCode::Validation,[&] {
            (void)client.begin_read_transaction(blocked,id,base.revision,base.table_id,{},true);
        });
    }
    const auto normal=client.begin_read_transaction(blocked,"normal-after-lock-cancel",base.revision,base.table_id,{},true);
    check(normal.table_id==base.table_id && normal.revision==base.revision &&
        normal.metadata==base.metadata && normal.schema==logical_x,
        "normal BeginRead changed its fixed-version contract");
    client.commit_read_transaction(blocked,"normal-after-lock-cancel");
    check(scalar(root,"SELECT count(*) FROM ice_reads")==0,"normal read completion retained a pin");
    server.stop(); server.join();
    std::cout << "PASS metadata observations: observations/BeginRead cancellation and deadline free lock waiters before writer release\n";
}

// The IO factory marks a cancellation that arrives after catalog lookup.
// The callback must run before TableMetadataUtil can start physical IO.
void metadata_observation_before_io_contract(const fs::path &root) {
    struct CountIO final : iceberg::FileIO {
        int reads = 0;
        iceberg::Result<std::string> ReadFile(const std::string &, std::optional<size_t>) override {
            ++reads; return iceberg::IOError("unexpected observation IO");
        }
        iceberg::Status WriteFile(const std::string &, std::string_view) override {
            return iceberg::NotAllowed("read fixture");
        }
        iceberg::Status DeleteFile(const std::string &) override { return iceberg::NotAllowed("read fixture"); }
    };
    struct ObservationCancelled {};
    fs::create_directories(root);
    metadata::ServiceFixture service(root);
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
    service.install_rpc(server); server.start();
    MetadataClient client(server.endpoint());
    const MetadataTable table{"local","default","before_io"};
    const auto created=client.create(table,"before-io-create",{{1,"x",{LogicalTypeId::BigInt},true}});
    client.create_catalog("other", "reader-catalog");
    client.create_namespace("other", "default", "reader-namespace");
    const MetadataTable peer{"other", table.ns, table.name};
    const auto other = client.create(peer, "reader-peer", created.schema);
    metadata::CatalogManager manager(root/"catalog.db");
    auto io=std::make_shared<CountIO>();
    bool pending=false;
    std::weak_ptr<metadata::SqliteStore> observed;
    metadata::InternalIcebergProvider provider(manager,root,[&](auto store) {
        observed = store;
        pending = true;
        return io;
    });
    const auto cancelled=[&] {if(pending) throw ObservationCancelled{};};
    std::weak_ptr<metadata::SqliteStore> first;
    for (int kind=0;kind<3;++kind) {
        pending=false;bool rejected=false;
        try {
            if(kind==2) (void)provider.table_layout(table,created.metadata,cancelled);
            else (void)provider.table(table,kind==1?created.metadata:"",cancelled);
        } catch(const ObservationCancelled &) {rejected=true;}
        check(rejected && io->reads==0,"cancelled description entered metadata file IO");
        if (kind == 0) first = observed;
        check(!first.expired() && first.lock() == observed.lock(), "idle description reader was not reused");
    }
    check(client.describe_table(table).table_id==created.table_id,"before-IO cancellation affected ordinary reads");
    auto busy = first.lock();
    check(!busy->InsertNamespaceProperty("forbidden", "key", "value"), "description reader allowed writes");
    const auto captured = provider.prepare_description(table, "", true);
    check(captured.description.table.table_id == created.table_id && observed.lock() != busy,
          "description reused an occupied reader");
    const auto idle = observed;
    client.drop_table(table, "reader-drop", created.table_id, created.metadata, "retain");
    const auto replacement = client.create(table, "reader-replace", created.schema);
    const auto current = provider.prepare_description(table, "", true);
    check(!idle.expired() && idle.lock() == observed.lock() && replacement.table_id != created.table_id &&
          current.description.table.table_id == replacement.table_id &&
          current.description.table.metadata == replacement.metadata &&
          current.description.table.revision == replacement.revision, "reused reader returned a stale head");
    rejects(MetadataErrorCode::NotFound, [&] { provider.prepare_description(table, created.metadata, true); });
    const auto switched = provider.prepare_description(peer, "", true);
    check(idle.expired() && switched.description.table.table_id == other.table_id &&
          switched.description.table.metadata == other.metadata, "description reader crossed catalog identities");

    // The writable BeginRead connection has a separate lifetime from the
    // observation reader. Keep two pins alive while alternating catalogs.
    const auto read = client.begin_read_transaction(table, "pin-local", 0, replacement.table_id);
    const auto replay = client.begin_read_transaction(table, "pin-local", replacement.revision,
                                                      replacement.table_id, {}, true);
    check(read.selected_file_rows == 0 && !replay.selected_file_rows,
          "empty file plan and snapshot-only acquisition must remain distinct");
    check(read.metadata == replacement.metadata && replay.metadata == read.metadata &&
          scalar(root, "SELECT count(*) FROM ice_reads") == 1, "read replay changed its pin");
    const auto parallel = client.begin_read_transaction(peer, "pin-other", 0, other.table_id);
    check(parallel.metadata == other.metadata && scalar(root, "SELECT count(*) FROM ice_reads") == 2,
          "read acquisition crossed catalog identities");
    rejects(MetadataErrorCode::Conflict, [&] {
        client.begin_read_transaction(peer, "pin-retry", 0, replacement.table_id);
    });
    check(scalar(root, "SELECT count(*) FROM ice_reads") == 2, "failed acquisition left a pin");
    const auto retry = client.begin_read_transaction(table, "pin-retry", 0, replacement.table_id);
    check(retry.metadata == replacement.metadata && scalar(root, "SELECT count(*) FROM ice_reads") == 3,
          "failed acquisition affected a later read");
    client.commit_read_transaction(table, "pin-local");
    client.commit_read_transaction(table, "pin-local");
    // Both catalogs use the same namespace and table name. A cached store
    // for the wrong catalog would silently replay the other table's commit.
    rejects(MetadataErrorCode::NotFound, [&] { client.commit_read_transaction(peer, "pin-local"); });
    client.abort_read_transaction(peer, "pin-other");
    rejects(MetadataErrorCode::Validation, [&] { client.commit_read_transaction(peer, "pin-other"); });
    check(scalar(root, "SELECT count(*) FROM ice_reads") == 1, "failed completion released another pin");
    client.cancel_read_acquisition(table, "pin-late");
    client.cancel_read_acquisition(table, "pin-late");
    rejects(MetadataErrorCode::Validation, [&] {
        client.begin_read_transaction(table, "pin-late", 0, replacement.table_id);
    });
    client.commit_read_transaction(table, "pin-retry");
    check(scalar(root, "SELECT count(*) FROM ice_reads") == 0, "read acquisition retained finished pins");
    server.stop();server.join();
}

void metadata_observation_write_lock_contract(const fs::path &root) {
    fs::create_directories(root);
    metadata::ServiceFixture service(root);
    NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
    service.install_rpc(server); server.start();
    MetadataClient client(server.endpoint());
    const LogicalSchema schema{{1,"x",{LogicalTypeId::BigInt},true}};
    const MetadataTable first{"local","default","writer_target"};
    const MetadataTable second{"local","default","reader_target"};
    client.create(first,"observation-create-first",schema);
    const auto original = client.create(second,"observation-create-second",schema);
    const MetadataAddColumn add{second,"observation-add",original.table_id,original.metadata,
        original.schema_id,"note",{LogicalTypeId::Varchar}};
    const auto current = client.add_nullable_column(add);
    const auto database = root / "catalog.db";
    const auto observations = [&] {
        // Cold connections exercise both provider initialization and public RPCs.
        MetadataClient reader(server.endpoint());
        const auto table = reader.describe_table(second);
        check(table.metadata==current.metadata && table.schema==current.schema,
              "ordinary description did not read the committed definition");
        check(reader.describe_table_version(second,original.metadata).table.schema==original.schema,
              "historical description changed its immutable version");
        check(reader.describe_layout(second,current.metadata).table.metadata==current.metadata,
              "layout description changed its immutable version");
        check(reader.table_exists(second) && !reader.table_exists({"local","default","missing"}),
              "existence query failed while another connection owned writes");
        const auto tables=reader.list_tables("local","default");
        std::vector<std::string> names;
        for(const auto &table:tables) {
            check(table.catalog=="local" && table.ns=="default","table list changed its namespace identity");
            names.push_back(table.name);
        }
        std::sort(names.begin(),names.end());
        check(names==std::vector<std::string>{"reader_target","writer_target"},
              "table list changed names or multiplicities while another connection owned writes");
        const auto namespaces=reader.list_namespaces("local");
        check(namespaces.size()==1 && namespaces.front().name=="default" && namespaces.front().catalog=="local" &&
              reader.describe_namespace("local","default").name=="default" &&
              !reader.describe_catalog("local").id.empty(),
              "directory observation required a write transaction");
    };
    observations();
    lemo::test::SqliteWriteTransaction held(database);
    auto pending = std::async(std::launch::async,observations);
    const bool ready = pending.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
    // Release before get/assert so a failing implementation can still drain.
    held.release(); pending.get();
    check(ready,"metadata observations waited for SQLite's writer to be released");
    observations();
    server.stop(); server.join();
}

// The test executable is also a single-process bridge: no shell or descendants.
int external_description_bridge(const fs::path &table,const fs::path &output) {
    {std::ofstream pid(table/"bridge.pid");pid<<getpid();}
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(30);
    while(!fs::exists(table/"bridge.release")) {
        if(std::chrono::steady_clock::now()>=deadline)return 9;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    if(fs::exists(table/"bridge.fail"))return 7;
    std::string identity;std::ifstream(table/"bridge.identity")>>identity;
    std::ofstream out(output);
    out<<"LEMO_HUDI_METADATA 1 "<<std::quoted(identity)<<' '<<std::quoted("version-"+identity)<<'\n';
    metadata_schema(out,{{1,"x",{LogicalTypeId::BigInt},true}});
    return out?0:8;
}
void external_description_contract(const fs::path &root,const std::string &bridge) {
    for(unsigned mode=0;mode<3;++mode) {
        const auto directory=root/std::to_string(mode);
        const auto old_root=directory/"old",new_root=directory/"new";
        const auto old_table=old_root/"db"/"orders",new_table=new_root/"db"/"orders";
        fs::create_directories(old_table/".hoodie");fs::create_directories(new_table/".hoodie");
        std::ofstream(old_table/"bridge.identity")<<"old-source";
        std::ofstream(new_table/"bridge.identity")<<"new-source";
        std::ofstream(new_table/"bridge.release").close();
        if(mode==2)std::ofstream(old_table/"bridge.fail").close();
        metadata::ServiceFixture service(directory/"service",{},{},bridge);
        NetworkServer server({"127.0.0.1",0},"127.0.0.1",directory/"service");
        service.install_rpc(server);server.start();MetadataClient client(server.endpoint());
        client.attach_catalog("outside","hudi-cow-local",old_root.string(),"attach-old");
        const auto old_id=client.describe_catalog("outside").id;
        auto stub=wire::Metadata::NewStub(transport_detail::channel_for(server.endpoint()));
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(15));
        const auto request=protobuf::to_wire(MetadataTable{"outside","db","orders"});
        wire::MetadataTableDescription response;
        auto pending=std::async(std::launch::async,[&] {return stub->DescribeTable(&context,request,&response);});
        struct Release {fs::path table;~Release(){std::ofstream(table/"bridge.release").close();}} release{old_table};
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!fs::exists(old_table/"bridge.pid")) {
            check(std::chrono::steady_clock::now()<deadline,"external description did not start its bridge");
            std::this_thread::yield();
        }
        pid_t pid=-1;
        while(pid<=0) {
            std::ifstream(old_table/"bridge.pid")>>pid;
            check(std::chrono::steady_clock::now()<deadline,"bridge PID not published");
        }
        auto management=std::async(std::launch::async,[&] {
            client.detach_catalog("outside","detach-old");
            client.attach_catalog("outside","hudi-cow-local",new_root.string(),"attach-new");
            return client.describe_catalog("outside").id;
        });
        const bool unlocked=management.wait_for(std::chrono::seconds(2))==std::future_status::ready;
        if(!unlocked)std::ofstream(old_table/"bridge.release").close();
        const auto new_id=management.get();
        check(unlocked && old_id!=new_id,"slow external description retained catalog lock or reused mount identity");
        const auto current=client.describe_table_v2({"outside","db","orders"});
        check(current.table.table_id==new_id+":new-source" && current.source_identity=="new-source",
              "replacement description reused old source/mount identity");
        if(mode==1) {
            check(kill(pid,0)==0,"bridge exited before the cancellation trigger");
            context.TryCancel();
        }
        else std::ofstream(old_table/"bridge.release").close();
        const auto status=pending.get();
        if(mode==0) {
            const auto old=protobuf::from_wire(response);
            check(status.ok() && old.table.table_id==old_id+":old-source" && old.source_identity=="old-source",
                  "in-flight description followed a detached/replaced catalog name");
        } else if(mode==1) {
            check(status.error_code()==grpc::StatusCode::CANCELLED,"external description cancellation lost its status");
        } else {
            check(status.error_code()==grpc::StatusCode::DATA_LOSS &&
                status.error_message()=="native Hudi metadata bridge failed",
                "external bridge failure lost its specific IO cause");
        }
        if(mode==1) {
            const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            while(kill(pid,0)==0) {
                check(std::chrono::steady_clock::now()<until,"request cancellation did not terminate and reap its bridge");
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            check(errno==ESRCH,"cancelled bridge exit could not be confirmed");
        }
        server.stop();server.join(); // All handlers/child guards have exited before checking reap.
        errno=0;
        check(waitpid(pid,nullptr,WNOHANG)==-1 && errno==ECHILD,"external description retained an unreaped child");
        for(const auto &entry:fs::directory_iterator(directory/"service"))
            check(entry.path().filename().string().rfind("external-description-",0)!=0,
                  "external bridge response directory survived its owner");
    }
}
struct DescriptionBarrier {
    std::mutex mutex;
    std::condition_variable changed;
    std::string metadata;
    unsigned entered = 0, released = 0;
    bool fail = false;
    void observe(const std::string &path) {
        std::unique_lock guard(mutex);
        if (path != metadata) return;
        const auto ticket = ++entered;
        changed.notify_all();
        if (!changed.wait_for(guard, std::chrono::seconds(10), [&] { return released >= ticket; }))
            throw std::runtime_error("description fixture release expired");
        if (fail) throw std::runtime_error("description fixture read failed");
    }
    void wait(unsigned count) {
        std::unique_lock guard(mutex);
        check(changed.wait_for(guard, std::chrono::seconds(3), [&] { return entered == count; }),
              "description did not enter protected lock-free read");
    }
    void release(unsigned count) {
        std::lock_guard guard(mutex);
        released = count; changed.notify_all();
    }
    struct Drain {
        DescriptionBarrier &barrier;
        ~Drain() { barrier.release(~0u); }
    };
};

void await_description_purge(MetadataClient &client, const std::string &operation) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (client.drop_table_status(operation).state != "done") {
        check(std::chrono::steady_clock::now() < deadline, "description hold did not release purge");
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
}

void await_description_maintenance(MetadataClient &client) {
    const MetadataTable peer{"local", "default", "description_maintenance_peer"};
    const auto created = client.create(peer, "description-peer-create", {{1, "x", {LogicalTypeId::BigInt}, true}});
    client.drop_table(peer, "description-peer-drop", created.table_id, created.metadata, "purge");
    // pending_drops is visited in insertion order by the single maintenance
    // thread. This later purge proves it has visited the earlier protected
    // purge, or completed the previous expiration pass, without a timed guess.
    await_description_purge(client, "description-peer-drop");
}

// Hold two real RPC descriptions after capture. Publication and same-name
// replacement must progress, while each reader still owns the original JSON.
void metadata_description_lifetime_contract(const fs::path &root) {
    for (int kind = 0; kind < 3; ++kind) {
        const auto directory = root / std::to_string(kind);
        DescriptionBarrier barrier;
        metadata::ServiceFixture service(directory, {}, [&](const auto &path) { barrier.observe(path); });
        NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", directory);
        service.install_rpc(server); server.start();
        MetadataClient client(server.endpoint());
        const MetadataTable table{"local", "default", "description"};
        const LogicalSchema schema{{1, "x", {LogicalTypeId::BigInt}, true}};
        const auto original = client.create(table, "description-create", schema);
        barrier.metadata = original.metadata;
        std::vector<std::future<MetadataTableDescription>> reads;
        std::future<MetadataRead> publisher;
        DescriptionBarrier::Drain drain{barrier}; // Release before futures drain on failure.
        for (int i = 0; i < 2; ++i) reads.push_back(std::async(std::launch::async, [&] {
            MetadataClient reader(server.endpoint());
            if (kind == 0) return reader.describe_table_v2(table);
            if (kind == 1) return reader.describe_table_version(table, original.metadata);
            return reader.describe_layout(table, original.metadata);
        }));
        barrier.wait(2);
        publisher = std::async(std::launch::async, [&] {
            return client.add_nullable_column({table, "description-add", original.table_id,
                original.metadata, original.schema_id, "note", {LogicalTypeId::Varchar}});
        });
        check(publisher.wait_for(std::chrono::seconds(2)) == std::future_status::ready,
              "slow description retained the table publication lock");
        const auto updated = publisher.get();
        check(updated.schema.size() == 2, "concurrent Schema publication did not complete");
        check(scalar(directory, "SELECT count(*) FROM ice_reads") == 0 &&
              scalar(directory, "SELECT count(*) FROM ice_read_transactions") == 0,
              "ordinary description allocated a persistent read transaction");
        client.drop_table(table, "description-drop", updated.table_id, updated.metadata, "purge");
        const auto replacement = client.create(table, "description-replace", schema);
        check(replacement.table_id != original.table_id, "same-name replacement reused the old identity");
        barrier.release(1);
        const auto one_done = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (reads[0].wait_for(std::chrono::milliseconds(0)) != std::future_status::ready &&
               reads[1].wait_for(std::chrono::milliseconds(0)) != std::future_status::ready) {
            check(std::chrono::steady_clock::now() < one_done, "first description did not complete");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        await_description_maintenance(client);
        const auto pending_drop = client.drop_table_status("description-drop");
        check(pending_drop.state == "waiting_readers" && pending_drop.error.empty() &&
              fs::exists(original.metadata), "purge ignored a remaining description of the old identity");
        check(client.describe_table(table).table_id == replacement.table_id,
              "old description hold blocked the replacement table");
        barrier.release(2);
        for (auto &read : reads) {
            const auto result = read.get().table;
            check(result.table_id == original.table_id && result.metadata == original.metadata &&
                  result.revision == original.revision && result.schema_id == original.schema_id &&
                  result.schema == (kind == 2 ? LogicalSchema{} : logical_x),
                  "description mixed captured version with current table identity or Schema");
        }
        await_description_purge(client, "description-drop");
        check(!fs::exists(original.metadata) && fs::exists(replacement.metadata),
              "description purge retained old JSON or deleted its replacement");
        server.stop(); server.join();
    }
}

void metadata_description_error_contract(const fs::path &root) {
    for (bool failed_read : {false, true}) {
        const auto directory = root / (failed_read ? "exception" : "cancel");
        DescriptionBarrier barrier;
        barrier.fail = failed_read;
        metadata::ServiceFixture service(directory, {}, [&](const auto &path) { barrier.observe(path); });
        NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", directory);
        service.install_rpc(server); server.start();
        MetadataClient client(server.endpoint());
        const MetadataTable table{"local", "default", "description_error"};
        const auto original = client.create(table, "description-error-create", {{1, "x", {LogicalTypeId::BigInt}, true}});
        barrier.metadata = original.metadata;
        auto stub = wire::Metadata::NewStub(grpc::CreateChannel(server.endpoint().str(), grpc::InsecureChannelCredentials()));
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
        auto request = protobuf::to_wire(table);
        wire::MetadataTableDescription response;
        std::future<grpc::Status> read;
        DescriptionBarrier::Drain drain{barrier};
        read = std::async(std::launch::async, [&] { return stub->DescribeTable(&context, request, &response); });
        barrier.wait(1);
        if (!failed_read) {
            context.TryCancel();
            check(read.wait_for(std::chrono::seconds(2)) == std::future_status::ready,
                  "cancelled client did not exit while physical reader remained active");
        }
        client.drop_table(table, "description-error-drop", original.table_id, original.metadata, "purge");
        await_description_maintenance(client);
        const auto pending_drop = client.drop_table_status("description-error-drop");
        check(pending_drop.state == "waiting_readers" && pending_drop.error.empty() && fs::exists(original.metadata),
              "client cancellation or failed read released protection before server exit");
        barrier.release(1);
        const auto status=read.get();
        if(failed_read)check(!status.ok() && status.error_message()=="description fixture read failed",
                            "failed description lost its injected read cause");
        else check(status.error_code()==grpc::StatusCode::CANCELLED,
                   "cancelled description lost its cancellation status");
        await_description_purge(client, "description-error-drop");
        check(!fs::exists(original.metadata) && scalar(directory, "SELECT count(*) FROM ice_reads") == 0,
              "description error retained its file or a durable pin");
        server.stop(); server.join();
    }
}

void metadata_description_expiration_contract(const fs::path &root) {
    DescriptionBarrier barrier;
    metadata::ServiceFixture service(root, {}, [&](const auto &path) { barrier.observe(path); });
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    service.install_rpc(server); server.start();
    MetadataClient client(server.endpoint());
    const MetadataTable table{"local", "default", "description_expire"};
    const auto original = client.create(table, "description-expire-create", {{1, "x", {LogicalTypeId::BigInt}, true}});
    barrier.metadata = original.metadata;
    std::future<MetadataTableDescription> read;
    DescriptionBarrier::Drain drain{barrier};
    read = std::async(std::launch::async, [&] { return MetadataClient(server.endpoint()).describe_table_version(table, original.metadata); });
    barrier.wait(1);
    auto head = original;
    for (int i = 0; i < 3; ++i) head = client.add_nullable_column({table, "description-expire-add-" + std::to_string(i),
        head.table_id, head.metadata, head.schema_id, "added_" + std::to_string(i), {LogicalTypeId::Varchar}});
    client.expire_snapshots(table, "description-expire", head.metadata, 2000000000000, 1, 2);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (client.maintenance_status(table, "description-expire").state != "published") {
        check(std::chrono::steady_clock::now() < deadline, "expiration did not publish while description was active");
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    await_description_maintenance(client);
    check(client.maintenance_status(table, "description-expire").error.empty(),
          "expiration retained description JSON because collection failed");
    // Publication fences new acquisition even while an existing reader retains the JSON.
    bool rejected = false;
    try { client.describe_table_version(table, original.metadata); }
    catch (const MetadataError &error) { rejected = error.code == MetadataErrorCode::NotFound; }
    check(rejected && fs::exists(original.metadata), "retired description version was reacquired or deleted while in use");
    barrier.release(1);
    const auto captured=read.get().table;
    check(captured.table_id==original.table_id && captured.metadata==original.metadata &&
          captured.revision==original.revision && captured.schema_id==original.schema_id &&
          captured.schema==original.schema,
          "active historical description did not finish its complete original version");
    while (client.maintenance_status(table, "description-expire").state != "done") {
        check(std::chrono::steady_clock::now() < deadline, "expiration did not resume after description exit");
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    check(!fs::exists(original.metadata), "expiration retained a released description JSON");
    server.stop(); server.join();
}
void result_journal_paging_contract(const fs::path &root) {
    fs::create_directories(root);
    metadata::ServiceFixture service(root);
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    service.install_rpc(server);
    server.start();
    auto stub = wire::Metadata::NewStub(grpc::CreateChannel(server.endpoint().str(), grpc::InsecureChannelCredentials()));
    wire::ResultJournalClaim claim;
    auto &owner = *claim.mutable_owner();
    owner.set_role("master");
    owner.set_address("fixture:1234");
    owner.set_generation(std::string(32, 'a'));
    owner.set_root_sha256(std::string(64, 'b'));
    wire::ResultJournalDirectory page;
    auto fetch = [&](const auto &request, auto method) {
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        page.Clear();
        return (stub.get()->*method)(&context, request, &page);
    };
    const auto begin = &wire::Metadata::Stub::ClaimResultJournal;
    const auto more = &wire::Metadata::Stub::ListResultJournal;
    constexpr auto limit = wire::ResultJournalDirectory::MAX_NAMES;
    check(!fetch(claim, begin).ok(), "accepted an unpaged recovery");
    claim.set_page_size(limit + 1);
    check(!fetch(claim, begin).ok(), "accepted an oversized result page");
    claim.set_page_size(limit);
    check(fetch(claim, begin).ok() && !page.has_more() && !page.names_size(), "empty result directory");
    const auto dir = fs::directory_iterator(root / "result-journals")->path();

    // Only the names are enumerated here. The disk replacement case restores
    // actual records through the application, including a forced continuation.
    constexpr size_t transport_limit = 8 * 1024 * 1024 + 1024;
    const auto name = [](int i) { return "q-" + std::string(234, 'x') + std::to_string(100000 + i); };
    wire::ResultJournalDirectory whole;
    *whole.mutable_owner() = owner;
    int count = 0;
    auto add = [&] {
        auto key = name(count++);
        check(std::ofstream(dir / (key + ".pb")).good(), "create journal name fixture");
        whole.add_names(key);
    };
    while (count < limit) add();
    check(fetch(claim, begin).ok() && !page.has_more() && page.names_size() == limit,
          "exactly full final result page");
    // Each 242-byte name takes a one-byte tag and a two-byte length.
    const auto remaining = (transport_limit - whole.ByteSizeLong()) / 245;
    for (size_t i = 0; i < remaining; ++i) add();
    check(whole.ByteSizeLong() <= transport_limit, "journal boundary fixture");
    add();
    check(whole.ByteSizeLong() > transport_limit, "unpaged directory must exceed the RPC limit");
    check(fetch(claim, begin).ok(), "claim above the unpaged limit");
    wire::ResultJournalPageRequest next;
    *next.mutable_owner() = owner;
    next.set_page_size(limit);
    int seen = 0;
    for (;;) {
        check(page.owner().SerializeAsString() == owner.SerializeAsString() && page.names_size() > 0 &&
              page.names_size() <= limit && page.ByteSizeLong() < 4 * 1024 * 1024, "unbounded result page");
        for (const auto &key : page.names()) check(key == name(seen++), "missing or duplicate result");
        if (!page.has_more()) break;
        next.set_start_after(page.names(page.names_size() - 1));
        check(fetch(next, more).ok(), "fetch next result page");
    }
    check(seen == count, "incomplete result directory");
    const auto last = page.SerializeAsString();
    check(fetch(next, more).ok() && page.SerializeAsString() == last, "result page retry changed");
    auto invalid = next;
    invalid.set_start_after("q-missing");
    check(!fetch(invalid, more).ok(), "accepted a missing cursor");
    claim.set_previous(owner.generation());
    owner.set_generation(std::string(32, 'c'));
    check(fetch(claim, begin).ok(), "replacement generation claim");
    check(!fetch(next, more).ok(), "stale result page crossed generations");
    server.stop();
    server.join();
}

void catalog_reload_rpc_contract(const fs::path &root) {
    fs::create_directories(root);
    metadata::ServiceFixture service(root);
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    service.install_rpc(server);
    server.start();
    MetadataClient client(server.endpoint());
    const auto original = client.describe_catalog("local");
    const auto database = root / "catalog.db";
    install_catalog_reload_fault(database, 2);
    rejects(MetadataErrorCode::Unknown, [&] { client.create_catalog("recovered", "create-recovered"); });
    rejects(MetadataErrorCode::IO, [&] { client.list_catalogs(); });
    rejects(MetadataErrorCode::IO, [&] { client.describe_catalog("local"); });
    rejects(MetadataErrorCode::IO, [&] { client.create_catalog("blocked", "blocked-create"); });
    rejects(MetadataErrorCode::Conflict, [&] { client.create_catalog("other", "create-recovered"); });
    remove_catalog_reload_fault(database);
    client.create_catalog("recovered", "create-recovered");
    check(client.list_catalogs().size() == 2 && client.describe_catalog("local").id == original.id,
          "RPC replay failed to restore catalog cache");
}
void sql(const fs::path &root, const std::string &statement) {
    sqlite3 *db = nullptr;
    check(sqlite3_open((root / "catalog.db").c_str(), &db) == SQLITE_OK, "open test database");
    int code = sqlite3_exec(db, statement.c_str(), nullptr, nullptr, nullptr);
    sqlite3_close(db);
    check(code == SQLITE_OK, "test SQL failed");
}
int64_t scalar(const fs::path &root, const std::string &statement) {
    sqlite3 *db = nullptr; sqlite3_stmt *s = nullptr;
    check(sqlite3_open((root / "catalog.db").c_str(), &db) == SQLITE_OK, "open database");
    check(sqlite3_prepare_v2(db, statement.c_str(), -1, &s, nullptr) == SQLITE_OK, "prepare scalar");
    check(sqlite3_step(s) == SQLITE_ROW, "read scalar");
    auto value = sqlite3_column_int64(s, 0);
    sqlite3_finalize(s); sqlite3_close(db); return value;
}
template <class T> T unwrap(iceberg::Result<T> value) {
    if (!value) throw std::runtime_error(value.error().message);
    return std::move(*value);
}
// Install metadata-only layout evolution on a separate fixture. No data file is
// written and no partitioned execution support is introduced.
void partition_fixture(const fs::path &root, const MetadataTableInfo &info, const std::string &catalog_id) {
    auto io = iceberg::arrow::ArrowFileSystemFileIO::MakeLocalFileIO();
    auto md = unwrap(iceberg::TableMetadataUtil::Read(*io, info.metadata));
    auto schema = unwrap(md->Schema());
    auto spec = unwrap(iceberg::PartitionSpec::Make(*schema, 7,
        {iceberg::PartitionField(1, 1000, "x_bucket", iceberg::Transform::Bucket(32))}, false));
    md->partition_specs.push_back(std::move(spec)); md->default_spec_id = 7; md->last_partition_id = 1000;
    const auto location = (fs::path(info.metadata).parent_path() / "layout-fixture.metadata.json").string();
    auto status = iceberg::TableMetadataUtil::Write(*io, location, *md);
    if (!status) throw std::runtime_error(status.error().message);
    // Test-only fixture publication, bypassing business transaction execution.
    sqlite3 *db = nullptr; sqlite3_stmt *statement = nullptr;
    check(sqlite3_open((root / "catalog.db").c_str(), &db) == SQLITE_OK, "fixture database");
    check(sqlite3_prepare_v2(db, "UPDATE ice_tables SET metadata=? WHERE catalog=? AND table_id=?", -1, &statement, nullptr) == SQLITE_OK, "fixture prepare");
    sqlite3_bind_text(statement, 1, location.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(statement, 2, catalog_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(statement, 3, info.table_id.c_str(), -1, SQLITE_TRANSIENT);
    check(sqlite3_step(statement) == SQLITE_DONE && sqlite3_changes(db) == 1, "fixture publication");
    sqlite3_finalize(statement); sqlite3_close(db);
}
void check_contract(MetadataClient &client, const MetadataTable &t) {
    const auto value = client.describe_table_v2(t);
    auto io = iceberg::arrow::ArrowFileSystemFileIO::MakeLocalFileIO();
    const auto native = unwrap(iceberg::TableMetadataUtil::Read(*io, value.table.metadata));
    check(value.table.schema == logical_x && value.source_identity == native->table_uuid &&
          value.definition_version == value.table.metadata, "v2 definition identity");
    check(value.layout.default_spec_id == 0 && value.layout.specs.size() == 1 &&
          value.layout.specs[0].fields.empty(), "v2 unpartitioned layout");
    check(std::find(value.capabilities.begin(), value.capabilities.end(), "table.describe") != value.capabilities.end(), "description capability");
    check(std::find(value.capabilities.begin(), value.capabilities.end(), "table.scan") == value.capabilities.end(), "description advertised scanning");
    check(client.describe_catalog_v2(t.catalog).kind == "internal", "local catalog relabeled as external");
}

}
// CatalogTests drop modes plus lemo's durable distributed-reader boundary.
void drop_contract(const fs::path &root) {
    fs::create_directories(root);MetadataTable t{"local","default","replaceable"};
    LogicalSchema schema{{1,"x",{LogicalTypeId::BigInt},true}};MetadataRead original,replacement;
    std::string first_location,first_uuid;
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
        service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        original=c.create(t,"drop-create-a",schema);auto info=c.describe_table_v2(t);
        first_location=info.table.location;first_uuid=info.source_identity;
        c.begin_read_transaction(t,"drop-reader-a",0,original.table_id);
        MetadataWrite pending{t,"drop-pending","drop-query",original.table_id,original.metadata,false,original.schema_id,original.schema};
        c.begin(pending);
        rejects(MetadataErrorCode::Conflict,[&]{c.drop_table(t,"drop-a",original.table_id,original.metadata,"purge");});
        c.abort(pending);
        sql(root,"DELETE FROM ice_read_identity WHERE transaction_id='drop-reader-a'");
        const auto catalog_id=c.describe_catalog("local").id;
        check(c.describe_table(t).metadata==original.metadata &&
              scalar(root,"SELECT count(*) FROM ice_read_identity WHERE transaction_id='drop-reader-a'")==0,
              "ordinary description migrated a legacy read identity");
        sql(root,"INSERT INTO ice_commits SELECT catalog,'legacy-ambiguous','fixture','different-table-id',ns,name,metadata "
            "FROM ice_commits WHERE operation='drop-create-a'");
        rejects(MetadataErrorCode::Validation,[&]{c.begin_read_transaction(t,"drop-reader-a",0,original.table_id);});
        check(scalar(root,"SELECT count(*) FROM ice_read_identity WHERE transaction_id='drop-reader-a'")==0,
              "ambiguous legacy proof created a read identity");
        sql(root,"DELETE FROM ice_commits WHERE operation='legacy-ambiguous'");
        check(c.begin_read_transaction(t,"drop-reader-a",0,original.table_id).metadata==original.metadata,"legacy read identity was not uniquely backfilled");
        sql(root,"INSERT INTO ice_reads VALUES('"+catalog_id+"','legacy-unproven-pin','default','replaceable','unproven.metadata.json',0);"
            "INSERT INTO ice_read_transactions VALUES('"+catalog_id+"','legacy-unproven','default','replaceable','legacy-unproven-pin','active')");
        rejects(MetadataErrorCode::Validation,[&]{c.begin_read_transaction(t,"legacy-unproven",0,original.table_id);});
        check(scalar(root,"SELECT count(*) FROM ice_read_identity WHERE transaction_id='legacy-unproven'")==0 &&
              scalar(root,"SELECT count(*) FROM ice_reads WHERE read_id='legacy-unproven-pin'")==1,
              "unproven identity was invented or its protection was removed");
        sql(root,"DELETE FROM ice_read_transactions WHERE transaction_id='legacy-unproven';"
            "DELETE FROM ice_reads WHERE read_id='legacy-unproven-pin'");
        sql(root,"INSERT INTO ice_reads VALUES('"+catalog_id+"','unknown-old-pin','default','replaceable','unregistered.metadata.json',0)");
        rejects(MetadataErrorCode::Conflict,[&]{c.drop_table(t,"drop-a",original.table_id,original.metadata,"purge");});
        sql(root,"DELETE FROM ice_reads WHERE read_id='unknown-old-pin'");
        sql(root,"UPDATE ice_read_identity SET table_id='invalid-proof' WHERE transaction_id='drop-reader-a'");
        rejects(MetadataErrorCode::Conflict,[&]{c.drop_table(t,"drop-a",original.table_id,original.metadata,"purge");});
        sql(root,"DELETE FROM ice_read_identity WHERE transaction_id='drop-reader-a'");
        check(c.begin_read_transaction(t,"drop-reader-a",0,original.table_id).metadata==original.metadata,"repaired identity did not retain original read");
        auto result=c.drop_table(t,"drop-a",original.table_id,original.metadata,"purge");
        check(result.state=="waiting_readers" && !c.table_exists(t),"drop did not detach atomically");
        check(fs::exists(original.metadata),"active reader lost metadata");
        replacement=c.create(t,"drop-create-b",schema);info=c.describe_table_v2(t);
        check(replacement.table_id!=original.table_id && info.source_identity!=first_uuid && info.table.location!=first_location,"same-name recreation reused identity or directory");
        c.begin_read_transaction(t,"drop-reader-b",0,replacement.table_id);
        check(c.begin_read_transaction(t,"drop-reader-a",0,original.table_id).metadata==original.metadata,"old acquisition replay followed new head");
        rejects(MetadataErrorCode::Conflict,[&]{c.begin_read_transaction(t,"drop-late-a",0,original.table_id);});
        check(c.drop_table(t,"drop-a",original.table_id,original.metadata,"purge").table_id==original.table_id,"drop replay followed replacement");
        rejects(MetadataErrorCode::Conflict,[&]{c.drop_table(t,"drop-a",replacement.table_id,replacement.metadata,"purge");});
        rejects(MetadataErrorCode::Conflict,[&]{c.create_namespace("local","collision","drop-a");});
        check(c.create(t,"drop-create-a",schema).table_id==original.table_id,"old create replay resurrected table");
        check(c.describe_table(t).table_id==replacement.table_id,"old receipt changed replacement");
        server.stop();server.join();
    }
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
        service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        check(c.drop_table_status("drop-a").state=="waiting_readers" && fs::exists(original.metadata),"restart forgot old reader");
        c.commit_read_transaction(t,"drop-reader-a");c.commit_read_transaction(t,"drop-reader-a");
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        while(c.drop_table_status("drop-a").state!="done") {
            check(std::chrono::steady_clock::now()<deadline,"drop recovery did not converge");std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        check(!fs::exists(original.metadata) && fs::exists(replacement.metadata),"old purge damaged replacement or retained old metadata");
        check(c.begin_read_transaction(t,"drop-reader-b",0,replacement.table_id).metadata==replacement.metadata,"replacement reader was released by old finish");
        MetadataWrite late{t,"drop-late-write","late-query",original.table_id,original.metadata,false,original.schema_id,original.schema};
        rejects(MetadataErrorCode::Conflict,[&]{c.begin(late);});
        c.commit_read_transaction(t,"drop-reader-b");
        check(c.create(t,"drop-create-a",schema).table_id==original.table_id,"deleted JSON broke create receipt");
        auto result=c.drop_table(t,"retain-b",replacement.table_id,replacement.metadata,"retain");
        check(result.state=="retained" && fs::exists(replacement.metadata),"retain drop deleted files");
        c.cancel_read_acquisition(t,"drop-late-cancel");
        rejects(MetadataErrorCode::Validation,[&]{c.begin_read_transaction(t,"drop-late-cancel",0,replacement.table_id);});
        check(c.drop_table(t,"retain-b",replacement.table_id,replacement.metadata,"retain").state=="retained","retain replay changed mode");
        server.stop();server.join();
    }
}
void seal_budget_contract(const fs::path &root) {
    fs::create_directories(root);
    metadata::ServiceFixture service(root);
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    service.install_rpc(server);
    server.start();
    MetadataClient client(server.endpoint());
    const MetadataTable table{"local", "default", "seal_budget"};
    const auto created = client.create(table, "seal-budget-create", {{1, "x", {LogicalTypeId::BigInt}, true}});
    const MetadataWrite write{table, "seal-budget-write", "query", created.table_id,
                              created.metadata, false, created.schema_id, created.schema};
    client.begin(write);

    // Quoted paths expand on disk. Size the actual encoded list, independently
    // of the budget check and below the protobuf request limit.
    std::vector<MetadataFile> files{
        {"query", 0, 0, 0, "file-a", 1, 1, std::string(64, 'a')},
        {"query", 0, 1, 0, "file-b", 1, 1, std::string(64, 'b')},
    };
    std::ostringstream initial;
    metadata_files(initial, files);
    const auto remaining = 1024 * 1024 - initial.str().size();
    files[0].path.append(remaining / 2, '\\');
    files[1].path.append(remaining % 2, 'x');
    check(encode_metadata_seal_selection(files).size() == 1024 * 1024,
          "selection at the byte limit rejected");
    const auto raw_seal = [&](const MetadataWrite &request_write) {
        wire::MetadataSealRequest request;
        *request.mutable_write() = protobuf::to_wire(request_write);
        for (const auto &file : files) *request.add_files() = protobuf::to_wire(file);
        check(request.ByteSizeLong() < 8 * 1024 * 1024, "fixture exceeds the RPC limit");
        return invoke_rpc<wire::Empty, wire::Metadata::Stub>(
            server.endpoint(), 5000, request, &wire::Metadata::Stub::SealWrite);
    };
    auto unregistered = write;
    unregistered.operation = "seal-budget-unregistered";
    try {
        (void)raw_seal(unregistered);
        throw std::runtime_error("unregistered selection accepted");
    } catch (const RpcStatusError &error) {
        check(error.status.error_code() == grpc::StatusCode::NOT_FOUND,
              "selection at the limit failed before operation lookup");
    }

    files[1].path += 'x';
    try {
        (void)raw_seal(write);
        throw std::runtime_error("oversized Seal RPC accepted");
    } catch (const RpcStatusError &error) {
        check(error.status.error_code() == grpc::StatusCode::INVALID_ARGUMENT &&
              std::string(error.what()).find("limit 1 MiB") != std::string::npos,
              "oversized Seal RPC did not report the selection budget");
    }
    check(client.status(write) == "preparing" &&
          scalar(root, "SELECT count(*) FROM ice_objects WHERE operation='seal-budget-write'") == 0,
          "oversized Seal touched selected objects or advanced the operation");
    server.stop();
    server.join();
    // A stopped endpoint distinguishes local rejection from a transport error.
    rejects(MetadataErrorCode::Validation, [&] { client.seal(write, files); });
    rejects(MetadataErrorCode::Validation, [&] {
        client.seal(write, std::vector<MetadataFile>(10001));
    });
}
// Synthetic collector output. Use real managed heads, pins and file plans.
NdvEstimate ndv_candidate(const MetadataRead &read, uint64_t value) {
    return {{read.table_id, read.metadata, "whole-table", read.schema.at(0).id, {LogicalTypeId::BigInt},
             "approx_count_distinct", "v2.0.0"}, value};
}
void check_ndv(metadata::Service &service, const MetadataRead &read, std::optional<uint64_t> expected) {
    const auto result = service.lookup_ndv(read, read.schema.at(0).id, "v2.0.0");
    check(result.has_value() == expected.has_value(), "NDV visibility differs from the current full read");
    if (result) check(result->kind() == NdvKind::Approximate && !result->exact() &&
                      result->for_cost() == expected, "cached NDV changed value or became exact");
}
// Native AddOptionalColumn and non-retryable transaction semantics, over durable RPC receipts.
void schema_contract(const fs::path &root) {
    fs::create_directories(root);MetadataTable t{"local","default","evolving"};
    LogicalSchema initial{{1,"x",{LogicalTypeId::BigInt},true}};MetadataRead before,after;
    MetadataAddColumn add;MetadataWrite old;
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
        service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        before=c.create(t,"schema-create",initial);
        auto held=c.begin_read_transaction(t,"schema-reader",0,before.table_id);
        service.publish_ndv(held, ndv_candidate(held, 0), 0, 0);
        check_ndv(service, held, 0);
        const auto snapshot_only = c.begin_read_transaction(t, "schema-reader", 0, before.table_id, {}, true);
        check_ndv(service, snapshot_only, {});
        rejects(MetadataErrorCode::Conflict, [&] {
            service.publish_ndv(snapshot_only, ndv_candidate(held, 0), 0, 0);
        });
        old={t,"schema-old-writer","schema-query",before.table_id,before.metadata,false,before.schema_id,before.schema};
        c.begin(old);
        add={t,"schema-add",before.table_id,before.metadata,before.schema_id,"note",{LogicalTypeId::Varchar}};
        std::promise<void> start_descriptions;
        const auto ready = start_descriptions.get_future().share();
        auto describe = [&] {
            ready.wait();
            return MetadataClient(server.endpoint()).describe_table(t);
        };
        auto first_description = std::async(std::launch::async, describe);
        auto second_description = std::async(std::launch::async, describe);
        start_descriptions.set_value();
        after=c.add_nullable_column(add);
        for (auto *pending : {&first_description, &second_description}) {
            const auto description = pending->get();
            const auto &expected = description.metadata == before.metadata ? before : after;
            check(description.table_id == expected.table_id && description.metadata == expected.metadata &&
                  description.schema == expected.schema && description.schema_id == expected.schema_id &&
                  description.revision == expected.revision, "concurrent description mixed table definition versions");
        }
        check(after.table_id==before.table_id && after.metadata!=before.metadata && after.schema_id!=before.schema_id,"Schema update did not publish one new definition");
        check(after.snapshot==before.snapshot && after.schema.size()==2 && after.schema[0]==logical_x[0] && after.schema[1].id>1 && after.schema[1].nullable &&
              after.schema[1].name=="note" && after.schema[1].type==LogicalType{LogicalTypeId::Varchar},"native Schema definition or snapshot changed");
        check(c.schema_change_status(add)=="committed","Schema receipt missing");
        rejects(MetadataErrorCode::Validation,[&]{c.abort_schema_change(add);});
        check(c.begin_read_transaction(t,"schema-reader",0,before.table_id).schema==held.schema,"existing reader followed current Schema");
        auto fresh=c.begin_read_transaction(t,"schema-fresh",0,before.table_id);
        check(fresh.schema==after.schema,"fresh read used snapshot's old Schema");
        check_ndv(service, held, {});
        check_ndv(service, fresh, {});
        rejects(MetadataErrorCode::Conflict, [&] { service.publish_ndv(held, ndv_candidate(held, 0), 0, 0); });
        auto wrong_field = ndv_candidate(fresh, 0);
        wrong_field.identity.field_id = fresh.schema.at(1).id;
        rejects(MetadataErrorCode::Conflict, [&] { service.publish_ndv(fresh, wrong_field, 0, 0); });
        auto historical=c.begin_read_transaction(t,"schema-historical",before.revision,before.table_id);
        check(historical.schema==before.schema,"historical metadata lost original Schema");
        rejects(MetadataErrorCode::Conflict,[&]{c.begin(old);});
        check(c.status(old)=="preparing","Schema conflict changed an admitted write");
        auto first_begin = old;
        first_begin.operation = "schema-rejected-first-begin";
        rejects(MetadataErrorCode::Conflict,[&]{c.begin(first_begin);});
        rejects(MetadataErrorCode::NotFound,[&]{c.status(first_begin);});
        rejects(MetadataErrorCode::Conflict,[&]{c.drop_table(t,"schema-pending-drop",after.table_id,after.metadata,"retain");});
        c.abort(old);
        check(c.status(old)=="aborted","admitted write could not be aborted after Schema conflict");
        auto changed=add;changed.name="other";
        rejects(MetadataErrorCode::Conflict,[&]{c.add_nullable_column(changed);});
        auto stale=add;stale.operation="schema-stale";
        rejects(MetadataErrorCode::Conflict,[&]{c.add_nullable_column(stale);});
        auto duplicate=add;duplicate.operation="schema-duplicate";duplicate.metadata=after.metadata;duplicate.schema_id=after.schema_id;duplicate.name="NOTE";
        rejects(MetadataErrorCode::Validation,[&]{c.add_nullable_column(duplicate);});c.abort_schema_change(duplicate);
        auto second=duplicate;second.operation="schema-second";second.name="another";second.type={LogicalTypeId::BigInt};
        auto latest=c.add_nullable_column(second);
        check(latest.schema.size()==3 && latest.schema[0]==after.schema[0] && latest.schema[1]==after.schema[1] &&
              latest.schema.back().id>after.schema.back().id && latest.schema.back().name=="another" &&
              latest.schema.back().type==LogicalType{LogicalTypeId::BigInt} && latest.schema.back().nullable,
              "second Schema addition changed existing columns or its new definition");
        check(c.add_nullable_column(add).metadata==after.metadata && c.describe_table(t).metadata==latest.metadata,"receipt replay reapplied old Schema");
        c.commit_read_transaction(t,"schema-reader");c.commit_read_transaction(t,"schema-fresh");c.commit_read_transaction(t,"schema-historical");
        server.stop();server.join();
    }
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
        service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        check(c.schema_change_status(add)=="committed" && c.add_nullable_column(add).schema==after.schema,"restart lost Schema receipt");
        auto head=c.describe_table(t);
        const auto last = c.begin_read_transaction(t, "ndv-before-drop", 0, head.table_id);
        service.publish_ndv(last, ndv_candidate(last, 0), 0, 0);
        c.commit_read_transaction(t, "ndv-before-drop");
        auto dropped=c.drop_table(t,"schema-drop",head.table_id,head.metadata,"purge");
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        while(c.drop_table_status("schema-drop").state!="done") {
            check(std::chrono::steady_clock::now()<deadline,"Schema table purge did not converge");std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        check(!fs::exists(after.metadata) && c.add_nullable_column(add).metadata==after.metadata,"deleted metadata broke Schema receipt replay");
        const auto replacement=c.create(t,"schema-recreate",initial);
        const auto recreated = c.begin_read_transaction(t, "ndv-recreated", 0, replacement.table_id);
        check_ndv(service, recreated, {});
        rejects(MetadataErrorCode::Validation, [&] {
            service.publish_ndv(recreated, ndv_candidate(last, 0), 0, 0);
        });
        c.commit_read_transaction(t, "ndv-recreated");
        check(c.add_nullable_column(add).metadata==after.metadata && c.describe_table(t).table_id==replacement.table_id,"Schema receipt followed same-name replacement");
        server.stop();server.join();
    }
}
void sql_schema_contract(const fs::path &root) {
    fs::create_directories(root);MetadataTable table{"local","default","sql_ddl"};LogicalSchema schema{{1,"x",{LogicalTypeId::BigInt},true}};
    wire::SchemaControlRequest q;q.set_principal("admin");q.set_source("sql_ddl");q.set_origin("frontend-a");q.set_mapping("mapping-a");q.set_operation("ddl-before");q.set_column_name("added");q.mutable_column_type()->set_kind(wire::TYPEKIND_BIGINT);
    q.mutable_table()->set_catalog("local");q.mutable_table()->set_ns("default");q.mutable_table()->set_name("sql_ddl");MetadataRead base;
    const auto control=[&](MetadataClient &client,const std::string &action){q.set_action(action);wire::SchemaControlResponse reply;check(reply.ParseFromString(client.schema_control(q.SerializeAsString())),"DDL control codec");return reply;};
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        base=c.create(table,"ddl-create",schema);q.set_table_id(base.table_id);
        auto prepared=control(c,"prepare");check(prepared.items_size()==1 && prepared.items(0).base().metadata()==base.metadata,"DDL prepare did not freeze base");
        auto changed=q;changed.set_mapping("other-mapping");rejects(MetadataErrorCode::Conflict,[&]{c.schema_control(changed.SerializeAsString());});
        check(control(c,"recover").items(0).state()=="aborted" && c.describe_table(table).metadata==base.metadata,"unpublished SQL DDL was not aborted");
        control(c,"ack");check(control(c,"list").items_size()==0,"aborted SQL DDL remains pending");
        q.set_operation("ddl-after");control(c,"prepare");auto committed=control(c,"commit");
        check(committed.items(0).state()=="committed" && committed.items(0).result().schema_size()==2,"SQL DDL did not commit");
        const auto result=protobuf::from_wire(committed.items(0).result());
        check(result.table_id==base.table_id && result.metadata!=base.metadata && result.schema[0]==logical_x[0] &&
              result.schema[1].name=="added" && result.schema[1].type==LogicalType{LogicalTypeId::BigInt} &&
              result.schema[1].nullable && c.describe_table(table).schema==result.schema &&
              c.describe_table(table).metadata==result.metadata,"SQL DDL committed the wrong column or head");
        check(control(c,"prepare").items(0).base().metadata()==base.metadata,"DDL prepare replay followed new head");
        server.stop();server.join();
    }
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        auto pending=control(c,"list");check(pending.items_size()==1 && pending.items(0).state()=="committed","SQL DDL identity lost after restart");
        const auto metadata=c.describe_table(table).metadata;
        check(control(c,"recover").items(0).result().metadata()==metadata && c.describe_table(table).metadata==metadata,"DDL recovery repeated Schema mutation");
        control(c,"ack");check(control(c,"list").items_size()==0,"applied SQL DDL remains pending");
        LogicalSchema wide;for(uint32_t i=0;i<900;++i)wide.push_back({i+1,"c"+std::to_string(i)+std::string(58,'x'),{LogicalTypeId::BigInt},true});
        MetadataTable large{"local","default","wide"};auto large_base=c.create(large,"wide-create",wide);
        q.mutable_table()->set_name("wide");q.set_table_id(large_base.table_id);q.set_source("wide");q.set_origin("frontend-wide");q.set_column_name("extra");
        std::vector<std::string> admitted;bool limited=false;
        for(int i=0;i<16;++i){q.set_operation("wide-op-"+std::to_string(i));q.set_mapping("wide-map-"+std::to_string(i));
            try{control(c,"prepare");admitted.push_back(q.operation());}
            catch(const MetadataError &e){check(e.code==MetadataErrorCode::Conflict && std::string(e.what()).find("budget")!=std::string::npos,"unexpected DDL admission failure");limited=true;break;}}
        check(limited && !admitted.empty(),"pending DDL admission was unbounded");
        check(control(c,"list").items_size()==int(admitted.size()),"admission failure left an untracked intent");
        for(size_t i=0;i<admitted.size();++i){q.set_operation(admitted[i]);q.set_mapping("wide-map-"+std::to_string(i));check(control(c,"recover").items(0).state()=="aborted","bounded DDL could not recover");control(c,"ack");}
        check(control(c,"list").items_size()==0,"bounded DDL did not drain");
        q.set_operation("wide-after-drain");q.set_mapping("wide-after-drain");control(c,"prepare");control(c,"recover");control(c,"ack");
        server.stop();server.join();
    }
}
void sql_drop_contract(const fs::path &root) {
    fs::create_directories(root);
    MetadataTable table{"local","default","sql_drop"};
    LogicalSchema schema{{1,"x",{LogicalTypeId::BigInt},true}};
    wire::SchemaControlRequest q;
    q.set_drop_table(true);q.set_principal("admin");q.set_source("sql_drop");
    q.set_origin("frontend-drop");q.set_mapping("mapping-drop");q.set_operation("drop-before");
    q.mutable_table()->set_catalog(table.catalog);q.mutable_table()->set_ns(table.ns);q.mutable_table()->set_name(table.name);
    const auto control=[&](MetadataClient &client,const std::string &action) {
        q.set_action(action);
        wire::SchemaControlResponse reply;
        check(reply.ParseFromString(client.schema_control(q.SerializeAsString())),"SQL drop response codec");
        return reply;
    };
    MetadataRead base;
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        base=c.create(table,"drop-create",schema);q.set_table_id(base.table_id);
        auto prepared=control(c,"prepare");
        check(prepared.items(0).has_drop() && prepared.items(0).state()=="prepared","SQL drop admission");
        rejects(MetadataErrorCode::Conflict,[&]{c.drop_table(table,q.operation(),base.table_id,base.metadata,"purge");});
        auto changed=q;changed.set_mapping("other-mapping");
        rejects(MetadataErrorCode::Conflict,[&]{c.schema_control(changed.SerializeAsString());});
        check(control(c,"recover").items(0).state()=="aborted","SQL drop abort");
        rejects(MetadataErrorCode::Conflict,[&]{control(c,"commit");});
        check(c.describe_table(table).table_id==base.table_id,"late commit deleted live table");
        control(c,"ack");
        q.set_operation("drop-after");control(c,"prepare");
        const auto committed=control(c,"commit");
        check(committed.items(0).state()=="committed" && committed.items(0).drop().table_id()==base.table_id,"SQL drop publication receipt");
        server.stop();server.join();
    }
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        auto replacement=c.create(table,"drop-replacement",schema);
        check(replacement.table_id!=base.table_id,"SQL drop replacement identity");
        auto pending=control(c,"list");
        check(pending.items_size()==1 && pending.items(0).state()=="committed","SQL drop pending receipt lost");
        q.clear_table();
        check(control(c,"recover").items(0).drop().table_id()==base.table_id,"SQL drop recovery followed new table");
        control(c,"ack");
        check(control(c,"list").items_size()==0 && c.describe_table(table).table_id==replacement.table_id,"SQL drop ack changed replacement");
        q.set_operation("drop-before");
        check(control(c,"recover").items(0).state()=="aborted","SQL drop lost abort fence after restart");
        server.stop();server.join();
    }
}
void sql_create_contract(const fs::path &root) {
    fs::create_directories(root);
    const MetadataTable table{"local","sql_create_ns","sql_create"};
    wire::SchemaControlRequest request;
    request.set_origin("pg-create");
    request.set_mapping("map-create");
    request.set_source("managed:business:sql_create");
    request.set_principal("admin");
    request.set_operation("create-abort");
    request.mutable_table()->set_catalog(table.catalog);
    request.mutable_table()->set_ns(table.ns);
    request.mutable_table()->set_name(table.name);
    auto *create=request.mutable_create();
    create->set_namespace_identity(100);
    create->set_owner_identity(10);
    auto *column=create->add_columns();
    column->set_id(1);
    column->set_name("value");
    column->set_nullable(true);
    column->mutable_type()->set_kind(wire::TYPEKIND_BIGINT);
    const auto control=[](MetadataClient &client,const wire::SchemaControlRequest &q) {
        wire::SchemaControlResponse result;
        check(result.ParseFromString(client.schema_control(q.SerializeAsString())) && result.items_size()==1,
              "SQL CREATE response");
        return result.items(0);
    };
    const MetadataTable partitioned{table.catalog, table.ns, "multi_partition_create"};
    auto multi = request;
    *multi.mutable_table() = protobuf::to_wire(partitioned);
    multi.set_source("managed:business:multi_partition_create");
    multi.set_operation("create-multi");
    multi.set_mapping("map-multi");
    multi.set_action("prepare-partition-spec");
    *multi.mutable_create()->add_columns() =
        protobuf::to_wire(LogicalField{2, "event_ts", {LogicalTypeId::TimestampTz}, true});
    auto *day = multi.mutable_create()->add_partition_fields();
    day->set_source_id(2);
    day->set_day(true);
    *multi.mutable_create()->add_columns() =
        protobuf::to_wire(LogicalField{3, "region", {LogicalTypeId::Varchar}, true});
    multi.mutable_create()->add_partition_fields()->set_source_id(1);
    multi.mutable_create()->add_partition_fields()->set_source_id(3);
    std::string table_id;
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
        service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        c.create_namespace(table.catalog,table.ns,"create-sql-test-namespace");
        request.set_action("prepare");
        const auto prepared=control(c,request);
        table_id=prepared.base().table_id();
        check(prepared.state()=="prepared" && !table_id.empty() && !c.table_exists(table),
              "SQL CREATE prepare published a name");
        auto changed=request;
        changed.mutable_create()->mutable_columns(0)->set_name("changed");
        rejects(MetadataErrorCode::Conflict,[&]{control(c,changed);});
        const auto multi_prepared = control(c, multi);
        check(multi_prepared.state() == "prepared" && !c.table_exists(partitioned),
            "multi-field CREATE published before commit");
        auto reordered = multi;
        reordered.mutable_create()->mutable_partition_fields()->SwapElements(0, 1);
        rejects(MetadataErrorCode::Conflict, [&] { control(c, reordered); });
        multi.set_table_id(multi_prepared.base().table_id());
        server.stop();server.join();
    }
    {
        metadata::ServiceFixture service(root);NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
        service.install_rpc(server);server.start();MetadataClient c(server.endpoint());
        auto apply=request;
        apply.mutable_create()->clear_columns();
        apply.set_table_id(table_id);
        apply.set_action("recover");
        check(control(c,apply).state()=="aborted","SQL CREATE recovery did not abort unpublished intent");
        apply.set_action("commit");
        rejects(MetadataErrorCode::Conflict,[&]{control(c,apply);});
        check(!c.table_exists(table),"late SQL CREATE commit published after abort");
        request.set_operation("create-publish");
        apply.set_operation(request.operation());
        apply.set_table_id(control(c,request).base().table_id());
        auto wrong_owner=apply;
        wrong_owner.set_principal("different-admin");
        rejects(MetadataErrorCode::Conflict,[&]{control(c,wrong_owner);});
        const auto committed=control(c,apply);
        check(committed.state()=="committed" && committed.result().table_id()==apply.table_id(),
              "SQL CREATE commit did not publish original identity");
        const LogicalSchema expected_schema{{1,"value",{LogicalTypeId::BigInt},true}};
        const auto created=c.describe_table(table);
        check(created.table_id==apply.table_id() && created.metadata==committed.result().metadata() &&
              created.schema==expected_schema && protobuf::from_wire(committed.result()).schema==expected_schema,
              "SQL CREATE published the wrong column definition");
        check(control(c,apply).result().metadata()==committed.result().metadata(),"SQL CREATE replay changed result");
        multi.set_action("commit");
        multi.mutable_create()->clear_columns();
        multi.mutable_create()->clear_partition_fields();
        const auto multi_committed = control(c, multi);
        check(multi_committed.state() == "committed" &&
                c.describe_table(partitioned).table_id == multi.table_id(),
            "multi-field CREATE could not publish its admitted spec after restart");
        const LogicalSchema expected_partitioned{{1,"value",{LogicalTypeId::BigInt},true},
            {2,"event_ts",{LogicalTypeId::TimestampTz},true},{3,"region",{LogicalTypeId::Varchar},true}};
        check(c.describe_table(partitioned).schema==expected_partitioned &&
              protobuf::from_wire(multi_committed.result()).schema==expected_partitioned,
              "multi-field CREATE changed its admitted column definitions");
        const auto layout = c.describe_table_v2(partitioned).layout;
        check(layout.specs.size() == 1 && layout.specs.front().fields.size() == 3,
            "multi-field CREATE lost partition fields");
        const auto &fields = layout.specs.front().fields;
        check(fields[0].source_id == 2 && fields[0].field_id == 1000 && fields[0].transform == "day" &&
                fields[1].source_id == 1 && fields[1].field_id == 1001 && fields[1].transform == "identity" &&
                fields[2].source_id == 3 && fields[2].field_id == 1002 && fields[2].transform == "identity",
            "multi-field CREATE changed the partition field order");
        server.stop();server.join();
    }
}
MetadataFile seal_key_write(MetadataClient &c, const MetadataWrite &w, std::optional<int64_t> key) {
    const auto path = fs::path(c.describe_table_v2(w.table).table.location) / "data" / w.operation /
                      "stage-0-task-0-attempt-0-file-0.parquet";
    MetadataFile attempt{w.query,0,0,0,path.string()};
    c.record_partition_attempt(w, attempt, "fixture-worker", {}, {}, 5000, {});
    fs::create_directories(path.parent_path());
    arrow::Int64Builder values;
    if (key) check(values.Append(*key).ok(), "fixture append failed");
    const auto array = values.Finish().ValueOrDie();
    const auto schema = arrow::schema({arrow::field("key",arrow::int64(),true,
        arrow::key_value_metadata({"PARQUET:field_id"},{"1"}))});
    const auto output = arrow::io::FileOutputStream::Open(path.string()).ValueOrDie();
    check(parquet::arrow::WriteTable(*arrow::Table::Make(schema,{array}),arrow::default_memory_pool(),
                                    output,1024).ok() && output->Close().ok(), "fixture Parquet write failed");
    const auto fingerprint = fingerprint_local_file(path);
    auto file = attempt;
    file.rows = key ? 1 : 0;
    file.bytes = fingerprint.bytes;
    file.sha256 = fingerprint.sha256;
    c.record_partition_attempt(w, attempt, "fixture-worker", {}, {file}, 5000, {});
    c.seal(w,{file});
    return file;
}

void full_overwrite_contract(const fs::path &root) {
    fs::create_directories(root);
    metadata::ServiceFixture service(root);
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    service.install_rpc(server);
    server.start();
    MetadataClient client(server.endpoint());
    const MetadataTable table{"local", "overwrite_test", "full_overwrite"};
    client.create_namespace(table.catalog, table.ns, "create-overwrite-namespace");
    client.create(table, "create-full-overwrite", {{1, "key", {LogicalTypeId::BigInt}, true}});
    const auto prepare = [&](const std::string &operation, bool overwrite, std::optional<int64_t> key) {
        const auto base = client.describe_table(table);
        MetadataWrite write{table, operation, operation, base.table_id, base.metadata,
                            overwrite, base.schema_id, base.schema};
        client.begin(write);
        auto file = seal_key_write(client, write, key);
        return std::pair{std::move(write), std::move(file)};
    };
    const auto read_files = [&](const std::string &operation, int64_t revision) {
        const auto result = client.begin_read_transaction(table, operation, revision, client.describe_table(table).table_id);
        client.commit_read_transaction(table, operation);
        return result.files;
    };
    const auto [append, original] = prepare("append-original", false, 1);
    const auto base = client.commit(append);
    const auto original_files = read_files("original-before-overwrite", base.revision);
    check(original_files.size()==1 && fingerprint_local_file(original_files[0]).sha256==original.sha256,
          "original snapshot must publish exactly the selected original bytes");
    const auto [stale, discarded] = prepare("stale-overwrite", true, 2);
    const auto [overwrite, replacement] = prepare("replace-table", true, 3);
    const auto replaced = client.commit(overwrite);
    check(replaced.revision == base.revision + 1, "full overwrite did not advance one revision");
    const auto replaced_files = read_files("replaced", 0);
    check(replaced_files.size()==1 && fingerprint_local_file(replaced_files[0]).sha256==replacement.sha256,
          "full overwrite did not replace the live files");
    check(read_files("original-snapshot", base.revision) == original_files,
          "full overwrite changed the old snapshot");
    rejects(MetadataErrorCode::Conflict, [&] { client.commit(stale); });
    client.abort(stale);
    check(read_files("after-stale-overwrite", 0) == replaced_files,
          "stale full overwrite changed the published files");

    const auto [clear, empty_file] = prepare("clear-table", true, std::nullopt);
    const auto cleared = client.commit(clear);
    const auto live = read_files("cleared", 0);
    check(cleared.revision == replaced.revision + 1 &&
          (live.empty() || (empty_file.rows == 0 && live.size()==1 && fingerprint_local_file(live[0]).sha256==empty_file.sha256)),
          "zero-row full overwrite retained live data");
    check(client.commit(overwrite).metadata == replaced.metadata &&
          client.commit(clear).metadata == cleared.metadata && client.describe_table(table).metadata == cleared.metadata,
          "replayed full overwrite changed a committed receipt or republished data");
    server.stop();
    server.join();
}

void partition_overwrite_contract(const fs::path &root) {
    fs::create_directories(root);
    const MetadataTable table{"local", "default", "partition_overwrite"};
    MetadataWrite clear, empty, sealed_retry, clear_set, typed_clear;
    MetadataRead cleared, unchanged;
    const auto scoped_operation = "pg-receipt-" + std::string(64, 'a');
    std::string legacy_selection;
    MetadataFile retry_file;
    const auto log_path = [&](const MetadataWrite &write) {
        std::ostringstream payload;
        metadata_write(payload, write);
        return root / "sealed-writes" / (fingerprint_bytes(payload.str()).sha256 + ".txt");
    };
    const auto check_receipt = [&](MetadataClient &client) {
        wire::WriteReceiptResponse response;
        check(response.ParseFromString(client.lookup_write_receipt(scoped_operation)) &&
              response.state() == "committed" && response.receipt().rows() == 1 &&
              response.receipt().revision() == 2, "lost the scoped write's row count or original revision");
    };
    bool lose_receipt = false;
    {
        metadata::ServiceFixture service(root, [&](bool durable) {
            if (durable && lose_receipt) {
                lose_receipt = false;
                throw MetadataError(MetadataErrorCode::Unknown, "lost durable write acknowledgement");
            }
        });
        NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
        service.install_rpc(server); server.start();
        MetadataClient c(server.endpoint());
        c.create_namespace(table.catalog, table.ns, "partition-test-namespace");
        wire::SchemaControlRequest create;
        *create.mutable_table() = protobuf::to_wire(table);
        create.set_operation("partition-create");
        create.set_origin("partition-test");
        create.set_mapping("partition-map");
        create.set_source("managed:business:partition_overwrite");
        create.set_principal("admin");
        create.mutable_create()->set_namespace_identity(100);
        create.mutable_create()->set_owner_identity(10);
        create.mutable_create()->set_identity_partition_source(1);
        *create.mutable_create()->add_columns() = protobuf::to_wire(LogicalField{1,"key",{LogicalTypeId::BigInt},true});
        const auto control = [&](const std::string &action) {
            create.set_action(action);
            wire::SchemaControlResponse response;
            check(response.ParseFromString(c.schema_control(create.SerializeAsString())) &&
                  response.items_size() == 1, "partition CREATE response");
            return response.items(0);
        };
        const auto prepared = control("prepare");
        create.set_table_id(prepared.base().table_id());
        create.mutable_create()->clear_columns();
        check(control("commit").state() == "committed", "partition CREATE failed");
        const auto write = [&](const auto &base, const std::string &operation,
                               std::optional<int64_t> partition = {}) {
            return MetadataWrite{table,operation,operation,base.table_id,base.metadata,
                                 partition.has_value(),base.schema_id,base.schema,partition};
        };
        const auto append = [&](const std::string &operation, int64_t key) {
            const auto w = write(c.describe_table(table),operation);
            c.begin(w); seal_key_write(c,w,key);
            return c.commit(w);
        };
        auto scoped = write(c.describe_table(table), scoped_operation);
        scoped.pg_receipt = true;
        c.begin(scoped);
        const auto scoped_file = seal_key_write(c, scoped, 1);
        legacy_selection = encode_metadata_seal_selection({scoped_file});
        lose_receipt = true;
        const auto base = c.commit(scoped); // Native Commit reconciles the injected error using the durable receipt.
        check(!lose_receipt && !fs::exists(log_path(scoped)), "publication reconciliation retained its seal log");
        check_receipt(c);
        check(c.commit(scoped).metadata == base.metadata, "scoped write replay changed the published version");
        c.seal(scoped, {scoped_file});
        auto altered = scoped_file;
        ++altered.rows;
        rejects(MetadataErrorCode::Validation, [&] { c.seal(scoped, {altered}); });
        auto wrong = write(base,"wrong-partition",0);
        std::ostringstream encoded;
        metadata_write(encoded, wrong);
        std::istringstream journal(encoded.str());
        check(metadata_write(journal).overwrite_partition == 0, "journal lost explicit zero partition");
        auto request = protobuf::to_wire(wrong);
        check(request.schema_id() == -1 && protobuf::from_wire(request).overwrite_partition == 0,
              "wire lost partition presence or legacy rejection fence");
        request.mutable_partition_overwrite()->clear_value();
        rejects(MetadataErrorCode::Validation,[&]{protobuf::from_wire(request);});
        c.begin(wrong);
        rejects(MetadataErrorCode::Validation,[&]{seal_key_write(c,wrong,1);});
        check(c.status(wrong) == "preparing", "out-of-scope file sealed");
        c.abort(wrong);

        auto conflicted = write(base,"same-partition",1);
        auto replaced = write(base,"replace-one",1);
        c.begin(conflicted); seal_key_write(c,conflicted,1);
        c.begin(replaced); const auto replacement = seal_key_write(c,replaced,1).path;
        const auto other = append("append-two",2);
        const auto replacement_head = c.commit(replaced);
        check(replacement_head.revision == other.revision+1, "different-partition append blocked overwrite");
        rejects(MetadataErrorCode::Conflict,[&]{c.commit(conflicted);});
        c.abort(conflicted);
        const auto original = c.begin_read_transaction(table,"original",base.revision,base.table_id);
        auto current = c.begin_read_transaction(table,"after-replace",0,base.table_id);
        check(original.file_bytes.size() == 1 && current.file_bytes.size() == 2 &&
              current.file_bytes[0] > 0 && current.file_bytes[1] > 0, "missing manifest file sizes");
        check(original.selected_file_rows == 1 && current.selected_file_rows == 2,
              "file row counts must follow the pinned version");
        check(original.files.size()==1 && current.files.size()==2 &&
              std::find(current.files.begin(),current.files.end(),replacement)!=current.files.end() &&
              std::find(current.files.begin(),current.files.end(),original.files.front())==current.files.end(),
              "overwrite changed old snapshot or lost disjoint append");

        const auto filtered = c.begin_read_transaction(table, "only-one", replacement_head.revision,
            base.table_id, MetadataIntegerEquality{current.schema.front().id, 1});
        check(filtered.files == std::vector<std::string>{replacement} && filtered.selected_file_rows == 1,
              "record count must describe only the files selected by the partition predicate");
        const auto bounds = [&](const MetadataRead &input, int64_t lo, int64_t hi) {
            check(input.manifest_columns.size() == 1 && input.manifest_columns.front().field_id == input.schema.front().id &&
                  input.manifest_columns.front().null_count == 0 && input.manifest_columns.front().minimum == lo &&
                  input.manifest_columns.front().maximum == hi, "manifest summary differs from pinned files");
        };
        bounds(original, 1, 1);
        bounds(current, 1, 2);
        bounds(filtered, 1, 1);
        const auto candidate = ndv_candidate(current, 2);
        using metadata::NdvReason;
        const metadata::NdvPolicy policy{true, 2, 2, {current.schema.front().id}, {}};
        const auto plan = [&](const MetadataRead &read) {
            return service.plan_ndv(read, "v2.0.0", policy);
        };
        check(plan(filtered).reason == NdvReason::InvalidInput &&
              plan(original).reason == NdvReason::InvalidInput, "NDV selected a filtered or old input");
        check(c.plan_ndv(current, "v2.0.0", {}).reason == NdvReason::Disabled &&
              c.plan_ndv(filtered, "v2.0.0", policy).reason == NdvReason::InvalidInput,
              "NDV RPC ignored policy or coverage");
        const auto decision = c.plan_ndv(current, "v2.0.0", policy);
        check(decision.reason == NdvReason::Collect && decision.field_id == candidate.identity.field_id,
              "NDV missed an eligible column at the budget boundary");
        auto incomplete = candidate;
        incomplete.identity.coverage = "filtered";
        rejects(MetadataErrorCode::Validation, [&] { service.publish_ndv(current, incomplete, 2, 0); });
        rejects(MetadataErrorCode::Validation, [&] { service.publish_ndv(current, candidate, 3, 0); });
        rejects(MetadataErrorCode::Validation, [&] { service.publish_ndv(current, candidate, 2, 1); });
        rejects(MetadataErrorCode::Conflict, [&] { service.publish_ndv(filtered, ndv_candidate(filtered, 1), 1, 0); });
        rejects(MetadataErrorCode::Validation, [&] { c.publish_ndv(current, "v2.0.0", 1, {2, 3, 1}); });
        rejects(MetadataErrorCode::Validation, [&] { c.publish_ndv(current, "v2.0.0", 1, {1, 1, 1}); });
        rejects(MetadataErrorCode::Conflict, [&] { c.publish_ndv(filtered, "v2.0.0", 1, {1, 1, 1}); });
        check_ndv(service, current, {});
        c.publish_ndv(current, "v2.0.0", decision.field_id, {2, 2, 2});
        service.publish_ndv(current, candidate, 2, 0);
        rejects(MetadataErrorCode::Conflict, [&] { service.publish_ndv(current, ndv_candidate(current, 1), 2, 0); });
        check_ndv(service, current, 2);
        check(c.plan_ndv(current, "v2.0.0", policy).reason == NdvReason::Cached &&
              service.plan_ndv(current, "next", policy).reason == NdvReason::Collect,
              "NDV decision ignored the published algorithm version");
        check_ndv(service, original, {});
        check_ndv(service, filtered, {});
        auto substituted = current;
        substituted.files.back() = substituted.files.front();
        check_ndv(service, substituted, {});
        check(!service.lookup_ndv(current, current.schema.front().id, "different"), "NDV version mismatch");
        c.commit_read_transaction(table, "only-one");
        auto appended_conflict = write(replacement_head,"same-partition-append",1);
        c.begin(appended_conflict); seal_key_write(c,appended_conflict,1);
        const auto before_clear = append("append-one-again",1);
        check_ndv(service, current, {});
        rejects(MetadataErrorCode::Conflict, [&] { service.publish_ndv(current, candidate, 2, 0); });
        const auto prior = c.begin_read_transaction(table, "ndv-prior", 0, base.table_id);
        service.publish_ndv(prior, ndv_candidate(prior, 2), 3, 0);
        c.commit_read_transaction(table, "ndv-prior");
        rejects(MetadataErrorCode::Conflict,[&]{c.commit(appended_conflict);});
        c.abort(appended_conflict);
        clear = write(before_clear,"clear-one",1);
        c.begin(clear); seal_key_write(c,clear,{});
        // The service resolves an unknown native publication from its receipt.
        lose_receipt = true;
        cleared = c.commit(clear);
        check(!lose_receipt && c.commit(clear).metadata == cleared.metadata,
              "clear failed to recover its durable publication");
        check(cleared.revision == before_clear.revision+1 && cleared.snapshot != before_clear.snapshot,
              "empty output failed to publish a clear");
        const auto after_clear = c.begin_read_transaction(table,"after-clear",0,base.table_id);
        check_ndv(service, after_clear, {});
        rejects(MetadataErrorCode::Conflict, [&] { c.publish_ndv(current, "v2.0.0", 1, {2, 2, 2}); });
        check(plan(after_clear).reason == NdvReason::Collect, "new head retained old NDV decision");
        service.publish_ndv(after_clear, ndv_candidate(after_clear, 1), 1, 0);
        check(after_clear.selected_file_rows == 1 &&
              c.begin_read_transaction(table,"after-replace",replacement_head.revision,base.table_id).selected_file_rows == 2,
              "read replay must preserve file row counts across partition overwrite");
        check(after_clear.files.size()==1 && after_clear.files.front().find("/append-two/")!=std::string::npos &&
              c.begin_read_transaction(table,"original",base.revision,base.table_id).files==original.files,
              "clear removed a disjoint partition or changed fixed reads");

        empty = write(cleared,"unchanged-one",1);
        c.begin(empty); seal_key_write(c,empty,{});
        lose_receipt = true;
        rejects(MetadataErrorCode::Unknown,[&]{c.commit(empty);});
        unchanged = c.commit(empty);
        check(unchanged.metadata==cleared.metadata && unchanged.revision==cleared.revision &&
              unchanged.snapshot==cleared.snapshot && c.status(empty)=="committed",
              "empty target manufactured a table version or lost its receipt");
        auto changed = empty; changed.overwrite_partition = 2;
        rejects(MetadataErrorCode::Validation,[&]{c.commit(changed);});
        rejects(MetadataErrorCode::Validation,[&]{c.abort(empty);});
        check_ndv(service, after_clear, 1); // No-op overwrite preserved the head.
        const auto later = append("append-three",3);
        const auto restart = c.begin_read_transaction(table, "ndv-save", 0, base.table_id);
        service.publish_ndv(restart, ndv_candidate(restart, 2), 2, 0);
        c.commit_read_transaction(table, "ndv-save");
        check(later.revision==cleared.revision+1, "no-op consumed a revision");
        sealed_retry = write(later,"sealed-before-restart",3);
        c.begin(sealed_retry); retry_file = seal_key_write(c,sealed_retry,{});
        check(fs::exists(log_path(sealed_retry)) && scalar(root, "SELECT count(*) FROM ice_operations "
            "WHERE operation='sealed-before-restart' AND selected GLOB 'seal_log_v1 *' AND length(selected)<128") == 1,
            "ready write did not use a compact reference and a durable seal log");
        clear_set = write(later,"set-sealed-before-restart");
        clear_set.overwrite = true;
        clear_set.overwrite_partitions = {3,2};
        std::ostringstream encoded_set;
        metadata_write(encoded_set, clear_set);
        std::istringstream set_journal(encoded_set.str());
        const auto from_journal = metadata_write(set_journal);
        const auto set_request = protobuf::to_wire(clear_set);
        const std::vector<int64_t> ordered{2,3};
        check(from_journal.overwrite_partitions == ordered &&
              set_request.schema_id() == -1 && set_request.has_partition_set_overwrite() &&
              protobuf::from_wire(set_request).overwrite_partitions == ordered,
              "partition set lost normalized identity or the legacy rejection fence");
        c.begin(clear_set); seal_key_write(c,clear_set,{});
        c.commit_read_transaction(table,"original");
        c.commit_read_transaction(table,"after-replace");
        c.commit_read_transaction(table,"after-clear");
        server.stop(); server.join();
    }
    // Restore a pre-upgrade SQLite selection for the already committed scoped write.
    std::string escaped_selection;
    for (const char ch : legacy_selection) {
        escaped_selection += ch;
        if (ch == '\'') escaped_selection += ch;
    }
    sql(root, "UPDATE ice_operations SET selected='" + escaped_selection + "' WHERE operation='" + scoped_operation + "'");
    {
        metadata::ServiceFixture service(root);
        NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
        service.install_rpc(server); server.start();
        MetadataClient c(server.endpoint());
        check_receipt(c);
        check(scalar(root, "SELECT count(*) FROM ice_operations WHERE payload GLOB 'pg_receipt *' "
            "AND selected GLOB 'seal_summary_v1 *' AND length(selected)<128") == 1,
            "legacy committed selection was not compacted");
        const auto restored = c.begin_read_transaction(table, "ndv-restored", 0, sealed_retry.table_id);
        check_ndv(service, restored, 2);
        c.commit_read_transaction(table, "ndv-restored");
        check_ndv(service, restored, {});
        check(service.plan_ndv(restored, "v2.0.0", {true, 2, 2, {restored.schema.front().id}, {}}).reason ==
              metadata::NdvReason::InvalidInput, "ended read scheduled redundant NDV work");
        const auto durable_log = log_path(sealed_retry);
        const auto saved_log = durable_log.string() + ".saved";
        fs::rename(durable_log, saved_log);
        rejects(MetadataErrorCode::IO, [&] { c.commit(sealed_retry); });
        check(c.status(sealed_retry) == "ready", "missing seal log changed publication state");
        fs::copy_file(log_path(clear_set), durable_log);
        rejects(MetadataErrorCode::IO, [&] { c.commit(sealed_retry); });
        check(c.status(sealed_retry) == "ready", "unrelated seal log changed publication state");
        fs::rename(saved_log, durable_log);
        c.seal(sealed_retry, {retry_file});
        const auto head = c.commit(sealed_retry);
        check(!fs::exists(durable_log), "recovered commit retained its seal log");
        check(head.metadata != unchanged.metadata &&
              c.commit(clear).metadata==cleared.metadata && c.commit(empty).metadata==unchanged.metadata &&
              c.describe_table(table).metadata==head.metadata, "restart lost or republished overwrite receipt");
        rejects(MetadataErrorCode::Conflict,[&]{c.commit(clear_set);});
        c.abort(clear_set);
        check(!fs::exists(log_path(clear_set)), "aborted operation retained its seal log");
        clear_set.operation = clear_set.query = "set-after-restart";
        clear_set.base_metadata = head.metadata;
        c.begin(clear_set); seal_key_write(c,clear_set,{});
        const auto set_head = c.commit(clear_set);
        check(set_head.revision == head.revision + 1, "set clear did not publish exactly one revision");
        const auto after_set_clear = c.begin_read_transaction(table,"after-set-clear",0,head.table_id);
        check(after_set_clear.files.empty(), "set clear retained a target partition");
        c.commit_read_transaction(table,"after-set-clear");
        auto typed_append = clear_set;
        typed_append.operation = typed_append.query = "typed-append";
        typed_append.base_metadata = set_head.metadata;
        typed_append.overwrite = false;
        typed_append.overwrite_partitions.reset();
        c.begin(typed_append); seal_key_write(c,typed_append,7);
        const auto typed_base = c.commit(typed_append);
        typed_clear = typed_append;
        typed_clear.operation = typed_clear.query = "typed-clear-after-restart";
        typed_clear.base_metadata = typed_base.metadata;
        typed_clear.overwrite = true;
        typed_clear.overwrite_values = MetadataPartitionValues{1,{std::string("\7\0\0\0\0\0\0\0",8),std::nullopt}};
        std::ostringstream typed_payload;
        metadata_write(typed_payload,typed_clear);
        check(typed_payload.str().find('\0') == std::string::npos, "binary partition literal escaped the journal encoding");
        std::istringstream typed_journal(typed_payload.str());
        auto decoded = metadata_write(typed_journal);
        check(decoded.overwrite_values && !decoded.overwrite_values->values.front() &&
            decoded.overwrite_values->values.back() == typed_clear.overwrite_values->values.front(),
            "typed journal lost value/NULL presence or normalized order");
        auto typed_wire = protobuf::to_wire(typed_clear);
        check(typed_wire.schema_id() == -1 && typed_wire.has_partition_values_overwrite() &&
            !typed_wire.partition_values_overwrite().values(0).has_value() &&
            protobuf::from_wire(typed_wire).overwrite_values->values == decoded.overwrite_values->values,
            "typed RPC lost logical source or the old-service rejection fence");
        auto delta = typed_append;
        delta.operation = delta.query = "row-delta-contract";
        delta.base_metadata = typed_base.metadata;
        delta.row_delta = MetadataRowDelta{IcebergRowWriteCommand::Merge, typed_base.snapshot};
        auto delta_wire = protobuf::to_wire(delta);
        const auto decoded_delta = protobuf::from_wire(delta_wire);
        check(delta_wire.schema_id() == -1 && decoded_delta.row_delta &&
            decoded_delta.row_delta->base_snapshot == typed_base.snapshot &&
            decoded_delta.row_delta->command == IcebergRowWriteCommand::Merge,
            "row delta RPC retains its command and snapshot and fences old services");
        auto unfenced = delta_wire;
        unfenced.set_schema_id(delta.schema_id);
        rejects(MetadataErrorCode::Validation,[&] {protobuf::from_wire(unfenced);});
        auto missing_snapshot = delta_wire;
        missing_snapshot.mutable_row_delta()->clear_base_snapshot();
        rejects(MetadataErrorCode::Validation,[&] {protobuf::from_wire(missing_snapshot);});
        auto mixed_intent = delta_wire;
        mixed_intent.set_overwrite(true);
        rejects(MetadataErrorCode::Validation,[&] {protobuf::from_wire(mixed_intent);});
        MetadataFile position_file;
        position_file.position_delete = MetadataPositionDeleteFile{{"data/source.parquet"}};
        const auto decoded_file = protobuf::from_wire(protobuf::to_wire(position_file));
        check(decoded_file.position_delete && decoded_file.position_delete->referenced_data_files ==
            position_file.position_delete->referenced_data_files, "position delete RPC retains distinct file role and references");
        rejects(MetadataErrorCode::Validation,[&] {c.seal(typed_append, {position_file});});
        rejects(MetadataErrorCode::Unsupported,[&] {c.begin(delta);});
        auto invalid = typed_clear;
        invalid.overwrite_values->values.push_back(std::nullopt);
        rejects(MetadataErrorCode::Validation,[&] {c.begin(invalid);});
        invalid = typed_clear;
        invalid.overwrite_values->source_id = 2;
        rejects(MetadataErrorCode::Validation,[&] {c.begin(invalid);});
        invalid = typed_clear;
        invalid.overwrite_values->values = {std::string("\7\0\0\0",4)};
        rejects(MetadataErrorCode::Validation,[&] {c.begin(invalid);});
        typed_wire.mutable_partition_overwrite()->set_value(7);
        rejects(MetadataErrorCode::Validation,[&] {protobuf::from_wire(typed_wire);});
        c.begin(typed_clear); seal_key_write(c,typed_clear,{});
        server.stop(); server.join();
    }
    {
        metadata::ServiceFixture service(root);
        NetworkServer server({"127.0.0.1",0},"127.0.0.1",root);
        service.install_rpc(server); server.start();
        MetadataClient c(server.endpoint());
        check(c.status(typed_clear) == "ready", "typed overwrite scope was lost on restart");
        const auto committed = c.commit(typed_clear);
        auto reordered = typed_clear;
        std::reverse(reordered.overwrite_values->values.begin(), reordered.overwrite_values->values.end());
        check(c.commit(reordered).metadata == committed.metadata, "typed scope order changed the operation identity");
        const auto read = c.begin_read_transaction(table,"typed-cleared",0,committed.table_id);
        check(read.files.empty(), "typed overwrite retained a selected partition");
        c.commit_read_transaction(table,"typed-cleared");
        reordered.operation = reordered.query = "typed-clear-noop";
        reordered.base_metadata = committed.metadata;
        c.begin(reordered); seal_key_write(c,reordered,{});
        check(c.commit(reordered).metadata == committed.metadata, "typed empty overwrite republished a no-op");
        server.stop(); server.join();
    }
}
void legacy_empty_partition_bounds_contract() {
    namespace ice = iceberg;
    for (const bool binary : {false,true}) {
        std::shared_ptr<ice::PrimitiveType> type;
        if (binary) type = ice::binary();
        else type = ice::string();
        ice::Schema schema({ice::SchemaField::MakeOptional(1,"key",type)},0);
        auto made = ice::PartitionSpec::Make(0,{ice::PartitionField(1,1000,"key",ice::Transform::Identity())});
        check(made.has_value(), "legacy bound fixture partition spec");
        std::shared_ptr<ice::PartitionSpec> spec = std::move(*made);
        ice::ManifestFile manifest;
        manifest.partition_spec_id = 0;
        ice::PartitionFieldSummary summary;
        summary.contains_null = false;
        manifest.partitions.push_back(summary);
        const auto empty = binary ? ice::Literal::Binary({}) : ice::Literal::String("");
        const auto other = binary ? ice::Literal::Binary({1}) : ice::Literal::String("a");
        for (const auto &filter : std::vector<std::shared_ptr<ice::Expression>>{
            ice::Expressions::Equal("key",empty),ice::Expressions::In("key",{empty,other})}) {
            auto evaluator = ice::ManifestEvaluator::MakeRowFilter(filter,spec,schema);
            check(evaluator.has_value(), "legacy bound fixture evaluator");
            const auto result = (*evaluator)->Evaluate(manifest);
            check(result.has_value() && *result, "legacy empty partition bound was treated as all NULL");
        }
    }
}
static void view_publication_contract(const fs::path &root) {
    // This fixture owns only its temporary local directory.
    const auto configured = lemo::get_environment("LEMO_METADATA_WAREHOUSE_URI");
    if (configured && *configured) return;
    using namespace lemo::metadata;
    fs::create_directories(root);
    WarehouseFixture warehouse(root);
    const auto view_location = warehouse.location() + "/view";
    const auto first = view_location + "/first.metadata.json";
    const auto second = view_location + "/second.metadata.json";
    fs::create_directories(view_location);
    SqliteStore store(root / "catalog.db", "local");
    check(bool(store.InitializeSchema()) && bool(store.InsertNamespaceProperty("db", "exists", "true")),
        "initialize view publication fixture");
    const iceberg::Schema schema({iceberg::SchemaField::MakeRequired(1, "x", iceberg::int64())}, 0);
    auto base = unwrap(ViewMetadata::Create("01234567-89ab-cdef-0123-456789abcdef", view_location, schema,
        {"spark", "SELECT 1 AS x", "spark_catalog", {"db"}, {}, 1}));
    check(bool(CommitViewDefinition(warehouse, store, "db", "v", first, base)),
        "publish first view definition");
    auto changed = unwrap(base.Replace(schema, {"spark", "SELECT 2 AS x", "spark_catalog", {"db"}, {}, 2}));
    check(!CommitViewDefinition(warehouse, store, "db", "v", first, changed, first),
        "a replacement cannot overwrite its base metadata file");
    check(unwrap(store.LoadViewHead("db", "v"))->metadata_location == first,
        "file publication failure changed the catalog head");
    check(bool(CommitViewDefinition(warehouse, store, "db", "v", second, changed, first)),
        "publish replacement view definition");
    check(unwrap(store.LoadViewHead("db", "v"))->metadata_location == second && warehouse.exists(first),
        "view replacement must preserve the old file and advance the catalog head");
    const auto stale = view_location + "/stale.metadata.json";
    check(!CommitViewDefinition(warehouse, store, "db", "v", stale, changed, first) && !warehouse.exists(stale),
        "known stale view replacement should fail before file creation");
}

static void view_rpc_contract(const fs::path &root) {
    const auto configured = lemo::get_environment("LEMO_METADATA_WAREHOUSE_URI");
    if (configured && *configured) return;
    fs::create_directories(root);
    metadata::ServiceFixture service(root);
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    service.install_rpc(server);
    server.start();
    MetadataClient client(server.endpoint());
    const MetadataTable target{"local", "view_defs", "rpc_view"};
    client.create_namespace(target.catalog, target.ns, "create-view-namespace");
    MetadataViewDefinition input{"SELECT 1 AS x", "spark", "spark_catalog", {"view_defs"},
        {{1, "x", {LogicalTypeId::BigInt}, true}}, {{"comment", "initial"}}};
    const auto initial = client.commit_view(target, input);
    check(client.load_view(target).document == initial.document, "load view RPC returned a different definition");
    input.sql = "SELECT 2 AS x";
    input.properties["comment"] = "replacement";
    const auto replacement = client.commit_view(target, input, initial.head);
    const auto loaded = client.load_view(target);
    const auto parsed = unwrap(metadata::ViewMetadata::Parse(loaded.document));
    const auto typed = client.load_current_view(target);
    check(typed.head.metadata == loaded.head.metadata && typed.document.empty() &&
        typed.current && typed.current->version_id == 2 && typed.current->schema == input.schema &&
        typed.current->default_namespace == input.default_namespace && typed.current->representations.size() == 1 &&
        typed.current->representations.front().sql == input.sql,
        "load view RPC omitted the typed current definition");
    check(loaded.head.view_id == initial.head.view_id && loaded.head.metadata == replacement.head.metadata &&
        loaded.head.metadata != initial.head.metadata && parsed.document().at("current-version-id") == 2 &&
        parsed.document().at("properties").at("comment") == "replacement",
        "replace view RPC lost identity, metadata version, or properties");
    bool stale_rejected = false;
    try {
        client.commit_view(target, input, initial.head);
    } catch (const MetadataError &error) {
        if (error.code != MetadataErrorCode::Conflict) throw;
        stale_rejected = true;
    }
    check(stale_rejected && client.load_view(target).head.metadata == replacement.head.metadata,
        "stale RPC replaced the view head");
    server.stop();
    server.join();
}

int main(int argc, char **argv) {
    if(argc==4 && std::string(argv[1])=="describe")return external_description_bridge(argv[2],argv[3]);
    auto root = fs::temp_directory_path() / ("lemo-metadata-runtime-" + std::to_string(getpid()));
    try {
        check(argc==2,"metadata service executable required");
        fs::create_directories(root);
        result_journal_paging_contract(root / "result-journal-paging");
        catalog_reload_contract(root);
        view_publication_contract(root / "view-publication");
        view_rpc_contract(root / "view-rpc");
        metadata_observation_write_lock_contract(root / "observation-write-lock");
        metadata_observation_cancellation_contract(root / "observation-cancellation");
        metadata_observation_before_io_contract(root / "observation-before-io");
        external_description_contract(root / "external-description",fs::absolute(argv[0]).string());
        metadata_description_lifetime_contract(root / "description-lifetime");
        metadata_description_error_contract(root / "description-error");
        metadata_description_expiration_contract(root / "description-expiration");
        drop_contract(root / "drop-contract");
        schema_contract(root / "schema-contract");
        seal_budget_contract(root / "seal-budget-contract");
        sql_schema_contract(root / "sql-schema-contract");
        sql_drop_contract(root / "sql-drop-contract");
        sql_create_contract(root / "sql-create-contract");
        full_overwrite_contract(root / "full-overwrite");
        partition_overwrite_contract(root / "partition-overwrite");
        legacy_empty_partition_bounds_contract();
        catalog_reload_rpc_contract(root / "cache-rpc");
        const auto error_log=root/"cli-error.json";
        posix_spawn_file_actions_t actions;posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions,STDERR_FILENO,error_log.c_str(),O_WRONLY|O_CREAT|O_TRUNC,0600);
        char *arguments[]={argv[1],nullptr};pid_t child=-1;
        const auto spawned=posix_spawn(&child,argv[1],&actions,nullptr,arguments,environ);
        posix_spawn_file_actions_destroy(&actions);
        check(spawned==0,"cannot spawn metadata service CLI");
        int status=0;check(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==1,
            "metadata service invalid arguments changed exit status");
        std::ifstream diagnostic(error_log);std::string line,extra;std::getline(diagnostic,line);
        check(!std::getline(diagnostic,extra) && !line.empty() && line.front()=='{' && line.back()=='}' &&
            line.find("\"log_version\":1")!=std::string::npos &&
            line.find("\"event\":\"service_failed\"")!=std::string::npos &&
            line.find("\"role\":\"metadata\"")!=std::string::npos &&
            line.find("\"message\":")!=std::string::npos,"metadata service error is not a structured event");
        std::string catalog_id, table_id, metadata;
        LogicalSchema schema{{1, "x", {LogicalTypeId::BigInt}, true}};
        auto t = resolve_metadata_table("analytics.sales.orders");
        check(resolve_metadata_table("orders").ns == "default", "default namespace");
        check(resolve_metadata_table("sales.orders", "analytics").catalog == "analytics", "default catalog");
        for (const auto &invalid : {"", ".a", "a.", "a.b.c.d", "a..c", "\"a\"", "a b"}) {
            bool rejected = false;
            try { (void)resolve_metadata_table(invalid); } catch (const std::invalid_argument &) { rejected = true; }
            check(rejected, "invalid name accepted");
        }
        {
            metadata::ServiceFixture service(root);
            NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
            service.install_rpc(server);
            server.start();
            MetadataClient c(server.endpoint());
            rejects(MetadataErrorCode::Validation, [&] { c.begin_read_transaction({"local","default",""},"invalid",-1); });
            const auto initial_catalogs=c.list_catalogs();
            check(initial_catalogs.size()==1 && initial_catalogs.front().name=="local" &&
                  !initial_catalogs.front().id.empty(),"initial catalog identity");
            c.create_catalog("analytics", "create-analytics");
            c.create_catalog("analytics", "create-analytics");
            catalog_id = c.describe_catalog("analytics").id;
            check(c.describe_catalog("analytics").type == "sqlite-iceberg", "catalog type");
            rejects(MetadataErrorCode::Validation, [&] { c.describe_table_v2({"analytics","sales",""}); });
            rejects(MetadataErrorCode::Validation, [&] { c.describe_table_v2({"analytics","sales","bad/name"}); });

            rejects(MetadataErrorCode::Conflict, [&] { c.create_catalog("other", "create-analytics"); });
            rejects(MetadataErrorCode::Conflict, [&] { c.create_catalog("analytics", "duplicate"); });
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_catalog("missing"); });
            rejects(MetadataErrorCode::Validation, [&] { c.create_catalog("bad.name", "bad-name"); });
            c.create_namespace("analytics", "empty", "create-empty");
            const auto namespaces=c.list_namespaces("analytics");
            check(namespaces.size()==1 && namespaces.front().catalog=="analytics" && namespaces.front().name=="empty",
                  "empty namespace identity was not persisted");
            c.replace_namespace_properties("analytics", "empty", "empty-props", {{"owner", "team a"}});
            c.replace_namespace_properties("analytics", "empty", "empty-props", {{"owner", "team a"}});
            rejects(MetadataErrorCode::Conflict, [&] {
                c.replace_namespace_properties("analytics", "empty", "empty-props", {{"owner", "changed"}});
            });
            check(c.describe_namespace("analytics","empty").properties==MetadataProperties{{"owner","team a"}},
                  "namespace property replacement lost its value");
            c.replace_namespace_properties("analytics", "empty", "empty-clear", {});
            check(c.describe_namespace("analytics", "empty").properties.empty(), "property removal");
            rejects(MetadataErrorCode::Validation, [&] {
                c.create_namespace("analytics", "invalid", "reserved", {{"exists", "false"}});
            });
            rejects(MetadataErrorCode::Validation, [&] {
                c.create_namespace("analytics", "invalid", "location", {{"location", "/outside"}});
            });
            c.create_namespace("analytics", "sales", "create-sales", {{"owner", "finance"}});
            const auto initialized = c.create(t, "create-orders", schema);
            auto metadata_path = initialized.metadata;
            if (metadata_path.rfind("file://", 0) == 0) metadata_path.erase(0, 7);
            std::ifstream metadata_file(metadata_path);
            check(bool(metadata_file), "initialized internal table metadata must exist");
            const auto document = nlohmann::json::parse(metadata_file);
            check(document.at("properties").at("write.format.default") == "parquet" &&
                  document.at("properties").at("write.delete.format.default") == "parquet",
                  "standard internal table initialization persists Parquet defaults");
            c.create({"local", "sales", "orders"}, "create-orders", schema);
            c.create({"analytics", "other", "orders"}, "create-other-orders", schema);
            const auto listed=c.list_tables("analytics","sales");
            check(listed.size()==1 && listed.front().catalog==t.catalog && listed.front().ns==t.ns &&
                  listed.front().name==t.name,"table listing changed its complete identity");
            auto info = c.describe_table(t);
            table_id = info.table_id; metadata = info.metadata;
            const auto checks = c.list_data_rewrite_checks("analytics", "sales", "", 1);
            check(checks.size() == 1 && checks.front().table.name == t.name &&
                  checks.front().table_id == table_id && checks.front().metadata == metadata,
                  "pending rewrite check did not match the published head");
            check(c.count_data_rewrite_checks({{"analytics","sales",""}}) == 1 &&
                  c.count_data_rewrite_checks({t}) == 1, "scoped compaction pending count mismatch");
            c.finish_data_rewrite_check(checks.front());
            check(c.count_data_rewrite_checks({t}) == 0, "acknowledged check still counted");
            check(c.list_data_rewrite_checks("analytics", "sales", "", 1).empty(),
                  "acknowledged rewrite check remained queued");
            check(info.schema == logical_x && info.format == "iceberg" && info.ownership == "managed" &&
                  info.revision == 1 && info.snapshot == 0 && !info.location.empty(), "table description");
            check_contract(c, t);
            const auto version=c.describe_table_version(t,metadata).table;
            check(version.table_id==table_id && version.metadata==metadata && version.schema==logical_x &&
                  version.revision==info.revision && version.snapshot==info.snapshot,"fixed version description");
            rejects(MetadataErrorCode::Validation,[&]{c.describe_table_version(t,"");});
            rejects(MetadataErrorCode::NotFound,[&]{c.describe_table_version(t,c.describe_table({"analytics","other","orders"}).metadata);});
            const auto layout=c.describe_layout(t,metadata);
            check(layout.table.table_id==table_id && layout.table.metadata==metadata,"table layout identity");
            check(layout.layout.default_spec_id==0 && layout.layout.specs.size()==1 && layout.layout.specs[0].fields.empty(),"unpartitioned specification only");
            check(c.describe_table({"local", "sales", "orders"}).table_id != table_id, "catalog isolation");
            check(c.describe_table({"analytics", "other", "orders"}).table_id != table_id, "namespace isolation");
            check(c.table_exists(t) && !c.table_exists({"analytics", "sales", "absent"}), "existence");
            check(!c.table_exists({"analytics", "absent", "absent"}), "missing namespace existence");
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_table({"analytics", "sales", "absent"}); });
            rejects(MetadataErrorCode::NotFound, [&] { c.list_tables("analytics", "absent"); });
            rejects(MetadataErrorCode::NotFound, [&] { c.list_namespaces("absent"); });
            rejects(MetadataErrorCode::Conflict, [&] { c.drop_namespace("analytics", "sales", "drop-nonempty"); });
            rejects(MetadataErrorCode::Conflict, [&] { c.drop_catalog("analytics", "drop-nonempty-cat"); });
            rejects(MetadataErrorCode::Conflict, [&] { c.rename_catalog("analytics", "new", "rename-nonempty"); });
            check(scalar(root, "SELECT count(*) FROM ice_reads") == 0, "describe created read pins");
            check(scalar(root, "SELECT count(*) FROM ice_operations") == 3, "description created operation records");
            const auto preview=c.preview_expiration(t,2000000000000,1);
            check(preview.metadata==metadata && preview.expired_snapshots.empty(),"empty-table expiration preview");
            check(scalar(root,"SELECT count(*) FROM ice_operations")==3 && scalar(root,"SELECT count(*) FROM ice_reads")==0,"preview created durable work or a pin");
            rejects(MetadataErrorCode::Validation,[&] {c.preview_expiration(t,0,1);});
            rejects(MetadataErrorCode::Validation,[&] {c.expire_snapshots(t,"bad-policy",metadata,1,0);});
            c.cancel_read_acquisition(t,"late-acquisition");
            c.cancel_read_acquisition(t,"late-acquisition");
            rejects(MetadataErrorCode::Validation,[&] {c.begin_read_transaction(t,"late-acquisition");});
            rejects(MetadataErrorCode::NotFound,[&] {c.abort_read_transaction(t,"never-acquired");});
            check(scalar(root,"SELECT count(*) FROM ice_reads")==0,"cancel-before-begin allocated a pin");
            auto read = c.begin_read_transaction(t, "read-orders");
            check(read.transaction_id == "read-orders" && read.table_id == table_id && read.schema == logical_x,
                  "read transaction snapshot mismatch");
            check(c.begin_read_transaction(t, "read-orders").metadata == read.metadata,
                  "read transaction replay changed snapshot");
            check(scalar(root, "SELECT count(*) FROM ice_reads WHERE read_id='read-orders'") == 0,
                  "caller transaction identity reused as internal pin identity");
            rejects(MetadataErrorCode::Validation, [&] {
                c.begin_read_transaction(t, "read-orders", read.revision + 1);
            });
            c.commit_read_transaction(t, "read-orders");
            c.commit_read_transaction(t, "read-orders");
            rejects(MetadataErrorCode::Validation, [&] { c.begin_read_transaction(t, "read-orders"); });
            rejects(MetadataErrorCode::Validation, [&] { c.abort_read_transaction(t, "read-orders"); });
            c.begin_read_transaction(t, "aborted-read");
            c.abort_read_transaction(t, "aborted-read");
            c.abort_read_transaction(t, "aborted-read");
            rejects(MetadataErrorCode::Validation, [&] { c.commit_read_transaction(t, "aborted-read"); });
            rejects(MetadataErrorCode::NotFound, [&] { c.commit_read_transaction(t, "unknown-read"); });
            c.create_catalog("scratch", "create-scratch");
            auto scratch = c.describe_catalog("scratch");
            c.rename_catalog("scratch", "renamed", "rename-scratch");
            check(c.describe_catalog("renamed").id == scratch.id &&
                  c.describe_catalog("renamed").configuration_version == 2, "rename identity");
            c.drop_catalog("renamed", "drop-scratch");
            // An earlier acknowledged request must not recreate a later-dropped object.
            c.create_catalog("scratch", "create-scratch");
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_catalog("scratch"); });
            // Fail receipt insertion after the directory mutation: both must roll back.
            sql(root, "CREATE TRIGGER reject_management BEFORE INSERT ON ice_management "
                      "WHEN NEW.operation='fault' BEGIN SELECT RAISE(ABORT,'injected receipt failure'); END");
            rejects(MetadataErrorCode::IO, [&] { c.create_namespace("analytics", "rollback", "fault"); });
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_namespace("analytics", "rollback"); });
            sql(root, "DROP TRIGGER reject_management");
            c.create_namespace("analytics", "rollback", "fault");
            c.drop_namespace("analytics", "rollback", "drop-rollback");
            c.drop_namespace("analytics", "rollback", "drop-rollback");
            std::vector<std::string> catalog_names;
            for(const auto &catalog:c.list_catalogs())catalog_names.push_back(catalog.name);
            std::sort(catalog_names.begin(),catalog_names.end());
            check(catalog_names==std::vector<std::string>{"analytics","local"},"catalog listing changed names or multiplicities");
            const LogicalSchema decimal_schema{{7, "amount", {LogicalTypeId::Decimal, 38, 6}, true}};
            const MetadataTable decimal_table{"local", "types", "decimal"};
            const auto decimal_read = c.create(decimal_table, "create-decimal", decimal_schema);
            // Fixed Iceberg TableMetadata::Make assigns fresh column IDs from 1.
            const LogicalSchema published_decimal_schema{{1, "amount", {LogicalTypeId::Decimal, 38, 6}, true}};
            check(decimal_read.schema == published_decimal_schema,
                  "Iceberg fresh field identity changed DECIMAL precision/scale or nullability");
            check(c.describe_table_version(decimal_table, decimal_read.metadata).table.schema == decimal_read.schema,
                  "versioned DECIMAL description changed");
            const auto external_root = root / "external-source";
            fs::create_directories(external_root);
            c.attach_catalog("thirdparty", "iceberg-hadoop-local", external_root.string(), "attach-thirdparty");
            check(c.describe_catalog_v2("thirdparty").kind == "external", "external ownership lost");
            rejects(MetadataErrorCode::Unsupported, [&] {
                c.create({"thirdparty", "default", "illegal"}, "external-create", schema);
            });
            rejects(MetadataErrorCode::Unsupported, [&] {
                c.begin_read_transaction({"thirdparty", "default", "illegal"}, "external-read");
            });
            rejects(MetadataErrorCode::Unsupported,[&] {c.preview_expiration({"thirdparty","default","illegal"},2000000000000,1);});
            rejects(MetadataErrorCode::Unsupported,[&] {c.expire_snapshots({"thirdparty","default","illegal"},"external-expire","unknown",2000000000000,1);});
            check(fs::is_empty(external_root), "external execution rejection changed source");
            c.detach_catalog("thirdparty", "detach-thirdparty");
            MetadataTable partitioned{"local", "fixtures", "partitioned"};
            c.create(partitioned, "partition-fixture", schema);
            auto fixture = c.describe_table(partitioned);
            partition_fixture(root, fixture, c.describe_catalog("local").id);
            auto described = c.describe_table_v2(partitioned);
            check(described.layout.default_spec_id == 7 && described.layout.specs.size() == 2, "historical specs lost");
            const auto &field = described.layout.specs.back().fields.at(0);
            check(field.source_id == 1 && field.field_id == 1000 && field.name == "x_bucket" && field.transform == "bucket[32]", "bucket semantics lost");
            rejects(MetadataErrorCode::Validation, [&] { c.begin_read_transaction(partitioned, "partition-read-rejected"); });
            // Future source transforms remain descriptive, never interpreted by the protocol.
            described.layout.specs.back().fields[0].transform = "future-transform[9]";
            std::ostringstream encoded; metadata_table_description(encoded, described);
            std::istringstream decoded(encoded.str());
            check(metadata_table_description(decoded).layout.specs.back().fields[0].transform == "future-transform[9]", "unknown transform lost");
            std::string malformed = encoded.str();
            auto marker = malformed.find("7 2 0 0 7 1");
            check(marker != std::string::npos, "layout fixture encoding");
            malformed.replace(marker, 1, "8");
            bool invalid = false;
            try { std::istringstream input(malformed); (void)metadata_table_description(input); }
            catch (const std::invalid_argument &) { invalid = true; }
            check(invalid, "missing default spec accepted");

            server.stop(); server.join();
        }
        // Historical managed=false is not an ExternalCatalog connector.
        sql(root, "UPDATE ice_catalogs SET managed=0 WHERE name='analytics'");
        {
            metadata::ServiceFixture service(root);
            NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
            service.install_rpc(server);
            server.start(); MetadataClient c(server.endpoint());
            check(c.describe_catalog("analytics").id == catalog_id, "restart catalog identity");
            auto info = c.describe_table(t);
            check(info.table_id == table_id && info.metadata == metadata && info.schema == logical_x, "restart table identity");
            check_contract(c, t);
            auto compatibility = c.describe_catalog_v2("analytics");
            check(!compatibility.catalog.managed && compatibility.kind == "internal", "legacy ownership changed");
            check(c.describe_table(t).ownership == "external", "legacy table ownership changed");
            check(std::find(compatibility.capabilities.begin(), compatibility.capabilities.end(), "table.create.unpartitioned-v2") == compatibility.capabilities.end(), "read-only ownership gained create");
            check(c.describe_table_v2({"local", "fixtures", "partitioned"}).layout.default_spec_id == 7, "restart lost layout");
            check(c.describe_namespace("analytics", "sales").properties.at("owner") == "finance", "restart properties");
            c.create_catalog("analytics", "create-analytics");
            c.replace_namespace_properties("analytics", "empty", "empty-props", {{"owner", "team a"}});
            check(c.describe_namespace("analytics", "empty").properties.empty(), "old receipt reapplied mutation");
            c.drop_namespace("analytics", "empty", "drop-empty");
            c.drop_catalog("renamed", "drop-scratch");
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_namespace("analytics", "empty"); });
            server.stop(); server.join();
        }
        {
            metadata::ServiceFixture service(root / "managed-types");
            NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / "managed-types");
            service.install_rpc(server);
            server.start();
            MetadataClient c(server.endpoint());
            c.create_namespace("local", "types", "create-types", {});
            for (const auto kind : {LogicalTypeId::TinyInt, LogicalTypeId::SmallInt, LogicalTypeId::UTinyInt,
                                    LogicalTypeId::USmallInt, LogicalTypeId::UInteger, LogicalTypeId::UBigInt}) {
                const auto logical = LogicalType{kind};
                const auto name = "typed_" + std::to_string(static_cast<int>(kind));
                const MetadataTable typed{"local", "types", name};
                const LogicalSchema columns{{7, "value", logical, true}};
                // Iceberg assigns fresh field IDs when creating a table.
                const LogicalSchema published_columns{{1, "value", logical, true}};
                const auto created = c.create(typed, "create-" + name, columns);
                check(created.schema == published_columns &&
                      c.describe_table(typed).schema == published_columns &&
                      c.describe_table_version(typed, created.metadata).table.schema == published_columns,
                      "managed integer Schema lost its logical type");
                check(managed_logical_type(managed_storage_type(logical), managed_type_annotation(logical)) == logical,
                      "managed integer storage mapping changed its logical type");
                c.drop_table(typed, "drop-" + name, created.table_id, created.metadata, "purge");
                await_description_purge(c, "drop-" + name);
            }
            const MetadataTable time_table{"local","types","extended_time"};
            const auto time_created=c.create(time_table,"create-extended-time",{{1,"key",{LogicalTypeId::Time},true}});
            const StorageSchema time_storage{{1,"key",{StorageTypeId::BigInt},true}};
            check(time_created.schema.front().type.kind==LogicalTypeId::Time && time_created.storage_schema==time_storage,
                "managed TIME lost its native microsecond storage description");
            check(c.describe_table_version(time_table,time_created.metadata).table.storage_schema==time_storage,
                "versioned TIME lost physical Schema");
            std::ostringstream time_text;metadata_read(time_text,time_created);
            std::istringstream time_input(time_text.str());
            check(metadata_read(time_input).storage_schema==time_storage,
                "TIME physical Schema was lost in persisted metadata read notation");
            check(protobuf::from_wire(protobuf::to_wire(time_created)).storage_schema==time_storage,
                "TIME physical Schema was lost over RPC");
            for (const auto value : {int64_t{0},int64_t{86400000000LL},int64_t{-1},int64_t{86400000001LL}}) {
                const auto base=c.describe_table(time_table);
                const auto operation="time-range-"+std::to_string(value);
                MetadataWrite write{time_table,operation,operation,base.table_id,base.metadata,
                    false,base.schema_id,base.schema};
                c.begin(write);
                if (value<0 || value>86400000000LL) {
                    rejects(MetadataErrorCode::Validation,[&] {seal_key_write(c,write,value);});
                    c.abort(write);
                } else {
                    seal_key_write(c,write,value);
                    check(c.commit(write).storage_schema==time_storage,"TIME commit changed physical Schema");
                }
            }
            const auto time_base=c.describe_table(time_table);
            const auto time_added=c.add_nullable_column({time_table,"add-time",time_base.table_id,time_base.metadata,
                time_base.schema_id,"another_time",{LogicalTypeId::Time}});
            check(time_added.schema.back().type.kind==LogicalTypeId::Time &&
                time_added.storage_schema.back().type.kind==StorageTypeId::BigInt,
                "TIME schema evolution lost logical or physical type");
            const MetadataTable range_table{"local", "types", "u32_range"};
            const auto range_created = c.create(range_table, "create-u32-range",
                {{1,"key",{LogicalTypeId::UInteger},true}});
            for (const auto value : {int64_t{0}, int64_t{4294967295}, int64_t{-1}, int64_t{4294967296}}) {
                const auto base = c.describe_table(range_table);
                const auto operation = "range-" + std::to_string(value);
                MetadataWrite write{range_table, operation, operation, base.table_id, base.metadata,
                    false, base.schema_id, base.schema};
                c.begin(write);
                if (value < 0 || value > 4294967295LL) {
                    rejects(MetadataErrorCode::Validation, [&] { seal_key_write(c,write,value); });
                    c.abort(write);
                } else {
                    seal_key_write(c,write,value);
                    check(c.commit(write).schema == range_created.schema,
                        "managed range commit lost logical Schema");
                }
            }
            server.stop(); server.join();
        }
        fs::remove_all(root);
        std::cout << "metadata management / RPC / restart / atomic receipt checks passed\n";
    } catch (const std::exception &e) {
        std::cerr << e.what() << " artifacts=" << root << '\n'; return 1;
    }
}
