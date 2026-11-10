#include "cspark/common/startup_trace.hpp"
#include "cspark/common/log_record.hpp"
#include "cspark/client/cluster.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/worker/registration.hpp"
#include "cspark/master/planning.hpp"
#include "cluster.hpp"
#include "worker_host.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/plan/native_query.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/optimizer.hpp"
#include "cspark/native_planning/analysis.hpp"
#include "cspark/native_planning/runtime.hpp"
#include "cspark/table/table.hpp"
#include "cspark/table/scan.hpp"
#include "cspark/catalog/metadata_client.hpp"
#include "cspark/transaction/internal.hpp"
#include "cspark/cli/internal_execution.hpp"
#include <set>
#include "cspark/storage/immutable_file.hpp"
#include "cspark/storage/storage.hpp"
#include <charconv>
#include <cstdlib>
#include <csignal>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <thread>
#include <unistd.h>

namespace {
namespace fs=std::filesystem;
volatile std::sig_atomic_t stopped=0;
void stop(int) { stopped=1; }
void wait_for_stop() {
    std::signal(SIGINT,stop); std::signal(SIGTERM,stop);
    while (!stopped) std::this_thread::sleep_for(std::chrono::milliseconds(100));
}
void require(bool ok,const std::string &message) { if (!ok) throw std::invalid_argument(message); }
cspark::Endpoint bind_endpoint(const std::string &s) {
    if (s.size()>2 && s.substr(s.size()-2)==":0") {
        auto endpoint=cspark::Endpoint::parse(s.substr(0,s.size()-1)+"1"); endpoint.port=0; return endpoint;
    }
    return cspark::Endpoint::parse(s);
}
std::string qtext(const std::string &s) { std::ostringstream out; out<<std::quoted(s); return out.str(); }
struct Status { std::string state,detail,key,sha256; uint64_t bytes=0; };
Status status(const cspark::Endpoint &coordinator,const std::string &id) {
    const auto value=cspark::ClusterClient(coordinator,3000).query_artifact(id);
    return {value.state(),value.detail(),value.key(),value.sha256(),value.bytes()};
}
void download(const cspark::Endpoint &coordinator,const Status &s,const fs::path &destination) {
    require(s.state=="succeeded","query is "+s.state+": "+s.detail);
    require(!fs::exists(destination),"result destination already exists");
    cspark::NetworkClient(coordinator,30000).download(s.key,s.bytes,destination);
    require(cspark::fingerprint_local_file(destination).sha256==s.sha256,"result checksum mismatch");
    std::cout<<"result="<<fs::absolute(destination)<<'\n';
}
}
void wait_for_worker_shutdown() { wait_for_stop(); }

bool run_cluster_cli(int argc,char **argv) {
    if (argc<2) return false;
    const std::string command=argv[1];
    if (command=="coordinator-serve") {
        (void)cspark::query_result_storage_root();
        require(argc>=6 && (argc-4)%2==0,"coordinator-serve HOST:PORT ROOT --shared-table NAME=FILE | --object-table NAME=URI | --catalog-table NAME=TABLE | --internal-table NAME=TABLE --catalog ENDPOINT --internal-warehouse ROOT [--frontend-role ROLE] [--join-strategy auto|shuffle|broadcast-right] [--exchange-reuse on|off] [--reuse-hash-partitioning on|off] [--auto-broadcast on|off] [--auto-broadcast-threshold-bytes N] [--aqe on|off] [--aqe-rule NAME=on|off] [--result-retain-concurrency 1..4] [--task-result-metadata on|off] [--task-definition-reuse on|off] [--broadcast-metadata-reuse on|off]");
        const auto bind=bind_endpoint(argv[2]);std::string advertise=bind.host;
        cspark::NetworkOptions execution_options;int member_lease_ms=60000;
        cspark::NativeOptimizerOptions native_optimizer;
        cspark::JoinStrategy strategy=cspark::JoinStrategy::Auto;bool strategy_set=false;bool auto_broadcast=true;bool reuse_hash_partitioning=true;bool exchange_reuse=true;bool state_aggregates=true;
        int64_t auto_broadcast_threshold_bytes=10*1024*1024;
        cspark::TableCatalog tables;std::map<std::string,std::string> catalog_tables;
        std::map<std::string,std::vector<std::string>> object_tables;
        std::optional<cspark::Endpoint> catalog_endpoint;bool iceberg_metadata=false;
        std::set<std::string> internal_tables;fs::path internal_warehouse;
        fs::path extensions=".deps/duckdb_extensions";cspark::QueryConsumptionOptions consumption;std::set<std::string> roles;
        for(int i=4;i<argc;i+=2) {
            const std::string option=argv[i],value=argv[i+1];
            if(option=="--advertise-host")advertise=value;
            else if(option=="--exchange-reuse") {
                require(value=="on" || value=="off","--exchange-reuse requires on|off");
                exchange_reuse=value=="on";
            }
            else if(option=="--reuse-hash-partitioning") {
                require(value=="on" || value=="off","--reuse-hash-partitioning requires on|off");
                reuse_hash_partitioning=value=="on";
            }
            else if(option=="--state-aggregates") {
                require(value=="on" || value=="off","--state-aggregates requires on|off");
                state_aggregates=value=="on";
            }
            else if(option=="--auto-broadcast") {
                require(value=="on" || value=="off","--auto-broadcast requires on|off");
                auto_broadcast=value=="on";
            }
            else if(option=="--auto-broadcast-threshold-bytes") {
                size_t parsed=0;
                auto_broadcast_threshold_bytes=std::stoll(value,&parsed);
                require(parsed==value.size(),"--auto-broadcast-threshold-bytes requires an integer byte count");
            }
            else if(option=="--native-optimizer-rule") {
                const auto equal=value.find('=');require(equal!=std::string::npos,"--native-optimizer-rule requires NAME=on|off");
                const auto state=value.substr(equal+1);require(state=="on" || state=="off","--native-optimizer-rule requires NAME=on|off");
                cspark::set_native_optimizer_rule(native_optimizer,value.substr(0,equal),state=="on");
            }
            else if(option=="--join-strategy") {
                require(!strategy_set && (value=="auto" || value=="shuffle" || value=="broadcast-right"),"--join-strategy requires auto|shuffle|broadcast-right and may occur once");
                strategy_set=true;strategy=value=="shuffle"?cspark::JoinStrategy::Shuffle:value=="broadcast-right"?cspark::JoinStrategy::BroadcastRight:cspark::JoinStrategy::Auto;
            }
        else if (option == "--aqe-rule") {
            const auto equal = value.find('=');
            if (equal == std::string::npos || (value.substr(equal+1) != "on" && value.substr(equal+1) != "off"))
                throw std::invalid_argument("--aqe-rule requires NAME=on|off");
            cspark::set_adaptive_rule(execution_options.aqe_rules, value.substr(0,equal), value.substr(equal+1)=="on");
        }
            else if(option=="--aqe"){require(value=="on" || value=="off","--aqe requires on or off");execution_options.aqe_enabled=value=="on";}
            else if(option=="--catalog")catalog_endpoint=cspark::Endpoint::parse(value);
            else if(option=="--metadata"){catalog_endpoint=cspark::Endpoint::parse(value);iceberg_metadata=true;}
            else if(option=="--internal-warehouse")internal_warehouse=fs::absolute(value).lexically_normal();
            else if(option=="--extensions")extensions=fs::absolute(value);
            else if(option=="--broadcast-metadata-reuse") {
                require(value=="on" || value=="off","broadcast metadata reuse must be on|off");execution_options.broadcast_metadata_reuse=value=="on";
            }
            else if(option=="--task-definition-reuse") {
                require(value=="on" || value=="off","task definition reuse must be on|off");execution_options.task_definition_reuse=value=="on";
            }
            else if(option=="--task-result-metadata") {
                require(value=="on" || value=="off","task result metadata must be on|off");execution_options.task_result_metadata=value=="on";
            }
            else if(option=="--result-retain-concurrency") {
                uint32_t count=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),count);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && count>=1 && count<=4,
                    "result retain concurrency must be 1..4");execution_options.result_retention_concurrency=count;
            }
            else if(option=="--task-timeout-ms" || option=="--admission-timeout-ms"){
                int timeout=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),timeout);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && timeout>0 && timeout<=3600000,"Coordinator timeout must be 1..3600000 ms");
                if(option=="--task-timeout-ms")execution_options.task_timeout_ms=timeout;else execution_options.admission_timeout_ms=timeout;
            }
            else if(option=="--member-lease-ms") {
                const auto parsed=std::from_chars(value.data(),value.data()+value.size(),member_lease_ms);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && member_lease_ms>=500 && member_lease_ms<=3600000,"member lease must be 500..3600000 ms");
            }
            else if(option=="--consumer-lease-ms"){int lease=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),lease);require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && lease>=2000,"consumer lease must be at least 2000 ms");consumption.lease_ms=lease;}
            else if(option=="--frontend-role"){require(!value.empty(),"empty frontend role");roles.insert(value);}
            else {
                require(option=="--shared-table" || option=="--object-table" || option=="--catalog-table" || option=="--internal-table","unknown Coordinator option; use --shared-table for local files or --object-table for exact remote URIs");
                const auto equal=value.find('=');require(equal!=std::string::npos && equal>0 && equal+1<value.size(),"expected NAME=SOURCE");
                const auto name=value.substr(0,equal),source=value.substr(equal+1);
                if(option=="--shared-table"){
                    require(!catalog_tables.count(name) && !object_tables.count(name),"duplicate source");
                    tables[name].files.push_back(fs::absolute(source));
                }
                else if(option=="--object-table") {
                    require(!tables.count(name) && !catalog_tables.count(name),"duplicate source");
                    require(source.rfind("s3://",0)==0 || source.rfind("hdfs://",0)==0,"object table requires s3:// or hdfs:// URI");
                    object_tables[name].push_back(source);
                }
                else {require(!tables.count(name) && !object_tables.count(name) && catalog_tables.emplace(name,source).second,"duplicate source");if(option=="--internal-table")internal_tables.insert(name);}
            }
        }
        if(roles.empty())roles.insert("postgres");
        require(!tables.empty() || !catalog_tables.empty() || !object_tables.empty(),"missing registered sources");
        require(catalog_tables.empty() || bool(catalog_endpoint),"Catalog tables require --catalog");
        require(internal_tables.empty() || (!iceberg_metadata && !internal_warehouse.empty()),"internal tables require --catalog and --internal-warehouse");
        std::shared_ptr<cspark::InternalTransactionCleanup> transaction_cleanup;
        if (!internal_tables.empty()) transaction_cleanup = std::make_shared<cspark::InternalTransactionCleanup>(*catalog_endpoint, internal_warehouse);
        for(auto &entry:tables)entry.second=cspark::discover_shared_parquet_table(entry.second.files);
        for(const auto &entry:object_tables) {
            const auto &uris=entry.second;
            const bool s3=uris.front().rfind("s3://",0)==0;
            for(const auto &uri:uris)require((uri.rfind("s3://",0)==0)==s3,"mixed storage schemes within object table");
            std::unique_ptr<cspark::FileIO> io;
            if(s3)io=std::make_unique<cspark::S3FileIO>(extensions);
            else {
                const auto env=[](const char *key){const auto value=std::getenv(key);return std::string(value?value:"");};
                io=std::make_unique<cspark::HdfsFileIO>(extensions,env("CSPARK_HDFS_ENDPOINT"),env("CSPARK_HDFS_AUTHORITY"),env("CSPARK_HDFS_USER"));
            }
            tables.emplace(entry.first,cspark::discover_object_parquet_table(uris,*io));
        }
        const auto authorize=[roles](const std::string &principal){require(roles.count(principal),"frontend role not authorized");};
        enum class SourceAccess { Describe, Read };
        const auto resolve=[tables,catalog_tables,catalog_endpoint,extensions,iceberg_metadata,internal_tables](const std::string &name,const std::optional<cspark::SourceSnapshot> &snapshot,SourceAccess access) {
            const auto revision=snapshot?std::optional<int64_t>(snapshot->catalog_revision):std::nullopt;
            const auto local=tables.find(name);
            if(local!=tables.end()){require(!revision,"local source cannot have Catalog revision");return local->second;}
            const auto remote=catalog_tables.find(name);require(remote!=catalog_tables.end(),"unregistered source");
            if(internal_tables.count(name)){cspark::CatalogClient catalog(*catalog_endpoint);return cspark::InternalTableFormat{}.plan(catalog.load(remote->second,revision),cspark::LocalFileIO{}).table;}
            if(iceberg_metadata){
                const auto &s=remote->second;auto a=s.find('.'),b=s.find('.',a==s.npos?0:a+1);require(a!=s.npos&&b!=s.npos,"metadata registration requires CATALOG.NAMESPACE.TABLE");
                cspark::MetadataClient client(*catalog_endpoint);cspark::MetadataTable id{s.substr(0,a),s.substr(a+1,b-a-1),s.substr(b+1)};
                if(access==SourceAccess::Describe){
                    const auto description=snapshot?client.describe_table_version(id,snapshot->metadata_uri).table:client.describe_table(id);cspark::TableDefinition result;result.schema=description.schema;
                    result.snapshot=cspark::SourceSnapshot{description.table_id,description.revision,description.metadata,description.snapshot};return result;
                }
                const auto transaction_id="resident-tx-"+std::to_string(getpid())+"-"+std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
                auto read=client.begin_read_transaction(id,transaction_id,revision.value_or(0));cspark::TableDefinition result;result.schema=read.schema;result.empty_source=read.files.empty();for(const auto &file:read.files)result.files.emplace_back(file);
                result.snapshot=cspark::SourceSnapshot{read.table_id,read.revision,read.metadata,read.snapshot};return result;
            }
            cspark::CatalogClient catalog(*catalog_endpoint);cspark::LocalFileIO io;cspark::IcebergTableFormat format(extensions);
            return cspark::ScanPlanner(catalog,format,io).plan(remote->second,revision).table;
        };
        std::vector<cspark::ClusterCatalogSource> source_catalogs;
        if(iceberg_metadata)for(const auto &entry:catalog_tables)
            source_catalogs.push_back({entry.first,catalog_endpoint->str(),entry.second});
        const auto fixed_sources = [resolve,authorize](const cspark::NativeQuery &plan,const std::string &principal,SourceAccess access,const cspark::PlanningCheck &check_cancelled = {}) {
                if(check_cancelled)check_cancelled();
                authorize(principal);
                return cspark::resolve_native_sources(plan,[&](const auto &name,const auto &snapshot) {
                    return resolve(name,snapshot,access);
                },check_cancelled);
            };
        auto planning_runtime=std::make_shared<cspark::NativePlanningRuntime>(native_optimizer);
        const bool adaptive_coalesce = execution_options.aqe_enabled && execution_options.aqe_rules.coalesce;
        const auto lower = [planning_runtime,fixed_sources,strategy,native_optimizer,auto_broadcast,auto_broadcast_threshold_bytes,adaptive_coalesce,reuse_hash_partitioning,exchange_reuse,state_aggregates](const cspark::NativeQuery &plan,uint32_t partitions,const std::string &principal,const cspark::PlanningCheck &check_cancelled) {
                const auto fixed=[&] { cspark::StartupTrace timing("master","query.fixed_sources");
                    return fixed_sources(plan,principal,SourceAccess::Read,check_cancelled); }();
                auto native_options=cspark::native_entry_options(strategy,native_optimizer);
                native_options.runtime=planning_runtime;
                native_options.auto_broadcast=auto_broadcast;
                native_options.state_aggregates=state_aggregates;
                native_options.reuse_hash_partitioning=reuse_hash_partitioning;
                native_options.exchange_reuse=exchange_reuse;
                native_options.adaptive_coalesce=adaptive_coalesce;
                native_options.auto_broadcast_threshold_bytes=auto_broadcast_threshold_bytes;
                check_cancelled();
                return cspark::compile_native_query(plan,fixed,partitions,native_options);
            };
        cspark::ClusterQueryService service(bind,advertise,argv[3],execution_options,member_lease_ms,
            lower,consumption,[resolve,authorize](const std::vector<std::string> &names,const std::string &principal) {
                authorize(principal);std::vector<cspark::SourceBinding> bindings;
                for(const auto &name:names)bindings.push_back(cspark::source_binding(name,resolve(name,{},SourceAccess::Describe)));
                return bindings;
            },std::move(source_catalogs),
            [lower,authorize,internal_tables,catalog_tables,catalog_endpoint,internal_warehouse,transaction_cleanup]
            (const cspark::StatementPlan &statement,uint32_t partitions,const std::string &principal,const std::string &operation,const cspark::PlanningCheck &check_cancelled) {
                check_cancelled();authorize(principal);cspark::validate_statement(statement);
                const auto &target=*statement.insert_target;
                if(!internal_tables.count(target.source_name))throw cspark::ClusterQueryError("0A000","INSERT target is not a registered internal table");
                cspark::CatalogClient catalog(*catalog_endpoint);
                check_cancelled();
                const auto base=catalog.load(catalog_tables.at(target.source_name),target.snapshot->catalog_revision);
                require(base.table_id==target.snapshot->table_id && base.metadata_uri==target.snapshot->metadata_uri &&
                        base.schema==target.source_schema && base.revision==target.snapshot->snapshot_id,"fixed INSERT target changed");
                check_cancelled();
                cspark::InternalTableFormat{}.plan(base,cspark::LocalFileIO{});
                check_cancelled();
                auto plan=lower(statement.query,partitions,principal,check_cancelled);
                check_cancelled();
                cspark::append_internal_table_sink(plan,base.schema);
                return cspark::PreparedClusterWrite{std::move(plan),
                    [base,operation,catalog_endpoint,internal_warehouse,transaction_cleanup](const std::vector<cspark::ResultManifest> &selected,const std::string &query) {
                        cspark::CatalogClient client(*catalog_endpoint);cspark::InternalTransaction tx(client,internal_warehouse);
                        cspark::InternalWrite write{operation,query,cspark::InternalWriteMode::Append,base,{}};
                        uint64_t rows=0;
                        for(const auto &m:selected){
                            require(m.outputs.size()==1,"internal INSERT requires one terminal file per Task");const auto &f=m.outputs.front();
                            require(f.rows<=UINT64_MAX-rows,"INSERT row count overflow");rows+=f.rows;
                            const auto digest=cspark::fingerprint_local_file(f.path);require(digest.bytes==f.bytes,"INSERT output changed");
                            write.selected.push_back({m.identity,{f.path.string(),f.rows,digest}});
                        }
                        try {
                            tx.prepare_for_commit(write);
                            cspark::CatalogSnapshot committed;
                            try {committed=tx.commit(operation);}
                            catch(const cspark::NetworkError &){committed=tx.commit(operation);}
                            return cspark::WriteResult{operation,committed.table_id,committed.metadata_uri,rows,committed.revision};
                        } catch(const cspark::CatalogConflict &e){transaction_cleanup->wake();throw cspark::ClusterQueryError("40001",std::string(e.what())+"; operation="+operation);}
                        catch(const std::exception &e){transaction_cleanup->wake();throw cspark::ClusterQueryError("08007",std::string("internal INSERT not confirmed; operation=")+operation+"; "+e.what());}
                    }};
            },[planning_runtime,fixed_sources](const cspark::NativeAnalysisRequest &request,const std::string &principal) {
                return cspark::analyze_native_query(request,fixed_sources(request.query,principal,SourceAccess::Describe),planning_runtime);
            });
        cspark::write_log_line(std::cout,"coordinator="+service.endpoint().str(),true);
        wait_for_stop(); return true;
    }
    if (command=="join-worker") {
        require(argc>=5 && (argc-5)%2==0,"join-worker COORDINATOR HOST:PORT ROOT [--advertise-host HOST] [--heartbeat-ms MS]");
        const auto bind=bind_endpoint(argv[3]);std::string advertise=bind.host;int heartbeat_ms=10000;
        for (int i=5;i<argc;i+=2) {
            const std::string option=argv[i],value=argv[i+1];
            if (option=="--advertise-host") advertise=value;
            else if (option=="--heartbeat-ms") {
                const auto parsed=std::from_chars(value.data(),value.data()+value.size(),heartbeat_ms);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && heartbeat_ms>=50 && heartbeat_ms<=60000,"heartbeat must be 50..60000 ms");
            } else throw std::invalid_argument("unknown Worker membership option");
        }
        auto worker = make_registered_worker(bind,advertise,argv[4]);
        worker->set_cluster_registration(""); worker->start();
        cspark::WorkerRegistration registration(cspark::Endpoint::parse(argv[2]),*worker,heartbeat_ms);
        cspark::write_log_line(std::cout,"worker="+worker->endpoint().str()+" id="+worker->worker_id()+" incarnation="+worker->incarnation(),true);
        wait_for_stop(); return true;
    }
    if (command.rfind("cluster-",0)!=0) return false;
    require(argc>=3,"missing Coordinator endpoint"); const auto coordinator=cspark::Endpoint::parse(argv[2]);
    if (command=="cluster-diagnostics") {
        require(argc==3,"cluster-diagnostics COORDINATOR"); std::cout<<cspark::ClusterClient(coordinator,3000).diagnostics()<<'\n';
    } else if (command=="cluster-members") {
        require(argc==3,"cluster-members COORDINATOR");
        auto value=cspark::ClusterClient(coordinator,3000).call<cspark::wire::MembersResponse>(cspark::wire::Empty{},&cspark::wire::Cluster::Stub::Members);
        std::cout<<"CSPARK_MEMBERS 1 "<<value.members_size();
        for(const auto &m:value.members())std::cout<<'\n'<<qtext(m.worker_id())<<' '<<qtext(m.incarnation())<<' '<<qtext(m.registration())<<' '
            <<qtext(m.endpoint().host()+":"+std::to_string(m.endpoint().port()))<<' '<<m.state()<<' '<<m.slots()<<' '<<m.threads()<<' '<<m.memory_bytes()<<' '<<m.reserved()<<' '<<m.occupied();
        std::cout<<'\n';
    } else if (command=="cluster-drain" || command=="cluster-resume" || command=="cluster-cancel" || command=="cluster-release") {
        require(argc==4,"expected endpoint and ID");
        cspark::ClusterClient client(coordinator,3000);
        if(command=="cluster-drain" || command=="cluster-resume") {
            cspark::wire::DrainWorkerRequest request;request.set_worker_id(argv[3]);request.set_enabled(command=="cluster-drain");
            std::cout<<client.call<cspark::wire::Ack>(request,&cspark::wire::Cluster::Stub::DrainWorker).state()<<'\n';
        } else if(command=="cluster-release"){client.release_query(argv[3]);std::cout<<"released\n";}
        else std::cout<<(client.cancel_query(argv[3])?"accepted":"terminal")<<'\n';
    } else if (command=="cluster-status") {
        require(argc==4,"cluster-status COORDINATOR QUERY_ID"); auto value=status(coordinator,argv[3]);std::cout<<"CSPARK_QUERY 1 "<<value.state<<' '<<qtext(value.detail)<<' '<<qtext(value.key)<<' '<<value.bytes<<' '<<qtext(value.sha256)<<'\n';
    } else if (command=="cluster-result") {
        require(argc==5,"cluster-result COORDINATOR QUERY_ID NEW_FILE"); download(coordinator,status(coordinator,argv[3]),argv[4]);
    } else if (command=="cluster-submit" || command=="cluster-sql") {
        const int first_option=command=="cluster-sql"?4:3;
        require(argc>=first_option+4 && (argc-first_option)%2==0,"cluster-submit COORDINATOR --native-query FILE --principal ROLE [--partitions N]; cluster-sql COORDINATOR NEW_JOB --native-query FILE --principal ROLE");
        std::string principal; fs::path bound_path; uint32_t partitions=2;
        for (int i=first_option;i<argc;i+=2) {
            const std::string key=argv[i],value=argv[i+1];
            if(key=="--native-query" && bound_path.empty()) bound_path=value;
            else if(key=="--principal" && principal.empty()) principal=value;
            else if (key=="--partitions") {
                const auto p=std::from_chars(value.data(),value.data()+value.size(),partitions);
                require(p.ec==std::errc{} && p.ptr==value.data()+value.size() && partitions>0 && partitions<=10000,"invalid partitions");
            } else throw std::invalid_argument("unknown query option");
        }
        require(!bound_path.empty() && !principal.empty(),"native query and principal required");
        const auto query=cspark::read_native_query(bound_path);
        fs::path destination;
        if (command=="cluster-sql") {
            const auto job=fs::absolute(argv[3]); require(fs::create_directory(job),"job directory already exists");
            destination=job/"result.parquet";
        }
        cspark::ClusterClient client(coordinator,3000);
        const auto id=client.submit_plan(partitions,principal,query);
        std::cout<<"accepted query_id="<<id<<std::endl;
        if (command=="cluster-sql") {
            while (true) {
                const auto current=client.wait_query(id,1000);
                if (current.state=="succeeded") { download(coordinator,status(coordinator,id),destination); break; }
                if (current.state=="failed" || current.state=="cancelled") throw std::runtime_error(current.state+": "+current.message);
            }
        }
    } else return false;
    return true;
}
