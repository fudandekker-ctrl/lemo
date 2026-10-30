#include "cspark/client/cluster.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/worker/registration.hpp"
#include "cspark/master/planning.hpp"
#include "cluster.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/frontend/sql.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/optimizer.hpp"
#include "cspark/native_planning/adaptive.hpp"
#include "cspark/native_planning/analysis.hpp"
#include "cspark/table/table.hpp"
#include "cspark/table/scan.hpp"
#include "cspark/catalog/metadata_client.hpp"
#include "cspark/transaction/internal.hpp"
#include "cspark/cli/internal_execution.hpp"
#include <set>
#include "cspark/storage/immutable_file.hpp"
#include <charconv>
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
        require(argc>=6 && (argc-4)%2==0,"coordinator-serve HOST:PORT ROOT --table NAME=FILE | --shared-table NAME=FILE | --catalog-table NAME=TABLE | --internal-table NAME=TABLE --catalog ENDPOINT --internal-warehouse ROOT [--frontend-role ROLE] [--sql-compat on] [--join-strategy auto|shuffle|broadcast-right] [--aqe on|off] [--projection-normalization on|off] [--aqe-rule NAME=on|off]");
        const auto bind=bind_endpoint(argv[2]);std::string advertise=bind.host;
        cspark::NetworkOptions execution_options;int member_lease_ms=60000;
        cspark::RelationalOptimizerOptions optimizer;
        cspark::NativeOptimizerOptions native_optimizer;
        std::set<std::string> explicit_legacy_optimizer;
        cspark::JoinStrategy strategy=cspark::JoinStrategy::Auto;bool strategy_set=false;
        std::set<std::string> shared_tables;
        cspark::TableCatalog tables;std::map<std::string,std::string> catalog_tables;
        std::optional<cspark::Endpoint> catalog_endpoint;bool iceberg_metadata=false;
        std::set<std::string> internal_tables;fs::path internal_warehouse;
        fs::path extensions=".deps/duckdb_extensions";cspark::QueryConsumptionOptions consumption;cspark::ScanPlanningOptions scan;bool sql_compat=false;std::set<std::string> roles;
        for(int i=4;i<argc;i+=2) {
            const std::string option=argv[i],value=argv[i+1];
            if(option=="--advertise-host")advertise=value;
            else if(option=="--optimizer-rule") {
                const auto equal=value.find('=');require(equal!=std::string::npos,"--optimizer-rule requires NAME=on|off");
                const auto state=value.substr(equal+1);require(state=="on" || state=="off","--optimizer-rule requires NAME=on|off");
                cspark::set_optimizer_rule(optimizer,value.substr(0,equal),state=="on");
                explicit_legacy_optimizer.insert(value.substr(0,equal));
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
            else if(option=="--projection-normalization"){require(value=="on" || value=="off","--projection-normalization requires on or off");optimizer.projection_normalization=value=="on";explicit_legacy_optimizer.insert("projection-normalization");}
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
            else if(option=="--result-staging-bytes"){uint64_t bytes=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),bytes);require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size(),"invalid result staging byte capacity");consumption.result_staging_bytes=bytes;}
            else if(option=="--scan-max-bytes" || option=="--scan-open-cost-bytes" || option=="--scan-min-partitions") {
                uint64_t bytes=0;const auto parsed=std::from_chars(value.data(),value.data()+value.size(),bytes);
                require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size() && (option!="--scan-min-partitions" || bytes<=10000),"invalid scan planning option");
                if(option=="--scan-max-bytes")scan.max_partition_bytes=bytes;
                else if(option=="--scan-open-cost-bytes")scan.open_cost_bytes=bytes;
                else scan.minimum_partitions=static_cast<uint32_t>(bytes);
            }
            else if(option=="--frontend-role"){require(!value.empty(),"empty frontend role");roles.insert(value);}
            else if(option=="--sql-compat"){require(value=="on","--sql-compat requires on");sql_compat=true;}
            else {
                require(option=="--table" || option=="--shared-table" || option=="--catalog-table" || option=="--internal-table","unknown Coordinator option");
                const auto equal=value.find('=');require(equal!=std::string::npos && equal>0 && equal+1<value.size(),"expected NAME=SOURCE");
                const auto name=value.substr(0,equal),source=value.substr(equal+1);
                if(option=="--table" || option=="--shared-table"){
                    require(!catalog_tables.count(name),"duplicate source");
                    require(!tables.count(name) || (shared_tables.count(name)!=0)==(option=="--shared-table"),"mixed local/shared table source");
                    if(option=="--shared-table")shared_tables.insert(name);
                    tables[name].files.push_back(fs::absolute(source));
                }
                else {require(!tables.count(name) && catalog_tables.emplace(name,source).second,"duplicate source");if(option=="--internal-table")internal_tables.insert(name);}
            }
        }
        if(roles.empty())roles.insert("postgres");
        require(!tables.empty() || !catalog_tables.empty(),"missing registered sources");
        require(catalog_tables.empty() || bool(catalog_endpoint),"Catalog tables require --catalog");
        require(internal_tables.empty() || (!iceberg_metadata && !internal_warehouse.empty()),"internal tables require --catalog and --internal-warehouse");
        scan.validate();
        require(!sql_compat || shared_tables.empty(),"shared tables require the typed frontend");
        for(auto &entry:tables)entry.second=shared_tables.count(entry.first) ?
            cspark::discover_shared_parquet_table(entry.second.files) :
            cspark::discover_parquet_table(entry.second.files);
        const auto authorize=[roles](const std::string &principal){require(roles.count(principal),"frontend role not authorized");};
        const auto resolve=[tables,catalog_tables,catalog_endpoint,extensions,iceberg_metadata,internal_tables](const std::string &name,std::optional<int64_t> revision) {
            const auto local=tables.find(name);
            if(local!=tables.end()){require(!revision,"local source cannot have Catalog revision");return local->second;}
            const auto remote=catalog_tables.find(name);require(remote!=catalog_tables.end(),"unregistered source");
            if(internal_tables.count(name)){cspark::CatalogClient catalog(*catalog_endpoint);return cspark::InternalTableFormat{}.plan(catalog.load(remote->second,revision),cspark::LocalFileIO{}).table;}
            if(iceberg_metadata){
                const auto &s=remote->second;auto a=s.find('.'),b=s.find('.',a==s.npos?0:a+1);require(a!=s.npos&&b!=s.npos,"metadata registration requires CATALOG.NAMESPACE.TABLE");
                cspark::MetadataClient client(*catalog_endpoint);cspark::MetadataTable id{s.substr(0,a),s.substr(a+1,b-a-1),s.substr(b+1)};
                const auto read_id="resident-"+std::to_string(getpid())+"-"+std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
                auto read=client.acquire(id,read_id,revision.value_or(0));cspark::TableDefinition result;result.schema=read.schema;result.empty_source=read.files.empty();for(const auto &file:read.files)result.files.emplace_back(file);
                result.snapshot=cspark::SourceSnapshot{read.table_id,read.revision,read.metadata,read.snapshot};return result;
            }
            cspark::CatalogClient catalog(*catalog_endpoint);cspark::LocalFileIO io;cspark::IcebergTableFormat format(extensions);
            return cspark::ScanPlanner(catalog,format,io).pin(remote->second,revision).table;
        };
        cspark::ClusterCompiler compiler;
        if(sql_compat) {
            require(explicit_legacy_optimizer.empty(),"legacy optimizer rules are not supported for native SQL; use --native-optimizer-rule");
            require(catalog_tables.empty(),"SQL compatibility compiler only supports explicit local tables");
            compiler=[tables,scan,native_optimizer,strategy](const std::string &sql,uint32_t partitions){return cspark::CompiledQuery(cspark::compile_native_entry(cspark::bind_sql(sql,tables),tables,partitions,cspark::native_entry_options(strategy,scan,native_optimizer)));};
        }
        std::vector<cspark::ClusterCatalogSource> source_catalogs;
        if(iceberg_metadata)for(const auto &entry:catalog_tables)
            source_catalogs.push_back({entry.first,catalog_endpoint->str(),entry.second});
        const auto fixed_sources = [resolve,authorize](const cspark::BoundPlan &plan,const std::string &principal) {
                authorize(principal);cspark::TableCatalog fixed;
                const auto add=[&](const std::string &name,const std::optional<cspark::SourceSnapshot> &snapshot) {
                    const auto table=resolve(name,snapshot?std::optional<int64_t>(snapshot->catalog_revision):std::nullopt);
                    fixed.emplace(name,table);
                };
                if(const auto *relations=cspark::bound_relations(plan))for(const auto &relation:*relations)add(relation.table,relation.definition.snapshot);
                else add(plan.source_name,plan.snapshot);
                return fixed;
            };
        const auto lower = [fixed_sources,scan,strategy,native_optimizer,explicit_legacy_optimizer](const cspark::BoundPlan &plan,uint32_t partitions,const std::string &principal) {
                const auto fixed=fixed_sources(plan,principal);
                if(plan.native_query){
                    require(explicit_legacy_optimizer.empty(),"legacy optimizer rules are not supported for native planning; use --native-optimizer-rule for fixed DuckDB rules");
                    const auto native_options=cspark::native_entry_options(strategy,scan,native_optimizer);
                    return cspark::CompiledQuery(cspark::compile_native_entry(plan,fixed,partitions,native_options));
                }
                throw std::invalid_argument("normal cluster execution requires native query; historical saved plans are not executable by this service");
            };
        execution_options.native_adaptive_inspector = cspark::inspect_native_adaptive_join;
        if (strategy == cspark::JoinStrategy::Shuffle) execution_options.aqe_rules.broadcast = false;
        cspark::ClusterQueryService service(bind,advertise,argv[3],std::move(compiler),execution_options,member_lease_ms,
            lower,consumption,[resolve,authorize](const std::vector<std::string> &names,const std::string &principal) {
                authorize(principal);std::vector<cspark::BoundPlan> bindings;
                for(const auto &name:names)bindings.push_back(cspark::source_binding(name,resolve(name,{})));
                return bindings;
            },std::move(source_catalogs),
            [lower,authorize,internal_tables,catalog_tables,catalog_endpoint,internal_warehouse]
            (const cspark::StatementPlan &statement,uint32_t partitions,const std::string &principal,const std::string &operation) {
                authorize(principal);cspark::validate_statement(statement);
                const auto &target=*statement.insert_target;
                if(!internal_tables.count(target.source_name))throw cspark::ClusterQueryError("0A000","INSERT target is not a registered internal table");
                cspark::CatalogClient catalog(*catalog_endpoint);
                const auto base=catalog.load(catalog_tables.at(target.source_name),target.snapshot->catalog_revision);
                require(base.table_id==target.snapshot->table_id && base.metadata_uri==target.snapshot->metadata_uri &&
                        base.schema==target.source_schema && base.revision==target.snapshot->snapshot_id,"fixed INSERT target changed");
                cspark::InternalTableFormat{}.plan(base,cspark::LocalFileIO{});
                auto plan=lower(statement.query,partitions,principal).plan;
                cspark::append_internal_table_sink(plan,base.schema);
                return cspark::PreparedClusterWrite{std::move(plan),
                    [base,operation,catalog_endpoint,internal_warehouse](const std::vector<cspark::ResultManifest> &selected,const std::string &query) {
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
                            tx.prepare(write);tx.seal(operation);
                            cspark::CatalogSnapshot committed;
                            try {committed=tx.commit(operation);}
                            catch(const cspark::NetworkError &){committed=tx.commit(operation);}
                            return cspark::WriteResult{operation,committed.table_id,committed.metadata_uri,rows,committed.revision};
                        } catch(const cspark::CatalogConflict &e){throw cspark::ClusterQueryError("40001",std::string(e.what())+"; operation="+operation);}
                        catch(const std::exception &e){throw cspark::ClusterQueryError("08007",std::string("internal INSERT not confirmed; operation=")+operation+"; "+e.what());}
                    }};
            },[fixed_sources](const cspark::NativeAnalysisRequest &request,const std::string &principal) {
                return cspark::analyze_native_query(request,fixed_sources(request.query,principal));
            });
        std::cout<<"coordinator="<<service.endpoint().str()<<std::endl;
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
        cspark::WorkerServer worker(bind,advertise,argv[4]);
        worker.set_cluster_registration(""); worker.start();
        cspark::WorkerRegistration registration(cspark::Endpoint::parse(argv[2]),worker,heartbeat_ms);
        std::cout<<"worker="<<worker.endpoint().str()<<" id="<<worker.worker_id()<<" incarnation="<<worker.incarnation()<<std::endl;
        wait_for_stop(); return true;
    }
    if (command.rfind("cluster-",0)!=0 || command=="cluster-aggregate" || command=="cluster-join") return false;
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
        require(argc==4,"cluster-status COORDINATOR REQUEST_ID"); auto value=status(coordinator,argv[3]);std::cout<<"CSPARK_QUERY 1 "<<value.state<<' '<<qtext(value.detail)<<' '<<qtext(value.key)<<' '<<value.bytes<<' '<<qtext(value.sha256)<<'\n';
    } else if (command=="cluster-result") {
        require(argc==5,"cluster-result COORDINATOR REQUEST_ID NEW_FILE"); download(coordinator,status(coordinator,argv[3]),argv[4]);
    } else if (command=="cluster-submit" || command=="cluster-sql") {
        require(argc>=6 && (argc-4)%2==0,"cluster-submit COORDINATOR REQUEST_ID (--sql SQL | --bound-plan FILE --principal ROLE) [--partitions N]; cluster-sql uses NEW_JOB instead of REQUEST_ID");
        std::string sql,principal; fs::path bound_path; uint32_t partitions=2;
        for (int i=4;i<argc;i+=2) {
            const std::string key=argv[i],value=argv[i+1];
            if (key=="--sql" && sql.empty()) sql=value;
            else if(key=="--bound-plan" && bound_path.empty()) bound_path=value;
            else if(key=="--principal" && principal.empty()) principal=value;
            else if (key=="--partitions") {
                const auto p=std::from_chars(value.data(),value.data()+value.size(),partitions);
                require(p.ec==std::errc{} && p.ptr==value.data()+value.size() && partitions>0 && partitions<=10000,"invalid partitions");
            } else throw std::invalid_argument("unknown query option");
        }
        require(sql.empty()!=bound_path.empty(),"exactly one of --sql or --bound-plan required");
        require(bound_path.empty()?principal.empty():!principal.empty(),"bound plan requires principal; SQL compatibility does not accept principal");
        const auto wire=[&] {
            if(bound_path.empty())return std::string{};
            const auto query=cspark::read_bound_plan(bound_path);
            require(query.native_query,"normal cluster submission requires native query; historical artifacts may only execute via explicit local historical entry");
            return cspark::encode_bound_plan(query);
        }();
        fs::path destination;
        std::string id=argv[3];
        if (command=="cluster-sql") {
            const auto job=fs::absolute(argv[3]); require(fs::create_directory(job),"job directory already exists");
            destination=job/"result.parquet";
            id="cli-"+std::to_string(::getpid())+"-"+std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
        }
        cspark::ClusterClient client(coordinator,3000);
        if(bound_path.empty())client.submit_sql(id,partitions,sql);
        else client.submit_plan(id,partitions,principal,cspark::read_bound_plan(bound_path));
        std::cout<<"accepted request_id="<<id<<std::endl;
        if (command=="cluster-sql") {
            while (true) {
                const auto current=status(coordinator,id);
                if (current.state=="succeeded") { download(coordinator,current,destination); break; }
                if (current.state=="failed" || current.state=="cancelled") throw std::runtime_error(current.state+": "+current.detail);
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        }
    } else return false;
    return true;
}
