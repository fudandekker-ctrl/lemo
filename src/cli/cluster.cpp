#include "cspark/worker/client.hpp"
#include "cspark/worker/registration.hpp"
#include "cspark/master/planning.hpp"
#include "cluster.hpp"
#include "cspark/master/query_service.hpp"
#include "cspark/frontend/sql.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/table/table.hpp"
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
std::string rpc(const cspark::Endpoint &coordinator,const std::string &body) {
    return cspark::NetworkClient(coordinator,3000).service(cspark::cluster_request(body));
}
std::string qtext(const std::string &s) { std::ostringstream out; out<<std::quoted(s); return out.str(); }
struct Status { std::string state,detail,key,sha256; uint64_t bytes=0; };
Status status(const cspark::Endpoint &coordinator,const std::string &id) {
    std::istringstream in(rpc(coordinator,"status "+qtext(id)));
    std::string magic,version; Status s;
    require(bool(in>>magic>>version>>s.state>>std::quoted(s.detail)>>std::quoted(s.key)>>s.bytes>>std::quoted(s.sha256)) &&
        magic=="CSPARK_QUERY" && version=="1","invalid query status");
    in>>std::ws; require(in.eof(),"trailing query status"); return s;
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
        require(argc>=6 && (argc-4)%2==0,"coordinator-serve HOST:PORT ROOT --table NAME=FILE [--table NAME=FILE] [--advertise-host HOST]");
        const auto bind=bind_endpoint(argv[2]); std::string advertise=bind.host;
        cspark::TableCatalog tables;
        for (int i=4;i<argc;i+=2) {
            const std::string option=argv[i],value=argv[i+1];
            if (option=="--advertise-host") advertise=value;
            else {
                require(option=="--table","unknown Coordinator option");
                const auto equal=value.find('=');
                require(equal!=std::string::npos && equal>0 && equal+1<value.size(),"expected NAME=FILE");
                tables[value.substr(0,equal)].files.push_back(fs::absolute(value.substr(equal+1)));
            }
        }
        require(tables.size()==1,"cluster phase one requires exactly one Parquet table");
        for (auto &entry:tables) entry.second=cspark::discover_parquet_table(entry.second.files);
        cspark::ClusterQueryService service(bind,advertise,argv[3],
            [tables](const std::string &sql,uint32_t partitions) {
                return cspark::lower_bound_plan(cspark::bind_sql(sql,tables),tables,partitions);
            });
        std::cout<<"coordinator="<<service.endpoint().str()<<std::endl;
        wait_for_stop(); return true;
    }
    if (command=="join-worker") {
        require(argc==5 || (argc==7 && std::string(argv[5])=="--advertise-host"),
            "join-worker COORDINATOR HOST:PORT ROOT [--advertise-host HOST]");
        const auto bind=bind_endpoint(argv[3]);
        cspark::WorkerServer worker(bind,argc==7?argv[6]:bind.host,argv[4]);
        worker.set_cluster_registration(""); worker.start();
        cspark::WorkerRegistration registration(cspark::Endpoint::parse(argv[2]),worker);
        std::cout<<"worker="<<worker.endpoint().str()<<" id="<<worker.worker_id()<<" incarnation="<<worker.incarnation()<<std::endl;
        wait_for_stop(); return true;
    }
    if (command.rfind("cluster-",0)!=0 || command=="cluster-aggregate" || command=="cluster-join") return false;
    require(argc>=3,"missing Coordinator endpoint"); const auto coordinator=cspark::Endpoint::parse(argv[2]);
    if (command=="cluster-diagnostics") {
        require(argc==3,"cluster-diagnostics COORDINATOR"); std::cout<<rpc(coordinator,"diagnostics")<<'\n';
    } else if (command=="cluster-members") {
        require(argc==3,"cluster-members COORDINATOR"); std::cout<<rpc(coordinator,"members")<<'\n';
    } else if (command=="cluster-drain" || command=="cluster-resume" || command=="cluster-cancel" || command=="cluster-release") {
        require(argc==4,"expected endpoint and ID");
        const auto verb=command=="cluster-drain"?"drain":command=="cluster-resume"?"resume":command=="cluster-release"?"release":"cancel";
        std::cout<<rpc(coordinator,std::string(verb)+" "+qtext(argv[3]))<<'\n';
    } else if (command=="cluster-status") {
        require(argc==4,"cluster-status COORDINATOR REQUEST_ID"); std::cout<<rpc(coordinator,"status "+qtext(argv[3]))<<'\n';
    } else if (command=="cluster-result") {
        require(argc==5,"cluster-result COORDINATOR REQUEST_ID NEW_FILE"); download(coordinator,status(coordinator,argv[3]),argv[4]);
    } else if (command=="cluster-submit" || command=="cluster-sql") {
        require(argc>=6 && (argc-4)%2==0,"cluster-submit COORDINATOR REQUEST_ID --sql SQL [--partitions N]; cluster-sql COORDINATOR NEW_JOB --sql SQL [--partitions N]");
        std::string sql; uint32_t partitions=2;
        for (int i=4;i<argc;i+=2) {
            const std::string key=argv[i],value=argv[i+1];
            if (key=="--sql" && sql.empty()) sql=value;
            else if (key=="--partitions") {
                const auto p=std::from_chars(value.data(),value.data()+value.size(),partitions);
                require(p.ec==std::errc{} && p.ptr==value.data()+value.size() && partitions>0 && partitions<=10000,"invalid partitions");
            } else throw std::invalid_argument("unknown query option");
        }
        require(!sql.empty(),"missing SQL");
        fs::path destination;
        std::string id=argv[3];
        if (command=="cluster-sql") {
            const auto job=fs::absolute(argv[3]); require(fs::create_directory(job),"job directory already exists");
            destination=job/"result.parquet";
            id="cli-"+std::to_string(::getpid())+"-"+std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
        }
        std::cout<<rpc(coordinator,"submit "+qtext(id)+" "+std::to_string(partitions)+" "+qtext(sql))<<" request_id="<<id<<std::endl;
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
