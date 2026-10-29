#include "cspark/worker/server.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/worker/registration.hpp"
#include "cspark/master/registry.hpp"
#include "cspark/master/fifo_queue.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/protocol/rpc_commands.hpp"
#include <filesystem>
#include <iostream>
#include <thread>
#include <mutex>
#include <sstream>
#include <iomanip>
#include <unistd.h>

namespace fs=std::filesystem;
using namespace cspark;
void check(bool ok,const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action) { try { action(); } catch (const std::exception &) { return; } throw std::runtime_error("invalid action accepted"); }
int main() {
    const auto root=fs::temp_directory_path()/("cspark-registry-"+std::to_string(getpid()));
    try {
        fs::create_directory(root);
        {
            std::mutex wire_mutex;std::string inventory_wire;
            const auto set_wire=[&](std::string wire) {std::lock_guard<std::mutex> lock(wire_mutex);inventory_wire=std::move(wire);};
            std::ostringstream prefix;prefix << "CSPARK_WORKER_INVENTORY 3 \"cap-worker\" \"v2.0.0\" 5 7 \"duckdb_hash_2_0_0\" 2 4 512000000 0 1 1 "
                << std::quoted(encode_worker_resources(WorkerResourceConfig{}));
            NetworkServer fixture({"127.0.0.1",0},"127.0.0.1",root/"capability-worker");
            fixture.set_rpc_handler([&](uint8_t command,const std::string &) {
                check(command==worker_rpc::inventory_command,"unexpected capability fixture request");
                std::lock_guard<std::mutex> lock(wire_mutex);return RpcResponse{0,inventory_wire};
            });fixture.start();
            NetworkClient client(fixture.endpoint(),1000);
            set_wire(prefix.str()+" 1");check(client.inventory(fixture.incarnation()).result_lease_protocol==1,"inventory v3 capability lost");
            set_wire(prefix.str());rejects([&]{client.inventory(fixture.incarnation());});
            set_wire(prefix.str()+" invalid");rejects([&]{client.inventory(fixture.incarnation());});
            set_wire(prefix.str()+" 1 trailing");rejects([&]{client.inventory(fixture.incarnation());});
            auto older=prefix.str();older.replace(0,std::string("CSPARK_WORKER_INVENTORY 3").size(),"CSPARK_WORKER_INVENTORY 2");
            set_wire(older);check(client.inventory(fixture.incarnation()).result_lease_protocol==0,"inventory v2 guessed result capability");
            ClusterRegistry registry(5000,1000);
            auto old_task = prefix.str(); const auto capability = old_task.find(" 5 7 ");
            check(capability != std::string::npos,"missing Task capability fixture"); old_task.replace(capability,5," 4 7 ");
            set_wire(old_task+" 1");rejects([&]{registry.register_worker("cap-worker",fixture.incarnation(),fixture.endpoint());});
            auto old_engine=prefix.str();
            old_engine.replace(old_engine.find("v2.0.0"),6,"v1.4.3");
            set_wire(old_engine+" 1");rejects([&]{registry.register_worker("cap-worker",fixture.incarnation(),fixture.endpoint());});
            auto old_hash=prefix.str();
            old_hash.replace(old_hash.find("duckdb_hash_2_0_0"),std::string("duckdb_hash_2_0_0").size(),"duckdb_hash_1_4_3");
            set_wire(old_hash+" 1");rejects([&]{registry.register_worker("cap-worker",fixture.incarnation(),fixture.endpoint());});
            set_wire(prefix.str()+" 1");
            const auto registration=registry.register_worker("cap-worker",fixture.incarnation(),fixture.endpoint());
            auto upgraded=prefix.str();upgraded.replace(upgraded.find(" 5 7 "),5," 6 7 ");
            set_wire(upgraded+" 1");rejects([&]{registry.heartbeat("cap-worker",fixture.incarnation(),registration);});
            set_wire(prefix.str()+" 2");rejects([&]{registry.heartbeat("cap-worker",fixture.incarnation(),registration);});
        }
        std::string stable,old_incarnation;
        {
            WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker"); worker.start();
            stable=worker.worker_id(); old_incarnation=worker.incarnation();
            ClusterRegistry registry(500); const auto lease=registry.register_worker(stable,old_incarnation,worker.endpoint());
            check(lease==registry.register_worker(stable,old_incarnation,worker.endpoint()),"registration retry changed generation");
            const auto inventory=NetworkClient(worker.endpoint()).inventory(old_incarnation);
            check(inventory.slots==2 && inventory.task_protocol==11 && inventory.remote_protocol==7 && inventory.threads>0 && inventory.memory_bytes>0,"invalid resources");
            rejects([&] { registry.register_worker("false-id",old_incarnation,worker.endpoint()); });
            auto hooks=registry.scheduling(); const auto node=hooks.discover().at(0);
            TaskIdentity a{"one",0,0,0},b{"two",0,0,0},c{"three",0,0,0};
            check(bool(hooks.reserve_prioritized),"missing atomic priority reservation");
            {
                FifoTaskQueue fifo;const auto first=fifo.admit("first"),second=fifo.admit("second");
                const TaskIdentity head{"fifo-head",0,0,0},tail{"fifo-tail",0,0,0};
                check(hooks.reserve(node,a) && hooks.reserve(node,b),"fixture occupied capacity");
                auto raced=hooks;unsigned probes=0;
                // Deterministically reproduce full-at-probe, free-at-reserve.
                // A separate probe would let the later query steal this slot.
                raced.can_reserve=[&](const auto &,const auto &){++probes;hooks.release(node,a);return false;};
                auto earlier=fifo.scheduling(first,raced),later=fifo.scheduling(second,raced);
                const std::vector<SchedulingCandidate> candidates{{node,true,0}};
                earlier.ready(head,candidates);later.ready(tail,candidates);
                check(!later.place(candidates,0,tail) && probes==0,"priority used a racy capacity probe");
                hooks.release(node,a);
                check(!later.place(candidates,0,tail),"later query overtook a predecessor after capacity release");
                check(bool(earlier.place(candidates,0,head)),"older ready task could not reserve");hooks.release(node,head);
                check(bool(later.place(candidates,0,tail)),"later query did not proceed after predecessor dispatch");
                hooks.release(node,tail);hooks.release(node,b);fifo.close(first);fifo.close(second);
                check(!hooks.reserve_prioritized(node,a,{{head,{}}}),"eligible predecessor ignored");
                check(hooks.reserve_prioritized(node,a,{{head,{node}}}),"failed predecessor registration blocked healthy work");hooks.release(node,a);
            }
            check(hooks.reserve(node,a) && hooks.reserve(node,a) && hooks.reserve(node,b) && !hooks.reserve(node,c),"cross-query reservations exceed slots");
            auto inflated=node; inflated.slots=100;
            check(!hooks.reserve(inflated,c),"caller capacity bypassed authoritative ledger");
            check(!hooks.can_reserve(inflated,c),"capacity probe bypassed authoritative ledger");
            registry.drain(stable,true);
            check(hooks.discover().empty() && hooks.valid(node) && !hooks.reserve(node,c),"drain terminated active work or admitted work");
            hooks.release(node,a); registry.drain(stable,false);
            check(hooks.reserve(node,c),"reservation not released");
            hooks.finish_query(node,"three",false);
            check(registry.members().at(0).reserved==2,"unconfirmed close freed resources");
            registry.heartbeat(stable,old_incarnation,lease);
            check(registry.members().at(0).reserved==1,"heartbeat did not reconcile close");
            std::this_thread::sleep_for(std::chrono::milliseconds(530));
            check(!hooks.valid(node) && registry.members().at(0).state=="lost","lease did not expire");
            check(registry.members().at(0).reserved==0,"expired generation retained reservations");
            hooks.finish_query(node,"two",false);
            check(registry.describe().find("closing ")==std::string::npos,"expired registration reacquired close obligations");
            bool selected=false;
            check(!hooks.accept(node,[&] { selected=true; }) && !selected,"late result selected");
            const auto next=registry.register_worker(stable,old_incarnation,worker.endpoint());
            check(next!=lease,"same process reused expired generation");
            rejects([&] { registry.heartbeat(stable,old_incarnation,lease); });
            worker.set_cluster_registration(next);
            RemoteTask task; task.spec.identity={"stale",0,0,0}; task.spec.operation=TaskOperation::ScanProject;
            task.spec.legacy.input_schema=raw_schema(); task.spec.legacy.output_schema=raw_schema(); task.spec.legacy.local_sql="SELECT user_id,(SELECT SUM(i)::BIGINT FROM range(200000000) t(i)) amount FROM input";
            task.spec.output_directory="/remote/output";
            // Use a real input so rejection is specifically membership admission, before execution.
            const auto data=root/"a.parquet"; DuckDBExecutor db((root/"db").string());
            db.query("COPY (SELECT 1::BIGINT user_id,2::BIGINT amount) TO "+sql_string(data.string())+" (FORMAT PARQUET)");
            NetworkServer depot({"127.0.0.1",0},"127.0.0.1",root/"depot"); depot.publish("data",data); depot.start();
            task.spec.inputs={{"/remote/input.parquet",fs::file_size(data)}};
            task.files={{depot.endpoint(),"data",fs::file_size(data),{},{}}}; task.registration=lease;
            const auto wire=encode_remote_task(task);
            check(wire.rfind("CSPARK_REMOTE 5",0)==0 && decode_remote_task(wire).registration==lease,"remote v5 round trip");
            rejects([&] { NetworkClient(worker.endpoint()).submit(old_incarnation,task); });
            task.registration=next; NetworkClient(worker.endpoint()).submit(old_incarnation,task);
            const auto active=NetworkClient(worker.endpoint()).inventory(old_incarnation);
            check(active.active_attempts.size()==1,"active attempt absent from inventory");
            registry.heartbeat(stable,old_incarnation,next);
            const auto current=hooks.discover().at(0);
            check(hooks.reserve(current,task.spec.identity),"same active reservation rejected");
            check(registry.members().at(0).occupied==1,"active and reserved attempt counted twice");
            check(hooks.reserve(current,b) && !hooks.reserve(current,c),"foreign active capacity ignored");
            NetworkClient(worker.endpoint()).close_query(old_incarnation,"stale");
            std::string response;
            rejects([&] { handle_membership_request(registry,"CSPARK_CLUSTER 2 members",response); });
            rejects([&] { handle_membership_request(registry,cluster_request("members trailing"),response); });
        }
        {
            WorkerServer reboot({"127.0.0.1",0},"127.0.0.1",root/"worker");
            check(reboot.worker_id()==stable && reboot.incarnation()!=old_incarnation,"restart identity changed or incarnation reused");
        }
        {
            WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"online");worker.start();
            NetworkClient client(worker.endpoint(),3000);const auto incarnation=worker.incarnation();
            ClusterRegistry registry(5000);const auto registration=registry.register_worker(worker.worker_id(),incarnation,worker.endpoint());
            auto config=client.resources(incarnation).effective;config.slots=3;config.threads=3;config.memory_bytes=64000000;
            client.configure_resources(incarnation,1,"resize",config);
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
            while(client.resources(incarnation).state!="applied") {
                check(std::chrono::steady_clock::now()<deadline,"online resource deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
            registry.heartbeat(worker.worker_id(),incarnation,registration);
            auto members=registry.members();check(members.at(0).worker.registration==registration && members.at(0).worker.slots==3 && members.at(0).inventory.resource_revision==2,"resource update lost registration or capacity");
            auto hooks=registry.scheduling();auto candidate=hooks.discover().at(0);
            check(hooks.reserve(candidate,{"new-a",0,0,0}) && hooks.reserve(candidate,{"new-b",0,0,0}) && hooks.reserve(candidate,{"new-c",0,0,0}) && !hooks.reserve(candidate,{"new-d",0,0,0}),"updated capacity not enforced");
            // The real registration loop observes the local admission fence before rebuilding.
            NetworkServer coordinator({"127.0.0.1",0},"127.0.0.1",root/"resource-master",[&](const std::string &request) {
                std::string response;check(handle_membership_request(registry,request,response),"unhandled membership request");return response;
            });coordinator.start();
            WorkerRegistration membership(coordinator.endpoint(),worker,50);
            config.mode="fixed";config.max_temp_bytes=64000000;
            client.configure_resources(incarnation,2,"fixed-switch",config);
            const auto finish=std::chrono::steady_clock::now()+std::chrono::seconds(10);
            while(client.resources(incarnation).confirmed_revision!=3) {
                check(std::chrono::steady_clock::now()<finish,"master resource confirmation deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            check(worker.incarnation()==incarnation && registry.members().at(0).worker.registration==registration && registry.members().at(0).reserved==3,
                "mode switch changed identity or freed unknown reservations");

        }
        fs::remove_all(root); std::cout<<"PASS registry resources, drain, close reconciliation, lease fencing and persistent identity\n"; return 0;
    } catch (const std::exception &e) { std::cerr<<e.what()<<" root="<<root<<'\n'; return 1; }
}
