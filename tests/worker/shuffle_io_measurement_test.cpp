#include "../../src/worker/shuffle_inputs.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/common/partition_rows.hpp"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <vector>
#include <thread>
#include <unistd.h>
using namespace cspark;
int main() {
    namespace fs=std::filesystem;
    const auto root=fs::temp_directory_path()/("cspark-io-measure-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);
        const auto file=root/"payload";
        const std::string data(4*1024*1024,'x');
        {std::ofstream out(file,std::ios::binary);out.write(data.data(),data.size());}
        NetworkServer source({"127.0.0.1",0},"127.0.0.1",root/"source");source.start();source.publish("payload",file);
        ShuffleReadBudget budget(data.size(),4,2);
        auto lease=budget.reserve_staging(data.size(),[]{});
        for(size_t descriptor_limit:{size_t(0),size_t(64)}) {
        const auto before=RpcClient(source.endpoint()).stats().files_sent;
        const auto copy=root/("copy-"+std::to_string(descriptor_limit));
        {
        worker_detail::ShuffleReadWindow window({{0,{source.endpoint(),"payload",data.size()},copy,fingerprint_local_file(file).sha256}},budget,data.size(),[]{},descriptor_limit);
        window.wait(0);
        std::vector<char> buffer(4096);
        const auto begin=std::chrono::steady_clock::now();
        for(unsigned i=0;i<10000;++i)window.read(0,buffer.data(),buffer.size(),(i%1024)*4096);
        const auto micros=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-begin).count();
        if(buffer.front()!='x' || window.resident_bytes()!=data.size())throw std::runtime_error("window measurement changed data or quota");
        std::cout<<"MEASURE window descriptor_limit="<<descriptor_limit<<" opens="<<window.descriptor_opens()<<" resident_random_reads=10000 bytes_per_read=4096 elapsed_us="<<micros<<" downloads="<<(RpcClient(source.endpoint()).stats().files_sent-before)<<'\n';
        window.finish();
        if(window.descriptor_opens()!=(descriptor_limit?1:10000))throw std::runtime_error("window descriptor reuse changed");
        }
        fs::remove(copy);
        }
        for(size_t quantum:{size_t(65536),size_t(262144),size_t(1048576)}) {
            ServerOptions options;options.artifact_read_bytes=quantum;
            NetworkServer candidate({"127.0.0.1",0},"127.0.0.1",root/("source-"+std::to_string(quantum)),options);
            candidate.start();candidate.publish("payload",file);
            for(unsigned repeat=0;repeat<3;++repeat) {
                uint64_t bytes=0,chunks=0;
                const auto started=std::chrono::steady_clock::now();
                RpcClient(candidate.endpoint()).read_artifact("payload",data.size(),[&](const char *payload,size_t count){
                    if(!count || count>65536 || payload[0]!='x')throw std::runtime_error("invalid measured transport chunk");
                    bytes+=count;++chunks;
                });
                if(bytes!=data.size() || chunks!=64)throw std::runtime_error("measured transfer wire contract changed");
                std::cout<<"MEASURE transport read_bytes="<<quantum<<" bytes="<<bytes<<" callbacks="<<chunks<<" elapsed_us="
                    <<std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-started).count()<<'\n';
            }
            bool cancelled=false;unsigned calls=0;
            try {RpcClient(candidate.endpoint()).read_artifact("payload",data.size(),[&](const char *,size_t){++calls;throw Cancelled();});}
            catch(const Cancelled &){cancelled=true;}
            if(!cancelled || calls!=1)throw std::runtime_error("buffered stream lost consumer cancellation");
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            while(!candidate.erase_artifacts("payload")) {
                if(std::chrono::steady_clock::now()>deadline)throw std::runtime_error("cancelled buffered stream retained reader");
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            candidate.publish("payload",file);
            uint64_t retried=0;RpcClient(candidate.endpoint()).read_artifact("payload",data.size(),[&](const char *,size_t count){retried+=count;});
            if(retried!=data.size())throw std::runtime_error("buffered stream retry changed selected bytes");
            candidate.stop();candidate.join();
        }
        for(uint32_t partitions:{64u,4096u})for(unsigned distribution:{0u,1u,2u})for(bool dense:{false,true}) {
            PartitionRowSplitter splitter(partitions,2048,dense);
            std::vector<uint64_t> hashes(2048);
            for(size_t i=0;i<hashes.size();++i)hashes[i]=distribution==1?0:distribution==2?i*2654435761ULL:i;
            const auto start=std::chrono::steady_clock::now();
            for(unsigned repeat=0;repeat<1000;++repeat)splitter.split_hashes(hashes.data(),hashes.size());
            const auto micros=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-start).count();
            uint64_t rows=0;for(auto id:splitter.active_partitions())rows+=splitter.selection(id).count;
            if(rows!=hashes.size())throw std::runtime_error("measured routing lost rows");
            std::cout<<"MEASURE routing partitions="<<partitions<<" distribution="<<distribution<<" dense_fallback="<<dense<<" batches=1000 elapsed_us="<<micros<<'\n';
        }
        source.stop();source.join();fs::remove_all(root);
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';fs::remove_all(root);return 1;}
}
