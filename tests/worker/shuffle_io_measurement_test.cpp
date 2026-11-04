#include "../../src/worker/shuffle_inputs.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <vector>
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
        worker_detail::ShuffleReadWindow window({{0,{source.endpoint(),"payload",data.size()},root/"copy",fingerprint_local_file(file).sha256}},budget,data.size(),[]{});
        window.wait(0);
        std::vector<char> buffer(4096);
        const auto begin=std::chrono::steady_clock::now();
        for(unsigned i=0;i<10000;++i)window.read(0,buffer.data(),buffer.size(),(i%1024)*4096);
        const auto micros=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-begin).count();
        if(buffer.front()!='x' || window.resident_bytes()!=data.size())throw std::runtime_error("window measurement changed data or quota");
        std::cout<<"MEASURE window resident_random_reads=10000 bytes_per_read=4096 elapsed_us="<<micros<<" downloads="<<RpcClient(source.endpoint()).stats().files_sent<<'\n';
        window.finish();
        for(unsigned repeat=0;repeat<3;++repeat) {
            uint64_t bytes=0,chunks=0;
            const auto started=std::chrono::steady_clock::now();
            RpcClient(source.endpoint()).read_artifact("payload",data.size(),[&](const char *payload,size_t count){
                if(!count || payload[0]!='x')throw std::runtime_error("invalid measured transport chunk");
                bytes+=count;++chunks;
            });
            if(bytes!=data.size())throw std::runtime_error("measured transfer truncated");
            std::cout<<"MEASURE transport bytes="<<bytes<<" callbacks="<<chunks<<" elapsed_us="
                <<std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-started).count()<<'\n';
        }
        source.stop();source.join();fs::remove_all(root);
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';fs::remove_all(root);return 1;}
}
