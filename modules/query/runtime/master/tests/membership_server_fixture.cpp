#include "fixture_consumption.hpp"
#include <atomic>
#include <csignal>
#include <iostream>
#include <thread>
namespace { volatile std::sig_atomic_t stopping=0;void stop(int){stopping=1;} }
int main(int argc,char **argv) {
    if(argc!=3)return 2;
    try {
        std::signal(SIGINT,stop);std::signal(SIGTERM,stop);
        const lemo::Endpoint endpoint{argv[1],0};
        lemo::ClusterQueryService server(endpoint,endpoint.host,argv[2],{},60000,
            [](const lemo::NativeQuery &,uint32_t,const std::string &,const lemo::PlanningCheck &)->lemo::ExecutionPlan {throw std::invalid_argument("membership fixture does not accept queries");},
            lemo::test::fixture_consumption());
        std::cout<<"endpoint="<<server.endpoint().str()<<std::endl;
        while(!stopping)std::this_thread::sleep_for(std::chrono::milliseconds(100));
        return 0;
    }catch(const std::exception &e){std::cerr<<e.what()<<std::endl;return 1;}
}
