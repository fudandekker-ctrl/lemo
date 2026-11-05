#include "cspark/worker/block_store.hpp"
#include <sys/resource.h>
#include <unistd.h>
#include <filesystem>
#include <iostream>
#include <vector>

int main() {
    namespace fs=std::filesystem;
    const auto root=fs::temp_directory_path()/("cspark-block-fds-"+std::to_string(getpid()));
    try {
        rlimit limit{};
        if(getrlimit(RLIMIT_NOFILE,&limit)!=0)throw std::runtime_error("cannot read descriptor limit");
        limit.rlim_cur=std::min<rlim_t>(limit.rlim_cur,128);
        if(setrlimit(RLIMIT_NOFILE,&limit)!=0)throw std::runtime_error("cannot set isolated descriptor limit");
        cspark::ShuffleBlockStore store(root,0,1024*1024);
        std::vector<std::shared_ptr<const cspark::ManagedBuffer>> blocks;
        for(unsigned i=0;i<2048;++i) {
            auto sink=store.create("bucket");const auto value=std::to_string(i);
            sink->append(value.data(),value.size());blocks.push_back(sink->seal());
        }
        for(unsigned i=0;i<blocks.size();++i) {
            std::string actual(blocks[i]->size(),'\0');blocks[i]->read(0,actual.data(),actual.size());
            if(actual!=std::to_string(i))throw std::runtime_error("sealed disk block changed under descriptor pressure");
        }
        store.wait_idle();blocks.clear();
        if(store.disk_used()!=0)throw std::runtime_error("descriptor pressure retained disk quota");
        fs::remove_all(root);return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';fs::remove_all(root);return 1;}
}
