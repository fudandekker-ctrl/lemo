#include <cstdlib>
#include "execution_fixture.hpp"

namespace lemo::test::worker_contracts {
void disk_cache_partitions_contract(const std::filesystem::path &);
}

int main(int argc, char **argv) {
    using namespace lemo;
    using namespace lemo::test::worker_contracts;
    namespace fs = std::filesystem;
    fs::path directory;
    try {
        setenv("LEMO_QUERY_TRACE_ENABLED", "1", 1);
        std::string selected="native";
        if(argc==3 && std::string(argv[1])=="--case") selected=argv[2];
        else if(argc==2 && std::string(argv[1])=="--buffered-writer-only") selected="buffered";
        else if(argc==2 && std::string(argv[1])=="--multi-file-input-only") selected="multi-file";
        else if(argc!=1) throw std::invalid_argument("expected --case native|input|output|shuffle|buffered|result-store|result-release|writer-routing|disk-cache");
        auto pattern=(fs::temp_directory_path()/"lemo-worker-contract-XXXXXX").string();
        const auto created=::mkdtemp(pattern.data());
        require(created!=nullptr,"cannot create Worker contract directory");
        directory=created;
        if(selected=="native") native_execution_contract(directory);
        else if(selected=="input") native_input_contract(directory);
        else if(selected=="shuffle") shuffle_contract(directory);
        else if(selected=="result-store") result_store_contract(directory/"result-store");
        else if(selected=="result-release") result_store_contract(directory/"result-store",true);
        else if(selected=="writer-routing") {
            DuckDBExecutor executor((directory/"spill").string());
            writer_contract(executor,directory,PartitionWriteMode::Immediate,true);
        }
        else if(selected=="disk-cache") disk_cache_partitions_contract(directory);
        else if(selected=="multi-file") multi_file_input_contract(directory);
        else if(selected=="output" || selected=="buffered") {
            DuckDBExecutor executor((directory/"spill").string());
            writer_contract(executor,directory,selected=="buffered" ? PartitionWriteMode::Buffered : PartitionWriteMode::Immediate);
            if(selected=="output"){block_store_contract(directory/"block-store");result_store_contract(directory/"result-store");}
        } else throw std::invalid_argument("unknown Worker contract: "+selected);
        fs::remove_all(directory);
        std::cout<<"PASS Worker contract "<<selected<<'\n';return 0;
    } catch(const std::exception &error) {
        std::cerr<<error.what()<<"; retained Worker contract evidence: "<<directory<<'\n';return 1;
    }
}
