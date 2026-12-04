#include "fragment_port_contracts.hpp"
#include <iostream>
int main(int argc,char **argv) {
    try {
        if(argc==2 && std::string(argv[1])=="--range-keys") {
            lemo::test::verify_native_range_key_contracts();
            return 0;
        }
        if(argc!=1)throw std::invalid_argument("unknown fragment port test selection");
        lemo::test::verify_fragment_port_contracts();
        return 0;
    } catch(const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
