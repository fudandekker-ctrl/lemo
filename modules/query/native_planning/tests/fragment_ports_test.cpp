#include "fragment_port_contracts.hpp"
#include <iostream>
int main() {
    try {
        lemo::test::verify_fragment_port_contracts();
        return 0;
    } catch(const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
