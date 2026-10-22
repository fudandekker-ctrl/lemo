// Historical parser-only/multi-table stub probe, retired with the old binder.
#include <iostream>
int main(int argc, char **) {
    if (argc != 2) return 2;
    std::cout << "retired_stub_probe\nUse the unified PG frontend with one real-schema source; this stub probe does not test parsing or binding.\n";
}
