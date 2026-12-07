#include "lemo/cli/planning_runtime_bootstrap.hpp"

int main() {
    auto volatile bootstrap = &lemo::install_native_planning_sql_conf_runtime;
    return bootstrap ? 0 : 1;
}
