#include "lemo/cli/query_compilation.hpp"
#include <type_traits>

namespace lemo { class NativePlanningSession; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativePlanningSession>::value, "ordinary compilation must not expose a native planning session");
int main() {
    auto volatile compile = &lemo::compile_native_query;
    auto volatile bootstrap = &lemo::install_native_planning_sql_conf_runtime;
    return compile && bootstrap ? 0 : 1;
}
