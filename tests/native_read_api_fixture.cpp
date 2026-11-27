#include "lemo/cli/native_read_planning.hpp"
#include <type_traits>

namespace lemo { class NativeReadSession; class NativeFixedInput; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativeReadSession>::value, "read API must not expose its Session implementation");
static_assert(!Complete<lemo::NativeFixedInput>::value, "read API must not expose the fixed-scan implementation");
static_assert(sizeof(lemo::NativeReadSessionOptions) > 0, "read configuration remains a complete public value");
int main() {
    auto volatile prepare = &lemo::prepare_native_read_query;
    auto volatile execute = &lemo::NativeReadPlanningApplication::compile;
    return prepare && execute ? 0 : 1;
}
