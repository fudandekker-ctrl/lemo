#include "lemo/cli/query_preparation.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include <iostream>
#include <memory>
#include <stdexcept>
#include <type_traits>
#include <vector>

namespace lemo { class NativeReadPlanningApplication; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::NativeReadPlanningApplication>::value,
    "query preparation consumers must not require the complete read application");
namespace {
using namespace lemo;
void check(bool ok, const char *message) {
    if (!ok) throw std::runtime_error(message);
}
FixedSourceResolver empty_resolver() {
    return FixedSourceResolver({}, {}, {}, {}, false, {},
        [](const std::string &) { return std::optional<std::string>{}; });
}
void cancellation_precedes_authorization() {
    int authorized = 0;
    FixedQuerySources sources(empty_resolver(), [&](const std::string &) { ++authorized; }, false, false);
    bool cancelled = false;
    try {
        sources(NativeQuery{}, "reader", SourceAccess::Describe, [] { throw Cancelled(); });
    } catch (const Cancelled &) { cancelled = true; }
    check(cancelled && authorized == 0, "cancellation must precede authorization and source acquisition");
}
void copied_callbacks_keep_independent_state() {
    struct Authorize {
        std::shared_ptr<std::vector<int>> observed;
        int calls = 0;
        void operator()(const std::string &) { observed->push_back(++calls); }
    };
    auto observed = std::make_shared<std::vector<int>>();
    FixedQuerySources first(empty_resolver(), Authorize{observed}, false, false);
    auto second = first;
    check(first(NativeQuery{}, "reader", SourceAccess::Describe).empty(), "empty source domain changed");
    check(second(NativeQuery{}, "reader", SourceAccess::Describe).empty(), "copied source domain changed");
    check(*observed == std::vector<int>({1, 1}), "copying preparation must copy the original callback state");
}
void compiler_preserves_source_failure() {
    struct Failure { std::shared_ptr<const int> identity; };
    const auto identity = std::make_shared<const int>(7);
    FixedQuerySources sources(empty_resolver(), [identity](const std::string &) { throw Failure{identity}; }, false, false);
    ScopedQueryCompiler lower({}, {}, [](const std::string &) { return std::optional<std::string>{}; }, {}, {},
        sources, {JoinStrategy::Auto, {}, true, 10 * 1024 * 1024, 10000,
                  true, false, false, false, true, true, true});
    bool preserved = false;
    try {
        lower(NativeQuery{}, 1, "reader", {}, {}, {}, false, QueryPlanningEngine::DuckDB);
    } catch (const Failure &failure) { preserved = failure.identity == identity; }
    check(preserved, "query preparation must rethrow the original source failure");
}
}
int main() {
    try {
        cancellation_precedes_authorization();
        copied_callbacks_keep_independent_state();
        compiler_preserves_source_failure();
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
