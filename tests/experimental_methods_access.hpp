#pragma once
#include "lemo/execution/experimental_methods.hpp"
#include <utility>
namespace lemo::test {
// Test-only injection for planner/optimizer scenarios. Production readers do
// not gain mutable access to ExperimentalMethods through this fixture.
struct ExperimentalMethodsAccess {
    static void set_extra_strategies(sql::ExperimentalMethods::Ptr methods,
            sql::ExperimentalMethods::Strategies values) {
        methods->set_extra_strategies(std::move(values));
    }
    static void set_extra_optimizations(sql::ExperimentalMethods::Ptr methods,
            sql::ExperimentalMethods::Optimizations values) {
        methods->set_extra_optimizations(std::move(values));
    }
};
}
