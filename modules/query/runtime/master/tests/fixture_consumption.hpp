#pragma once
#include "../../../../application/src/result_journal.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/storage/uri.hpp"
#include <cstdlib>

namespace lemo::test {
inline QueryConsumptionOptions fixture_consumption(bool short_lease = false) {
    auto options = short_lease ? QueryConsumptionOptions{2000, 100} : QueryConsumptionOptions{};
    // Wire-only membership tests have no result-producing processes.
    if (const auto catalog = std::getenv("LEMO_TEST_CATALOG"))
        options.journal = application_detail::result_journal(
            Endpoint::parse(catalog), "master", query_result_storage_root());
    return options;
}
}
