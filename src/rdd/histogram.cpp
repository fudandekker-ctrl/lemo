/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/histogram.hpp"
#include <stdexcept>
namespace cspark::metrics {
Histogram::Histogram(std::shared_ptr<Reservoir> reservoir) : reservoir_(std::move(reservoir)) {
    if (!reservoir_) throw std::invalid_argument("null Histogram Reservoir");
}
void Histogram::update(int64_t value) { count_.inc();reservoir_->update(value); }
std::shared_ptr<Snapshot> Histogram::get_snapshot() { return reservoir_->get_snapshot(); }
}
