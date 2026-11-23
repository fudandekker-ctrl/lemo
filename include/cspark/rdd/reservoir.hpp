/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/snapshot.hpp"
#include <memory>
namespace cspark::metrics {
class Reservoir {
public:
    virtual ~Reservoir() = default;
    virtual std::shared_ptr<Snapshot> get_snapshot() = 0;
    virtual int32_t size() const = 0;
    virtual void update(int64_t value) = 0;
};
}
