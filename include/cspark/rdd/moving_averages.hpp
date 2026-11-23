/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include <cstdint>
namespace cspark::metrics {
class MovingAverages {
public:
    virtual ~MovingAverages() = default;
    virtual void tick_if_necessary() = 0;
    virtual void update(int64_t n) = 0;
    virtual double get_m1_rate() const = 0;
    virtual double get_m5_rate() const = 0;
    virtual double get_m15_rate() const = 0;
};
}
