/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include <cstdint>
namespace cspark::metrics {
class Metric { public: virtual ~Metric() = default; };
class Counting {
public:
    virtual ~Counting() = default;
    virtual int64_t get_count() const = 0;
};
class Metered : public Metric, public Counting {
public:
    virtual double get_fifteen_minute_rate() = 0;
    virtual double get_five_minute_rate() = 0;
    virtual double get_mean_rate() = 0;
    virtual double get_one_minute_rate() = 0;
};
}
