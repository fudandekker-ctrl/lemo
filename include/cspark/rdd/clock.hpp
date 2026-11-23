/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include <cstdint>
#include <memory>
namespace cspark::metrics {
class Clock {
public:
    virtual ~Clock() = default;
    virtual int64_t get_tick() const = 0;
    virtual int64_t get_time() const;
    static std::shared_ptr<Clock> default_clock();
};
class UserTimeClock : public Clock {
public:
    int64_t get_tick() const override;
};
}
