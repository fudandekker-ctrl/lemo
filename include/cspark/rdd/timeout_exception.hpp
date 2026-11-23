/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include <stdexcept>
namespace cspark::util {
// Native exception-category bridge for java.util.concurrent.TimeoutException.
class TimeoutException : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
}
