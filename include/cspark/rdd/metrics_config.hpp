/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/configuration/spark_conf.hpp"
#include "cspark/rdd/local_properties.hpp"
#include <map>
#include <regex>
#include <stdexcept>

namespace cspark::metrics {
class UnsupportedMetricsPath : public std::logic_error {
public:
    using std::logic_error::logic_error;
};
class MetricsConfig {
public:
    using Properties = std::shared_ptr<LocalProperties>;
    using InstanceProperties = std::map<std::string, Properties>;
    explicit MetricsConfig(std::shared_ptr<SparkConf> conf);
    void initialize();
    InstanceProperties sub_properties(const Properties &, const std::regex &) const;
    Properties get_instance(const std::string &) const;
    const Properties properties;
private:
    const std::shared_ptr<SparkConf> conf_;
    InstanceProperties per_instance_sub_properties_;
    bool initialized_ = false;
};
}
