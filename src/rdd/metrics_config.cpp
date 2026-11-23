/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/metrics_config.hpp"
#include "cspark/configuration/internal_config.hpp"

namespace cspark::metrics {
MetricsConfig::MetricsConfig(std::shared_ptr<SparkConf> conf)
    : properties(std::make_shared<LocalProperties>()), conf_(std::move(conf)) {
    if (!conf_) throw std::invalid_argument("MetricsConfig requires SparkConf");
}
void MetricsConfig::initialize() {
    properties->set_property("*.sink.servlet.class", "org.apache.spark.metrics.sink.MetricsServlet");
    properties->set_property("*.sink.servlet.path", "/metrics/json");
    properties->set_property("master.sink.servlet.path", "/metrics/master/json");
    properties->set_property("applications.sink.servlet.path", "/metrics/applications/json");
    // Native string configuration domain: no Java classpath resource exists.
    // Explicit files must not be ignored or parsed with a reduced Properties codec.
    if (conf_->get(*internal::config::Package::get().metrics_conf)) {
        throw UnsupportedMetricsPath("MetricsConfig Java Properties file loading unavailable");
    }
    const std::string prefix = "spark.metrics.conf.";
    for (const auto &entry : conf_->get_all()) {
        if (entry.first.compare(0, prefix.size(), prefix) == 0)
            properties->set_property(entry.first.substr(prefix.size()), entry.second);
    }
    per_instance_sub_properties_ = sub_properties(properties, std::regex("^(\\*|[a-zA-Z]+)\\.(.+)"));
    const auto defaults = per_instance_sub_properties_.find("*");
    if (defaults != per_instance_sub_properties_.end()) {
        for (auto &entry : per_instance_sub_properties_) if (entry.first != "*") {
            for (const auto &value : defaults->second->snapshot()) {
                if (!entry.second->get_property(value.first))
                    entry.second->set_property(value.first, value.second);
            }
        }
    }
    initialized_ = true;
}
MetricsConfig::InstanceProperties MetricsConfig::sub_properties(
    const Properties &properties, const std::regex &pattern) const {
    if (!properties) throw std::invalid_argument("null MetricsConfig Properties");
    InstanceProperties result;
    for (const auto &entry : properties->snapshot()) {
        std::smatch match;
        if (std::regex_match(entry.first, match, pattern)) {
            if (match.size() != 3) throw std::invalid_argument("MetricsConfig regex requires two groups");
            auto &target = result[match[1].str()];
            if (!target) target = std::make_shared<LocalProperties>();
            target->set_property(match[2].str(), entry.second);
        }
    }
    return result;
}
MetricsConfig::Properties MetricsConfig::get_instance(const std::string &instance) const {
    if (!initialized_) throw std::logic_error("MetricsConfig has not been initialized");
    auto found = per_instance_sub_properties_.find(instance);
    if (found != per_instance_sub_properties_.end()) return found->second;
    found = per_instance_sub_properties_.find("*");
    return found == per_instance_sub_properties_.end() ? std::make_shared<LocalProperties>() : found->second;
}
}
