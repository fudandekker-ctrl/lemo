/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Source: core/src/main/scala/org/apache/spark/SparkContext.scala:
// get/setLocalProperties, get/setLocalProperty, set/clear/getCallSite and stopInNewThread.
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/shuffle_services.hpp"
#include "cspark/rdd/utils.hpp"
#include "cspark/rdd/native_daemon_thread.hpp"
#include <iostream>
#include "cspark/configuration/internal_config.hpp"
#include <cstdlib>
namespace cspark {
std::shared_ptr<shuffle::ShuffleRegistration> SparkContext::shuffle_registration() const {
    auto environment=env();
    if (!environment) throw std::logic_error("ShuffleDependency requires its registration environment");
    return environment->shuffle_manager();
}
void SparkContext::register_shuffle_driver(int32_t shuffle_id) const {
    auto driver=shuffle_driver_components();
    if (!driver) throw std::logic_error("ShuffleDependency requires its driver components");
    driver->register_shuffle(shuffle_id);
}
void SparkContext::stop_in_new_thread() {
    auto self=shared_from_this();
    util::NativeDaemonThread thread("stop-spark-context",[self=std::move(self)] {
        try { self->stop(); }
        catch (...) {
            const auto error=std::current_exception();
            self->log_stop_error(error);
            std::rethrow_exception(error);
        }
    });
    thread.start();
    // Source daemon is not joined here. Native body retains this Context until
    // stop/log/rethrow finishes; abandoning the wrapper does not become a fence.
}
void SparkContext::log_stop_error(std::exception_ptr error) const {
    std::cerr<<"Error stopping SparkContext: ";
    try { std::rethrow_exception(error); }
    catch (const std::exception &value) { std::cerr<<value.what()<<'\n'; }
    catch (...) { std::cerr<<"non-standard exception\n"; }
}

int32_t SparkContext::executor_memory_in_mb(const SparkConf &conf) {
    auto memory = conf.get_option(internal::config::Package::get().executor_memory->key);
    if (!memory) if (const char *value = std::getenv("SPARK_EXECUTOR_MEMORY")) memory = value;
    if (!memory) if (const char *value = std::getenv("SPARK_MEM")) memory = value;
    return memory ? util::Utils::memory_string_to_mb(*memory) : 1024;
}

std::optional<std::string> SparkContext::get_local_property(const std::string &key) const {
    const auto properties = get_local_properties();
    return properties ? properties->get_property(key) : std::nullopt;
}
void SparkContext::set_local_property(const std::string &key, std::optional<std::string> value) {
    const auto properties = get_local_properties();
    if (!properties) throw std::invalid_argument("SparkContext has null local properties");
    if (value) properties->set_property(key, *value);
    else properties->remove(key);
}
void SparkContext::set_call_site(const std::string &short_form) {
    set_local_property(util::CallSite::SHORT_FORM, short_form);
}
void SparkContext::set_call_site(const util::CallSite &site) {
    set_local_property(util::CallSite::SHORT_FORM, site.short_form);
    set_local_property(util::CallSite::LONG_FORM, site.long_form);
}
void SparkContext::clear_call_site() {
    set_local_property(util::CallSite::SHORT_FORM, std::nullopt);
    set_local_property(util::CallSite::LONG_FORM, std::nullopt);
}
util::CallSite SparkContext::get_call_site() const {
    std::optional<util::CallSite> captured;
    const auto capture = [&]() -> const util::CallSite & {
        if (!captured) captured.emplace(capture_call_site());
        return *captured;
    };
    // Match Scala's left-to-right argument evaluation and lazy capture: first
    // short override/fallback, then read the long override/fallback.
    const auto short_override = get_local_property(util::CallSite::SHORT_FORM);
    const std::string short_form = short_override ? *short_override : capture().short_form;
    const auto long_override = get_local_property(util::CallSite::LONG_FORM);
    const std::string long_form = long_override ? *long_override : capture().long_form;
    return {short_form, long_form};
}
} // namespace cspark
