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
// Spark 4.0.1 internal/config/Tests.scala singleton declaration slice.
#pragma once
#include "cspark/configuration/config_entry.hpp"
namespace cspark::internal::config {
class Tests {
public:
    static const Tests &get();
    Tests(const Tests &) = delete;
    Tests &operator=(const Tests &) = delete;
    const std::shared_ptr<ConfigEntry<bool>> resources_warning_testing, resource_profile_manager_testing;
private:
    Tests();
};
}
