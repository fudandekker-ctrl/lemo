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
// Native Java TimeUnit conversion boundary (saturating conversion, no thread APIs).
#pragma once
#include <cstdint>
namespace cspark::util {
class TimeUnit {
public:
    static const TimeUnit NANOSECONDS, MICROSECONDS, MILLISECONDS, SECONDS, MINUTES, HOURS, DAYS;
    int64_t convert(int64_t value, TimeUnit source) const;
private:
    explicit constexpr TimeUnit(int64_t nanos) : nanos_(nanos) {}
    const int64_t nanos_;
};
}
