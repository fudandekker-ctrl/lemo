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
// C++ adaptation of Spark 4.0.1 ByteUnit.java at 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include <cstdint>
namespace cspark::network::util {
class ByteUnit {
public:
    static const ByteUnit BYTE, KiB, MiB, GiB, TiB, PiB;
    int64_t convert_from(int64_t value, ByteUnit source) const { return source.convert_to(value, *this); }
    int64_t convert_to(int64_t value, ByteUnit target) const;
    int64_t to_bytes(int64_t value) const;
    int64_t to_kib(int64_t value) const { return convert_to(value, KiB); }
    int64_t to_mib(int64_t value) const { return convert_to(value, MiB); }
    int64_t to_gib(int64_t value) const { return convert_to(value, GiB); }
    int64_t to_tib(int64_t value) const { return convert_to(value, TiB); }
    int64_t to_pib(int64_t value) const { return convert_to(value, PiB); }
private:
    constexpr ByteUnit(int64_t multiplier, const char *name) : multiplier_(multiplier), name_(name) {}
    int64_t multiplier_;
    const char *name_;
};
}
