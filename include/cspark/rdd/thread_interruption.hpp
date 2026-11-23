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
// Cooperative native mapping of the Java current-thread interrupt flag.
#pragma once
#include <exception>
namespace cspark::util {
class EventLoopInterrupted final : public std::exception {
public:
    const char *what() const noexcept override { return "event loop interrupted"; }
};
class ThreadInterruption {
public:
    static void interrupt_current_thread() { interrupted_ = true; }
    static bool interrupted() { const bool value = interrupted_;interrupted_ = false;return value; }
private:
    inline static thread_local bool interrupted_ = false;
};
}
