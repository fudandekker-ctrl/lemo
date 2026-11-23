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
// Spark 4.0.1 SparkException.scala:27-38 message/cause constructor branch.
#pragma once
#include <exception>
#include <stdexcept>
#include <string>
#include <utility>
namespace cspark {
class SparkException : public std::runtime_error {
public:
    explicit SparkException(std::string message, std::exception_ptr cause = {})
        : std::runtime_error(std::move(message)), cause_(std::move(cause)) {}
    const std::exception_ptr &cause() const { return cause_; }
private:
    std::exception_ptr cause_;
};
}
