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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include <memory>
#include <string>
#include <vector>
namespace cspark::catalyst {
class Identifier {
public:
    virtual ~Identifier() = default;
    static std::shared_ptr<const Identifier> of(std::vector<std::string>, std::string);
    virtual const std::vector<std::string> &name_space() const = 0;
    virtual const std::string &name() const = 0;
    virtual std::string to_string() const = 0;
    virtual bool equals(const Identifier &) const = 0;
    virtual size_t hash_code() const = 0;
};
class IdentifierImpl final : public Identifier {
public:
    IdentifierImpl(std::vector<std::string> name_space, std::string name)
        : namespace_(std::move(name_space)), name_(std::move(name)) {}
    const std::vector<std::string> &name_space() const override { return namespace_; }
    const std::string &name() const override { return name_; }
    std::string to_string() const override;
    bool equals(const Identifier &) const override;
    size_t hash_code() const override;
private:
    const std::vector<std::string> namespace_;
    const std::string name_;
};
} // namespace cspark::catalyst
