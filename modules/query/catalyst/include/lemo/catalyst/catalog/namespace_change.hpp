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

#pragma once
#include <memory>
#include <string>
#include <utility>

namespace lemo::catalyst {
// Spark 4.0.1 NamespaceChange property operations, adapted for SupportsNamespaces.
class NamespaceChange {
public:
    class SetProperty;
    class RemoveProperty;
    virtual ~NamespaceChange() = default;
};

class NamespaceChange::SetProperty final : public NamespaceChange {
public:
    SetProperty(std::string property, std::string value)
        : property_(std::move(property)), value_(std::move(value)) {}

    const std::string &property() const { return property_; }
    const std::string &value() const { return value_; }

private:
    std::string property_;
    std::string value_;
};
class NamespaceChange::RemoveProperty final : public NamespaceChange {
public:
    explicit RemoveProperty(std::string property) : property_(std::move(property)) {}
    const std::string &property() const { return property_; }

private:
    std::string property_;
};
} // namespace lemo::catalyst
