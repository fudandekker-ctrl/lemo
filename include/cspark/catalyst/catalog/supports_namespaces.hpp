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
#include "cspark/catalyst/catalog/catalog_plugin.hpp"
#include "cspark/catalyst/catalog/catalog_errors.hpp"
namespace cspark::catalyst {
class NamespaceChange;
class SupportsNamespaces : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    using Namespace = std::vector<std::string>;
    using Properties = std::map<std::string, std::string>;
    inline static constexpr const char *PROP_LOCATION = "location", *PROP_COMMENT = "comment", *PROP_OWNER = "owner";
    virtual std::vector<Namespace> list_namespaces() const = 0;
    virtual std::vector<Namespace> list_namespaces(const Namespace &) const = 0;
    virtual Properties load_namespace_metadata(const Namespace &) const = 0;
    virtual bool namespace_exists(const Namespace &parts) const {
        try { load_namespace_metadata(parts); return true; }
        catch (const NoSuchNamespaceException &) { return false; }
    }
    virtual void create_namespace(const Namespace &, const Properties &) const = 0;
    virtual void alter_namespace(const Namespace &, const std::vector<std::shared_ptr<const NamespaceChange>> &) const = 0;
    virtual bool drop_namespace(const Namespace &, bool cascade) const = 0;
};
} // namespace cspark::catalyst
