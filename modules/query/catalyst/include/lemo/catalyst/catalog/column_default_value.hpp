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
// Spark 4.0.1 connector/catalog/ColumnDefaultValue.java, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Metadata only: no SQL parsing or evaluation.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"
#include <functional>

namespace lemo::catalyst {
class ColumnDefaultValue : public execution::PlanningHeapObject {
protected:
    using GCArgs = std::tuple<std::string, cppgc::Member<const connector::Literal>>;
    friend struct NodeFactory<ColumnDefaultValue>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string sql, PlanningBorrow<const connector::Literal> value) {
        if (!value) throw std::invalid_argument("ColumnDefaultValue requires its literal");
        return {std::move(sql), access.member(value)};
    }
public:
    using Ptr = PlanningBorrow<const ColumnDefaultValue>;
    ColumnDefaultValue(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
    virtual const std::string &get_sql() const { return fields_.get<0>(); }
    virtual PlanningBorrow<const connector::Literal> get_value() const { return CurrentAccess::get().local(fields_.get<1>()); }
    virtual bool equals(const ColumnDefaultValue &other) const {
        if (this == &other) return true;
        auto access = CurrentAccess::get();
        return fields_.get<0>() == other.fields_.get<0>() &&
            access.local(fields_.get<1>())->equals(*access.local(other.fields_.get<1>()));
    }
    virtual size_t hash_code() const { return (31 + std::hash<std::string>{}(fields_.get<0>())) * 31 + CurrentAccess::get().local(fields_.get<1>())->hash_code(); }
    virtual std::string to_string() const { return "ColumnDefaultValue{sql='" + fields_.get<0>() + "', value=" + CurrentAccess::get().local(fields_.get<1>())->describe() + '}'; }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<std::string, cppgc::Member<const connector::Literal>> fields_;
};
} // namespace lemo::catalyst
