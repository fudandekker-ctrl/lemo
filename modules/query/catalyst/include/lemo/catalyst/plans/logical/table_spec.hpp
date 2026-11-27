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
// Spark 4.0.1 v2Commands.scala TableSpecBase/TableSpec; statements.scala SerdeInfo/FormatClasses.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <map>
#include <optional>
#include <string>
namespace lemo::catalyst {
namespace table_spec_detail {
inline size_t hash_strings(const std::map<std::string, std::string> &values) {
    size_t hash = values.size();
    for (const auto &entry : values) {
        hash = hash * 31U + std::hash<std::string>{}(entry.first);
        hash = hash * 31U + std::hash<std::string>{}(entry.second);
    }
    return hash;
}
inline size_t hash_optional(const std::optional<std::string> &value) {
    return value ? 31U + std::hash<std::string>{}(*value) : 0;
}
}
class FormatClasses final : public execution::PlanningHeapObject {
    using GCArgs = std::tuple<std::string, std::string>;
    friend struct NodeFactory<FormatClasses>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string input, std::string output) { return {std::move(input), std::move(output)}; }
public:
    using Ptr = PlanningBorrow<const FormatClasses>;
    FormatClasses(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
    const std::string &input() const { return fields_.get<0>(); }
    const std::string &output() const { return fields_.get<1>(); }
    std::string to_string() const { return "INPUTFORMAT " + input() + " OUTPUTFORMAT " + output(); }
    bool equals(const FormatClasses &other) const { return input() == other.input() && output() == other.output(); }
    size_t hash_code() const { return std::hash<std::string>{}(input()) * 31U + std::hash<std::string>{}(output()); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<std::string, std::string> fields_;
};
class SerdeInfo final : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const SerdeInfo>;
    using Properties = std::map<std::string, std::string>;
private:
    using GCArgs = std::tuple<std::optional<std::string>, cppgc::Member<const FormatClasses>, std::optional<std::string>, Properties>;
    friend struct NodeFactory<SerdeInfo>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> stored_as = {},
            FormatClasses::Ptr formats = {}, std::optional<std::string> serde = {}, Properties properties = {}) {
        if (stored_as && formats) throw std::logic_error("Cannot specify both STORED AS and INPUTFORMAT/OUTPUTFORMAT");
        return {std::move(stored_as), access.member(formats), std::move(serde), std::move(properties)};
    }
public:
    SerdeInfo(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
    const std::optional<std::string> &stored_as() const { return fields_.get<0>(); }
    FormatClasses::Ptr format_classes() const { return CurrentAccess::get().local(fields_.get<1>()); }
    const std::optional<std::string> &serde() const { return fields_.get<2>(); }
    const Properties &serde_properties() const { return fields_.get<3>(); }
    static Ptr empty(PlanningOwnerAccess &access) {
        return access.host_service<SerdeInfo>("catalyst.SerdeInfo.empty", [](PlanningOwnerAccess &owner) { return NodeFactory<SerdeInfo>::make(owner); });
    }
    static void check_serde_prop_merging(const Properties &left, const Properties &right) {
        for (const auto &entry : left) if (right.count(entry.first))
            throw std::invalid_argument("Cannot safely merge Serde properties with overlapping keys: " + entry.first);
    }
    std::string describe() const {
        const std::string row_format = (serde() || !serde_properties().empty()) ?
            "ROW FORMAT " + (serde() ? "SERDE " + *serde() : std::string("DELIMITED")) : std::string{};
        if (stored_as()) return "STORED AS " + *stored_as() + ' ' + row_format;
        if (format_classes()) return "STORED AS " + format_classes()->to_string() + ' ' + row_format;
        return row_format;
    }
    Ptr merge(Ptr other) const {
        if (!other) throw std::invalid_argument("null SerdeInfo merge operand");
        check_serde_prop_merging(serde_properties(), other->serde_properties());
        const auto only = [](const char *name, const std::optional<std::string> &left, const std::optional<std::string> &right) {
            if (left && right && left != right) throw std::logic_error(std::string("Conflicting ") + name + " values");
            return left ? left : right;
        };
        auto stored = only("STORED AS", stored_as(), other->stored_as());
        auto formats = format_classes(), other_formats = other->format_classes();
        if (formats && other_formats && !formats->equals(*other_formats)) throw std::logic_error("Conflicting INPUTFORMAT/OUTPUTFORMAT values");
        auto serde_value = only("SERDE", serde(), other->serde());
        auto properties = serde_properties();
        properties.insert(other->serde_properties().begin(), other->serde_properties().end());
        auto access = CurrentAccess::get();
        return NodeFactory<SerdeInfo>::make(access, stored, formats ? formats : other_formats, serde_value, std::move(properties));
    }
    bool equals(const SerdeInfo &other) const {
        auto ours = format_classes(), theirs = other.format_classes();
        return stored_as() == other.stored_as() && bool(ours) == bool(theirs) && (!ours || ours->equals(*theirs)) &&
            serde() == other.serde() && serde_properties() == other.serde_properties();
    }
    size_t hash_code() const {
        size_t hash = table_spec_detail::hash_optional(stored_as());
        auto formats = format_classes(); hash = hash * 31U + (formats ? formats->hash_code() : 0);
        hash = hash * 31U + table_spec_detail::hash_optional(serde());
        return hash * 31U + table_spec_detail::hash_strings(serde_properties());
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<std::optional<std::string>, cppgc::Member<const FormatClasses>, std::optional<std::string>, Properties> fields_;
};
class TableSpecBase {
public:
    using Properties = std::map<std::string, std::string>;
    virtual ~TableSpecBase() = default;
    virtual const Properties &properties() const = 0;
    virtual const std::optional<std::string> &provider() const = 0;
    virtual const std::optional<std::string> &location() const = 0;
    virtual const std::optional<std::string> &comment() const = 0;
    virtual const std::optional<std::string> &collation() const = 0;
    virtual SerdeInfo::Ptr serde() const = 0;
    virtual bool external() const = 0;
};
class TableSpec final : public execution::PlanningHeapObject, public TableSpecBase {
    using GCArgs = std::tuple<Properties, std::optional<std::string>, Properties, std::optional<std::string>,
        std::optional<std::string>, std::optional<std::string>, cppgc::Member<const SerdeInfo>, bool>;
    friend struct NodeFactory<TableSpec>;
    static GCArgs prepare(PlanningOwnerAccess &access, Properties properties, std::optional<std::string> provider,
            Properties options, std::optional<std::string> location, std::optional<std::string> comment,
            std::optional<std::string> collation, SerdeInfo::Ptr serde, bool external) {
        return {std::move(properties), std::move(provider), std::move(options), std::move(location), std::move(comment),
            std::move(collation), access.member(serde), external};
    }
public:
    using Ptr = PlanningBorrow<const TableSpec>;
    TableSpec(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
    const Properties &properties() const override { return fields_.get<0>(); }
    const std::optional<std::string> &provider() const override { return fields_.get<1>(); }
    const Properties &options() const { return fields_.get<2>(); }
    const std::optional<std::string> &location() const override { return fields_.get<3>(); }
    const std::optional<std::string> &comment() const override { return fields_.get<4>(); }
    const std::optional<std::string> &collation() const override { return fields_.get<5>(); }
    SerdeInfo::Ptr serde() const override { return CurrentAccess::get().local(fields_.get<6>()); }
    bool external() const override { return fields_.get<7>(); }
    Ptr with_new_location(std::optional<std::string> location) const {
        auto access = CurrentAccess::get();
        return NodeFactory<TableSpec>::make(access, properties(), provider(), options(), std::move(location), comment(), collation(), serde(), external());
    }
    bool equals(const TableSpec &other) const {
        auto ours = serde(), theirs = other.serde();
        return properties() == other.properties() && provider() == other.provider() && options() == other.options() &&
            location() == other.location() && comment() == other.comment() && collation() == other.collation() &&
            bool(ours) == bool(theirs) && (!ours || ours->equals(*theirs)) && external() == other.external();
    }
    size_t hash_code() const {
        size_t hash = table_spec_detail::hash_strings(properties());
        hash = hash * 31U + table_spec_detail::hash_optional(provider());
        hash = hash * 31U + table_spec_detail::hash_strings(options());
        for (const auto &value : {location(), comment(), collation()}) hash = hash * 31U + table_spec_detail::hash_optional(value);
        auto serde_value = serde(); hash = hash * 31U + (serde_value ? serde_value->hash_code() : 0);
        return hash * 31U + external();
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<Properties, std::optional<std::string>, Properties, std::optional<std::string>, std::optional<std::string>,
        std::optional<std::string>, cppgc::Member<const SerdeInfo>, bool> fields_;
};
} // namespace lemo::catalyst
