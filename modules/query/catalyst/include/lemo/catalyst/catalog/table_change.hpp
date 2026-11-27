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
// Apache Spark 4.0.1 TableChange.java, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Descriptor definitions only.
#pragma once
#include "lemo/catalyst/catalog/table_change_arrays.hpp"
#include "lemo/catalyst/catalog/column_default_value.hpp"

namespace lemo::catalyst {
// java.lang.Boolean reference for DeleteColumn.ifExists: the pinned source
// compares references, including null, rather than unboxed Boolean values.
class TableChangeBoolean final : public execution::PlanningHeapObject {
    using GCArgs = std::tuple<bool>;
    friend struct NodeFactory<TableChangeBoolean>;
    static GCArgs prepare(PlanningOwnerAccess &, bool value) { return {value}; }
public:
    using Ptr = PlanningBorrow<const TableChangeBoolean>;
    TableChangeBoolean(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), value_(std::get<0>(args)) {}
    bool boolean_value() const { return value_; }
    static Ptr value_of(PlanningOwnerAccess &access, bool value) {
        return access.host_service<TableChangeBoolean>(value ? "java.lang.Boolean.TRUE" : "java.lang.Boolean.FALSE",
            [value](PlanningOwnerAccess &owner) { return NodeFactory<TableChangeBoolean>::make(owner, value); });
    }
private:
    bool value_;
};
class TableChange : public execution::PlanningHeapObject {
protected:
    explicit TableChange(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const TableChange>;
    using StringArray = table_change_detail::StringArray;
    using NamedReferenceArray = table_change_detail::NamedReferenceArray;
    class SetProperty; class RemoveProperty; class ColumnPosition; class First; class After;
    class ColumnChange; class AddColumn; class RenameColumn; class UpdateColumnType;
    class UpdateColumnNullability; class UpdateColumnComment; class UpdateColumnPosition;
    class UpdateColumnDefaultValue; class DeleteColumn; class ClusterBy;
    virtual bool equals(const TableChange &other) const { return this == &other; }
    virtual size_t hash_code() const { return std::hash<const void *>{}(this); }
    static Ptr set_property(PlanningOwnerAccess &, std::string, std::string);
    static Ptr remove_property(PlanningOwnerAccess &, std::string);
    static Ptr add_column(PlanningOwnerAccess &, StringArray::Ptr, AnnotatedType);
    static Ptr add_column(PlanningOwnerAccess &, StringArray::Ptr, AnnotatedType, bool);
    static Ptr add_column(PlanningOwnerAccess &, StringArray::Ptr, AnnotatedType, bool, std::optional<std::string>);
    static Ptr add_column(PlanningOwnerAccess &, StringArray::Ptr, AnnotatedType, bool, std::optional<std::string>,
        PlanningBorrow<const ColumnPosition>, ColumnDefaultValue::Ptr);
    static Ptr rename_column(PlanningOwnerAccess &, StringArray::Ptr, std::string);
    static Ptr update_column_type(PlanningOwnerAccess &, StringArray::Ptr, AnnotatedType);
    static Ptr update_column_nullability(PlanningOwnerAccess &, StringArray::Ptr, bool);
    static Ptr update_column_comment(PlanningOwnerAccess &, StringArray::Ptr, std::string);
    static Ptr update_column_position(PlanningOwnerAccess &, StringArray::Ptr, PlanningBorrow<const ColumnPosition>);
    static Ptr update_column_default_value(PlanningOwnerAccess &, StringArray::Ptr, std::string);
    static Ptr delete_column(PlanningOwnerAccess &, StringArray::Ptr, TableChangeBoolean::Ptr);
    static Ptr cluster_by(PlanningOwnerAccess &, NamedReferenceArray::Ptr);
};
class TableChange::ColumnPosition : public execution::PlanningHeapObject {
protected:
    explicit ColumnPosition(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const ColumnPosition>;
    static Ptr first(PlanningOwnerAccess &);
    static Ptr after(PlanningOwnerAccess &, std::string);
    virtual bool equals(const ColumnPosition &other) const { return this == &other; }
    virtual size_t hash_code() const { return std::hash<const void *>{}(this); }
    // Java Object.toString is inherited by custom positions. The native
    // diagnostic label adds no required provider method or structural key.
    virtual std::string to_string() const { return "<ColumnPosition>"; }
};
class TableChange::First final : public ColumnPosition {
    struct Key {};
    struct GCArgs {};
    friend class ColumnPosition;
    friend struct NodeFactory<First>;
    static GCArgs prepare(PlanningOwnerAccess &, Key) { return {}; }
public:
    First(PlanningOwnerAccess &access, GCArgs &&) noexcept : ColumnPosition(access) {}
    std::string to_string() const override { return "FIRST"; }
};
inline TableChange::ColumnPosition::Ptr TableChange::ColumnPosition::first(PlanningOwnerAccess &access) {
    return access.host_service<First>("catalyst.TableChange.First", [](PlanningOwnerAccess &owner) {
        return NodeFactory<First>::make(owner, First::Key{});
    });
}
class TableChange::After final : public ColumnPosition {
    using GCArgs = std::tuple<std::string>;
    friend struct NodeFactory<After>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string column) { return {std::move(column)}; }
public:
    After(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ColumnPosition(access), fields_(std::move(args)) {}
    const std::string &column() const { return fields_.get<0>(); }
    std::string to_string() const override { return "AFTER " + column(); }
    bool equals(const ColumnPosition &other) const override {
        const auto *position = dynamic_cast<const After *>(&other);
        return position && column() == position->column();
    }
    size_t hash_code() const override { return 31 + std::hash<std::string>{}(column()); }
    void Trace(cppgc::Visitor *visitor) const override { ColumnPosition::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<std::string> fields_;
};
inline TableChange::ColumnPosition::Ptr TableChange::ColumnPosition::after(PlanningOwnerAccess &access, std::string column) {
    return NodeFactory<After>::make(access, std::move(column));
}
class TableChange::ColumnChange : public TableChange {
protected:
    explicit ColumnChange(PlanningOwnerAccess &access) noexcept : TableChange(access) {}
public:
    virtual StringArray::Ptr field_names() const = 0;
};
namespace table_change_detail {
inline bool value_equal(const std::optional<std::string> &a, const std::optional<std::string> &b) { return a == b; }
inline size_t value_hash(const std::optional<std::string> &value) { return value ? std::hash<std::string>{}(*value) : 0; }
template<class T> bool value_equal(PlanningBorrow<const T> a, PlanningBorrow<const T> b) {
    if (CurrentAccess::get().same_identity(a, b)) return true;
    return a && b && a->equals(*b);
}
template<class T> size_t value_hash(PlanningBorrow<const T> value) { return value ? value->hash_code() : 0; }
template<class Array> bool array_equal(PlanningBorrow<const Array> a, PlanningBorrow<const Array> b) {
    if (CurrentAccess::get().same_identity(a, b)) return true;
    if (!a || !b) return false;
    if (a->length() != b->length()) return false;
    for (int32_t i = 0; i < a->length(); ++i) if (!value_equal(a->apply(i), b->apply(i))) return false;
    return true;
}
template<class Array> size_t array_hash(PlanningBorrow<const Array> array) {
    if (!array) return 0;
    size_t result = 1;
    for (int32_t i = 0; i < array->length(); ++i) result = 31 * result + value_hash(array->apply(i));
    return result;
}
inline size_t data_type_hash(const AnnotatedType &type) { return type.native_type.Hash() * 31 + type_annotations_hash(type.annotations); }
} // namespace table_change_detail
class TableChange::SetProperty final : public TableChange {
    using GCArgs = std::tuple<std::string, std::string>;
    friend struct NodeFactory<SetProperty>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string property, std::string value) { return {std::move(property), std::move(value)}; }
public:
    SetProperty(PlanningOwnerAccess &access, GCArgs &&args) noexcept : TableChange(access), fields_(std::move(args)) {}
    const std::string &property() const { return fields_.get<0>(); }
    const std::string &value() const { return fields_.get<1>(); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const SetProperty *>(&other);
        return change && property() == change->property() && value() == change->value();
    }
    size_t hash_code() const override {
        size_t result = 1;
        result = 31 * result + std::hash<std::string>{}(property());
        result = 31 * result + std::hash<std::string>{}(value());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { TableChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<std::string, std::string> fields_;
};
class TableChange::RemoveProperty final : public TableChange {
    using GCArgs = std::tuple<std::string>;
    friend struct NodeFactory<RemoveProperty>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string property) { return {std::move(property)}; }
public:
    RemoveProperty(PlanningOwnerAccess &access, GCArgs &&args) noexcept : TableChange(access), fields_(std::move(args)) {}
    const std::string &property() const { return fields_.get<0>(); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const RemoveProperty *>(&other);
        return change && property() == change->property();
    }
    size_t hash_code() const override {
        size_t result = 1;
        result = 31 * result + std::hash<std::string>{}(property());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { TableChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<std::string> fields_;
};
class TableChange::AddColumn final : public ColumnChange {
    using GCArgs = std::tuple<cppgc::Member<const StringArray>, QualifiedNative<AnnotatedType>, bool, std::optional<std::string>, cppgc::Member<const ColumnPosition>, cppgc::Member<const ColumnDefaultValue>>;
    friend struct NodeFactory<AddColumn>;
    static GCArgs prepare(PlanningOwnerAccess &access, StringArray::Ptr field_names, AnnotatedType data_type, bool is_nullable, std::optional<std::string> comment, ColumnPosition::Ptr position, ColumnDefaultValue::Ptr default_value) { return {access.member(field_names), qualify_native(std::move(data_type)), std::move(is_nullable), std::move(comment), access.member(position), access.member(default_value)}; }
public:
    AddColumn(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ColumnChange(access), fields_(std::move(args)) {}
    StringArray::Ptr field_names() const override { return CurrentAccess::get().local(fields_.get<0>()); }
    AnnotatedType data_type() const { return fields_.get<1>().get(); }
    bool is_nullable() const { return fields_.get<2>(); }
    std::optional<std::string> comment() const { return fields_.get<3>(); }
    ColumnPosition::Ptr position() const { return CurrentAccess::get().local(fields_.get<4>()); }
    ColumnDefaultValue::Ptr default_value() const { return CurrentAccess::get().local(fields_.get<5>()); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const AddColumn *>(&other);
        return change && table_change_detail::array_equal(field_names(), change->field_names()) && data_type() == change->data_type() && is_nullable() == change->is_nullable() && comment() == change->comment() && table_change_detail::value_equal(position(), change->position()) && table_change_detail::value_equal(default_value(), change->default_value());
    }
    size_t hash_code() const override {
        size_t result = 1;
        result = 31 * result + table_change_detail::data_type_hash(data_type());
        result = 31 * result + (is_nullable() ? 1231 : 1237);
        result = 31 * result + table_change_detail::value_hash(comment());
        result = 31 * result + table_change_detail::value_hash(position());
        result = 31 * result + table_change_detail::array_hash(field_names());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { ColumnChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const StringArray>, QualifiedNative<AnnotatedType>, bool, std::optional<std::string>, cppgc::Member<const ColumnPosition>, cppgc::Member<const ColumnDefaultValue>> fields_;
};
class TableChange::RenameColumn final : public ColumnChange {
    using GCArgs = std::tuple<cppgc::Member<const StringArray>, std::string>;
    friend struct NodeFactory<RenameColumn>;
    static GCArgs prepare(PlanningOwnerAccess &access, StringArray::Ptr field_names, std::string new_name) { return {access.member(field_names), std::move(new_name)}; }
public:
    RenameColumn(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ColumnChange(access), fields_(std::move(args)) {}
    StringArray::Ptr field_names() const override { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::string &new_name() const { return fields_.get<1>(); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const RenameColumn *>(&other);
        return change && table_change_detail::array_equal(field_names(), change->field_names()) && new_name() == change->new_name();
    }
    size_t hash_code() const override {
        size_t result = 1;
        result = 31 * result + std::hash<std::string>{}(new_name());
        result = 31 * result + table_change_detail::array_hash(field_names());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { ColumnChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const StringArray>, std::string> fields_;
};
class TableChange::UpdateColumnType final : public ColumnChange {
    using GCArgs = std::tuple<cppgc::Member<const StringArray>, QualifiedNative<AnnotatedType>>;
    friend struct NodeFactory<UpdateColumnType>;
    static GCArgs prepare(PlanningOwnerAccess &access, StringArray::Ptr field_names, AnnotatedType new_data_type) { return {access.member(field_names), qualify_native(std::move(new_data_type))}; }
public:
    UpdateColumnType(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ColumnChange(access), fields_(std::move(args)) {}
    StringArray::Ptr field_names() const override { return CurrentAccess::get().local(fields_.get<0>()); }
    AnnotatedType new_data_type() const { return fields_.get<1>().get(); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const UpdateColumnType *>(&other);
        return change && table_change_detail::array_equal(field_names(), change->field_names()) && new_data_type() == change->new_data_type();
    }
    size_t hash_code() const override {
        size_t result = 1;
        result = 31 * result + table_change_detail::data_type_hash(new_data_type());
        result = 31 * result + table_change_detail::array_hash(field_names());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { ColumnChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const StringArray>, QualifiedNative<AnnotatedType>> fields_;
};
class TableChange::UpdateColumnNullability final : public ColumnChange {
    using GCArgs = std::tuple<cppgc::Member<const StringArray>, bool>;
    friend struct NodeFactory<UpdateColumnNullability>;
    static GCArgs prepare(PlanningOwnerAccess &access, StringArray::Ptr field_names, bool nullable) { return {access.member(field_names), std::move(nullable)}; }
public:
    UpdateColumnNullability(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ColumnChange(access), fields_(std::move(args)) {}
    StringArray::Ptr field_names() const override { return CurrentAccess::get().local(fields_.get<0>()); }
    bool nullable() const { return fields_.get<1>(); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const UpdateColumnNullability *>(&other);
        return change && table_change_detail::array_equal(field_names(), change->field_names()) && nullable() == change->nullable();
    }
    size_t hash_code() const override {
        size_t result = 1;
        result = 31 * result + (nullable() ? 1231 : 1237);
        result = 31 * result + table_change_detail::array_hash(field_names());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { ColumnChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const StringArray>, bool> fields_;
};
class TableChange::UpdateColumnComment final : public ColumnChange {
    using GCArgs = std::tuple<cppgc::Member<const StringArray>, std::string>;
    friend struct NodeFactory<UpdateColumnComment>;
    static GCArgs prepare(PlanningOwnerAccess &access, StringArray::Ptr field_names, std::string new_comment) { return {access.member(field_names), std::move(new_comment)}; }
public:
    UpdateColumnComment(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ColumnChange(access), fields_(std::move(args)) {}
    StringArray::Ptr field_names() const override { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::string &new_comment() const { return fields_.get<1>(); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const UpdateColumnComment *>(&other);
        return change && table_change_detail::array_equal(field_names(), change->field_names()) && new_comment() == change->new_comment();
    }
    size_t hash_code() const override {
        size_t result = 1;
        result = 31 * result + std::hash<std::string>{}(new_comment());
        result = 31 * result + table_change_detail::array_hash(field_names());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { ColumnChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const StringArray>, std::string> fields_;
};
class TableChange::UpdateColumnPosition final : public ColumnChange {
    using GCArgs = std::tuple<cppgc::Member<const StringArray>, cppgc::Member<const ColumnPosition>>;
    friend struct NodeFactory<UpdateColumnPosition>;
    static GCArgs prepare(PlanningOwnerAccess &access, StringArray::Ptr field_names, ColumnPosition::Ptr position) { return {access.member(field_names), access.member(position)}; }
public:
    UpdateColumnPosition(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ColumnChange(access), fields_(std::move(args)) {}
    StringArray::Ptr field_names() const override { return CurrentAccess::get().local(fields_.get<0>()); }
    ColumnPosition::Ptr position() const { return CurrentAccess::get().local(fields_.get<1>()); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const UpdateColumnPosition *>(&other);
        return change && table_change_detail::array_equal(field_names(), change->field_names()) && table_change_detail::value_equal(position(), change->position());
    }
    size_t hash_code() const override {
        size_t result = 1;
        result = 31 * result + table_change_detail::value_hash(position());
        result = 31 * result + table_change_detail::array_hash(field_names());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { ColumnChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const StringArray>, cppgc::Member<const ColumnPosition>> fields_;
};
class TableChange::UpdateColumnDefaultValue final : public ColumnChange {
    using GCArgs = std::tuple<cppgc::Member<const StringArray>, std::string>;
    friend struct NodeFactory<UpdateColumnDefaultValue>;
    static GCArgs prepare(PlanningOwnerAccess &access, StringArray::Ptr field_names, std::string new_default_value) { return {access.member(field_names), std::move(new_default_value)}; }
public:
    UpdateColumnDefaultValue(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ColumnChange(access), fields_(std::move(args)) {}
    StringArray::Ptr field_names() const override { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::string &new_default_value() const { return fields_.get<1>(); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const UpdateColumnDefaultValue *>(&other);
        return change && table_change_detail::array_equal(field_names(), change->field_names()) && new_default_value() == change->new_default_value();
    }
    size_t hash_code() const override {
        size_t result = 1;
        result = 31 * result + std::hash<std::string>{}(new_default_value());
        result = 31 * result + table_change_detail::array_hash(field_names());
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { ColumnChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const StringArray>, std::string> fields_;
};
class TableChange::DeleteColumn final : public ColumnChange {
    using GCArgs = std::tuple<cppgc::Member<const StringArray>, cppgc::Member<const TableChangeBoolean>>;
    friend struct NodeFactory<DeleteColumn>;
    static GCArgs prepare(PlanningOwnerAccess &access, StringArray::Ptr field_names, TableChangeBoolean::Ptr if_exists) { return {access.member(field_names), access.member(if_exists)}; }
public:
    DeleteColumn(PlanningOwnerAccess &access, GCArgs &&args) noexcept : ColumnChange(access), fields_(std::move(args)) {}
    StringArray::Ptr field_names() const override { return CurrentAccess::get().local(fields_.get<0>()); }
    TableChangeBoolean::Ptr if_exists() const { return CurrentAccess::get().local(fields_.get<1>()); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const DeleteColumn *>(&other);
        return change && table_change_detail::array_equal(field_names(), change->field_names()) && CurrentAccess::get().same_identity(if_exists(), change->if_exists());
    }
    size_t hash_code() const override {
        return table_change_detail::array_hash(field_names());
    }
    void Trace(cppgc::Visitor *visitor) const override { ColumnChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const StringArray>, cppgc::Member<const TableChangeBoolean>> fields_;
};
class TableChange::ClusterBy final : public TableChange {
    using GCArgs = std::tuple<cppgc::Member<const NamedReferenceArray>>;
    friend struct NodeFactory<ClusterBy>;
    static GCArgs prepare(PlanningOwnerAccess &access, NamedReferenceArray::Ptr clustering_columns) { return {access.member(clustering_columns)}; }
public:
    ClusterBy(PlanningOwnerAccess &access, GCArgs &&args) noexcept : TableChange(access), fields_(std::move(args)) {}
    NamedReferenceArray::Ptr clustering_columns() const { return CurrentAccess::get().local(fields_.get<0>()); }
    bool equals(const TableChange &other) const override {
        if (this == &other) return true;
        const auto *change = dynamic_cast<const ClusterBy *>(&other);
        return change && table_change_detail::array_equal(clustering_columns(), change->clustering_columns());
    }
    size_t hash_code() const override {
        return table_change_detail::array_hash(clustering_columns());
    }
    void Trace(cppgc::Visitor *visitor) const override { TableChange::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const NamedReferenceArray>> fields_;
};
inline TableChange::Ptr TableChange::set_property(PlanningOwnerAccess &access, std::string property, std::string value) {
    return NodeFactory<SetProperty>::make(access, std::move(property), std::move(value));
}
inline TableChange::Ptr TableChange::remove_property(PlanningOwnerAccess &access, std::string property) {
    return NodeFactory<RemoveProperty>::make(access, std::move(property));
}
inline TableChange::Ptr TableChange::add_column(PlanningOwnerAccess &access, StringArray::Ptr field_names, AnnotatedType data_type, bool is_nullable, std::optional<std::string> comment, ColumnPosition::Ptr position, ColumnDefaultValue::Ptr default_value) {
    return NodeFactory<AddColumn>::make(access, std::move(field_names), std::move(data_type), std::move(is_nullable), std::move(comment), std::move(position), std::move(default_value));
}
inline TableChange::Ptr TableChange::rename_column(PlanningOwnerAccess &access, StringArray::Ptr field_names, std::string new_name) {
    return NodeFactory<RenameColumn>::make(access, std::move(field_names), std::move(new_name));
}
inline TableChange::Ptr TableChange::update_column_type(PlanningOwnerAccess &access, StringArray::Ptr field_names, AnnotatedType new_data_type) {
    return NodeFactory<UpdateColumnType>::make(access, std::move(field_names), std::move(new_data_type));
}
inline TableChange::Ptr TableChange::update_column_nullability(PlanningOwnerAccess &access, StringArray::Ptr field_names, bool nullable) {
    return NodeFactory<UpdateColumnNullability>::make(access, std::move(field_names), std::move(nullable));
}
inline TableChange::Ptr TableChange::update_column_comment(PlanningOwnerAccess &access, StringArray::Ptr field_names, std::string new_comment) {
    return NodeFactory<UpdateColumnComment>::make(access, std::move(field_names), std::move(new_comment));
}
inline TableChange::Ptr TableChange::update_column_position(PlanningOwnerAccess &access, StringArray::Ptr field_names, ColumnPosition::Ptr position) {
    return NodeFactory<UpdateColumnPosition>::make(access, std::move(field_names), std::move(position));
}
inline TableChange::Ptr TableChange::update_column_default_value(PlanningOwnerAccess &access, StringArray::Ptr field_names, std::string new_default_value) {
    return NodeFactory<UpdateColumnDefaultValue>::make(access, std::move(field_names), std::move(new_default_value));
}
inline TableChange::Ptr TableChange::delete_column(PlanningOwnerAccess &access, StringArray::Ptr field_names, TableChangeBoolean::Ptr if_exists) {
    return NodeFactory<DeleteColumn>::make(access, std::move(field_names), std::move(if_exists));
}
inline TableChange::Ptr TableChange::cluster_by(PlanningOwnerAccess &access, NamedReferenceArray::Ptr clustering_columns) {
    return NodeFactory<ClusterBy>::make(access, std::move(clustering_columns));
}
inline TableChange::Ptr TableChange::add_column(PlanningOwnerAccess &access, StringArray::Ptr names, AnnotatedType type) {
    return add_column(access, names, std::move(type), true, std::nullopt, {}, {});
}
inline TableChange::Ptr TableChange::add_column(PlanningOwnerAccess &access, StringArray::Ptr names, AnnotatedType type, bool nullable) {
    return add_column(access, names, std::move(type), nullable, std::nullopt, {}, {});
}
inline TableChange::Ptr TableChange::add_column(PlanningOwnerAccess &access, StringArray::Ptr names, AnnotatedType type, bool nullable, std::optional<std::string> comment) {
    return add_column(access, names, std::move(type), nullable, std::move(comment), {}, {});
}
} // namespace lemo::catalyst
