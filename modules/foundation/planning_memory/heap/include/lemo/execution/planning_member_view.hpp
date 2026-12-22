#pragma once
#include "lemo/execution/planning_heap.hpp"
#include <iterator>
#include <vector>
#include <stdexcept>

namespace lemo::execution {
template<class T> class PlanningMemberView {
    using Storage = std::vector<cppgc::Member<T>>;
public:
    using Ptr = PlanningBorrow<T>;
    class const_iterator {
    public:
        using iterator_category = std::forward_iterator_tag;
        using value_type = Ptr;
        using reference = Ptr;
        using pointer = void;
        using difference_type = std::ptrdiff_t;
        const_iterator() = default;
        Ptr operator*() const { return CurrentAccess::local_member(parent_, storage_, index_); }
        const_iterator &operator++() { check(); if (index_ >= storage_->size()) throw std::out_of_range("planning child iterator"); ++index_; return *this; }
        const_iterator operator++(int) { auto old = *this; ++*this; return old; }
        bool operator==(const const_iterator &other) const {
            if (!storage_ && !other.storage_) return true;
            CurrentAccess::check_parents(parent_, other.parent_);
            if (storage_ != other.storage_) throw std::logic_error("planning child iterator storage mismatch");
            return index_ == other.index_;
        }
        bool operator!=(const const_iterator &other) const { return !(*this == other); }
    private:
        friend class PlanningMemberView;
        const_iterator(const PlanningBorrow<const PlanningHeapObject> &parent, const Storage *storage, bool at_end)
            : parent_(CurrentAccess::retain_parent(parent)), storage_(storage), index_(at_end ? storage_->size() : 0) {}
        void check() const { if (!parent_ || !storage_) throw std::logic_error("empty planning child iterator"); }
        PlanningBorrow<const PlanningHeapObject> parent_;
        const Storage *storage_ = nullptr;
        size_t index_ = 0;
    };
    size_t size() const { check(); return storage_->size(); }
    bool empty() const { return size() == 0; }
    Ptr operator[](size_t index) const { return CurrentAccess::local_member(parent_, storage_, index); }
    std::vector<Ptr> to_vector() const { check(); return std::vector<Ptr>(begin(), end()); }
    Ptr front() const { return (*this)[0]; }
    Ptr back() const { return (*this)[size() - 1]; }
    const_iterator begin() const { return {parent_, storage_, false}; }
    const_iterator end() const { return {parent_, storage_, true}; }
private:
    friend class PlanningHeapObject;
    PlanningMemberView(const PlanningHeapObject &parent, const Storage &storage)
        : parent_(CurrentAccess::local_self(parent)), storage_(&storage) {}
    void check() const { if (!parent_ || !storage_) throw std::logic_error("empty planning children view"); }
    PlanningBorrow<const PlanningHeapObject> parent_;
    const Storage *storage_;
};
}

namespace lemo::execution {
template<class T> PlanningMemberView<T> PlanningHeapObject::member_view(const std::vector<cppgc::Member<T>> &storage) const {
    return PlanningMemberView<T>(*this, storage);
}
}
