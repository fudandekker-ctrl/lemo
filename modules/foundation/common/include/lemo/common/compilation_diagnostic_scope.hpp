#pragma once
#include <exception>
#include <string>
#include <utility>

namespace lemo {
namespace compilation_diagnostic_detail {
struct Frame {
    Frame *parent;
    const char *phase, *file;
    int line;
    bool reported=false;
    const void *description;
    std::string (*describe)(const void *);
};
inline thread_local Frame *current=nullptr;
using Observer = void (*)(Frame &,const std::exception *,const char *) noexcept;
inline thread_local Observer observer=nullptr;
}
// Structure only: node names/counts, never arg_string, tree_string or SQL literals.
template<class Node> std::string compilation_node_summary(const Node &node) {
    if (!node) return "node=null";
    std::string text="node="+node->node_name();
    const auto children=node->children();
    text+=" children="+std::to_string(children.size())+" [";
    size_t count=0;
    for (const auto &child:children) {
        if (count++==8) { text+="...";break; }
        text+=(count>1?",":"")+(child?child->node_name():std::string("null"));
    }
    return text+"]";
}
template<class Describe,class Action> decltype(auto) diagnose_compilation(
        const char *phase,const char *file,int line,const Describe &describe,Action &&action) {
    using namespace compilation_diagnostic_detail;
    if (current) current->reported=false;
    Frame frame{current,phase,file,line,false,&describe,
        [](const void *value) -> std::string { return (*static_cast<const Describe *>(value))(); }};
    struct Restore { Frame *parent; ~Restore(){current=parent;} } restore{current};
    current=&frame;
    try { return std::forward<Action>(action)(); }
    catch (const std::exception &error) { if (observer) observer(frame,&error,error.what());throw; }
    catch (...) { if (observer) observer(frame,nullptr,"non-standard compilation exception");throw; }
}
}
