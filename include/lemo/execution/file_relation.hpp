// Apache Spark 4.0.1 FileRelation.scala. Apache License 2.0.
#pragma once
#include <string>
#include <vector>
namespace lemo::execution {
// Source input_files strings are URL-encoded paths.
// Observation of a file-backed relation. Returning fixed input URIs grants no
// file-selection, permission, filesystem or task-execution authority.
class FileRelation {
public:
    virtual ~FileRelation() = default;
    virtual std::vector<std::string> input_files() const = 0;
};
}
