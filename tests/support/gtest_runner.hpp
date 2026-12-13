#pragma once

#include <cstdlib>
#include <string>

#include <gtest/gtest.h>

namespace lemo::test {

inline void initialize_googletest(int &argc, char **argv) {
    const char *directory = std::getenv("LEMO_GTEST_REPORT_DIR");
    const char *entry = std::getenv("LEMO_GTEST_ENTRY");
    if (directory && entry) {
        testing::GTEST_FLAG(output) = std::string("xml:") + directory + "/" + entry + ".xml";
    }
    testing::InitGoogleTest(&argc, argv);
}

} // namespace lemo::test
