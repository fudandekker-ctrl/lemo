#include "cspark/storage/hdfs_writer.hpp"
#include <iostream>
#include <stdexcept>

int main(int argc, char **argv) {
    try {
        if (argc != 3) throw std::invalid_argument("expected HDFS endpoint and candidate path");
        cspark::NativeHdfsWriter writer(argv[1], "", "partition-fixture", argv[2]);
        writer.ready();
        const auto inode = writer.file_id();
        if (!inode) throw std::runtime_error("native CREATE did not return an inode");
        std::cout << inode << std::endl;
        // The harness binds the inode at TM before allowing any data into HDFS.
        if (std::cin.get() != 'w') return 1;
        const std::string bytes(128 * 1024, 'x');
        writer.append(bytes.data(), bytes.size());
        std::cout << "written" << std::endl;
        // The crash scenario kills this process while the stream remains open.
        if (std::cin.get() != 'c') return 1;
        writer.close();
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
