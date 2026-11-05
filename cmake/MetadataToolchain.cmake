# Independent metadata ABI and runtime settings, shared by dependency and service builds.
set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(APPLE AND CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  # A modern compiler with the old macOS system libc++ is insufficient (pmr and
  # exception_ptr symbols). Resolve the runtime belonging to this compiler.
  get_filename_component(compiler_bin "${CMAKE_CXX_COMPILER}" DIRECTORY)
  get_filename_component(compiler_root "${compiler_bin}" DIRECTORY)
  set(CSPARK_CXX_RUNTIME_DIR "${compiler_root}/lib/c++" CACHE PATH "C++ runtime for isolated metadata service")
  if(EXISTS "${CSPARK_CXX_RUNTIME_DIR}/libc++.dylib")
    link_directories(BEFORE "${CSPARK_CXX_RUNTIME_DIR}")
    add_compile_options(-fno-omit-frame-pointer -femit-dwarf-unwind=always)
    add_link_options("-Wl,-rpath,${CSPARK_CXX_RUNTIME_DIR}")
    # Match exception phase 2 as well: the system _Unwind_Resume mixed with
    # LLVM libc++abi can terminate while propagating an ordinary service error.
    if(EXISTS "${compiler_root}/lib/unwind/libunwind.dylib")
      add_link_options("-L${compiler_root}/lib/unwind" "-Wl,-rpath,${compiler_root}/lib/unwind" -lunwind)
    endif()
  endif()
endif()
