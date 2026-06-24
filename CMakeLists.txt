cmake_minimum_required(VERSION 3.16)
project(iceberg_lite VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# ──── 依赖路径（来自 binarylibs） ────
set(BINARYLIBS_ROOT /home/sjl/binarylibs)

# libcurl
set(CURL_INCLUDE_DIR ${BINARYLIBS_ROOT}/kernel/dependency/libcurl/comm/include)
set(CURL_LIBRARY     ${BINARYLIBS_ROOT}/kernel/dependency/libcurl/comm/lib/libcurl.so)

# OpenSSL
set(OPENSSL_INCLUDE_DIR ${BINARYLIBS_ROOT}/kernel/dependency/openssl/comm/include)
set(OPENSSL_SSL_LIBRARY  ${BINARYLIBS_ROOT}/kernel/dependency/openssl/comm/lib/libssl.so)
set(OPENSSL_CRYPTO_LIBRARY ${BINARYLIBS_ROOT}/kernel/dependency/openssl/comm/lib/libcrypto.so)

# uuid (系统)
find_library(UUID_LIBRARY NAMES uuid PATHS /usr/lib64)
find_path(UUID_INCLUDE_DIR NAMES uuid/uuid.h PATHS /usr/include)

# ──── 库 ────
set(SOURCES
    src/schema.cc
    src/metadata.cc
    src/s3_io.cc
    src/table.cc
)

add_library(iceberg_lite STATIC ${SOURCES})

target_include_directories(iceberg_lite
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}/include>
        $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}/third_party>
        $<INSTALL_INTERFACE:include>
    PRIVATE
        ${CURL_INCLUDE_DIR}
        ${OPENSSL_INCLUDE_DIR}
        ${UUID_INCLUDE_DIR}
)

target_link_libraries(iceberg_lite
    PUBLIC
        ${CURL_LIBRARY}
        ${OPENSSL_SSL_LIBRARY}
        ${OPENSSL_CRYPTO_LIBRARY}
        ${UUID_LIBRARY}
)

# ──── 编译选项 ────
target_compile_options(iceberg_lite PRIVATE -Wall -Wextra -O2 -g)

# ──── 示例 ────
option(ICEBERG_LITE_BUILD_EXAMPLES "Build examples" ON)
if(ICEBERG_LITE_BUILD_EXAMPLES)
    add_executable(iceberg_demo example/demo.cc)
    target_link_libraries(iceberg_demo iceberg_lite)
endif()

# ──── 安装 ────
install(TARGETS iceberg_lite
    ARCHIVE DESTINATION lib
    LIBRARY DESTINATION lib
)
install(DIRECTORY include/iceberg_lite DESTINATION include)
