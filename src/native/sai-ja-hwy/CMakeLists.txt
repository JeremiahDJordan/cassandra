#
# Copyright IBM Corp.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

cmake_minimum_required(VERSION 3.16)
project(cassandra_sai_ja_hwy LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# Build or link Google Highway (pinned to v1.2.0) statically into libcassandra_sai_ja_hwy.
set(SAI_HWY_VERSION "1.2.0")
if(DEFINED HWY_SOURCE_DIR AND EXISTS "${HWY_SOURCE_DIR}/CMakeLists.txt")
    set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
    set(HWY_ENABLE_CONTRIB OFF CACHE BOOL "" FORCE)
    set(HWY_ENABLE_EXAMPLES OFF CACHE BOOL "" FORCE)
    set(HWY_ENABLE_TESTS OFF CACHE BOOL "" FORCE)
    set(HWY_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
    add_subdirectory("${HWY_SOURCE_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/highway" EXCLUDE_FROM_ALL)
    set(SAI_HWY_TARGET hwy)
else()
    find_package(hwy ${SAI_HWY_VERSION} EXACT CONFIG REQUIRED)
    set(SAI_HWY_TARGET hwy::hwy)
endif()

if(DEFINED JNI_INCLUDE_DIR)
    if(APPLE)
        set(JNI_INCLUDE_DIRS "${JNI_INCLUDE_DIR}" "${JNI_INCLUDE_DIR}/darwin")
    else()
        set(JNI_INCLUDE_DIRS "${JNI_INCLUDE_DIR}" "${JNI_INCLUDE_DIR}/linux")
    endif()
else()
    find_package(JNI REQUIRED)
endif()

add_library(cassandra_sai_ja_hwy SHARED
    src/sai_ja_hwy_kernels.cc
    src/sai_ja_hwy_jni.cc
    src/sai_ja_hwy_capi.cc
)

target_include_directories(cassandra_sai_ja_hwy PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${JNI_INCLUDE_DIRS}
)

target_compile_options(cassandra_sai_ja_hwy PRIVATE
    -O3
    -ffp-contract=off
    -fvisibility=hidden
    -Wall
    -Wextra
    -Wno-unused-parameter
)

target_link_libraries(cassandra_sai_ja_hwy PRIVATE ${SAI_HWY_TARGET})

set_target_properties(cassandra_sai_ja_hwy PROPERTIES
    OUTPUT_NAME "cassandra_sai_ja_hwy"
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)
