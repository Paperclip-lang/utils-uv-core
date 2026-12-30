cmake_minimum_required(VERSION 3.20)
project(paper_uv_core LANGUAGES C)

include(FetchContent)
set(LIBUV_BUILD_SHARED OFF CACHE BOOL "" FORCE)
set(LIBUV_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(LIBUV_BUILD_BENCH OFF CACHE BOOL "" FORCE)
FetchContent_Declare(libuv
    GIT_REPOSITORY https://github.com/libuv/libuv.git
    GIT_TAG 840404ce8ba7cc0204be52389a6cfff9f2c90fb6
)
FetchContent_MakeAvailable(libuv)
set_property(TARGET uv_a PROPERTY POSITION_INDEPENDENT_CODE ON)

add_library(paper_uv_core SHARED native/uv_core.c)
target_compile_features(paper_uv_core PRIVATE c_std_11)
target_link_libraries(paper_uv_core PRIVATE uv_a)
add_library(paper_uv_core_static STATIC native/uv_core.c)
target_compile_features(paper_uv_core_static PRIVATE c_std_11)
target_compile_definitions(paper_uv_core_static PRIVATE PAPER_UV_STATIC)
target_link_libraries(paper_uv_core_static PRIVATE uv_a)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    set(uv_core_exports "${CMAKE_CURRENT_SOURCE_DIR}/native/exports.map")
    target_link_options(paper_uv_core PRIVATE "LINKER:--version-script=${uv_core_exports}")
    set_property(TARGET paper_uv_core APPEND PROPERTY LINK_DEPENDS "${uv_core_exports}")
endif()
set_target_properties(paper_uv_core PROPERTIES
    PREFIX ""
    SUFFIX ".so"
    C_VISIBILITY_PRESET hidden
)

install(TARGETS paper_uv_core
    LIBRARY DESTINATION . COMPONENT bridge
    RUNTIME DESTINATION . COMPONENT bridge
)
install(FILES LICENSE DESTINATION . COMPONENT bridge)
install(FILES "${libuv_SOURCE_DIR}/LICENSE" DESTINATION . RENAME LICENSE-libuv COMPONENT bridge)
install(FILES "${libuv_SOURCE_DIR}/LICENSE-extra" DESTINATION . RENAME LICENSE-libuv-extra COMPONENT bridge)

install(TARGETS paper_uv_core_static uv_a ARCHIVE DESTINATION . COMPONENT static)
install(FILES LICENSE DESTINATION . COMPONENT static)
install(FILES "${libuv_SOURCE_DIR}/LICENSE" DESTINATION . RENAME LICENSE-libuv COMPONENT static)
install(FILES "${libuv_SOURCE_DIR}/LICENSE-extra" DESTINATION . RENAME LICENSE-libuv-extra COMPONENT static)
