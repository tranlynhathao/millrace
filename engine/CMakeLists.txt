cmake_minimum_required(VERSION 3.24)
project(seamd LANGUAGES CXX)

# The engine is Seam's V0 (CPU). With CUDA available, -DSEAMD_CUDA=ON also
# builds V1 to V5 from the same sources, as Seam's build.sh does.
option(SEAMD_CUDA "Build Seam's CUDA versions" OFF)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

set(SEAM ${CMAKE_CURRENT_SOURCE_DIR}/seam)
set(GENERATED ${CMAKE_CURRENT_BINARY_DIR}/generated)
add_compile_options(-Wall -Wextra -pedantic -Wvla)
if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
  add_compile_options(-mpopcnt)
endif()

# BRIEF's sampling pattern is generated from a fixed seed, as in Seam's build.
add_executable(gen_brief_pattern ${SEAM}/tools/gen_brief_pattern.cpp)
target_include_directories(gen_brief_pattern PRIVATE ${SEAM}/src)
add_custom_command(
  OUTPUT ${GENERATED}/brief_pattern.h
  COMMAND ${CMAKE_COMMAND} -E make_directory ${GENERATED}
  COMMAND gen_brief_pattern ${GENERATED}/brief_pattern.h
  DEPENDS gen_brief_pattern)
add_custom_target(brief_pattern DEPENDS ${GENERATED}/brief_pattern.h)

set(SOURCES seamd.cpp ${SEAM}/src/v0.cpp ${SEAM}/src/rectangle.cpp)
if(SEAMD_CUDA)
  enable_language(CUDA)
  set(CMAKE_CUDA_STANDARD 20)
  set(CMAKE_CUDA_ARCHITECTURES 75)
  file(GLOB CUDA_SOURCES ${SEAM}/src/*.cu)
  list(APPEND SOURCES ${CUDA_SOURCES})
  set_source_files_properties(${CUDA_SOURCES} PROPERTIES COMPILE_OPTIONS "-fmad=false;--expt-relaxed-constexpr")
endif()

add_executable(seamd ${SOURCES})
add_dependencies(seamd brief_pattern)
target_include_directories(seamd PRIVATE ${SEAM}/src ${GENERATED})
target_include_directories(seamd SYSTEM PRIVATE ${SEAM}/vendor)
if(SEAMD_CUDA)
  target_compile_definitions(seamd PRIVATE STITCH_CUDA)
endif()
install(TARGETS seamd RUNTIME DESTINATION bin)
