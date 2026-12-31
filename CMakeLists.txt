cmake_minimum_required(VERSION 3.16)

project(redis-clone LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

file(GLOB_RECURSE SOURCE_FILES CONFIGURE_DEPENDS src/*.cpp)

add_executable(redis ${SOURCE_FILES})
target_link_libraries(redis PRIVATE Threads::Threads)
target_compile_options(redis PRIVATE -Wall -Wextra)

enable_testing()
find_package(Python3 COMPONENTS Interpreter)
if(Python3_FOUND)
  add_test(
    NAME integration_tests
    COMMAND ${Python3_EXECUTABLE} -m unittest discover -s tests -t . -v
    WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
  )
  set_tests_properties(integration_tests PROPERTIES
    ENVIRONMENT "REDIS_BIN=$<TARGET_FILE:redis>"
  )
endif()
