#include <string>
#include <utility>
#include <vector>

#ifdef HYRISE_WITH_JEMALLOC
#include <jemalloc/jemalloc.h>
#endif

#include "base_test.hpp"

namespace hyrise {

class JemallocTest : public BaseTest {};

/**
 * When switching from jemalloc 4 to 5, we found that performance varies significantly depending on the configuration
 * (see https://github.com/hyrise/hyrise/discussions/2628). As it is easy to change the configuration without realizing
 * it (it is set in third_party/CMakeLists.txt), we check the used configuration here in the tests.
 * Moreover, this test is also supposed to motivate re-evaluating the configuration of jemalloc. When updating jemalloc,
 * please evaluate multiple CPU architectures using `benchmark_all.sh`.
 */
TEST_F(JemallocTest, ConfigurationSettings) {
#ifndef HYRISE_WITH_JEMALLOC
  GTEST_SKIP();
#else
  const auto expected_int_settings = std::vector<std::pair<std::string, size_t>>{
      {"opt.oversize_threshold", size_t{32 * 1024 * 1024}},
      {"opt.dirty_decay_ms", size_t{4'000}},
      {"opt.muzzy_decay_ms", size_t{0}},
      {"opt.lg_extent_max_active_fit", size_t{8}}};

  for (const auto& [setting_name, setting_value] : expected_int_settings) {
    SCOPED_TRACE(setting_name);
    auto setting = size_t{0};
    auto setting_size = sizeof(size_t);
    const auto return_code = mallctl(setting_name.c_str(), &setting, &setting_size, nullptr, 0);
    ASSERT_EQ(return_code, 0);
    EXPECT_EQ(setting, setting_value);
  }

  const auto expected_string_settings = std::vector<std::pair<std::string, std::string>>{
      {"opt.percpu_arena", std::string{"percpu"}},
      {"opt.metadata_thp", std::string{"auto"}}};

  for (const auto& [setting_name, setting_value] : expected_string_settings) {
    SCOPED_TRACE(setting_name);
    auto setting = "";
    auto setting_size = sizeof(setting);
    const auto return_code = mallctl(setting_name.c_str(), &setting, &setting_size, nullptr, 0);
    ASSERT_EQ(return_code, 0);
    EXPECT_EQ(setting, setting_value);
  }

  const auto setting_name = std::string{"opt.background_thread"};
  auto setting = false;
  auto setting_size = sizeof(bool);
  const auto return_code = mallctl(setting_name.c_str(), &setting, &setting_size, nullptr, 0);
  ASSERT_EQ(return_code, 0);
  EXPECT_EQ(setting, true);
#endif
}

}  // namespace hyrise
