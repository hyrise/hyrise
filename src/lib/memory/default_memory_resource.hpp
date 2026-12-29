#pragma once

#include "types.hpp"
#include "utils/singleton.hpp"

namespace hyrise {

class DefaultResource : public MemoryResource, public Singleton<DefaultResource> {
 public:
  void* do_allocate(size_t bytes, size_t /*alignment*/) override;
  void do_deallocate(void* pointer, size_t /*bytes*/, size_t /*alignment*/) override;
  [[nodiscard]] bool do_is_equal(const MemoryResource& other) const noexcept override;
};

}  // namespace hyrise
