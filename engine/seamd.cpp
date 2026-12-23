// seamd: the stitching engine as the worker runs it.
//
// Seam's own `stitch` program times several runs for benchmarking. A service
// wants one run, a machine-readable report and exit codes that tell a bad
// request from a broken machine, so this program wraps the same library code.
//
//   seamd --version N [--mode whole|crop|fill] [--max-pixels P] --out OUT IMG1 IMG2 [IMG3 ...]
//
// stdout: one JSON object. Exit codes:
//   0   panorama written
//   2   no panorama: the photos do not overlap enough (permanent)
//   3   bad input: unreadable, too large, unsupported combination (permanent)
//   64  bad command line
//   70  internal failure, such as a failed write (worth retrying elsewhere)

#define STB_IMAGE_IMPLEMENTATION
#include <stb_image.h>
#define STB_IMAGE_WRITE_IMPLEMENTATION
#include <stb_image_write.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <format>
#include <string>
#include <string_view>
#include <vector>

#include "common.h"
#include "frame.h"
#include "rectangle.h"
#include "versions.h"

namespace {

enum class Exit : int32_t { ok = 0, no_panorama = 2, bad_input = 3, usage = 64, internal = 70 };

auto json_escape(std::string_view s) -> std::string {
  auto out = std::string{};
  for (const auto c : s) {
    if (c == '"' || c == '\\') {
      out += '\\';
      out += c;
    } else if ((unsigned char)c < 0x20) {
      out += std::format("\\u{:04x}", (uint32_t)(unsigned char)c);
    } else {
      out += c;
    }
  }
  return out;
}

[[noreturn]] auto fail(Exit code, std::string_view kind, std::string_view message) -> void {
  std::fputs(std::format("{{\"ok\":false,\"error\":\"{}\",\"message\":\"{}\"}}\n", kind, json_escape(message)).c_str(),
             stdout);
  std::exit((int)code);
}

using Clock = std::chrono::steady_clock;
auto ms_since(Clock::time_point t0) -> double {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

auto save(const std::string& path, const OwnedImage& img) -> bool {
  const auto p = std::string_view{path};
  const auto w = (int)img.width, h = (int)img.height, c = (int)kChannels;  // int: stbi_write_* signature
  const auto* data = img.buffer.get();
  if (p.ends_with(".png")) return stbi_write_png(path.c_str(), w, h, c, data, w * c) != 0;
  if (p.ends_with(".jpg") || p.ends_with(".jpeg")) return stbi_write_jpg(path.c_str(), w, h, c, data, 92) != 0;
  return false;
}

}  // namespace

auto main(int argc, char** argv) -> int {
  auto version = int32_t{-1};
  auto mode = std::string_view{"whole"};
  auto out = std::string{};
  auto max_pixels = uint64_t{50'000'000};  // per input photo
  auto inputs = std::vector<std::string>{};
  for (auto i = int{1}; i < argc; ++i) {
    const auto arg = std::string_view{argv[i]};
    const auto has_value = i + 1 < argc;
    if (arg == "--version" && has_value) {
      version = std::atoi(argv[++i]);
    } else if (arg == "--mode" && has_value) {
      mode = argv[++i];
    } else if (arg == "--out" && has_value) {
      out = argv[++i];
    } else if (arg == "--max-pixels" && has_value) {
      max_pixels = std::strtoull(argv[++i], nullptr, 10);
    } else if (!arg.starts_with('-')) {
      inputs.emplace_back(arg);
    } else {
      fail(Exit::usage, "usage", std::format("unknown argument {}", arg));
    }
  }
  if (version < 0 || version >= kVersionCount) {
    fail(Exit::bad_input, "unsupported_version", std::format("version {} is not built into this engine", version));
  }
  if (out.empty() || inputs.size() < 2) fail(Exit::usage, "usage", "need --out and at least two images");
  if (mode != "whole" && mode != "crop" && mode != "fill") fail(Exit::usage, "usage", "mode is whole, crop or fill");
  const auto& v = kVersions[version];
  if (inputs.size() > 2 && !v.stitch_many) {
    fail(Exit::bad_input, "unsupported_count", std::format("version {} stitches two images only", version));
  }

  auto t0 = Clock::now();
  auto loaded = std::vector<ImageView>{};
  const auto free_all = [&] {
    for (auto& img : loaded) stbi_image_free(img.buffer);
  };
  for (const auto& path : inputs) {
    // Clients see these messages: name the photo, not the worker's file.
    const auto photo = loaded.size() + 1;
    auto w = int{0}, h = int{0}, n = int{0};  // int: stbi_info / stbi_load signature
    if (!stbi_info(path.c_str(), &w, &h, &n)) {
      free_all();
      fail(Exit::bad_input, "unreadable_image", std::format("photo {}: {}", photo, stbi_failure_reason()));
    }
    if ((uint64_t)w * (uint64_t)h > max_pixels) {
      free_all();
      fail(Exit::bad_input, "image_too_large", std::format("photo {}: {}x{} is over {} pixels", photo, w, h, max_pixels));
    }
    auto* data = stbi_load(path.c_str(), &w, &h, &n, kChannels);
    if (!data) {
      free_all();
      fail(Exit::bad_input, "unreadable_image", std::format("photo {}: {}", photo, stbi_failure_reason()));
    }
    loaded.push_back(ImageView{.width = (uint32_t)w, .height = (uint32_t)h, .buffer = data});
  }
  const auto decode_ms = ms_since(t0);

  t0 = Clock::now();
  auto placed = place_inputs(v, loaded);
  auto result = loaded.size() == 2 ? v.stitch(placed.views.data()) : v.stitch_many(placed.views);
  const auto stitch_ms = ms_since(t0);
  free_all();
  if (!result) fail(Exit::no_panorama, "no_panorama", "too few matches or inliers, or no usable projection");
  const auto canvas_w = result->width, canvas_h = result->height;

  t0 = Clock::now();
  if (mode == "crop") {
    const auto rect = largest_rectangle(covered_spans(result->buffer.get(), result->width, result->height));
    if (rect.width == 0 || rect.height == 0) fail(Exit::no_panorama, "nothing_to_crop", "no pixel is covered");
    const auto view = ImageView{.width = result->width, .height = result->height, .buffer = result->buffer.get()};
    result = cropped(view, rect);
  } else if (mode == "fill") {
    const auto view = ImageView{.width = result->width, .height = result->height, .buffer = result->buffer.get()};
    auto report = RectangleReport{};
    auto filled = rectangled(view, &report);
    if (!filled) fail(Exit::no_panorama, "no_rectangle", "the rectangling mesh has no solution");
    result = std::move(filled);
  }
  const auto frame_ms = ms_since(t0);

  t0 = Clock::now();
  if (!save(out, *result)) fail(Exit::internal, "write_failed", std::format("could not write {}", out));
  const auto encode_ms = ms_since(t0);

  std::fputs(std::format("{{\"ok\":true,\"version\":{},\"images\":{},\"canvas\":[{},{}],\"size\":[{},{}],"
                         "\"timings_ms\":{{\"decode\":{:.3f},\"stitch\":{:.3f},\"frame\":{:.3f},\"encode\":{:.3f}}}}}\n",
                         version, loaded.size(), canvas_w, canvas_h, result->width, result->height, decode_ms, stitch_ms,
                         frame_ms, encode_ms)
                 .c_str(),
             stdout);
  return (int)Exit::ok;
}
