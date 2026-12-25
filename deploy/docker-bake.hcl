# The images of a release, one processor kind at a time. From the repository's
# root: docker buildx bake -f deploy/docker-bake.hcl
# The panorama image is not here: its engine, the submodule, has no licence.
variable "REGISTRY" { default = "ghcr.io/tranlynhathao/millrace" }
variable "VERSION" { default = "dev" }
variable "ARCH" { default = "amd64" }
variable "PUSH" { default = false }

group "default" {
  targets = ["api", "worker", "scene", "transcribe", "pdf-text", "embed", "run-python"]
}

target "image" {
  platforms = ["linux/${ARCH}"]
  # A list of what is in the image, and of how it was built, goes with it.
  attest = PUSH ? ["type=sbom", "type=provenance,mode=max"] : []
  output = PUSH ? ["type=registry"] : ["type=cacheonly"]
  args   = { VERSION = "v${VERSION}" }
  labels = {
    "org.opencontainers.image.source"  = "https://github.com/tranlynhathao/millrace"
    "org.opencontainers.image.version" = VERSION
  }
}

target "api" {
  inherits = ["image"]
  context  = "."
  target   = "api"
  tags     = ["${REGISTRY}/api:${VERSION}-${ARCH}"]
}

target "worker" {
  inherits = ["image"]
  context  = "."
  target   = "worker"
  tags     = ["${REGISTRY}/worker:${VERSION}-${ARCH}"]
}

target "scene" {
  inherits = ["image"]
  context  = "tools/scene"
  contexts = { worker = "target:worker" }
  tags     = ["${REGISTRY}/scene:${VERSION}-${ARCH}"]
}

target "transcribe" {
  inherits = ["image"]
  context  = "tools/transcribe"
  contexts = { worker = "target:worker" }
  tags     = ["${REGISTRY}/transcribe:${VERSION}-${ARCH}"]
}

target "pdf-text" {
  inherits = ["image"]
  context  = "tools/pdf-text"
  contexts = { worker = "target:worker" }
  tags     = ["${REGISTRY}/pdf-text:${VERSION}-${ARCH}"]
}

target "embed" {
  inherits = ["image"]
  context  = "tools/embed"
  contexts = { worker = "target:worker" }
  tags     = ["${REGISTRY}/embed:${VERSION}-${ARCH}"]
}

target "run-python" {
  inherits = ["image"]
  context  = "tools/run-python"
  contexts = { worker = "target:worker" }
  tags     = ["${REGISTRY}/run-python:${VERSION}-${ARCH}"]
}
