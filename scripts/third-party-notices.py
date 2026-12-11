#!/usr/bin/env python3
"""Regenerate or check the license notices bundled with the native CLI."""
import argparse
from collections import defaultdict
import json
import os
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "THIRD_PARTY_NOTICES.txt"
TARGETS = (("darwin", "arm64"), ("linux", "amd64"))
NOTICE = re.compile(r"^(LICENSE|LICENCE|COPYING|COPYRIGHT|NOTICE|PATENTS)(?:$|[._-])", re.I)
LICENSE = re.compile(r"^(LICENSE|LICENCE|COPYING)(?:$|[._-])", re.I)
# Non-root notices in copied or generated sources and notices shipped beside
# Apache licenses. An upstream move needs review rather than a silent omission.
REQUIRED = {
    "github.com/prometheus/client_golang": (
        "NOTICE", "internal/github.com/golang/gddo/LICENSE",
    ),
    "github.com/prometheus/client_model": ("NOTICE",),
    "github.com/prometheus/common": ("NOTICE",),
    "github.com/prometheus/procfs": ("NOTICE",),
    "google.golang.org/grpc": ("NOTICE.txt",),
}
# Some source archives include the only copy of a notice in a code comment.
# Select the notice text by stable markers, without distributing source code.
INLINE = {
    "Go": (
        ("src/runtime/memmove_amd64.s", "Derived from Inferno", "THE SOFTWARE."),
        ("src/crypto/internal/fips140/aes/aes_generic.go", "This Go implementation", "EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE."),
        ("src/crypto/internal/fips140/nistec/fiat/README", "fiat-crypto code comes under", "https://github.com/mit-plv/fiat-crypto/blob/master/AUTHORS"),
        ("src/math/acosh.go", "Copyright (C) 1993", "is preserved."),
        ("src/math/exp.go", "Copyright (C) 2004", "is preserved."),
        ("src/math/atan.go", "Cephes Math Library Release", "guarantee."),
    ),
    "github.com/prometheus/client_golang": (
        ("prometheus/internal/almost_equal.go", "Copyright (c) 2015", "SOFTWARE."),
    ),
    "google.golang.org/protobuf": (
        ("types/known/anypb/any.pb.go", "Protocol Buffers - Google's", "OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE."),
        ("types/descriptorpb/descriptor.pb.go", "Protocol Buffers - Google's", "https://developers.google.com/open-source/licenses/bsd"),
        ("types/gofeaturespb/go_features.pb.go", "Protocol Buffers - Google's", "https://developers.google.com/open-source/licenses/bsd"),
    ),
}


def go(env, *args):
    return subprocess.check_output(["go", *args], cwd=ROOT, env=env, text=True).strip()


def packages(env):
    fields = "Dir,ImportPath,Standard,Module,GoFiles,SFiles"
    decoder = json.JSONDecoder()
    for system, arch in TARGETS:
        raw = go(dict(env, GOOS=system, GOARCH=arch),
                 "list", "-mod=readonly", "-deps", "-json=" + fields, "./cmd/logmantle")
        index = 0
        while index < len(raw):
            item, index = decoder.raw_decode(raw, index)
            yield item
            while index < len(raw) and raw[index].isspace():
                index += 1


def inline_notice(path, start, end):
    lines = path.read_text().splitlines()
    try:
        begin = next(i for i, line in enumerate(lines) if start in line)
        finish = next(i for i in range(begin, len(lines)) if lines[i].rstrip().endswith(end))
    except StopIteration:
        raise SystemExit(f"Review changed notice in {path.name}") from None
    return "\n".join(line.removeprefix("//").strip() for line in lines[begin:finish + 1])


def generate():
    env = dict(os.environ, GOWORK="off", GOTOOLCHAIN="local", GOPROXY="off",
               CGO_ENABLED="0", GOAMD64="v1", GOARM64="v8.0", GOEXPERIMENT="", GOFLAGS="")
    version = go(env, "env", "GOVERSION")
    pinned = re.search(r"^go (\S+)$", (ROOT / "go.mod").read_text(), re.M).group(1)
    if version != "go" + pinned:
        raise SystemExit(f"Use Go {pinned} to reproduce the release notices")
    goroot = Path(go(env, "env", "GOROOT"))
    vendor = goroot / "src/vendor"
    vendor_versions = dict(re.findall(r"^# (\S+) (v\S+)$", (vendor / "modules.txt").read_text(), re.M))
    texts = defaultdict(set)

    def add(label, content):
        if not content.strip():
            raise SystemExit(f"Empty notice for {label}")
        texts[content.strip()].add(label)

    # Homebrew places the upstream LICENSE one directory above libexec.
    go_license = goroot / "LICENSE"
    if not go_license.is_file() and goroot.name == "libexec":
        go_license = goroot.parent / "LICENSE"
    add(f"Go {version} / LICENSE", go_license.read_text())
    add(f"Go {version} / PATENTS", (goroot / "PATENTS").read_text())
    modules = {}
    active_dirs = defaultdict(set)
    attribution = defaultdict(set)
    sources = set()
    for pkg in packages(env):
        name = pkg["ImportPath"]
        if pkg.get("Standard"):
            if not name.startswith("vendor/"):
                continue
            path = name.removeprefix("vendor/")
            module = next(m for m in vendor_versions if path == m or path.startswith(m + "/"))
            root = vendor / module
            component = f"Go {version} vendor/{module} {vendor_versions[module]}"
        else:
            mod = pkg["Module"]
            if mod.get("Main"):
                continue
            if mod.get("Replace"):
                raise SystemExit("Review the release inventory for replaced modules")
            module = mod["Path"]
            root = Path(mod["Dir"])
            component = module + " " + mod["Version"]
        modules[component] = (module, root)
        directory = Path(pkg["Dir"])
        while directory.is_relative_to(root):
            active_dirs[component].add(directory)
            directory = directory.parent
        # Preserve attribution even in packages whose root Apache license
        # contains only the license template. Only compiler-selected files
        # are considered, excluding test fixtures, generators and examples.
        for file in pkg.get("GoFiles", []) + pkg.get("SFiles", []):
            path = Path(pkg["Dir"]) / file
            if path in sources:
                continue
            sources.add(path)
            with path.open("rb") as f:
                prefix = f.read(8192).decode(errors="replace")
            for line in prefix.splitlines():
                found = re.match(r"^\s*(?://|/\*|\*)?\s*(Copyright\s+(?:(?:\(c\)|©)\s*)?\d{4}[^\r\n]*)", line, re.I)
                if found:
                    attribution[component].add(found.group(1).removesuffix("*/").strip())

    for component, (module, root) in modules.items():
        paths = {f for directory in active_dirs[component] for f in directory.iterdir()
                 if f.is_file() and NOTICE.match(f.name)}
        if not any(p.parent == root and LICENSE.match(p.name) for p in paths):
            raise SystemExit(f"No license at module root for {component}")
        for required in REQUIRED.get(module, ()):
            if root / required not in paths:
                raise SystemExit(f"Missing required notice {module}/{required}")
        for path in paths:
            add(f"{component} / {path.relative_to(root).as_posix()}", path.read_text())
        for relative, start, end in INLINE.get(module, ()):
            add(f"{component} / {relative}", inline_notice(root / relative, start, end))
        if attribution[component]:
            add(f"{component} / source attribution", "\n".join(sorted(attribution[component])))
    for relative, start, end in INLINE["Go"]:
        add(f"Go {version} / {relative}", inline_notice(goroot / relative, start, end))
    intro = f"""Logmantle native CLI third-party notices

Release targets: darwin/arm64 and linux/amd64, CGO_ENABLED=0.
Toolchain: {version}. Command: ./cmd/logmantle.
Source versions are selected by go.mod and go.sum. The inventory covers
packages in the command's build graph for either target, including Go's
vendored packages. Identical texts are shared across the listed sources.

Reproduce with python3 scripts/third-party-notices.py --check.
"""
    sections = [intro.rstrip()]
    for body, labels in sorted(texts.items(), key=lambda pair: sorted(pair[1])):
        sections.append("=" * 72 + "\n" + "\n".join(sorted(labels)) + "\n\n" + body)
    return ("\n\n".join(sections) + "\n").encode()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="compare without writing")
    args = parser.parse_args()
    content = generate()
    if args.check:
        if not OUTPUT.is_file() or OUTPUT.read_bytes() != content:
            raise SystemExit("THIRD_PARTY_NOTICES.txt differs from the release build graph")
    else:
        OUTPUT.write_bytes(content)


if __name__ == "__main__":
    main()
