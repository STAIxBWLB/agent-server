"""Check declared SQLite edges, the resolved index graph and the CLI renderer pin."""

import json
import re
import sys


def check(metadata):
    packages = {package["id"]: package for package in metadata["packages"]}
    workspace = [packages[member] for member in metadata["workspace_members"]]
    for package in workspace:
        if package["name"] in {"asrv-index", "asrv-storage"}:
            continue
        if any(dependency["name"] == "rusqlite" for dependency in package["dependencies"]):
            raise ValueError(f'{package["name"]} must use the storage contract')

    index = next(package for package in workspace if package["name"] == "asrv-index")
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    pending = [index["id"]]
    visited = set()
    # Audit the exact leaf dependency families allowed in the local index.
    # futures-sink is a dependency-free trait crate that the server's WebSocket stack enables
    # on the shared futures-util through workspace feature unification.
    allowed = set("""
        asrv-index bitflags bumpalo cc cfg-if errno fallible-iterator
        fallible-streaming-iterator fastrand find-msvc-tools foldhash futures-core futures-sink
        futures-task futures-util getrandom hashbrown hashlink js-sys libc
        libsqlite3-sys linux-raw-sys once_cell pin-project-lite pkg-config
        proc-macro2 quote r-efi rand_core rsqlite-vfs rusqlite rustix rustversion
        shlex slab smallvec sqlite-wasm-rs syn tempfile thiserror thiserror-impl
        block-buffer cpufeatures crypto-common digest generic-array hex itoa memchr
        serde serde_core serde_derive serde_json sha2 typenum version_check zmij
        aho-corasick displaydoc icu_collections icu_locale_core icu_normalizer icu_normalizer_data icu_properties
        icu_properties_data icu_provider litemap potential_utf regex regex-automata regex-syntax
        stable_deref_trait synstructure tinystr utf8_iter utf_types writeable yoke
        yoke-derive zerofrom zerofrom-derive zerotrie zerovec zerovec-derive
        unicode-ident vcpkg wasm-bindgen wasm-bindgen-macro
        wasm-bindgen-macro-support wasm-bindgen-shared windows-link windows-sys
    """.split())
    while pending:
        package_id = pending.pop()
        if package_id in visited:
            continue
        visited.add(package_id)
        name = packages[package_id]["name"]
        if name not in allowed:
            raise ValueError(f"asrv-index dependency needs a boundary review: {name}")
        pending.extend(nodes[package_id]["dependencies"])

    cli = next(package for package in workspace if package["name"] == "asrv-cli")
    pins = [dep["source"] for dep in cli["dependencies"] if dep["name"] == "staix-cli-output"]
    if len(pins) != 1 or not re.fullmatch(
        r"git\+https://github\.com/STAIxBWLB/cli-output\.git\?tag=v\d+\.\d+\.\d+(?:-[a-zA-Z0-9.]+)?",
        pins[0] or "",
    ):
        raise ValueError("asrv-cli must pin staix-cli-output to an exact git tag")


if __name__ == "__main__":
    try:
        check(json.load(sys.stdin))
    except (KeyError, StopIteration, ValueError) as error:
        sys.exit(f"Crate edge check failed: {error}")
    print("Crate edges and CLI renderer pin verified.")
