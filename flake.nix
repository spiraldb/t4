{
  description = "t4";

  inputs = {
    crane.url = "github:ipetkov/crane";
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay.url = "github:oxalica/rust-overlay";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs =
    {
      crane,
      nixpkgs,
      rust-overlay,
      flake-utils,
      ...
    }:
    flake-utils.lib.eachSystem
      [
        "x86_64-linux"
        "aarch64-darwin"
      ]
      (
        system:
        let
          pkgs = import nixpkgs {
            inherit system;
            overlays = [ (import rust-overlay) ];
          };
          llvmPackages = pkgs.llvmPackages_latest;
          rustNightly = pkgs.rust-bin.nightly.latest;
          ciRustToolchain = rustNightly.minimal.override {
            extensions = [
              "clippy"
              "rustfmt"
            ];
          };
          miriRustToolchain = rustNightly.minimal.override {
            extensions = [
              "miri"
              "rust-src"
            ];
          };
          rustToolchain = rustNightly.default.override {
            extensions = [
              "rust-src"
              "rust-analyzer"
              "clippy"
              "llvm-tools-preview"
            ];
          };
          # Keep in sync with the `vstd` pin in Cargo.toml, and
          # verusRustToolchain with the release's rust-toolchain.toml.
          verusVersion = "0.2026.11.02.8bf68ee";
          verusArtifact =
            {
              x86_64-linux = {
                suffix = "x86-linux";
                hash = "sha256-rRdcaRMbXq1Q5SN/JJ0vUzguLmF8i52PBYXgBSFUgtY=";
              };
              aarch64-darwin = {
                suffix = "arm64-macos";
                hash = "sha256-tWKvQlyZhEtCd0HEyeg5RatnmXx1GO9JJcttD6LudCA=";
              };
            }
            .${system};
          verusRustToolchain = pkgs.rust-bin.stable."1.99.1".minimal.override {
            extensions = [
              "rustc-dev"
              "llvm-tools"
              "rust-src"
            ];
          };
          # Dynamic loader search path: patchelf'ed rpath on Linux, dyld fallback on macOS.
          verusLibPathVar =
            if pkgs.stdenv.hostPlatform.isDarwin then "DYLD_FALLBACK_LIBRARY_PATH" else "LD_LIBRARY_PATH";
          verus = pkgs.stdenvNoCC.mkDerivation {
            pname = "verus";
            version = verusVersion;

            src = pkgs.fetchzip {
              url = "https://github.com/verus-lang/verus/releases/download/release%2F${verusVersion}/verus-${verusVersion}-${verusArtifact.suffix}.zip";
              hash = verusArtifact.hash;
              stripRoot = false;
            };

            strictDeps = true;

            nativeBuildInputs = [
              pkgs.makeWrapper
            ]
            ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [ pkgs.autoPatchelfHook ];
            buildInputs = pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
              pkgs.zlib
              pkgs.stdenv.cc.cc.lib
            ];
            autoPatchelfIgnoreMissingDeps = [
              "librustc_driver*"
              "libLLVM*"
              "libstd-*"
            ];

            installPhase = ''
              runHook preInstall

              mkdir -p "$out/bin"
              cp -r verus-${verusArtifact.suffix}/* "$out"/

              mv "$out/verus" "$out/verus-bin"
              mv "$out/cargo-verus" "$out/cargo-verus-bin"

              makeWrapper "$out/rust_verify" "$out/verus" \
                --set VERUS_ROOT "$out" \
                --set VERUS_Z3_PATH "$out/z3" \
                --prefix ${verusLibPathVar} : "${verusRustToolchain}/lib"

              makeWrapper "$out/cargo-verus-bin" "$out/cargo-verus" \
                --set VERUS_ROOT "$out" \
                --set VERUS_Z3_PATH "$out/z3" \
                --prefix ${verusLibPathVar} : "${verusRustToolchain}/lib"

              chmod +x "$out/rust_verify" "$out/z3" "$out/cargo-verus-bin" "$out/verus-bin" || true

              ln -s "$out/verus" "$out/bin/verus"
              ln -s "$out/cargo-verus" "$out/bin/cargo-verus"
              ln -s "$out/rust_verify" "$out/bin/rust_verify"
              ln -s "$out/z3" "$out/bin/z3"

              runHook postInstall
            '';
          };
          verusfmt = pkgs.rustPlatform.buildRustPackage (finalAttrs: {
            pname = "verusfmt";
            version = "0.7.2";

            src = pkgs.fetchFromGitHub {
              owner = "verus-lang";
              repo = "verusfmt";
              tag = "v${finalAttrs.version}";
              hash = "sha256-TE1Qyk5y8G/Kid6/BmUIMZ8Fr+y8GkLkRrzXGFHVe7I=";
            };

            cargoHash = "sha256-QY8Sju3AzfGiSp6V2TsuUlT1EmW3rOdhp3EeU1XM3Bg=";

            nativeCheckInputs = [
              pkgs.cargo
              pkgs.rustfmt
            ];

            doCheck = true;
          });
          deslopPleaseVersion = "0.3.0";
          deslopPleaseArtifact =
            {
              x86_64-linux = {
                target = "x86_64-unknown-linux-musl";
                hash = "sha256-4URzzHXHB9v7J3zs68M2uojeJ0Et/FNNppskUTrJhnY=";
              };
              aarch64-darwin = {
                target = "aarch64-apple-darwin";
                hash = "sha256-WJoLxHlTASc6PVyXMjG/ntLO0JcPVZcg7rkfdX+NyEc=";
              };
            }
            .${system};
          deslop-please = pkgs.stdenvNoCC.mkDerivation {
            pname = "deslop-please";
            version = deslopPleaseVersion;

            src = pkgs.fetchurl {
              url = "https://github.com/deterministic-machines/deslop-please/releases/download/v${deslopPleaseVersion}/deslop-please-${deslopPleaseArtifact.target}-v${deslopPleaseVersion}.tar.gz";
              hash = deslopPleaseArtifact.hash;
            };

            dontUnpack = true;
            strictDeps = true;

            installPhase = ''
              runHook preInstall
              mkdir -p "$out/bin"
              tar -xzf "$src" -C "$out/bin" deslop-please
              chmod +x "$out/bin/deslop-please"
              runHook postInstall
            '';
          };
          ciChecks =
            let
              craneLib = (crane.mkLib pkgs).overrideToolchain ciRustToolchain;
              src = pkgs.lib.cleanSourceWith {
                src = ./.;
                filter =
                  path: type:
                  let
                    rel = pkgs.lib.removePrefix "${toString ./.}/" (toString path);
                  in
                  rel == "clippy.toml" || rel == "deny.toml" || craneLib.filterCargoSources path type;
              };
              lintSrc = pkgs.lib.cleanSourceWith {
                src = ./.;
                filter = path: _: !(builtins.elem (baseNameOf path) [ "target" ".git" ]);
              };
              fmtSrc = pkgs.lib.cleanSourceWith {
                src = ./.;
                filter =
                  path: type:
                  let
                    rel = pkgs.lib.removePrefix "${toString ./.}/" (toString path);
                  in
                  rel != "target"
                  && (
                    rel == ".yamllint.yaml"
                    || builtins.match "[^/]+[.]toml" rel != null
                    || rel == ".github"
                    || pkgs.lib.hasPrefix ".github/" rel
                    || rel == "bench/ci"
                    || pkgs.lib.hasPrefix "bench/ci/" rel
                    || craneLib.filterCargoSources path type
                  );
              };
              deslopSrc = pkgs.lib.cleanSourceWith {
                src = ./.;
                filter =
                  path: type:
                  let
                    rel = pkgs.lib.removePrefix "${toString ./.}/" (toString path);
                  in
                  rel == ".deslop-please.allow"
                  || pkgs.lib.hasPrefix "bench/ci" rel
                  || (craneLib.filterCargoSources path type);
              };
              commonArgs = {
                inherit src;
                strictDeps = true;
                cargoExtraArgs = "--locked --offline --package t4";
                CARGO_PROFILE = "dev";
                cargoVendorDir = craneLib.vendorCargoDeps { inherit src; };
              };

              cargoArtifacts = craneLib.buildDepsOnly commonArgs;
              # __fuzz adds no dependencies beyond default t4; this covers Clippy and Shuttle.
              shuttleArtifacts = craneLib.buildDepsOnly (
                commonArgs
                // {
                  pname = "t4-shuttle";
                  cargoExtraArgs = "${commonArgs.cargoExtraArgs} --all-features";
                }
              );

              loomArgs = commonArgs // {
                pname = "t4-loom";
                RUSTFLAGS = "--cfg loom";
                cargoExtraArgs = "${commonArgs.cargoExtraArgs} --no-default-features";
              };
              loomArtifacts = craneLib.buildDepsOnly loomArgs;

              verusArgs = commonArgs // {
                pname = "t4-proofs";
                nativeBuildInputs = [ verus ];
                doCheck = false;
                cargoExtraArgs = "${commonArgs.cargoExtraArgs} --features verus";
                buildPhaseCargoCommand = "cargo verus focus ${verusArgs.cargoExtraArgs}";
              };
              verusArtifacts = craneLib.buildDepsOnly (
                builtins.removeAttrs verusArgs [ "src" ]
                // {
                  cargoToml = ./Cargo.toml;
                  dummySrc = craneLib.mkDummySrc {
                    inherit src;
                    # Verus needs its prelude even when checking a dependency stub.
                    dummyrs = pkgs.writeText "verus-dummy.rs" ''
                      use vstd::prelude::*;
                      fn main() {}
                    '';
                    # Build scripts have no access to the crate's dependencies.
                    dummyBuildrs = pkgs.writeText "dummy-build.rs" "fn main() {}";
                    # Preserve Verus's opt-in metadata in the dummy manifest.
                    cleanCargoTomlFilter =
                      path:
                      pkgs.lib.take 2 path == [
                        "package"
                        "metadata"
                      ]
                      || craneLib.filters.cargoTomlDefault path;
                  };
                }
              );

              # Checks workspace lints and dependencies, then runs query-bench,
              # t4's Linux non-io_uring GenericIoDriver tests, and ephyra's fixed-seed suite.
              workspaceArgs = commonArgs // {
                pname = "t4-workspace";
                cargoExtraArgs = "--locked --offline --workspace --all-features";
                # Provides libclang and C headers for workspace C/FFI build scripts.
                nativeBuildInputs = [ pkgs.rustPlatform.bindgenHook ];
                doCheck = false;
                # Crane's dummy source lacks deny.toml. Run the full suite on the real source.
                buildPhaseCargoCommand = "cargoWithProfile check ${workspaceArgs.cargoExtraArgs} --all-targets";
              };
              workspaceArtifacts = craneLib.buildDepsOnly workspaceArgs;

              # Pre-merge benchmark smoke and invariant guardrails (dev profile, offline).
              benchSmokeArgs = commonArgs // {
                pname = "t4-bench-smoke";
                cargoExtraArgs = "--locked --offline --package t4-bench";
              };
              benchSmokeArtifacts = craneLib.buildDepsOnly benchSmokeArgs;

              checkArgs = commonArgs // {
                doInstallCargoArtifacts = false;
              };
            in
            {
              fmt =
                pkgs.runCommand "t4-fmt"
                  {
                    nativeBuildInputs = [
                      ciRustToolchain
                      pkgs.ruff
                      pkgs.taplo
                      pkgs.yamllint
                    ];
                  }
                  ''
                    cd "${fmtSrc}"
                    cargo fmt --all -- --check
                    find . -name '*.rs' -exec rustfmt --edition 2024 --check {} +
                    taplo fmt --check
                    yamllint -c .yamllint.yaml .github .yamllint.yaml
                    ruff format --no-cache --check bench/ci
                    touch "$out"
                  '';
              lint =
                pkgs.runCommand "t4-lint"
                  {
                    nativeBuildInputs = [
                      pkgs.ruff
                      pkgs.typos
                    ];
                  }
                  ''
                    cd "${lintSrc}"
                    typos
                    ruff check --no-cache bench/ci
                    touch "$out"
                  '';
              deslop =
                pkgs.runCommand "t4-deslop"
                  {
                    nativeBuildInputs = [ deslop-please ];
                  }
                  ''
                    cd "${deslopSrc}"
                    deslop-please --allow .deslop-please.allow --target x86_64-unknown-linux-gnu
                    deslop-please --allow .deslop-please.allow --target aarch64-apple-darwin
                    deslop-please --allow .deslop-please.allow --target x86_64-pc-windows-msvc
                    deslop-please --allow .deslop-please.allow --no-default-features
                    deslop-please --allow .deslop-please.allow --no-default-features --features simulation
                    deslop-please --allow .deslop-please.allow --features simulation
                    deslop-please --allow .deslop-please.allow --no-default-features --features shuttle
                    deslop-please --allow .deslop-please.allow --all-features
                    deslop-please --allow .deslop-please.allow --target x86_64-pc-windows-msvc --all-features
                    RUSTFLAGS="--cfg loom" deslop-please --allow .deslop-please.allow --no-default-features
                    RUSTFLAGS="--cfg t4_simulated" deslop-please --allow .deslop-please.allow --all-features
                    touch "$out"
                  '';
              clippy = craneLib.cargoClippy (
                checkArgs
                // {
                  cargoArtifacts = shuttleArtifacts;
                  cargoClippyExtraArgs = "--all-targets --all-features -- -D warnings";
                  # Code used only by feature-gated tests is dead without the features.
                  postBuild = ''
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --all-targets -- -D warnings
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --no-default-features --all-targets -- -D warnings
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --no-default-features --features simulation --all-targets -- -D warnings
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --features simulation --all-targets -- -D warnings
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --features unstable-placement-policy,unstable-sim --all-targets -- -D warnings
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --no-default-features --features shuttle --all-targets -- -D warnings
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --no-default-features --features object-store --all-targets -- -D warnings
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --features __verify --test properties -- -D warnings
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --no-default-features --features __verify --test properties -- -D warnings
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --no-default-features --features simulation,__verify --test simulation_dst -- -D warnings
                    RUSTDOCFLAGS="-D warnings" cargo doc --locked --offline --no-deps --package t4 --no-default-features
                    RUSTDOCFLAGS="-D warnings" cargo doc --locked --offline --no-deps --package t4 --features simulation
                    RUSTDOCFLAGS="-D warnings" cargo doc --locked --offline --no-deps --package t4 --features unstable-placement-policy,unstable-sim
                  '' + pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isLinux ''
                    cargoWithProfile clippy ${commonArgs.cargoExtraArgs} --no-default-features --features io-uring --all-targets -- -D warnings
                  '';
                }
              );
              tests = craneLib.cargoTest (
                checkArgs
                // {
                  inherit cargoArtifacts;
                  cargoTestExtraArgs = "--features __fuzz";
                  postBuild = ''
                    cargoWithProfile test ${commonArgs.cargoExtraArgs} --no-default-features
                    cargoWithProfile test ${commonArgs.cargoExtraArgs} --no-default-features --features __verify --test properties
                    cargoWithProfile test ${commonArgs.cargoExtraArgs} --features __verify --test properties
                    cargoWithProfile test ${commonArgs.cargoExtraArgs} --no-default-features --features simulation --lib --test public_api
                    cargoWithProfile test ${commonArgs.cargoExtraArgs} --features simulation --test public_api
                    cargoWithProfile test ${commonArgs.cargoExtraArgs} --features unstable-placement-policy,unstable-sim --test public_api
                    cargoWithProfile test ${commonArgs.cargoExtraArgs} --no-default-features --features simulation,__verify --test simulation_dst
                    cargoWithProfile test --locked --offline --package t4-models
                  '';
                }
              );
              loom = craneLib.mkCargoDerivation (
                loomArgs
                // {
                  cargoArtifacts = loomArtifacts;
                  doCheck = false;
                  doInstallCargoArtifacts = false;
                  buildPhaseCargoCommand = ''
                    cargoWithProfile clippy ${loomArgs.cargoExtraArgs} --lib --tests -- -D warnings
                    log="$(mktemp)"
                    trap 'rm -f "$log"' EXIT
                    set -o pipefail
                    cargoWithProfile test ${loomArgs.cargoExtraArgs} --lib ::loom_ 2>&1 | tee "$log"
                    awk '
                      /test result: ok\. [0-9]+ passed;/ {
                        found = 1
                        line = $0
                        sub(/.*test result: ok\. /, "", line)
                        passed += line + 0
                      }
                      END {
                        if (!found || passed != 33) {
                          printf "loom check: expected exactly 33 passed tests, saw %d\n", passed > "/dev/stderr"
                          exit 1
                        }
                      }
                    ' "$log"
                  '';
                }
              );
              proofs = craneLib.mkCargoDerivation (
                verusArgs
                // {
                  cargoArtifacts = verusArtifacts;
                  doInstallCargoArtifacts = false;
                  buildPhaseCargoCommand = ''
                    log="$(mktemp)"
                    trap 'rm -f "$log"' EXIT
                    set -o pipefail
                    grep -Fq 'verusVersion = "${verusVersion}"' Cargo.toml || {
                      echo "Cargo.toml must name the Verus release for its vstd pin" >&2
                      exit 1
                    }
                    test "${(builtins.fromTOML (builtins.readFile ./Cargo.toml)).dependencies.vstd.version}" = "=0.0.0-2026-11-01-0251" || {
                      echo "Unexpected vstd pin for Verus ${verusVersion}" >&2
                      exit 1
                    }
                    if grep -Przl --include='*.rs' '\b(?:external_body|assume_specification|axiom\s+fn)\b|verifier\s*(?:::|\()\s*external|(?<![.\w])(?:assume\s*\(|admit\s*\(\s*\))' src; then
                      echo "Unapproved proof bypass in src" >&2
                      exit 1
                    else
                      test "$?" -eq 1 || exit 1
                    fi
                    cargo verus focus ${verusArgs.cargoExtraArgs} 2>&1 | tee "$log"
                    awk -v expected_verified=130 '
                      /verification results:: [0-9]+ verified, [0-9]+ errors/ {
                        found = 1
                        line = $0
                        sub(/.*verification results:: /, "", line)
                        verified += line + 0
                        sub(/^[0-9]+ verified, /, "", line)
                        errors += line + 0
                      }
                      END {
                        if (!found) {
                          print "proofs check: missing Verus verification results summary" > "/dev/stderr"
                          exit 1
                        }
                        if (errors != 0) {
                          printf "proofs check: Verus reported %d errors\n", errors > "/dev/stderr"
                          exit 1
                        }
                        if (verified != expected_verified) {
                          printf "proofs check: %d verified items (expected %d)\n", verified, expected_verified > "/dev/stderr"
                          exit 1
                        }
                      }
                    ' "$log"
                  '';
                }
              );
              # Every test, not a name filter: the concurrent ones run only in this build.
              shuttle = craneLib.cargoTest (
                checkArgs
                // {
                  pname = "t4-shuttle";
                  cargoArtifacts = shuttleArtifacts;
                  cargoExtraArgs = "${commonArgs.cargoExtraArgs} --features shuttle";
                  postBuild = ''
                    cargoWithProfile test ${commonArgs.cargoExtraArgs} --no-default-features --features shuttle --lib
                  '';
                }
              );
              workspace = craneLib.mkCargoDerivation (
                workspaceArgs
                // {
                  cargoArtifacts = workspaceArtifacts;
                  doInstallCargoArtifacts = false;
                  nativeBuildInputs = workspaceArgs.nativeBuildInputs ++ [ pkgs.cargo-deny ];
                  buildPhaseCargoCommand = ''
                    cargoWithProfile clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
                    cargoWithProfile clippy --locked --offline --package t4-bench --all-targets -- -D warnings
                    cargoWithProfile test --locked --offline --package t4-bench --features query-bench --all-targets
                    cargoWithProfile test --locked --offline --package t4 --no-default-features --features object-store --lib
                    RUSTFLAGS="--cfg t4_simulated" cargoWithProfile clippy --locked --offline --package t4-fuzz --all-targets -- -D warnings
                    EPHYRA_SEED=1 EPHYRA_TESTS=20000 cargoWithProfile test --locked --offline --package t4-ephyra
                    cargo deny --config deny.toml --workspace --offline check bans licenses sources
                  '';
                }
              );
              bench-smoke = craneLib.mkCargoDerivation (
                benchSmokeArgs
                // {
                  src = pkgs.lib.cleanSourceWith {
                    src = ./.;
                    filter =
                      path: type:
                      let
                        rel = pkgs.lib.removePrefix "${toString ./.}/" (toString path);
                      in
                      rel == ".github"
                      || rel == ".github/workflows"
                      || rel == ".github/workflows/benchmarks.yml"
                      || rel == ".github/workflows/benchmarks-trigger.yml"
                      || pkgs.lib.hasPrefix "bench/ci" rel
                      || pkgs.lib.hasPrefix "bench/baselines" rel
                      || (craneLib.filterCargoSources path type);
                  };
                  cargoArtifacts = benchSmokeArtifacts;
                  nativeBuildInputs = (benchSmokeArgs.nativeBuildInputs or [ ]) ++ [
                    pkgs.bash
                    pkgs.python3
                  ];
                  doCheck = false;
                  doInstallCargoArtifacts = false;
                  buildPhaseCargoCommand = ''
                    python3 -B -m unittest discover -s bench/ci -p 'test_*.py'
                    cargoWithProfile check --locked --offline --package t4-bench --all-targets
                    cargoWithProfile build --locked --offline --package t4-bench --bin tier_workload --bin cold_reads --bin disk_restart
                    bin_dir="''${CARGO_TARGET_DIR:-target}/debug"
                    tmp="$(mktemp -d)"
                    trap 'rm -rf "$tmp"' EXIT
                    "$bin_dir/tier_workload" --dir "$tmp/wl0" --dir "$tmp/wl1" --smoke --keep-page-cache --out-json "$tmp/wl.json"
                    "$bin_dir/cold_reads" --cache t4 --dir "$tmp/cold0" --dir "$tmp/cold1" --blocks 8 --in-flight 4 --passes 1 --keep-page-cache --out "$tmp/cold.csv"
                    awk -F, 'END { if (NR < 2) { print "cold_reads smoke produced no data rows" > "/dev/stderr"; exit 1 } } NR > 1 && ($9 != 0 || $10 != 0 || $11 != 0) { print "cold_reads smoke integrity failure:", $0 > "/dev/stderr"; exit 1 }' "$tmp/cold.csv"
                    for gap in bridge split; do
                      "$bin_dir/cold_reads" --cache t4 --dir "$tmp/$gap" --smoke --sparse-gap "$gap" --out "$tmp/$gap.csv"
                    done
                    PYTHONPATH=bench/ci python3 -B - "$tmp" <<'PY'
                    import sys
                    from pathlib import Path
                    from inventory import build_cold_read_cases
                    from parsers import parse_cold_reads_csv

                    for case in build_cold_read_cases(smoke=True, include_competitors=False):
                        if case.sparse_gap and not case.striped:
                            parse_cold_reads_csv(Path(sys.argv[1]) / f"{case.sparse_gap}.csv", case)
                    PY
                    mkdir -p "$tmp/restart0" "$tmp/restart1"
                    "$bin_dir/disk_restart" --dir "$tmp/restart0" --dir "$tmp/restart1" --blocks 8 --file-blocks 4 --restarts 2 --in-flight 4 --memory-mib 4 --churn --out "$tmp/restart.csv"
                    awk -F, 'END { if (restarts < 2) { print "disk_restart smoke produced insufficient restart rows" > "/dev/stderr"; exit 1 } } NR > 1 && $2 ~ /^[0-9]+$/ { restarts++; if ($9 != 0) { print "disk_restart smoke refetch failure:", $0 > "/dev/stderr"; exit 1 } }' "$tmp/restart.csv"
                  '';
                }
              );
            };
        in
        {
          checks = ciChecks;

          packages = ciChecks // {
            inherit deslop-please verus verusfmt;
          };

          # The root crate's checks only; benchmark and editor tools stay below.
          devShells.ci = pkgs.mkShell {
            packages = [
              ciRustToolchain
              pkgs.cargo-deny
              pkgs.typos
              pkgs.ruff
              pkgs.taplo
              pkgs.yamllint
              deslop-please
              verus
            ];
          };

          devShells.miri = pkgs.mkShell {
            packages = [
              miriRustToolchain
              pkgs.cargo-nextest
            ];
          };

          devShells.default = pkgs.mkShell {
            packages = [
              rustToolchain
              pkgs.cargo-deny
              pkgs.typos
              pkgs.ruff
              pkgs.taplo
              pkgs.yamllint
              pkgs.pkg-config
              pkgs.cargo-fuzz
              llvmPackages.llvm
              pkgs.cargo-binutils
              deslop-please
              verus
              verusfmt
              # fio, for the drives' baseline (doc/04); Python for plots.
              pkgs.fio
              (pkgs.python3.withPackages (ps: [ ps.matplotlib ]))
            ];
            ASAN_SYMBOLIZER_PATH = "${llvmPackages.llvm}/bin/llvm-symbolizer";
            # bindgen's libclang: the bench's Vortex needs it on Linux
            # (vortex-io's custom-labels), and the system's won't load here.
            LIBCLANG_PATH = "${llvmPackages.libclang.lib}/lib";
          };
        }
      );
}
