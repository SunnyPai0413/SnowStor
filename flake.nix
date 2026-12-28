{
  description = "SnowStor - local immutable Blob + SQLite + materialized read-only views";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/1e69be93f90631933f1b6cb823bc985c152d2575";
  };

  outputs = { self, nixpkgs }:
    let
      supportedSystems = [ "x86_64-linux" "aarch64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs supportedSystems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          nativeBuildInputs = with pkgs; [
            rustc
            cargo
            clippy
            rustfmt
            pkg-config
          ];

          buildInputs = with pkgs; [
            sqlite
          ];

          RUST_BACKTRACE = "1";
          SQLITE3_LIB_DIR = "${pkgs.sqlite.out}/lib";
          SQLITE3_INCLUDE_DIR = "${pkgs.sqlite.dev}/include";
        };
      });

      packages = forAllSystems (pkgs: {
        default = pkgs.rustPlatform.buildRustPackage {
          pname = "snowstor";
          version = "0.3.0";
          src = pkgs.lib.cleanSourceWith {
            src = ./.;
            filter = path: type:
              let
                base = baseNameOf (toString path);
              in
              !(base == "target"
                || base == ".git"
                || base == ".obsidian"
                || base == ".direnv"
                || base == ".cospan"
                || base == "snowstor-data"
                || base == ".env"
                || base == "auth.json"
                || base == ".credentials.yaml"
                || base == "secrets"
                || base == ".secrets-local"
                || pkgs.lib.hasPrefix "result" base
                || pkgs.lib.hasSuffix ".sqlite" base
                || pkgs.lib.hasSuffix ".sqlite-wal" base
                || pkgs.lib.hasSuffix ".sqlite-shm" base);
          };

          cargoLock = {
            lockFile = ./Cargo.lock;
          };

          nativeBuildInputs = with pkgs; [
            pkg-config
          ];

          buildInputs = with pkgs; [
            sqlite
          ];

          SQLITE3_LIB_DIR = "${pkgs.sqlite.out}/lib";
          SQLITE3_INCLUDE_DIR = "${pkgs.sqlite.dev}/include";

          # Run library unit tests plus the four local integration test targets
          # (`fs_gc_tests`, `db_tests`, `ingest_tests`, `cli_tests`). Full
          # verification runs via `nix develop . -c cargo test`.
          cargoTestFlags = [ "--lib" "--test" "fs_gc_tests" "--test" "db_tests" "--test" "ingest_tests" "--test" "cli_tests" ];
        };
      });
    };
}
