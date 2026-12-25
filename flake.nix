{
  description = "SnowStor v0.1 - Content-addressed cold archive and data lake management system";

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
            seaweedfs
            sqlite
            zstd
          ];

          buildInputs = with pkgs; [
            sqlite
            zstd
          ];

          RUST_BACKTRACE = "1";
          SQLITE3_LIB_DIR = "${pkgs.sqlite.out}/lib";
          SQLITE3_INCLUDE_DIR = "${pkgs.sqlite.dev}/include";
        };
      });

      packages = forAllSystems (pkgs: {
        default = pkgs.rustPlatform.buildRustPackage {
          pname = "snowstor";
          version = "0.1.0";
          src = pkgs.lib.cleanSourceWith {
            src = ./.;
            filter = path: type:
              let
                base = baseNameOf (toString path);
              in
              !(base == "target"
                || base == ".git"
                || base == ".obsidian"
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
            zstd
          ];

          SQLITE3_LIB_DIR = "${pkgs.sqlite.out}/lib";
          SQLITE3_INCLUDE_DIR = "${pkgs.sqlite.dev}/include";

          # Run workspace library unit tests and in-memory storage integration tests inside Nix sandbox;
          # live SeaweedFS and loopback network protocol E2E tests run via `nix develop . -c cargo test`.
          cargoTestFlags = [ "--workspace" "--lib" "--test" "storage_tests" ];
        };
      });
    };
}
