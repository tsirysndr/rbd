# SPDX-License-Identifier: MIT
# Copyright (C) 2026 Tsiry Sandratraina
{
  description = "rbd: a remote block device over TCP or QUIC, served from raw images, S3 or R2 buckets or PostgreSQL";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    crane.url = "github:ipetkov/crane";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, crane, flake-utils, ... }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = import nixpkgs { inherit system; };
        inherit (pkgs) lib;
        craneLib = crane.mkLib pkgs;

        src = craneLib.cleanCargoSource ./.;

        commonArgs = {
          inherit src;
          pname = "rbd";
          version = "0.1.0";
          strictDeps = true;
          # Every storage backend and the QUIC bridge; the FUSE helper needs
          # libfuse and stays out of the package.
          cargoExtraArgs = "--features s3,postgres,webtransport --bins";
          nativeBuildInputs = [ pkgs.pkg-config ];
          buildInputs = lib.optionals pkgs.stdenv.isDarwin [ pkgs.libiconv ];
        };

        # The dependencies alone, so a cache (Cachix) can serve them to later builds.
        cargoArtifacts = craneLib.buildDepsOnly commonArgs;

        rbd = craneLib.buildPackage (commonArgs // {
          inherit cargoArtifacts;
          # The PostgreSQL tests need a database and skip without one; the
          # protocol tests run.
          doCheck = true;
          meta = {
            description = "Remote block device over TCP or QUIC, served from raw images, S3/R2 buckets or PostgreSQL";
            homepage = "https://github.com/tsirysndr/rbd";
            license = lib.licenses.mit;
            mainProgram = "rbd";
          };
        });
      in
      {
        checks = {
          inherit rbd;
          rbd-clippy = craneLib.cargoClippy (commonArgs // {
            inherit cargoArtifacts;
            cargoClippyExtraArgs = "--all-targets -- --deny warnings";
          });
          rbd-fmt = craneLib.cargoFmt { inherit src; };
        };

        packages.default = rbd;

        apps.default = flake-utils.lib.mkApp { drv = rbd; };

        devShells.default = craneLib.devShell {
          checks = self.checks.${system};
          packages = [ pkgs.postgresql ];
        };
      });
}
