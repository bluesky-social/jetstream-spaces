{
  description = "Space Sync development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    nixpkgs-go.url = "github:NixOS/nixpkgs/nixos-26.05";
    systems.url = "github:nix-systems/default";
  };

  outputs = { self, nixpkgs, nixpkgs-go, systems }:
    let
      eachSystem = nixpkgs.lib.genAttrs (import systems);
    in
    {
      devShells = eachSystem (system:
        let
          pkgs = import nixpkgs { inherit system; };
          goPkgs = import nixpkgs-go { inherit system; };
          goVersion = "1.27.2";
          # The pinned Nix channel can lag Go security patch releases.
          go = let
            patchedGo = goPkgs.go_1_27.overrideAttrs {
              version = goVersion;
              src = goPkgs.fetchurl {
                url = "https://dl.google.com/go/go${goVersion}.src.tar.gz";
                hash = "sha256-A0ldorpkiU1A9cSZLklFT6eLUGkGBP+Stq//UIG3bmI=";
              };
            };
          in
          assert pkgs.lib.assertMsg (patchedGo.version == goVersion)
            "nixpkgs-go must provide Go ${goVersion}, got ${patchedGo.version}";
          patchedGo;
          buildGoModule = pkgs.callPackage "${nixpkgs}/pkgs/build-support/go/module.nix" { inherit go; };
          golangci-lint = buildGoModule {
            pname = "golangci-lint";
            version = "2.14.0";
            src = pkgs.fetchFromGitHub {
              owner = "golangci";
              repo = "golangci-lint";
              rev = "v2.14.0";
              hash = "sha256-HATA7JKHwEouM+8jYZbQrkX7p4gut4IpyTvcBexu/4o=";
            };
            vendorHash = "sha256-ekP/zDhYMpMG+tYAyYHNfLOCt/JkxrXUw1jHUEfsM8k=";
            subPackages = [ "cmd/golangci-lint" ];
            ldflags = [
              "-s"
              "-w"
              "-X main.version=2.14.0"
              "-X main.commit=nix"
              "-X main.date=nix"
            ];
          };
          govulncheck = buildGoModule {
            pname = "govulncheck";
            version = "1.9.0";
            src = pkgs.fetchFromGitHub {
              owner = "golang";
              repo = "vuln";
              rev = "v1.9.0";
              hash = "sha256-XChu+f2RVp9flyk6R7n090Xbcgzi2ThQPuTqktkOC+U=";
            };
            patches = [
              (pkgs.replaceVars "${nixpkgs}/pkgs/by-name/go/govulncheck/version.patch" {
                version = "1.9.0";
              })
            ];
            vendorHash = "sha256-vPBwW2DtmJbX1UeJeC3J8wnRvq9+C/XDazbsXKkHkaQ=";
            subPackages = [ "cmd/govulncheck" ];
            # Match nixpkgs: vendoring breaks upstream tests.
            doCheck = false;
            ldflags = [ "-s" "-w" ];
          };
          staticcheck = buildGoModule {
            pname = "staticcheck";
            version = "2026.2.2";
            src = pkgs.fetchFromGitHub {
              owner = "dominikh";
              repo = "go-tools";
              rev = "2026.2.2";
              hash = "sha256-nmcXIQf9Mws4CMQDKQ1NUYHLYkm+ggSnh5sDiuvdnK4=";
            };
            vendorHash = "sha256-YC+DQZ3xjLGzhUXq/KBYhi1PGE63hBFaFor+XUZE1Ng=";
            subPackages = [ "cmd/staticcheck" ];
          };
          modernize = buildGoModule {
            pname = "modernize";
            version = "0.23.0";
            src = pkgs.fetchFromGitHub {
              owner = "golang";
              repo = "tools";
              rev = "gopls/v0.23.0";
              hash = "sha256-GTRZ0tS2a7Cx4qRf6PfxhkGVPYRoLYOmE+W/2x9Pttk=";
            };
            modRoot = "gopls";
            vendorHash = "sha256-rvm33C3z3T6moeEQ4C7aG+dT8ROqmpBFehIpwGFZMrU=";
            subPackages = [ "internal/analysis/modernize/cmd/modernize" ];
          };
        in
        {
          default = pkgs.mkShell {
            packages = [
              go
              pkgs.git
              pkgs.just
              pkgs.file
              pkgs.docker-client
              pkgs.curl
              pkgs.jq
              pkgs.python3
              golangci-lint
              staticcheck
              pkgs.actionlint
              pkgs.gotestsum
              govulncheck
              pkgs.nixd
              modernize
            ];

            GOTOOLCHAIN = "local";

            shellHook = ''
              export PATH="${go}/bin:$PATH"
              export GOTOOLCHAIN=local
              case $- in
                *i*)
                  echo "space-sync dev shell: Go ${goVersion} ($(go version))"
                  echo "tools: just $(just --version | awk '{print $2}'), golangci-lint 2.14.0, staticcheck 2026.2.2, actionlint 1.7.12, gotestsum 1.13.0, govulncheck 1.9.0, modernize 0.23.0"
                  ;;
              esac
            '';
          };
        });
    };
}
