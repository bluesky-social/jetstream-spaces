{
  description = "space-sync development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    nixpkgs-go.url = "github:NixOS/nixpkgs/nixos-26.05";
    systems.url = "github:nix-systems/default";
  };

  outputs = { self, nixpkgs, nixpkgs-go, systems }:
    let
      eachSystem = nixpkgs.lib.genAttrs (import systems);
      goVersion = "1.27.3";
    in
    {
      packages = eachSystem (system:
        let
          pkgs = import nixpkgs-go { inherit system; };
        in
        {
          # Keep the upstream derivation intact to use cache.nixos.org binaries.
          go = assert pkgs.lib.assertMsg (pkgs.go_1_27.version == goVersion)
            "nixpkgs-go must provide Go ${goVersion}, got ${pkgs.go_1_27.version}";
            pkgs.go_1_27;
        });

      devShells = eachSystem (system:
        let
          pkgs = import nixpkgs { inherit system; };
          goPkgs = import nixpkgs-go { inherit system; };
          go = self.packages.${system}.go;
          buildGoModule = pkgs.callPackage "${nixpkgs}/pkgs/build-support/go/module.nix" { inherit go; };
          golangci-lint = goPkgs.golangci-lint;
          ciPackages = [ go golangci-lint pkgs.actionlint ];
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
          # Only include tools CI runs; all three have upstream binary builds.
          ci = pkgs.mkShell {
            packages = ciPackages;
            GOTOOLCHAIN = "local";
          };

          default = pkgs.mkShell {
            packages = ciPackages ++ [
              pkgs.git
              pkgs.just
              pkgs.file
              pkgs.docker-client
              pkgs.curl
              pkgs.jq
              pkgs.python3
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
                  echo "tools: just $(just --version | awk '{print $2}'), golangci-lint ${golangci-lint.version}, actionlint 1.7.12, gotestsum 1.13.0, govulncheck 1.9.0, modernize 0.23.0"
                  ;;
              esac
            '';
          };
        });
    };
}
