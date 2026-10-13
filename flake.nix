{
  description = "Hydra — Distributed Multi-Agent Orchestrator";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      systems = [ "aarch64-darwin" "x86_64-darwin" "x86_64-linux" "aarch64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            go
            git
            sqlite
            jq
          ];
        };
      });

      packages = forAllSystems (pkgs: {
        default = pkgs.buildGoModule {
          pname = "hydra";
          version = "1.0.0";
          src = ./.;
          subPackages = [ "cmd/hydra" ];
          vendorHash = "sha256-3CByIg/U3fp63n/mRSiNKRXDn1nfFg3N9FKGHNIJ3dA=";
          doCheck = false;
        };
      });
    };
}
