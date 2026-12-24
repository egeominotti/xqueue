/** Read `version` from the `[workspace.package]` table of the root Cargo.toml. */
export function parseVersion(cargoToml: string): string {
  const table = cargoToml.split(/^\[workspace\.package\]$/m)[1]?.split(/^\[/m)[0];
  const version = table?.match(/^version\s*=\s*"([^"]+)"/m)?.[1];
  if (!version) throw new Error('No version in [workspace.package] of Cargo.toml');
  return version;
}
