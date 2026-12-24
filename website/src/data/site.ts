import cargoToml from '../../../Cargo.toml?raw';
import { parseVersion } from '../lib/version';

export const site = {
  version: parseVersion(cargoToml),
  repo: 'https://github.com/egeominotti/xqueue',
  linuxInstall:
    'curl -fsSL https://raw.githubusercontent.com/egeominotti/xqueue/main/install.sh | sh',
  windowsInstall:
    'irm https://raw.githubusercontent.com/egeominotti/xqueue/main/install.ps1 | iex',
};
