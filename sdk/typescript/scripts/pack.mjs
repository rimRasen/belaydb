// Make the npm packages: one per platform with the native module, and
// `belaydb`, which depends on them optionally, so npm installs the one that fits.
//
//   node scripts/pack.mjs <folder with the .node files> <output folder> [--partial]
//
// Needs a finished `npm run build:native` (for native.cjs) and `npm run build`.
// Refuses to work with a platform missing: a published version can't be
// completed later. `--partial` allows it, for trying things out.
import { execFileSync } from "node:child_process";
import { copyFileSync, cpSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const PLATFORMS = [
  { id: "linux-x64-gnu", os: "linux", cpu: "x64", libc: "glibc" },
  { id: "linux-arm64-gnu", os: "linux", cpu: "arm64", libc: "glibc" },
  { id: "linux-x64-musl", os: "linux", cpu: "x64", libc: "musl" },
  { id: "linux-arm64-musl", os: "linux", cpu: "arm64", libc: "musl" },
  { id: "darwin-x64", os: "darwin", cpu: "x64" },
  { id: "darwin-arm64", os: "darwin", cpu: "arm64" },
  { id: "win32-x64-msvc", os: "win32", cpu: "x64" },
];

const root = dirname(dirname(fileURLToPath(import.meta.url)));
const repo = dirname(dirname(root));
const [from, to, partial] = process.argv.slice(2);
if (!from || !to || (partial && partial !== "--partial")) {
  throw new Error("usage: pack.mjs <folder with the .node files> <output folder> [--partial]");
}

const manifest = JSON.parse(readFileSync(join(root, "package.json"), "utf8"));
const { version, license, repository, engines } = manifest;
const cargo = /\[workspace\.package\][^[]*?\nversion = "([^"]+)"/.exec(
  readFileSync(join(repo, "Cargo.toml"), "utf8"),
);
if (cargo?.[1] !== version) {
  throw new Error(`package.json has version ${version}, Cargo.toml ${cargo?.[1]}`);
}
const loader = readFileSync(join(root, "native.cjs"), "utf8");
if (!loader.includes(`'${version}'`)) throw new Error("native.cjs is of another version; build again");

const work = resolve(to, "packages");
rmSync(work, { recursive: true, force: true });
const optionalDependencies = {};

function pack(folder) {
  for (const file of ["LICENSE-APACHE", "LICENSE-MIT"]) copyFileSync(join(repo, file), join(folder, file));
  // Through a shell, because npm is a .cmd file on Windows.
  execFileSync("npm", ["pack", "--ignore-scripts", "--pack-destination", `"${resolve(to)}"`], {
    cwd: folder,
    shell: true,
    stdio: ["ignore", "inherit", "inherit"],
  });
}

for (const { id, os, cpu, libc } of PLATFORMS) {
  const file = `belaydb.${id}.node`;
  if (!existsSync(join(from, file))) {
    if (partial) continue;
    throw new Error(`${file} is missing in ${from}`);
  }
  const name = `belaydb-${id}`;
  if (!loader.includes(`require('${name}')`)) throw new Error(`native.cjs never loads ${name}`);
  optionalDependencies[name] = version;
  const folder = join(work, name);
  mkdirSync(folder, { recursive: true });
  copyFileSync(join(from, file), join(folder, file));
  writeFileSync(join(folder, "README.md"), `# ${name}\n\nThe native part of [belaydb](https://www.npmjs.com/package/belaydb) for ${id}. Install \`belaydb\`, not this.\n`);
  const description = `The native part of belaydb for ${id}`;
  const own = { name, version, description, license, repository, engines, main: file, files: [file, "LICENSE-*"], os: [os], cpu: [cpu] };
  writeFileSync(join(folder, "package.json"), JSON.stringify(libc ? { ...own, libc: [libc] } : own, null, 2));
  pack(folder);
}

const folder = join(work, "belaydb");
mkdirSync(folder, { recursive: true });
for (const file of [...manifest.files, "README.md", "API.md"]) {
  cpSync(join(root, file), join(folder, file), { recursive: true });
}
const { devDependencies: _, scripts: __, napi: ___, ...rest } = manifest;
rest.files = [...manifest.files, "API.md", "LICENSE-*"];
writeFileSync(join(folder, "package.json"), JSON.stringify({ ...rest, optionalDependencies }, null, 2));
pack(folder);
