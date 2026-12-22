#!/bin/sh
# Install the packed files into an empty project, as a user would, and run the
# tests against them: scripts/test-packed.sh <folder with the .tgz files> <platform>
set -eu
packages=$(cd "$1" && pwd)
version=$(node -p 'require("./package.json").version')
tests=$(pwd)/test
project=$(mktemp -d)
cd "$project"
echo '{ "private": true, "type": "module" }' > package.json
# Both by hand, because they are not on npm yet.
npm install --ignore-scripts --no-audit --no-fund \
  "$packages/belaydb-$version.tgz" "$packages/belaydb-$2-$version.tgz"
cp -r "$tests" test
cp -r "$tests/../examples" examples
rm test/internals.test.ts # looks into the package, not at it
ls node_modules/belaydb
NODE_OPTIONS=--experimental-strip-types node --test --test-timeout=120000 "test/*.test.ts"
