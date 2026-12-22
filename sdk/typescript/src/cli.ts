#!/usr/bin/env node
// The operator command line, the same as the Rust and Python packages'.
import { native } from "./native.ts";

process.exitCode = native.cliMain(["belaydb", ...process.argv.slice(2)]);
