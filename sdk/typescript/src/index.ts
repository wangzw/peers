import { createRequire } from "node:module";

const requireJson = createRequire(import.meta.url);
const manifest = requireJson("../package.json") as { version: string };

/** The package version, read from package.json at run time. */
export const version: string = manifest.version;
