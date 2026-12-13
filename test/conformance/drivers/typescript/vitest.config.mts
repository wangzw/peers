/**
 * Vitest configuration for the TypeScript driver's Docker-free tests, run by
 * `make sdk-check` from `sdk/typescript`. The aliases point the test at the
 * SDK built there, and its cache lives under that package's `node_modules`, so
 * nothing is written under `test/conformance`.
 */

import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, "../../../..");
const sdk = resolve(root, "sdk/typescript");

export default {
  root: here,
  cacheDir: resolve(sdk, "node_modules/.vite-conformance-driver"),
  resolve: {
    alias: [
      {
        find: /^@wangzw85\/peers\/testing$/,
        replacement: resolve(sdk, "dist/testing.js"),
      },
      { find: /^@wangzw85\/peers$/, replacement: resolve(sdk, "dist/index.js") },
    ],
  },
  server: {
    fs: {
      allow: [root],
    },
  },
  test: {
    include: ["driver.test.ts"],
    globals: true,
    environment: "node",
    testTimeout: 30000,
    hookTimeout: 30000,
  },
};
