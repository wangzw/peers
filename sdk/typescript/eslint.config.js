import js from "@eslint/js";
import tseslint from "typescript-eslint";

export default tseslint.config(
  {
    ignores: [
      "build/",
      "coverage/",
      "dist/",
      "node_modules/",
      "prebuilds/",
      "src/gen/",
      "src/unicodeTables.ts",
    ],
  },
  js.configs.recommended,
  tseslint.configs.recommended,
);
