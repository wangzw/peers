import { readFileSync, readdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

import {
  Agent,
  BusyError,
  ConnectionLostError,
  PeersError,
  RefusedError,
  version,
  type SessionReport,
  type SessionValue,
} from "../src/index.js";

const packageRoot = dirname(dirname(fileURLToPath(import.meta.url)));
const manifestPath = join(packageRoot, "package.json");

describe("the package entry point", () => {
  it("exports the version package.json holds", () => {
    const manifest = JSON.parse(readFileSync(manifestPath, "utf8")) as {
      version: string;
    };
    expect(version).toBe(manifest.version);
    expect(version).toBe("0.0.0-dev");
  });

  it("exports the three file-transfer error classes", () => {
    const classes = [ConnectionLostError, RefusedError, BusyError];
    expect(new Set(classes).size).toBe(3);
    for (const errorClass of classes) {
      expect(typeof errorClass).toBe("function");
      expect(errorClass.prototype).toBeInstanceOf(PeersError);
    }
  });


  it("exports the session report and value types", () => {
    const report: SessionReport = {
      pid: 1,
      startedAt: new Date(1),
      sessionId: "session-1",
    };
    const value: SessionValue = {
      sessionId: "session-1",
      name: "bot",
      topics: [{ name: "t1", public: true, description: "d1" }],
      updatedAt: new Date(0),
    };
    expect(report.sessionId).toBe("session-1");
    expect(value.topics).toHaveLength(1);
  });

  it("exposes the five file-transfer methods on the agent", () => {
    for (const method of ["sendFile", "acceptFile", "declineFile", "cancelTransfer", "transfers"]) {
      expect(typeof (Agent.prototype as unknown as Record<string, unknown>)[method]).toBe(
        "function",
      );
    }
  });

  it("holds the placeholder version nowhere else in package.json", () => {
    const text = readFileSync(manifestPath, "utf8");
    expect(text.split("0.0.0-dev")).toHaveLength(2);
  });

  it("names the repository the registry normalises for provenance", () => {
    const manifest = JSON.parse(readFileSync(manifestPath, "utf8")) as {
      repository?: { type?: string; url?: string; directory?: string };
      homepage?: string;
      bugs?: { url?: string };
    };
    expect(manifest.repository?.type).toBe("git");
    expect(manifest.repository?.directory).toBe("sdk/typescript");
    const normalised = (manifest.repository?.url ?? "")
      .replace(/^git\+/, "")
      .replace(/\.git$/, "");
    expect(normalised).toBe("https://github.com/wangzw/peers");
    expect(manifest.homepage).toBeDefined();
    expect(manifest.bugs?.url).toBeDefined();
  });
});

describe("the package sources", () => {
  it("mention neither process.env nor PEERS_TEST_", () => {
    for (const file of filesUnder(join(packageRoot, "src"))) {
      const text = readFileSync(file, "utf8");
      expect(text, file).not.toContain("process.env");
      expect(text, file).not.toContain("PEERS_TEST_");
    }
  });
});

function filesUnder(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      out.push(...filesUnder(path));
    } else {
      out.push(path);
    }
  }
  return out;
}
