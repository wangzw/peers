# sdk

The SDK is the adapter runtime a program outside this repository uses to become an [adapter](../../../glossary.md), offered in Go, Python and TypeScript. One contract fixes what every language's SDK does; each language has its own document for its API and platform mechanisms, and the conformance suite holds every language to the contract against a running Broker.

## Index

| Document | Content |
|---|---|
| [sdk](design-sdk.md) | the module itself: the SDK contract every language follows, and the Go SDK at `pkg/peers` |
| [sdk-python](design-sdk-python.md) | the Python SDK at `sdk/python` |
| [sdk-typescript](design-sdk-typescript.md) | the TypeScript SDK for Node.js at `sdk/typescript`, with its native addon |
| [sdk-conformance](design-sdk-conformance.md) | the conformance suite at `test/conformance`, its drivers (per-language programs that speak its line protocol) and that protocol |
| [sdk-transfer](design-sdk-transfer.md) | the file-transfer engine at `pkg/peers/internal/transfer`, and the contract between two adapters that every language follows |

## Implementation Status

| Sub-module | Status |
|---|---|
| [sdk-python](design-sdk-python.md) | Partially implemented |
| [sdk-typescript](design-sdk-typescript.md) | Partially implemented |
| [sdk-conformance](design-sdk-conformance.md) | Partially implemented |
| [sdk-transfer](design-sdk-transfer.md) | Implemented |
