// This module declares sdk/ a module of its own so that the root module's
// ./... patterns, and with them go vet, golangci-lint, scripts/check-deps and
// scripts/test-split, never take a .go file in the SDKs' dependency
// directories for a package of this module.
module github.com/wangzw/peers/sdk
