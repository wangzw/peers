// Package mcpserver is the per-session MCP server process. It declares the
// tools to the model, registers the session as an agent through the adapter
// runtime, keeps the agent's name and status current from the session's own
// record, writes each delivery into the session, and forwards each tool call to
// the Broker.
package mcpserver
