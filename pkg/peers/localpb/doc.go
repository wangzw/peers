// Package localpb defines the Local service protocol between the Broker's local
// interface and its clients.
//
// The exported interface is additive within local interface version 1: calls,
// messages, fields and enum values are only added, and a removed one keeps its
// number reserved. The proto package internal.broker.localpb and the Hello call
// never change, because the gRPC method paths carry the package name.
package localpb
