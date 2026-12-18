package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/spf13/cobra"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

func (a *app) newAddressCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "address <name>",
		Short: "Print the sender field of an agent",
		Long: "address prints the sender field that this Broker renders, without a disambiguator, " +
			"for an agent of <name> on this Broker or on the paired Broker that --broker names.",
		Args: oneArgument("<name>"),
		RunE: func(cmd *cobra.Command, args []string) error {
			refText, _ := cmd.Flags().GetString("broker")
			refSet := cmd.Flags().Changed("broker")
			asJSON, _ := cmd.Flags().GetBool("json")
			return a.runAddress(cmd.Context(), args[0], refText, refSet, asJSON)
		},
	}
	cmd.Flags().String("broker", "", "print the field a recipient on this Broker sees for an agent on the paired Broker identified by alias or fingerprint prefix")
	cmd.Flags().Bool("json", false, jsonFlagHelp)
	return cmd
}

type addressDocument struct {
	Format      int                   `json:"format"`
	Name        string                `json:"name"`
	SenderField string                `json:"sender_field"`
	Broker      addressBrokerDocument `json:"broker"`
}

type addressBrokerDocument struct {
	Alias       string `json:"alias"`
	Fingerprint string `json:"fingerprint"`
	Local       bool   `json:"local"`
}

func (a *app) runAddress(ctx context.Context, name, refText string, usePeer, asJSON bool) error {
	var ref broker.BrokerRef
	if usePeer {
		parsed, ok := broker.ParseBrokerRef(refText)
		if !ok {
			return usageErrorf("invalid --broker %q: want an alias or a fingerprint prefix of 8 to 64 hex digits", refText)
		}
		ref = parsed
	}

	var chosen termcmd.AddressBroker
	if usePeer {
		peers, err := a.deps.pairedAddressBrokers(ctx)
		if err != nil {
			return err
		}
		chosen, err = matchPairedAddressBroker(peers, ref, refText)
		if err != nil {
			return err
		}
	} else {
		b, err := a.deps.localAddressBroker(ctx)
		if err != nil {
			return err
		}
		chosen = b
	}

	field, err := broker.SenderFieldWithoutRef(name, chosen.Alias, chosen.Fingerprint)
	if err != nil {
		var sfErr *broker.SenderFieldError
		if !errors.As(err, &sfErr) {
			return err
		}
		if sfErr.Reason != broker.SenderFieldReasonInvalidAlias {
			return usageError(err)
		}
		if usePeer && chosen.Alias == "" {
			return fmt.Errorf("paired Broker with fingerprint %s reports no alias; peers broker list shows the paired Brokers",
				hex.EncodeToString(chosen.Fingerprint[:]))
		}
		return err
	}

	if asJSON {
		suffix := "@" + chosen.Alias + "#" + broker.FingerprintPrefix(chosen.Fingerprint)
		doc := addressDocument{
			Format:      1,
			Name:        strings.TrimSuffix(field, suffix),
			SenderField: field,
			Broker: addressBrokerDocument{
				Alias:       chosen.Alias,
				Fingerprint: hex.EncodeToString(chosen.Fingerprint[:]),
				Local:       !usePeer,
			},
		}
		return termcmd.WriteJSON(a.stdout, doc)
	}
	_, err = fmt.Fprintf(a.stdout, "%s\n", field)
	return err
}

func matchPairedAddressBroker(peers []termcmd.AddressBroker, ref broker.BrokerRef, refText string) (termcmd.AddressBroker, error) {
	var matches []termcmd.AddressBroker
	for _, peer := range peers {
		byAlias, byPrefix := ref.Matches(peer.Alias, peer.Fingerprint)
		if byAlias || byPrefix {
			matches = append(matches, peer)
		}
	}
	switch len(matches) {
	case 0:
		return termcmd.AddressBroker{}, usageErrorf("no paired Broker has the alias or fingerprint %q; peers broker list shows the paired Brokers", refText)
	case 1:
		return matches[0], nil
	}
	sort.Slice(matches, func(i, j int) bool {
		return bytes.Compare(matches[i].Fingerprint[:], matches[j].Fingerprint[:]) < 0
	})
	labels := make([]string, 0, len(matches))
	for _, m := range matches {
		labels = append(labels, m.Alias+" ("+hex.EncodeToString(m.Fingerprint[:])+")")
	}
	return termcmd.AddressBroker{}, usageErrorf("%q names several paired Brokers: %s", refText, strings.Join(labels, ", "))
}
