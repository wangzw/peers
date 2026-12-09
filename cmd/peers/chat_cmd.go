package main

import (
	"io"
	"os"
	"time"

	"github.com/spf13/cobra"
	"github.com/wangzw/peers/internal/chat"
	"github.com/wangzw/peers/internal/mcpserver/termcmd"
)

func (a *app) newChatCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "chat",
		Short: "Message agents from a terminal",
		Long: "chat runs a chat session as an agent on this account's Broker. It registers the session, " +
			"shows the messages that arrive, sends yours, joins and leaves topics, and keeps the session " +
			"under the account's home directory. The agent exists only while the program runs.",
		GroupID: groupMessaging,
	}
	cmd.AddCommand(
		a.newChatNewCommand(),
		a.newChatResumeCommand(),
		a.newChatListCommand(),
		a.newChatRenameCommand(),
		a.newChatDeleteCommand(),
	)
	return cmd
}

func (a *app) newChatNewCommand() *cobra.Command {
	var asJSON bool
	var topics []string
	cmd := &cobra.Command{
		Use:   "new <name>",
		Short: "Create and run a chat session",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			workDir, err := os.Getwd()
			if err != nil {
				return err
			}
			o := a.chatIO(workDir, asJSON)
			o.Topics = topics
			return a.deps.chatNew(cmd.Context(), args[0], o)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "select line mode and JSON records on a terminal")
	cmd.Flags().StringArrayVar(&topics, "topic", nil, "join a topic when the session is created (may be repeated)")
	return cmd
}

func (a *app) newChatResumeCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "resume <name-or-id>",
		Short: "Run an existing chat session",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return a.deps.chatResume(cmd.Context(), args[0], a.chatIO("", asJSON))
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "select line mode and JSON records on a terminal")
	return cmd
}

func (a *app) newChatListCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List the chat sessions",
		Args:  noPositionalArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return a.deps.chatList(a.stdout, a.stderr, asJSON)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "print the result as one JSON document")
	return cmd
}

// chatListDocument is the JSON document of peers chat list.
type chatListDocument struct {
	Format   int             `json:"format"`
	Sessions []chatListEntry `json:"sessions"`
}

type chatListEntry struct {
	Name      string `json:"name"`
	ID        string `json:"id"`
	Running   bool   `json:"running"`
	CreatedAt string `json:"created_at"`
}

// runChatList writes the sessions under dir as the text table, or with asJSON
// as one JSON document. Unreadable sessions go to stderr either way.
func runChatList(dir string, stdout, stderr io.Writer, asJSON bool) error {
	if !asJSON {
		return chat.List(dir, stdout, stderr)
	}
	listed, err := chat.ListSessions(dir, stderr)
	if err != nil {
		return err
	}
	return writeChatListJSON(stdout, listed)
}

func writeChatListJSON(stdout io.Writer, listed []chat.Listed) error {
	doc := chatListDocument{Format: 1, Sessions: make([]chatListEntry, 0, len(listed))}
	for _, item := range listed {
		doc.Sessions = append(doc.Sessions, chatListEntry{
			Name:      item.Session.Name,
			ID:        item.Session.ID,
			Running:   item.Running,
			CreatedAt: item.Session.CreatedAt.UTC().Format(time.RFC3339),
		})
	}
	return termcmd.WriteJSON(stdout, doc)
}

func (a *app) newChatRenameCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "rename <old> <new>",
		Short: "Rename a chat session",
		Args:  cobra.ExactArgs(2),
		RunE: func(_ *cobra.Command, args []string) error {
			return a.deps.chatRename(args[0], args[1])
		},
	}
}

func (a *app) newChatDeleteCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <name-or-id>",
		Short: "Delete a chat session",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return a.deps.chatDelete(args[0])
		},
	}
}

func (a *app) chatIO(workDir string, asJSON bool) chatIO {
	return chatIO{
		WorkDir: workDir,
		JSON:    asJSON,
		Stdin:   a.stdin,
		Stdout:  a.stdout,
		Stderr:  a.stderr,
	}
}
