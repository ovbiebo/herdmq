package main

import (
	"github.com/ovbiebo/herdmq/internal/broker/frame/message"
	"github.com/ovbiebo/herdmq/internal/broker/frame/transport"
	"github.com/spf13/cobra"
)

// enqueueCmd represents the serve command
var enqueueCmd = &cobra.Command{
	Use:   "enqueue",
	Short: "Enqueues a message in a herdmq broker",
	RunE:  enqueue,
	Args:  cobra.ExactArgs(3),
}

func init() {
	rootCmd.AddCommand(enqueueCmd)
}

func enqueue(cmd *cobra.Command, args []string) error {
	msg := message.BuildMsgFrame(args[0], args[1], []byte(args[2]))
	return transport.WriteFrame(conn, transport.MSG_PUBLISH, msg)
}
