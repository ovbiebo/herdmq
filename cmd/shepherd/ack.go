package main

import (
	"github.com/ovbiebo/herdmq/internal/broker/frame/message"
	"github.com/ovbiebo/herdmq/internal/broker/frame/transport"
	"github.com/spf13/cobra"
)

// ackCmd represents the serve command
var ackCmd = &cobra.Command{
	Use:   "ack",
	Short: "Tells a herdmq broker that a message has been processed",
	RunE:  ack,
	Args:  cobra.ExactArgs(2),
}

func init() {
	rootCmd.AddCommand(ackCmd)
}

func ack(cmd *cobra.Command, args []string) error {
	msg := message.BuildAckFrame(args[0], args[1])
	return transport.WriteFrame(conn, transport.MSG_ACK, msg)
}
