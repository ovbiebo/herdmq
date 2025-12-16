package main

import (
	"github.com/ovbiebo/herdmq/internal/broker/frame/message"
	"github.com/ovbiebo/herdmq/internal/broker/frame/transport"
	"github.com/spf13/cobra"
)

// nackCmd represents the serve command
var nackCmd = &cobra.Command{
	Use:   "nack",
	Short: "Tells a herdmq broker that a message wasn't processed successfully",
	RunE:  nack,
	Args:  cobra.ExactArgs(1),
}

func init() {
	rootCmd.AddCommand(nackCmd)
}

func nack(cmd *cobra.Command, args []string) error {
	msg := message.BuildAckFrame(args[0], args[1])
	return transport.WriteFrame(conn, transport.MSG_NACK, msg)
}
