package main

import (
	"fmt"

	"github.com/ovbiebo/herdmq/internal/broker/frame/message"
	"github.com/ovbiebo/herdmq/internal/broker/frame/transport"
	"github.com/spf13/cobra"
)

// consumeCmd represents the serve command
var consumeCmd = &cobra.Command{
	Use:   "consume",
	Short: "Consumes messages from a herdmq broker and prints them",
	RunE:  consume,
	Args:  cobra.ExactArgs(1),
}

func init() {
	rootCmd.AddCommand(consumeCmd)
}

func consume(cmd *cobra.Command, args []string) error {
	err := transport.WriteFrame(conn, transport.MSG_SUBSCRIBE, []byte(args[0]))
	if err != nil {
		return fmt.Errorf("Failed to subscribe to broker")
	}

	for {
		intent, payload, err := transport.ReadFrame(conn)
		if err != nil {
			fmt.Println("Disconnected from server")
			return nil
		}

		switch intent {
		case transport.MSG_MESSAGE:
			_, groupId, msg, ok := message.ParseMsgFrame(payload)
			if !ok {
				fmt.Printf("Received invalid message: %v\n", string(payload))
				continue
			}
			fmt.Printf("Received: %v \"%v\"\n", groupId, string(msg))
		default:
			fmt.Printf("unknown frame type: %d\n", intent)
		}
	}
}
