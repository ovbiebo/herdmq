package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

var (
	cfgFile string
	verbose bool
	host    string
	port    int
	conn    net.Conn
)

// rootCmd represents the base command when called without any subcommands
var rootCmd = &cobra.Command{
	Use:   "shepherd",
	Short: "A cli tool for guiding the herd(mq).",
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		err := initializeConfig(cmd)
		if err != nil {
			return err
		}

		// We get the configuration value from Viper, not from the flag directly.
		host = viper.GetString("host")
		port = viper.GetInt("port")

		if verbose {
			fmt.Printf("Connecting to %s:%d\n", host, port)
		}
		conn, _ = net.Dial("tcp", fmt.Sprintf("%v:%v", host, port))
		return nil
	},
	PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
		return conn.Close()
	},
}

// Execute adds all child commands to the root command and sets flags appropriately.
// This is called by main.main(). It only needs to happen once to the rootCmd.
func Execute() {
	err := rootCmd.Execute()
	if err != nil {
		os.Exit(1)
	}
}

func init() {
	rootCmd.PersistentFlags().StringVar(&cfgFile, "config", "", "config file (default is $HOME/.shepherd.yaml)")
	rootCmd.PersistentFlags().BoolVarP(&verbose, "verbose", "v", false, "verbose output")

	rootCmd.PersistentFlags().StringVarP(&host, "host", "H", "localhost", "Host to connect to")
	rootCmd.PersistentFlags().IntVarP(&port, "port", "p", 9000, "Port to connect to")
}

func initializeConfig(cmd *cobra.Command) error {
	viper.SetEnvPrefix("SHEPHERD")
	// Allow for nested keys in environment variables (e.g. `SHEPHERD_DATABASE_HOST`)
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "*", "-", "*"))
	viper.AutomaticEnv()

	if cfgFile != "" {
		// Use config file from the flag.
		viper.SetConfigFile(cfgFile)
	} else {
		// Search for a config file in default locations.
		home, err := os.UserHomeDir()
		// Only panic if we can't get the home directory.
		cobra.CheckErr(err)

		// Search for a config file with the name "config" (without extension).
		viper.AddConfigPath(".")
		viper.AddConfigPath(home + "/.shepherd")
		viper.SetConfigName("config")
		viper.SetConfigType("yaml")
	}

	// If a config file is found, read it in. We use a robust error check
	// to ignore "file not found" errors, but panic on any other error.
	if err := viper.ReadInConfig(); err != nil {
		// It's okay if the config file doesn't exist.
		var configFileNotFoundError viper.ConfigFileNotFoundError
		if !errors.As(err, &configFileNotFoundError) {
			return err
		}
	}

	// This is the magic that makes the flag values available through Viper.
	// It binds the full flag set of the command passed in.
	err := viper.BindPFlags(cmd.Flags())
	if err != nil {
		return err
	}

	// This is an optional but useful step to debug your config.
	// fmt.Println("Configuration initialized. Using config file:", viper.ConfigFileUsed())
	return nil
}
