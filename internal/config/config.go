package config

import (
	"fmt"
	"strings"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

func Load() (*Config, error) {
	// Bind flags to Viper
	viper.BindPFlags(pflag.CommandLine)

	// Enable environment variable reading
	viper.AutomaticEnv()
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	viper.SetEnvPrefix("HERDMQ") // optional prefix

	// Load config file if exists
	configFile := viper.GetString("config")
	viper.SetConfigFile(configFile)
	err := viper.ReadInConfig() // reads config file if present
	if err != nil {
		fmt.Println("No config file loaded, using defaults/env/flags")
	}

	var cfg Config
	if err := viper.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("Unmarshal config: %w", err)
	}

	return &cfg, nil
}

type Config struct {
	Port          int                 `mapstructure:"port"`
	DataDir       string              `mapstructure:"dataDir"`
	AppendOnlyLog AppendOnlyLogConfig `mapstructure:"appendOnlyLog"`
	Topics        []TopicConfig       `mapstructure:"topics"`
}

type AppendOnlyLogConfig struct {
	MaxSegmentBytes int64 `mapstructure:"maxSegmentBytes"`
}

type TopicConfig struct {
	Name        string `mapstructure:"name"`
	Concurrency int    `mapstructure:"concurrency"`
}
