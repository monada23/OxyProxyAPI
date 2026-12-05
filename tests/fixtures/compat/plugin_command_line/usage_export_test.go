package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/pluginhost"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

type oxyUsagePlugin []pluginapi.CommandLineFlag

func (p oxyUsagePlugin) RegisterCommandLine(context.Context, pluginapi.CommandLineRegistrationRequest) (pluginapi.CommandLineRegistrationResponse, error) {
	return pluginapi.CommandLineRegistrationResponse{Flags: p}, nil
}

func (oxyUsagePlugin) ExecuteCommandLine(context.Context, pluginapi.CommandLineExecutionRequest) (pluginapi.CommandLineExecutionResponse, error) {
	panic("the usage exporter must not execute plugin commands")
}

func TestOxyCLIUsageExport(t *testing.T) {
	outputPath := os.Getenv("OXY_CLI_HELP_OUT")
	if outputPath == "" {
		t.Fatal("OXY_CLI_HELP_OUT is required")
	}
	oldFlags, oldArgs, oldDefault := flag.CommandLine, os.Args, DefaultConfigPath
	t.Cleanup(func() {
		flag.CommandLine, os.Args, DefaultConfigPath = oldFlags, oldArgs, oldDefault
	})
	var output bytes.Buffer
	flags := flag.NewFlagSet("oxyproxy-api", flag.PanicOnError)
	flags.SetOutput(&output)
	flag.CommandLine = flags
	DefaultConfigPath = ""
	os.Args = []string{"oxyproxy-api", "-config", filepath.Join(t.TempDir(), "missing.yaml"), "-help"}
	func() {
		defer func() {
			if recovered := recover(); recovered != flag.ErrHelp {
				t.Fatalf("help returned %v, want flag.ErrHelp", recovered)
			}
		}()
		run()
	}()
	oracle := map[string]string{
		"source_sha": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd",
		"builtins":   output.String(),
	}
	host := pluginhost.New()
	host.RegisterPluginWithPriorityForTest("high", 30, pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{CommandLinePlugin: oxyUsagePlugin{
			{Name: "shared", DefaultValue: "false", Usage: "High priority `mode` command"},
			{Name: "config", Type: "int64", DefaultValue: "42"},
			{Name: "integer", Type: "int", DefaultValue: "+003"},
			{Name: "large", Type: "int64", DefaultValue: "9223372036854775807"},
			{Name: "ratio", Type: "float64", DefaultValue: "1.25"},
			{Name: "elapsed", Type: "duration", DefaultValue: "90s"},
			{Name: "description", Type: "string", DefaultValue: "unchanged", Usage: "Describe `text` using `style`"},
			{Name: "x", Type: "bool", DefaultValue: "true", Usage: "Short command"},
		}},
	})
	host.RegisterPluginWithPriorityForTest("low", 20, pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{CommandLinePlugin: oxyUsagePlugin{
			{Name: "shared", Type: "string", DefaultValue: "low"},
			{Name: "low-command", Type: "bool"},
		}},
	})
	host.RegisterPluginWithPriorityForTest("last", 10, pluginapi.Plugin{
		Capabilities: pluginapi.Capabilities{CommandLinePlugin: oxyUsagePlugin{
			{Name: "last-command", Type: "bool"},
		}},
	})
	host.RegisterCommandLineFlags(context.Background(), flags)
	for name, value := range map[string]string{
		"shared": "false",
		"integer": "+0007",
		"large": "-9223372036854775808",
		"ratio": "1000000",
		"elapsed": "1m30.000000001s",
		"config": "resolved.yaml",
	} {
		if err := flags.Set(name, value); err != nil {
			t.Fatal(err)
		}
	}
	output.Reset()
	flags.Usage()
	oracle["plugins"] = output.String()
	encoded, err := json.MarshalIndent(oracle, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outputPath, append(encoded, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
}
