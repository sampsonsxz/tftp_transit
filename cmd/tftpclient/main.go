// tftpclient_go/cmd/tftpclient/main.go
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"tftpclient_go/internal/app"
	"tftpclient_go/internal/config"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to config file")
	debug := flag.Bool("debug", false, "enable debug mode")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load config: %v\n", err)
		os.Exit(1)
	}

	if *debug {
		cfg.Log.ConsoleLevel = "debug"
		cfg.Log.FileLevel = "debug"
	}

	application, err := app.New(cfg, *configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create app: %v\n", err)
		os.Exit(1)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		application.Stop()
		os.Exit(0)
	}()

	if err := application.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "App failed: %v\n", err)
		os.Exit(1)
	}
}
