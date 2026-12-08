// Command migratectl drives a migration mode transition by rewriting the
// config file and sending SIGHUP to the service (or calling its status
// endpoint for inspection).
//
// Usage:
//
//	migratectl -config /etc/notification/config.json -mode dual
//	migratectl -status-url http://localhost:8080/migration/status
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"syscall"
	"time"

	"github.com/example/notification-service/internal/config"
)

func main() {
	configPath := flag.String("config", "config.json", "config file to rewrite")
	mode := flag.String("mode", "", "target mode: legacy|dual|new")
	pidFile := flag.String("pid-file", "", "file containing the service PID to SIGHUP (optional)")
	statusURL := flag.String("status-url", "", "fetch and print migration status instead of changing mode")
	flag.Parse()

	if *statusURL != "" {
		if err := printStatus(*statusURL); err != nil {
			fmt.Fprintln(os.Stderr, "status error:", err)
			os.Exit(1)
		}
		return
	}

	if *mode == "" {
		fmt.Fprintln(os.Stderr, "-mode is required (or use -status-url)")
		os.Exit(2)
	}
	cfg, err := config.LoadFile(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "load config:", err)
		os.Exit(1)
	}
	previous := cfg.Mode
	cfg.Mode = config.Mode(*mode)
	if err := cfg.Validate(); err != nil {
		fmt.Fprintln(os.Stderr, "invalid target:", err)
		os.Exit(1)
	}
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	tmp := *configPath + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "write temp config:", err)
		os.Exit(1)
	}
	if err := os.Rename(tmp, *configPath); err != nil {
		fmt.Fprintln(os.Stderr, "rename config:", err)
		os.Exit(1)
	}
	fmt.Printf("mode %s -> %s written to %s\n", previous, cfg.Mode, *configPath)

	if *pidFile != "" {
		pidRaw, err := os.ReadFile(*pidFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "read pid file:", err)
			os.Exit(1)
		}
		var pid int
		if _, err := fmt.Sscan(string(pidRaw), &pid); err != nil {
			fmt.Fprintln(os.Stderr, "parse pid:", err)
			os.Exit(1)
		}
		if err := syscall.Kill(pid, syscall.SIGHUP); err != nil {
			fmt.Fprintln(os.Stderr, "send SIGHUP:", err)
			os.Exit(1)
		}
		fmt.Printf("SIGHUP sent to pid %d at %s\n", pid, time.Now().Format(time.RFC3339))
	}
}

func printStatus(url string) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	var pretty map[string]any
	if err := json.Unmarshal(body, &pretty); err != nil {
		fmt.Println(string(body))
		return nil
	}
	out, _ := json.MarshalIndent(pretty, "", "  ")
	fmt.Println(string(out))
	return nil
}
