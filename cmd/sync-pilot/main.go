package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"sync-engine/internal/manifest"
	"sync-engine/internal/server"
)

const pilotToken = "pilot-token"

type result struct {
	Series     int        `json:"series"`
	Strategy   string     `json:"strategy"`
	Scenario   string     `json:"scenario"`
	InputID    string     `json:"input_tree_id"`
	OutputID   string     `json:"output_tree_id"`
	EnvID      string     `json:"env_id"`
	ManifestID string     `json:"manifest_id,omitempty"`
	Ready      int64      `json:"ready_ns"`
	Rounds     int        `json:"rounds"`
	Up         int64      `json:"up_bytes"`
	Down       int64      `json:"down_bytes"`
	Payload    int64      `json:"file_bytes"`
	Check      string     `json:"check"`
	Detail     string     `json:"detail,omitempty"`
	Trace      []exchange `json:"trace"`
}

func measure(network, strategy string, handler http.Handler, input fixture, envs, known string) (result, error) {
	row := result{Strategy: strategy, InputID: input.id}
	initial, err := inspect(input.path)
	if err != nil {
		return row, err
	}
	if err := compare(input.expected, initial); err != nil {
		return row, err
	}
	m, closeLink, err := connect(network, handler)
	if err != nil {
		return row, err
	}
	defer closeLink()
	client := &http.Client{Transport: m, Timeout: 15 * time.Minute}
	mc, err := manifest.NewClientWithTransport(baseURL, pilotToken, m)
	if err != nil {
		return row, err
	}
	required := manifest.Required{Files: []string{master}, CompleteDirs: []string{"db/changes", "db/sql"}}
	start := time.Now()
	switch strategy {
	case "full":
		row.EnvID, err = fullUpload(client, input.path)
	case "demand":
		row.EnvID, err = demandUpload(client, input.path)
	case "manifest":
		var res manifest.Result
		res, err = mc.Deliver(context.Background(), input.path, required, known)
		row.ManifestID, row.EnvID = res.ManifestID, res.EnvID
	default:
		return row, fmt.Errorf("unknown strategy %s", strategy)
	}
	row.Ready = time.Since(start).Nanoseconds()
	if err != nil {
		return row, err
	}
	if !filepath.IsLocal(row.EnvID) || filepath.Base(row.EnvID) != row.EnvID || row.EnvID == "." {
		return row, fmt.Errorf("invalid published id %q", row.EnvID)
	}
	row.Trace = m.trace
	row.Rounds = len(row.Trace)
	for i := range row.Trace {
		e := &row.Trace[i]
		if err := e.classify(); err != nil {
			return row, err
		}
		row.Up += e.Up
		row.Down += e.Down
		row.Payload += e.Payload
	}
	if row.Up != m.conn.sent() || row.Down != m.conn.down.Load() {
		return row, errors.New("trace totals differ from socket totals")
	}
	row.OutputID, err = verify(input, filepath.Join(envs, row.EnvID))
	row.Check = "PASS"
	if err != nil {
		row.Check, row.Detail = "FAIL", err.Error()
	}
	return row, nil
}

func runSeries(enc *json.Encoder, work, network, strategy string, series int, inputs [2]fixture) error {
	root, err := os.MkdirTemp(work, "server-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(root)
	envs := filepath.Join(root, "environments")
	var handler http.Handler
	if strategy == "manifest" {
		s, err := server.Open(root, map[string]string{"pilot": pilotToken})
		if err != nil {
			return err
		}
		defer s.Close()
		handler = s
	} else {
		s := baselines{envs: envs, blobs: filepath.Join(root, "blobs")}
		for _, dir := range []string{s.envs, s.blobs} {
			if err := os.Mkdir(dir, 0700); err != nil {
				return err
			}
		}
		mux := http.NewServeMux()
		mux.HandleFunc("POST "+fullPath, handle(s.full))
		mux.HandleFunc("PUT "+putPrefix+"{digest}", handle(s.putBlob))
		mux.HandleFunc("POST "+preparePath, handle(s.demand))
		handler = mux
	}
	var known string
	published := make(map[string]bool)
	for _, scenario := range []string{"cold", "unchanged", "edited"} {
		input := inputs[0]
		if scenario == "edited" {
			input = inputs[1]
		}
		row, err := measure(network, strategy, handler, input, envs, known)
		if err != nil {
			return fmt.Errorf("%s/%s delivery: %w", strategy, scenario, err)
		}
		row.Series, row.Scenario = series, scenario
		if published[row.EnvID] {
			row.Check, row.Detail = "FAIL", "environment reused within series: "+row.EnvID
		}
		if err := enc.Encode(row); err != nil {
			return err
		}
		if row.Check != "PASS" {
			return fmt.Errorf("%s/%s verification: %s", strategy, scenario, row.Detail)
		}
		known = row.ManifestID
		published[row.EnvID] = true
	}
	return nil
}

func commandVersion(cmd string, args ...string) string {
	out, err := exec.Command(cmd, args...).Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}

func run(out io.Writer, network string, series int) error {
	if series < 1 || (network != "unix" && network != "tcp") {
		return errors.New("expected -series >= 1 and -transport unix or tcp")
	}
	work, err := os.MkdirTemp("", "sync-pilot-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	inputs, err := fixtures(work)
	if err != nil {
		return err
	}
	cpu := "unknown"
	info, _ := os.ReadFile("/proc/cpuinfo")
	for line := range strings.SplitSeq(string(info), "\n") {
		k, v, ok := strings.Cut(line, ":")
		if ok && strings.TrimSpace(k) == "model name" {
			cpu = strings.TrimSpace(v)
			break
		}
	}
	enc := json.NewEncoder(out)
	err = enc.Encode(map[string]any{"type": "metadata", "started": time.Now().Format(time.RFC3339), "transport": network, "series": series,
		"go": runtime.Version(), "os": commandVersion("uname", "-srm"), "cpu": cpu, "logical_cpus": runtime.NumCPU(),
		"filesystem": commandVersion("stat", "-f", "-c", "%T", work), "python": commandVersion("python3", "--version")})
	if err != nil {
		return err
	}
	strategies := []string{"full", "demand", "manifest"}
	for n := 0; n < series; n++ {
		for i := range strategies {
			name := strategies[(n+i)%len(strategies)]
			if err := runSeries(enc, work, network, name, n+1, inputs); err != nil {
				return fmt.Errorf("series %d: %w", n+1, err)
			}
		}
	}
	return nil
}

func main() {
	network := flag.String("transport", "unix", "HTTP/1.1 over unix socketpair or tcp loopback")
	series := flag.Int("series", 5, "independent cold / unchanged / edited series per strategy")
	flag.Parse()
	if err := run(os.Stdout, *network, *series); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
