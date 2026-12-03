// Correctness checks and speed measurement with the Go standard library client.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

const addr = "http://127.0.0.1:8123"
const seq = 1000
const workers = 32
const perWorker = 100

type reply struct {
	Result json.RawMessage `json:"result"`
	Error  string          `json:"error"`
}

var client = &http.Client{Transport: &http.Transport{
	MaxIdleConns:        64,
	MaxIdleConnsPerHost: 64,
	MaxConnsPerHost:     64,
}}

func call(args ...any) (json.RawMessage, error) {
	body, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	response, err := client.Post(addr, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	var parsed reply
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("request failed: %s", parsed.Error)
	}
	return parsed.Result, nil
}

func must(expected string, args ...any) {
	got, err := call(args...)
	if err != nil {
		panic(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, got); err != nil {
		panic(err)
	}
	if compact.String() != expected {
		panic(fmt.Sprintf("%v: expected %s got %s", args, expected, compact.String()))
	}
}

func correctness() {
	must(`"PONG"`, "PING")
	must(`"OK"`, "SET", "a", 1)
	must(`1`, "GET", "a")
	must(`2`, "INCR", "a")
	must(`"OK"`, "MSET", "b", 2, "c", 3)
	must(`[2,3]`, "MGET", "b", "c")
	must(`1`, "DEL", "b")
	must(`1`, "EXISTS", "b", "c")
	must(`null`, "GET", "missing")
}

func percentile(sorted []float64, fraction float64) float64 {
	return sorted[int(float64(len(sorted))*fraction)]
}

func sequential() map[string]float64 {
	for index := 0; index < seq; index++ {
		if _, err := call("SET", fmt.Sprintf("k%d", index), index); err != nil {
			panic(err)
		}
	}
	durations := make([]float64, 0, seq)
	start := time.Now()
	for index := 0; index < seq; index++ {
		tick := time.Now()
		if _, err := call("GET", fmt.Sprintf("k%d", index)); err != nil {
			panic(err)
		}
		durations = append(durations, float64(time.Since(tick).Microseconds())/1000)
	}
	elapsed := time.Since(start).Seconds()
	sort.Float64s(durations)
	sum := 0.0
	for _, value := range durations {
		sum += value
	}
	return map[string]float64{
		"seq_ops_per_s": float64(seq) / elapsed,
		"seq_mean_ms":   sum / float64(len(durations)),
		"seq_p50_ms":    percentile(durations, 0.5),
		"seq_p99_ms":    percentile(durations, 0.99),
	}
}

func concurrent() map[string]float64 {
	total := workers * perWorker
	start := time.Now()
	var group sync.WaitGroup
	group.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func() {
			defer group.Done()
			for index := 0; index < perWorker; index++ {
				if _, err := call("GET", fmt.Sprintf("k%d", index)); err != nil {
					panic(err)
				}
			}
		}()
	}
	group.Wait()
	elapsed := time.Since(start).Seconds()
	return map[string]float64{"conc_ops_per_s": float64(total) / elapsed}
}

func main() {
	correctness()
	for index := 0; index < 200; index++ {
		if _, err := call("SET", fmt.Sprintf("k%d", index), index); err != nil {
			panic(err)
		}
	}
	result := map[string]any{"language": "Go"}
	for key, value := range sequential() {
		result[key] = value
	}
	for key, value := range concurrent() {
		result[key] = value
	}
	raw, err := json.Marshal(result)
	if err != nil {
		panic(err)
	}
	os.MkdirAll("bench/results", 0o755)
	if err := os.WriteFile("bench/results/go.json", raw, 0o644); err != nil {
		panic(err)
	}
	correctness()
	fmt.Println(string(raw))
}
