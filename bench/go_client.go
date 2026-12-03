// Correctness checks and speed measurement with the Go standard library walsy client.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

const defaultAddr = "127.0.0.1:8127"
const seq = 1000
const workers = 32
const samples = 100
const batchCommands = 100
const batchRequests = 10
const seqBatchRequests = 100

type reply struct {
	Result json.RawMessage `json:"result"`
	Error  string          `json:"error"`
}

type counts struct {
	Passed int `json:"passed"`
	Failed int `json:"failed"`
}

type metrics struct {
	SeqOpsPerS  float64 `json:"seq_ops_per_s"`
	SeqMeanMs   float64 `json:"seq_mean_ms"`
	SeqP50Ms    float64 `json:"seq_p50_ms"`
	SeqP99Ms    float64 `json:"seq_p99_ms"`
	ConcOpsPerS float64 `json:"conc_ops_per_s"`
}

type batchMetrics struct {
	SeqOpsPerS  float64 `json:"seq_ops_per_s"`
	SeqMeanMs   float64 `json:"seq_mean_ms"`
	SeqP50Ms    float64 `json:"seq_p50_ms"`
	SeqP99Ms    float64 `json:"seq_p99_ms"`
	ConcOpsPerS float64 `json:"conc_ops_per_s"`
}

type result struct {
	Language    string       `json:"language"`
	Checks      counts       `json:"checks"`
	Native      metrics      `json:"native"`
	Client      metrics      `json:"client"`
	ClientBatch batchMetrics `json:"client_batch"`
}

var addr = "http://" + envAddr() + "/"

var shared = &http.Client{Transport: &http.Transport{
	MaxIdleConns:        128,
	MaxIdleConnsPerHost: 128,
	MaxConnsPerHost:     128,
}}

// Client speaks the walsy protocol over one kept-alive HTTP connection.
type Client struct {
	http *http.Client
	url  string
}

func newClient() *Client {
	return &Client{http: shared, url: addr}
}

func (c *Client) post(payload any) (json.RawMessage, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return send(c.http, c.url, body)
}

func (c *Client) Do(args ...any) (json.RawMessage, error) {
	return c.post(args)
}

func (c *Client) DoBatch(commands [][]any) ([]json.RawMessage, error) {
	raw, err := c.post(commands)
	if err != nil {
		return nil, err
	}
	var entries []reply
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, err
	}
	out := make([]json.RawMessage, len(entries))
	for index, entry := range entries {
		if entry.Error != "" {
			return nil, errors.New(entry.Error)
		}
		out[index] = entry.Result
	}
	return out, nil
}

// nativeCall builds the JSON body by hand and sends one request per operation.
func nativeCall(args ...any) (json.RawMessage, error) {
	body, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	return send(shared, addr, body)
}

func send(client *http.Client, url string, body []byte) (json.RawMessage, error) {
	request, err := http.NewRequest("POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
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
	if response.StatusCode != 200 || parsed.Error != "" {
		return nil, fmt.Errorf("request failed: %s", parsed.Error)
	}
	return parsed.Result, nil
}

func envAddr() string {
	if value := os.Getenv("WALSY_ADDR"); value != "" {
		return value
	}
	return defaultAddr
}

func compact(raw json.RawMessage) string {
	var buffer bytes.Buffer
	if err := json.Compact(&buffer, raw); err != nil {
		panic(err)
	}
	return buffer.String()
}

func expect(label string, got json.RawMessage, want string) {
	if compact(got) != want {
		checks.Failed++
		fmt.Printf("FAIL %s: wanted %s got %s\n", label, want, compact(got))
		return
	}
	checks.Passed++
}

func expectBatch(label string, got []json.RawMessage, want string) {
	var buffer bytes.Buffer
	buffer.WriteByte('[')
	for index, item := range got {
		if index > 0 {
			buffer.WriteByte(',')
		}
		buffer.WriteString(compact(item))
	}
	buffer.WriteByte(']')
	if buffer.String() != want {
		checks.Failed++
		fmt.Printf("FAIL %s: wanted %s got %s\n", label, want, buffer.String())
		return
	}
	checks.Passed++
}

var checks counts

func correctness(client *Client) {
	do := func(label, want string, args ...any) {
		got, err := client.Do(args...)
		if err != nil {
			checks.Failed++
			fmt.Printf("FAIL %s: %v\n", label, err)
			return
		}
		expect(label, got, want)
	}

	do("PING", `"PONG"`, "PING")
	do("ECHO", `"hi"`, "ECHO", "hi")

	do("SET", `"OK"`, "SET", "chk:s", "v")
	do("GET", `"v"`, "GET", "chk:s")

	do("INCR first", `1`, "INCR", "chk:n")
	do("INCR second", `2`, "INCR", "chk:n")

	do("MSET", `"OK"`, "MSET", "chk:m1", 1, "chk:m2", 2, "chk:m3", 3)
	do("MGET", `["1","2","3"]`, "MGET", "chk:m1", "chk:m2", "chk:m3")

	do("DEL 2", `2`, "DEL", "chk:m1", "chk:m2")
	do("DEL 2 again", `0`, "DEL", "chk:m1", "chk:m2")
	do("EXISTS 0", `0`, "EXISTS", "chk:m1", "chk:m2")

	do("APPEND", `3`, "APPEND", "chk:a", "abc")
	do("APPEND again", `5`, "APPEND", "chk:a", "de")
	do("STRLEN", `5`, "STRLEN", "chk:a")

	do("LPUSH 3", `3`, "LPUSH", "chk:l", "c", "b", "a")
	do("LRANGE", `["a","b","c"]`, "LRANGE", "chk:l", 0, -1)
	do("LLEN", `3`, "LLEN", "chk:l")

	do("HSET 3", `3`, "HSET", "chk:h", "f1", 1, "f2", 2, "f3", 3)
	do("HGET", `2`, "HGET", "chk:h", "f2")
	do("HGETALL", `{"f1":1,"f2":2,"f3":3}`, "HGETALL", "chk:h")
	do("HDEL", `1`, "HDEL", "chk:h", "f1")
	do("HLEN", `2`, "HLEN", "chk:h")

	do("SADD 3", `3`, "SADD", "chk:set", "a", "b", "c")
	do("SCARD", `3`, "SCARD", "chk:set")
	do("SISMEMBER", `1`, "SISMEMBER", "chk:set", "b")
	do("SREM", `1`, "SREM", "chk:set", "b")

	do("ZADD 3", `3`, "ZADD", "chk:z", 1, "one", 2, "two", 3, "three")
	do("ZSCORE", `2`, "ZSCORE", "chk:z", "two")
	do("ZRANGE WITHSCORES", `["one",1,"two",2,"three",3]`, "ZRANGE", "chk:z", 0, -1, "WITHSCORES")

	do("SET EX", `"OK"`, "SET", "chk:t", "v", "EX", 5)
	ttl, err := client.Do("TTL", "chk:t")
	var remaining int
	if err != nil || json.Unmarshal(ttl, &remaining) != nil || remaining < 1 || remaining > 5 {
		checks.Failed++
		fmt.Printf("FAIL TTL in 1..5: %v %s\n", err, ttl)
	} else {
		checks.Passed++
	}
	do("PERSIST", `1`, "PERSIST", "chk:t")
	do("TTL -1", `-1`, "TTL", "chk:t")

	entries, err := client.DoBatch([][]any{
		{"SET", "b1", "1"},
		{"GET", "b1"},
		{"INCR", "b1"},
	})
	if err != nil {
		checks.Failed++
		fmt.Printf("FAIL batch: %v\n", err)
	} else {
		expectBatch("batch", entries, `["OK","1",2]`)
	}

	do("TYPE string", `"string"`, "TYPE", "b1")
	do("TYPE none", `"none"`, "TYPE", "chk:absent")
	do("FLUSHALL", `"OK"`, "FLUSHALL")
	do("DBSIZE after flush", `0`, "DBSIZE")
}

func cycleCommands(cycle int) [][]any {
	return [][]any{
		{"SET", fmt.Sprintf("bench:%d", cycle), cycle},
		{"GET", fmt.Sprintf("bench:%d", cycle)},
		{"INCR", "counter"},
		{"HSET", fmt.Sprintf("h:%d", cycle), "f", cycle},
		{"HGET", fmt.Sprintf("h:%d", cycle), "f"},
	}
}

func seqCommands(ops int) [][]any {
	commands := make([][]any, 0, ops)
	for len(commands) < ops {
		commands = append(commands, cycleCommands(len(commands)/5)...)
	}
	return commands[:ops]
}

func stats(durations []float64, ops float64) metrics {
	sort.Float64s(durations)
	sum := 0.0
	for _, value := range durations {
		sum += value
	}
	return metrics{
		SeqOpsPerS: ops,
		SeqMeanMs:  sum / float64(len(durations)),
		SeqP50Ms:   durations[len(durations)/2],
		SeqP99Ms:   durations[int(float64(len(durations))*0.99)],
	}
}

func measureSequential(run func(...any) (json.RawMessage, error)) metrics {
	commands := seqCommands(seq)
	durations := make([]float64, 0, len(commands))
	start := time.Now()
	for _, command := range commands {
		tick := time.Now()
		if _, err := run(command...); err != nil {
			panic(err)
		}
		durations = append(durations, float64(time.Since(tick).Microseconds())/1000)
	}
	elapsed := time.Since(start).Seconds()
	return stats(durations, float64(len(commands))/elapsed)
}

func measureConcurrent(factory func() (*Client, func(...any) (json.RawMessage, error))) metrics {
	total := workers * samples
	gate := make(chan struct{})
	var group sync.WaitGroup
	group.Add(workers)
	start := time.Now()
	for worker := 0; worker < workers; worker++ {
		go func() {
			defer group.Done()
			client, run := factory()
			if _, err := client.Do("PING"); err != nil {
				panic(err)
			}
			<-gate
			for _, command := range seqCommands(samples) {
				if _, err := run(command...); err != nil {
					panic(err)
				}
			}
		}()
	}
	close(gate)
	group.Wait()
	elapsed := time.Since(start).Seconds()
	return metrics{ConcOpsPerS: float64(total) / elapsed}
}

func measureBatchSequential() metrics {
	batches := make([][][]any, 0, seqBatchRequests)
	for len(batches) < seqBatchRequests {
		batches = append(batches, seqCommands(batchCommands))
	}
	client := newClient()
	if _, err := client.Do("PING"); err != nil {
		panic(err)
	}
	durations := make([]float64, 0, len(batches))
	start := time.Now()
	for _, batch := range batches {
		tick := time.Now()
		if _, err := client.DoBatch(batch); err != nil {
			panic(err)
		}
		durations = append(durations, float64(time.Since(tick).Microseconds())/1000)
	}
	elapsed := time.Since(start).Seconds()
	return stats(durations, float64(seqBatchRequests*batchCommands)/elapsed)
}

func measureBatch() batchMetrics {
	sequential := measureBatchSequential()
	total := workers * batchRequests * batchCommands
	gate := make(chan struct{})
	var group sync.WaitGroup
	group.Add(workers)
	start := time.Now()
	for worker := 0; worker < workers; worker++ {
		go func() {
			defer group.Done()
			client := newClient()
			batches := make([][][]any, 0, batchRequests)
			for len(batches) < batchRequests {
				batches = append(batches, seqCommands(batchCommands))
			}
			if _, err := client.Do("PING"); err != nil {
				panic(err)
			}
			<-gate
			for _, batch := range batches {
				if _, err := client.DoBatch(batch); err != nil {
					panic(err)
				}
			}
		}()
	}
	close(gate)
	group.Wait()
	elapsed := time.Since(start).Seconds()
	return batchMetrics{
		SeqOpsPerS:  sequential.SeqOpsPerS,
		SeqMeanMs:   sequential.SeqMeanMs,
		SeqP50Ms:    sequential.SeqP50Ms,
		SeqP99Ms:    sequential.SeqP99Ms,
		ConcOpsPerS: float64(total) / elapsed,
	}
}

func main() {
	client := newClient()
	correctness(client)
	checks = counts{}

	output := result{
		Language: "Go",
		Native:   measureSequential(nativeCall),
	}
	output.Native.ConcOpsPerS = measureConcurrent(func() (*Client, func(...any) (json.RawMessage, error)) {
		return newClient(), nativeCall
	}).ConcOpsPerS

	output.Client = measureSequential(func(args ...any) (json.RawMessage, error) {
		return client.Do(args...)
	})
	output.Client.ConcOpsPerS = measureConcurrent(func() (*Client, func(...any) (json.RawMessage, error)) {
		worker := newClient()
		return worker, worker.Do
	}).ConcOpsPerS

	output.ClientBatch = measureBatch()

	correctness(client)
	output.Checks = checks

	raw, err := json.Marshal(output)
	if err != nil {
		panic(err)
	}
	if err := os.MkdirAll("bench/results", 0o755); err != nil {
		panic(err)
	}
	if err := os.WriteFile("bench/results/go.json", raw, 0o644); err != nil {
		panic(err)
	}
	fmt.Println(string(raw))
}
