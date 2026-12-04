package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
)

func main() {
	addr := os.Getenv("WALSY_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8123"
	}
	url := "http://" + addr + "/k/lang-go"

	putReq, _ := http.NewRequest("PUT", url, bytes.NewBufferString(`{"value":"go"}`))
	putReq.Header.Set("Content-Type", "application/json")
	putRes, err := http.DefaultClient.Do(putReq)
	if err != nil {
		panic(err)
	}
	putRes.Body.Close()
	if putRes.StatusCode/100 != 2 {
		panic(fmt.Sprintf("put failed: %d", putRes.StatusCode))
	}

	getRes, err := http.Get(url)
	if err != nil {
		panic(err)
	}
	_, _ = io.ReadAll(getRes.Body)
	getRes.Body.Close()
	if getRes.StatusCode != 200 {
		panic(fmt.Sprintf("get failed: %d", getRes.StatusCode))
	}
	etag := getRes.Header.Get("ETag")
	if etag == "" {
		panic("missing etag")
	}

	condReq, _ := http.NewRequest("GET", url, nil)
	condReq.Header.Set("If-None-Match", etag)
	condRes, err := http.DefaultClient.Do(condReq)
	if err != nil {
		panic(err)
	}
	condRes.Body.Close()
	if condRes.StatusCode != 304 {
		panic(fmt.Sprintf("conditional get failed: %d", condRes.StatusCode))
	}

	fmt.Println("go ok")
}
