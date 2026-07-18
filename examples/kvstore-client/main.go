// Example: KV Store Client

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
)

type Command struct {
	Op        string `json:"op"`
	Key       string `json:"key"`
	Value     string `json:"value,omitempty"`
	Expected  string `json:"expected,omitempty"`
}

type Response struct {
	Success bool   `json:"success"`
	Value   string `json:"value,omitempty"`
	Error   string `json:"error,omitempty"`
}

func main() {
	var addr = flag.String("addr", "localhost:9001", "KV store address (leader)")
	flag.Parse()
	
	baseURL := "http://" + *addr
	client := &http.Client{Timeout: 5 * time.Second}
	
	if flag.NArg() == 0 {
		// Interactive mode
		runInteractive(baseURL, client)
		return
	}
	
	// Command line mode
	cmd := flag.Arg(0)
	switch cmd {
	case "set":
		if flag.NArg() < 3 {
			log.Fatal("Usage: kvstore-client set <key> <value>")
		}
		set(baseURL, client, flag.Arg(1), flag.Arg(2))
	case "get":
		if flag.NArg() < 2 {
			log.Fatal("Usage: kvstore-client get <key>")
		}
		get(baseURL, client, flag.Arg(1))
	case "del":
		if flag.NArg() < 2 {
			log.Fatal("Usage: kvstore-client del <key>")
		}
		del(baseURL, client, flag.Arg(1))
	case "cas":
		if flag.NArg() < 4 {
			log.Fatal("Usage: kvstore-client cas <key> <expected> <value>")
		}
		cas(baseURL, client, flag.Arg(1), flag.Arg(2), flag.Arg(3))
	default:
		log.Fatalf("Unknown command: %s", cmd)
	}
}

func runInteractive(baseURL string, client *http.Client) {
	scanner := bufio.NewScanner(os.Stdin)
	fmt.Println("KV Store Client (interactive mode)")
	fmt.Println("Commands: set <key> <value>, get <key>, del <key>, cas <key> <expected> <value>, quit")
	
	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if line == "quit" || line == "exit" {
			break
		}
		
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}
		
		ctx := context.Background()
		switch parts[0] {
		case "set":
			if len(parts) < 3 {
				fmt.Println("Usage: set <key> <value>")
				continue
			}
			set(baseURL, client, parts[1], strings.Join(parts[2:], " "))
		case "get":
			if len(parts) < 2 {
				fmt.Println("Usage: get <key>")
				continue
			}
			get(baseURL, client, parts[1])
		case "del":
			if len(parts) < 2 {
				fmt.Println("Usage: del <key>")
				continue
			}
			del(baseURL, client, parts[1])
		case "cas":
			if len(parts) < 4 {
				fmt.Println("Usage: cas <key> <expected> <value>")
				continue
			}
			cas(baseURL, client, parts[1], parts[2], strings.Join(parts[3:], " "))
		default:
			fmt.Printf("Unknown command: %s\n", parts[0])
		}
	}
}

func set(baseURL string, client *http.Client, key, value string) {
	cmd := Command{Op: "set", Key: key, Value: value}
	resp := doRequest(baseURL+"/set", client, cmd)
	printResponse(resp)
}

func get(baseURL string, client *http.Client, key string) {
	url := baseURL + "/get?key=" + key
	req, _ := http.NewRequest("GET", url, nil)
	resp, err := client.Do(req)
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}
	defer resp.Body.Close()
	
	var r Response
	json.NewDecoder(resp.Body).Decode(&r)
	printResponse(&r)
}

func del(baseURL string, client *http.Client, key string) {
	cmd := Command{Op: "del", Key: key}
	resp := doRequest(baseURL+"/del", client, cmd)
	printResponse(resp)
}

func cas(baseURL string, client *http.Client, key, expected, value string) {
	cmd := Command{Op: "cas", Key: key, Expected: expected, Value: value}
	resp := doRequest(baseURL+"/cas", client, cmd)
	printResponse(resp)
}

func doRequest(url string, client *http.Client, cmd Command) *Response {
	data, _ := json.Marshal(cmd)
	req, _ := http.NewRequest("POST", url, strings.NewReader(string(data)))
	req.Header.Set("Content-Type", "application/json")
	
	resp, err := client.Do(req)
	if err != nil {
		log.Printf("Error: %v", err)
		return &Response{Success: false, Error: err.Error()}
	}
	defer resp.Body.Close()
	
	var r Response
	json.NewDecoder(resp.Body).Decode(&r)
	return &r
}

func printResponse(r *Response) {
	if r.Success {
		if r.Value != "" {
			fmt.Println(r.Value)
		} else {
			fmt.Println("OK")
		}
	} else {
		fmt.Printf("ERROR: %s\n", r.Error)
	}
}