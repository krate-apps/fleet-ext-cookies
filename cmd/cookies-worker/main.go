// Command cookies-worker manages host-shared Cookie headers (ruTorrent cookies parity).
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	ID      any             `json:"id"`
}

type hostEntry struct {
	Host    string `json:"host"`
	Cookies string `json:"cookies"`
}

var (
	mu       sync.Mutex
	nextHost = int64(1)
	pending  = map[int64]chan hostReply{}
	outMu    sync.Mutex
)

type hostReply struct {
	result json.RawMessage
	err    string
}

func main() {
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 64*1024), 8<<20)
	for in.Scan() {
		line := in.Bytes()
		if len(line) == 0 {
			continue
		}
		var probe map[string]json.RawMessage
		if err := json.Unmarshal(line, &probe); err != nil {
			continue
		}
		if _, hasMethod := probe["method"]; !hasMethod {
			var resp struct {
				ID     any             `json:"id"`
				Result json.RawMessage `json:"result"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(line, &resp); err != nil {
				continue
			}
			idNum, ok := asInt64(resp.ID)
			if !ok {
				continue
			}
			mu.Lock()
			ch := pending[idNum]
			delete(pending, idNum)
			mu.Unlock()
			if ch == nil {
				continue
			}
			msg := ""
			if resp.Error != nil {
				msg = resp.Error.Message
			}
			ch <- hostReply{result: resp.Result, err: msg}
			continue
		}

		var req request
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}
		switch req.Method {
		case "fleet.handshake", "fleet.ping", "ext.activate", "ext.deactivate", "ext.health", "ext.upgrade":
			reply(req.ID, map[string]any{"ok": true})
		case "fleet.shutdown":
			reply(req.ID, map[string]any{"ok": true})
			return
		case "ext.cookies.getHosts":
			hosts, err := listHosts()
			if err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			reply(req.ID, map[string]any{
				"hosts":     hosts,
				"hostsText": hostsText(hosts),
			})
		case "ext.cookies.saveHosts":
			var p struct {
				HostsText string      `json:"hostsText"`
				Hosts     []hostEntry `json:"hosts"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				replyErr(req.ID, "invalid hosts")
				continue
			}
			var hosts []hostEntry
			if strings.TrimSpace(p.HostsText) != "" {
				parsed, err := parseHostsText(p.HostsText)
				if err != nil {
					replyErr(req.ID, err.Error())
					continue
				}
				hosts = parsed
			} else {
				hosts = p.Hosts
			}
			if err := saveHosts(hosts); err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			saved, err := listHosts()
			if err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			reply(req.ID, map[string]any{"ok": true, "hosts": saved, "hostsText": hostsText(saved)})
		case "ext.cookies.clearHosts":
			if err := saveHosts(nil); err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			reply(req.ID, map[string]any{"ok": true, "hosts": []hostEntry{}, "hostsText": ""})
		default:
			replyErr(req.ID, fmt.Sprintf("method not found: %s", req.Method))
		}
	}
}

func listHosts() ([]hostEntry, error) {
	raw, err := hostCall("fleet.cookies.list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var res struct {
		Hosts []hostEntry `json:"hosts"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, err
	}
	if res.Hosts == nil {
		res.Hosts = []hostEntry{}
	}
	return res.Hosts, nil
}

func saveHosts(hosts []hostEntry) error {
	if hosts == nil {
		hosts = []hostEntry{}
	}
	_, err := hostCall("fleet.cookies.set", map[string]any{"hosts": hosts})
	return err
}

func hostsText(hosts []hostEntry) string {
	lines := make([]string, 0, len(hosts))
	for _, h := range hosts {
		lines = append(lines, h.Host+"|"+h.Cookies)
	}
	return strings.Join(lines, "\n")
}

func parseHostsText(text string) ([]hostEntry, error) {
	out := make([]hostEntry, 0)
	seen := map[string]struct{}{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		host, cookies, ok := strings.Cut(line, "|")
		if !ok {
			return nil, fmt.Errorf("expected host|cookies on line %q", line)
		}
		host = strings.TrimSpace(host)
		cookies = strings.TrimSpace(cookies)
		if host == "" || cookies == "" {
			return nil, fmt.Errorf("empty host or cookies on line %q", line)
		}
		key := strings.ToLower(host)
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("duplicate host %q", host)
		}
		seen[key] = struct{}{}
		out = append(out, hostEntry{Host: host, Cookies: cookies})
	}
	return out, nil
}

func hostCall(method string, params any) (json.RawMessage, error) {
	ch := make(chan hostReply, 1)
	mu.Lock()
	id := nextHost
	nextHost++
	pending[id] = ch
	mu.Unlock()

	b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
		"id":      id,
	})
	if err != nil {
		mu.Lock()
		delete(pending, id)
		mu.Unlock()
		return nil, err
	}
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()

	select {
	case reply := <-ch:
		if reply.err != "" {
			return nil, fmt.Errorf("%s", reply.err)
		}
		if len(reply.result) == 0 {
			return json.RawMessage("null"), nil
		}
		return reply.result, nil
	case <-time.After(30 * time.Second):
		mu.Lock()
		delete(pending, id)
		mu.Unlock()
		return nil, fmt.Errorf("host call timeout")
	}
}

func reply(id any, result any) {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "result": result, "id": id})
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
}

func replyErr(id any, msg string) {
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"error":   map[string]any{"code": -32000, "message": msg},
		"id":      id,
	})
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}
