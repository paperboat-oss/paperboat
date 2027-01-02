//go:build linux

// Command appcore-phone is the phone of the server's end-to-end test (server/ee/e2e TestE2EAppCore): the app's own
// core with what Android gives it. A program, so the server module does not import cli. Requests are JSON lines on
// stdin; answers, events and terminal output are JSON lines on stdout.
package main

import (
	"encoding/json"
	"errors"
	"log"
	"net"
	"os"
	"sync"
	"syscall"

	"github.com/paperboat-oss/paperboat/cli/appcore"
)

type request struct {
	Op        string `json:"op"`
	Method    string `json:"method"`
	Args      string `json:"args"`
	Handle    string `json:"handle"`
	Data      []byte `json:"data"`
	Cols      int    `json:"cols"`
	Rows      int    `json:"rows"`
	Visible   bool   `json:"visible"`
	MachineID string `json:"machineId"`
	Path      string `json:"path"`
	Name      string `json:"name"`
	Size      int    `json:"size"`
}

type answer struct {
	Reply  bool   `json:"reply,omitempty"`
	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
	Event  string `json:"event,omitempty"`
	Output []byte `json:"output,omitempty"`
}

func main() {
	if len(os.Args) != 3 {
		log.Fatal("usage: appcore-phone <data-dir> <server-url>")
	}
	p := &phone{out: json.NewEncoder(os.Stdout), secrets: map[string]string{}}
	os.Stdout = os.Stderr // nothing else may write between the answers
	core, err := appcore.New(os.Args[1], os.Args[2], "E2E Phone", p)
	if err != nil {
		log.Fatal(err)
	}
	defer core.Close()
	core.SetDevice("Pixel 9", "16", "dev-e2e")
	for in := json.NewDecoder(os.Stdin); ; {
		var r request
		if in.Decode(&r) != nil {
			return // the test closed stdin
		}
		result, err := serve(core, r)
		reply := answer{Reply: true, Result: result}
		if err != nil {
			reply.Error = err.Error()
		}
		p.write(reply)
	}
}

func serve(core *appcore.Core, r request) (string, error) {
	switch r.Op {
	case "call":
		return core.Call(r.Method, r.Args)
	case "write":
		return "", core.TerminalWrite(r.Handle, r.Data)
	case "resize":
		return "", core.TerminalResize(r.Handle, r.Cols, r.Rows)
	case "visible":
		return "", core.TerminalVisible(r.Handle, r.Visible)
	case "send":
		// The app hands the core an open descriptor, which the core owns from here.
		fd, err := syscall.Open(r.Path, syscall.O_RDONLY, 0)
		if err != nil {
			return "", err
		}
		files, err := json.Marshal([]map[string]any{{"fd": fd, "name": r.Name, "size": r.Size}})
		if err != nil {
			return "", err
		}
		return core.SendFiles(r.MachineID, string(files))
	}
	return "", errors.New("unknown request " + r.Op)
}

// phone is what Android gives the core: a secret store, the events and the terminals' screen.
type phone struct {
	mu  sync.Mutex
	out *json.Encoder
	// secrets is the Android keystore.
	secrets map[string]string
}

func (p *phone) write(a answer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.out.Encode(a); err != nil {
		log.Print(err)
	}
}

func (p *phone) SecretGet(ref string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.secrets[ref], nil
}

func (p *phone) SecretSet(ref, value string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.secrets[ref] = value
	return nil
}

func (p *phone) SecretDelete(ref string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.secrets, ref)
	return nil
}

func (p *phone) Event(line string)                    { p.write(answer{Event: line}) }
func (p *phone) TerminalOutput(_ string, data []byte) { p.write(answer{Output: data}) }
func (p *phone) TerminalReset(string)                 {}
func (p *phone) TerminalHistory(string, []byte)       {}
func (p *phone) OpenFile(path string) (int, error) {
	return syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
}

func (p *phone) Interfaces() (string, error) {
	type address struct {
		IP        string `json:"ip"`
		PrefixLen int    `json:"prefixLen"`
	}
	list, err := net.Interfaces()
	var out []map[string]any
	for _, i := range list {
		addresses := []address{}
		found, _ := i.Addrs()
		for _, a := range found {
			if n, ok := a.(*net.IPNet); ok {
				ones, _ := n.Mask.Size()
				addresses = append(addresses, address{n.IP.String(), ones})
			}
		}
		out = append(out, map[string]any{"name": i.Name, "index": i.Index, "mtu": i.MTU, "up": i.Flags&net.FlagUp != 0, "loopback": i.Flags&net.FlagLoopback != 0, "addrs": addresses})
	}
	raw, _ := json.Marshal(out)
	return string(raw), err
}
