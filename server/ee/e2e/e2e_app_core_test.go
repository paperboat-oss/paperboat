//go:build linux

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/paperboat-oss/paperboat/server/internal/devstack"
)

// TestE2EAppCore drives the phone app's own core against the real server and a real paired computer, as the app does:
// sign in, every list with each filter, a terminal, files both ways and a problem report.
func TestE2EAppCore(t *testing.T) {
	const machine = "e2e-a"
	e := startE2E(t, []string{machine})
	owner := &mxAuth{session: e2eSession, csrf: e2eCSRF}

	// The phone trusts the test CA as it would a CA the person installed in Android.
	var roots []byte
	for _, name := range []string{"ca.pem", "server-roots.pem"} {
		raw, err := os.ReadFile(filepath.Join(e.work, name))
		if err != nil {
			t.Fatal(err)
		}
		roots = append(append(roots, raw...), '\n')
	}
	if err := os.WriteFile(filepath.Join(e.work, "phone-roots.pem"), roots, 0o600); err != nil {
		t.Fatal(err)
	}
	phone := startPhone(e, filepath.Join(e.work, "phone-roots.pem"))

	e.step("sign in as the app does", func() error {
		started, err := phone.call("signIn.start", map[string]any{"deviceName": "E2E Phone"})
		if err != nil {
			return err
		}
		status, _, code, message, err := e.consoleJSON(owner, http.MethodPost, fmt.Sprintf("/v1/auth/device/requests/%s/approve", started["userCode"]), nil)
		if err != nil || status != http.StatusOK {
			return fmt.Errorf("approve: status %d %s %s %v", status, code, message, err)
		}
		_, err = phone.call("signIn.wait", nil)
		return err
	})

	var machineID string
	e.step("the computer is listed", func() error {
		var listed struct {
			Machines []struct{ ID, Alias string }
		}
		if err := e.pbJSON(&listed, machine, "machine", "list"); err != nil {
			return err
		}
		for _, m := range listed.Machines {
			if m.Alias == machine {
				machineID = m.ID
			}
		}
		return waitFor(time.Minute, func() error {
			rows, err := phone.rows("machines.list", "machines", nil)
			if err != nil {
				return err
			}
			for _, row := range rows {
				if row["id"] == machineID {
					return nil
				}
			}
			return fmt.Errorf("%s is not among %v", machineID, rows)
		})
	})

	e.step("a terminal opens, takes keys and its size, and stays through background and a quiet minute", func() error {
		opened, err := phone.call("terminal.open", map[string]any{"machineId": machineID, "name": "phone"})
		if err != nil {
			return err
		}
		handle, _ := opened["handle"].(string)
		if err := phone.do(phoneRequest{Op: "visible", Handle: handle, Visible: true}); err != nil {
			return err
		}
		if err := phone.await("terminal", "attached"); err != nil {
			return err
		}
		typed := func(line, want string) error {
			if err := phone.do(phoneRequest{Op: "write", Handle: handle, Data: []byte(line + "\n")}); err != nil {
				return err
			}
			return waitFor(30*time.Second, func() error { return phone.shows(want) })
		}
		if err := typed("printf 'typed-%s\\n' $((40+2))", "typed-42"); err != nil {
			return err
		}
		if err := phone.do(phoneRequest{Op: "resize", Handle: handle, Cols: 91, Rows: 33}); err != nil {
			return err
		}
		if err := typed("sleep 1; stty size", "33 91"); err != nil {
			return err
		}
		for _, on := range []bool{false, true} {
			if err := phone.do(phoneRequest{Op: "visible", Handle: handle, Visible: on}); err != nil {
				return err
			}
			if _, err := phone.call("app.foreground", map[string]any{"foreground": on}); err != nil {
				return err
			}
			time.Sleep(2 * time.Second) // the host must answer a hidden and a shown frame by keeping the link
		}
		if err := phone.quiet(time.Minute); err != nil {
			return err
		}
		if err := typed("printf 'still-%s\\n' $((40+3))", "still-43"); err != nil {
			return err
		}
		_, err = phone.call("terminal.close", map[string]any{"handle": handle})
		return err
	})

	e.step("every list takes each filter", func() error {
		if err := e.serveMarker(machine, "8081", "phone-tunnel"); err != nil {
			return err
		}
		body, _ := json.Marshal(map[string]any{"workspace": "personal", "name": "phone-tunnel", "access_mode": "private",
			"origin": map[string]any{"scheme": "http", "address": "127.0.0.1:8081"}})
		if err := waitFor(routeReturnsWithin, func() error {
			status, _, code, message, err := e.consoleJSON(owner, http.MethodPost, "/v1/machines/"+machineID+"/tunnels", body)
			if err != nil || status != http.StatusCreated {
				return fmt.Errorf("create tunnel: status %d %s %s %v", status, code, message, err)
			}
			return nil
		}); err != nil {
			return err
		}
		if _, err := phone.call("services.list", map[string]any{"machineId": machineID}); err != nil {
			return err
		}
		// Each filter with the number of rows it must leave; a filter the app or server drops leaves them all.
		for _, list := range []struct {
			method, field string
			args          map[string]any
			want          int
		}{
			{"terminals.list", "sessions", map[string]any{}, 1},
			{"terminals.list", "sessions", map[string]any{"machineId": machineID, "q": "phone", "limit": 5}, 1},
			{"terminals.list", "sessions", map[string]any{"q": "no-such-terminal"}, 0},
			{"terminals.list", "sessions", map[string]any{"offset": 1}, 0},
			{"terminals.list", "sessions", map[string]any{"closed": true}, 0},
			{"tunnels.list", "items", map[string]any{}, 1},
			{"tunnels.list", "items", map[string]any{"machineId": machineID, "q": "phone-tunnel", "limit": 5}, 1},
			{"tunnels.list", "items", map[string]any{"q": "no-such-tunnel"}, 0},
			{"tunnels.list", "items", map[string]any{"ended": true}, 0},
			{"tunnels.list", "items", map[string]any{"serviceId": "no-such-service"}, 0},
		} {
			rows, err := phone.rows(list.method, list.field, list.args)
			if err != nil || len(rows) != list.want {
				return fmt.Errorf("%s %v: %d rows, want %d (%v)", list.method, list.args, len(rows), list.want, err)
			}
		}
		sessions, err := phone.rows("terminal.sessions", "sessions", map[string]any{"machineId": machineID})
		if err != nil || len(sessions) != 1 {
			return fmt.Errorf("terminal.sessions: %v %v", sessions, err)
		}
		_, err = phone.call("terminals.details", map[string]any{"ids": []any{sessions[0]["id"]}})
		return err
	})

	e.step("a file goes to the computer and comes back", func() error {
		const name, content = "from-phone.txt", "sent-by-the-phone"
		source := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(source, []byte(content), 0o600); err != nil {
			return err
		}
		if err := phone.do(phoneRequest{Op: "send", MachineID: machineID, Path: source, Name: name, Size: len(content)}); err != nil {
			return err
		}
		if err := phone.await("transfer", "done"); err != nil {
			return err
		}
		root, err := e.pb(machine, "inbox", "path")
		if err != nil {
			return err
		}
		if got, err := e.docker(machine, "cat", strings.TrimSpace(root)+"/"+name); err != nil || got != content {
			return fmt.Errorf("the computer's Inbox holds %q, %v", got, err)
		}
		listed, err := phone.rows("machines.inbox", "items", map[string]any{"machineId": machineID, "q": name})
		if err != nil || len(listed) != 1 {
			return fmt.Errorf("machines.inbox: %v %v", listed, err)
		}
		if _, err := phone.call("machines.inboxDownload", map[string]any{"machineId": machineID, "fileId": listed[0]["id"], "name": name}); err != nil {
			return err
		}
		if err := phone.await("transfer", "done"); err != nil {
			return err
		}
		received, err := phone.rows("inbox.list", "files", nil)
		if err != nil || len(received) != 1 {
			return fmt.Errorf("inbox.list: %v %v", received, err)
		}
		return nil
	})

	e.step("a problem report is taken", func() error {
		sent, err := phone.call("report.send", nil)
		if err == nil && sent["reference"] == "" {
			err = fmt.Errorf("no reference: %v", sent)
		}
		return err
	})
}

// e2ePhone drives cli/tools/appcore-phone, the app's core as a program of its own (that file says what the lines are).
type e2ePhone struct {
	in      *json.Encoder
	replies chan phoneAnswer // closed when the program's output ends
	mu      sync.Mutex
	screen  bytes.Buffer
	events  chan map[string]any
}

type phoneRequest struct {
	Op        string `json:"op"`
	Method    string `json:"method,omitempty"`
	Args      string `json:"args,omitempty"`
	Handle    string `json:"handle,omitempty"`
	Data      []byte `json:"data,omitempty"`
	Cols      int    `json:"cols,omitempty"`
	Rows      int    `json:"rows,omitempty"`
	Visible   bool   `json:"visible,omitempty"`
	MachineID string `json:"machineId,omitempty"`
	Path      string `json:"path,omitempty"`
	Name      string `json:"name,omitempty"`
	Size      int    `json:"size,omitempty"`
}

type phoneAnswer struct {
	Reply  bool   `json:"reply"`
	Result string `json:"result"`
	Error  string `json:"error"`
	Event  string `json:"event"`
	Output []byte `json:"output"`
}

// startPhone builds and starts the phone, trusting the CAs in roots.
func startPhone(e *e2eCore, roots string) *e2ePhone {
	t := e.t
	t.Helper()
	program := filepath.Join(e.work, "appcore-phone")
	if err := devstack.Build(context.Background(), e.root, "cli", "./tools/appcore-phone", program, "", "GOOS=linux"); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(program, t.TempDir(), e.serverURL())
	cmd.Env, cmd.Stderr = append(os.Environ(), "SSL_CERT_FILE="+roots), os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &e2ePhone{in: json.NewEncoder(in), replies: make(chan phoneAnswer, 1), events: make(chan map[string]any, 4096)}
	read := make(chan struct{})
	go func() {
		defer close(read)
		defer close(p.replies)
		p.read(out)
	}()
	t.Cleanup(func() {
		kill := time.AfterFunc(time.Minute, func() { _ = cmd.Process.Kill() })
		defer kill.Stop()
		_ = in.Close()
		<-read
		if err := cmd.Wait(); err != nil {
			t.Errorf("the phone ended: %v", err)
		}
	})
	return p
}

func (p *e2ePhone) read(out io.Reader) {
	for lines := json.NewDecoder(out); ; {
		var a phoneAnswer
		if err := lines.Decode(&a); err != nil {
			if !errors.Is(err, io.EOF) {
				fmt.Fprintf(os.Stderr, "the phone's output: %v\n", err)
				_, _ = io.Copy(io.Discard, out) // the phone must never block on a full pipe
			}
			return
		}
		switch {
		case a.Reply:
			p.replies <- a
		case a.Event != "":
			var event map[string]any
			if json.Unmarshal([]byte(a.Event), &event) == nil {
				select {
				case p.events <- event:
				default:
				}
			}
		default:
			p.mu.Lock()
			p.screen.Write(a.Output)
			p.mu.Unlock()
		}
	}
}

// ask sends one request and waits for its answer; the test sends one at a time.
func (p *e2ePhone) ask(request phoneRequest) (string, error) {
	if err := p.in.Encode(request); err != nil {
		return "", fmt.Errorf("the phone is gone: %w", err)
	}
	a, ok := <-p.replies
	if !ok {
		return "", errors.New("the phone ended before it answered")
	}
	if a.Error != "" {
		return "", errors.New(a.Error)
	}
	return a.Result, nil
}

func (p *e2ePhone) do(request phoneRequest) error {
	_, err := p.ask(request)
	return err
}

func (p *e2ePhone) call(method string, args map[string]any) (map[string]any, error) {
	raw, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	answer, err := p.ask(phoneRequest{Op: "call", Method: method, Args: string(raw)})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", method, err)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(answer), &out); err != nil {
		return nil, fmt.Errorf("%s answered %s: %w", method, answer, err)
	}
	return out, nil
}

// rows is the list a method answers under field.
func (p *e2ePhone) rows(method, field string, args map[string]any) ([]map[string]any, error) {
	out, err := p.call(method, args)
	if err != nil {
		return nil, err
	}
	list, ok := out[field].([]any)
	if _, present := out[field]; !present || !ok && out[field] != nil {
		return nil, fmt.Errorf("%s: %q is not a list: %v", method, field, out)
	}
	rows := make([]map[string]any, 0, len(list))
	for _, item := range list {
		row, _ := item.(map[string]any)
		rows = append(rows, row)
	}
	return rows, nil
}

// await waits for the next event of this type in this state; a failed one ends the wait.
func (p *e2ePhone) await(kind, state string) error {
	deadline := time.After(time.Minute)
	for {
		select {
		case event := <-p.events:
			if event["type"] != kind {
				continue
			}
			if event["state"] == state {
				return nil
			}
			if event["state"] == "failed" {
				return fmt.Errorf("%s failed: %v", kind, event)
			}
		case <-deadline:
			return fmt.Errorf("no %s %s in a minute", kind, state)
		}
	}
}

// quiet fails when a terminal leaves "attached" during d.
func (p *e2ePhone) quiet(d time.Duration) error {
	deadline := time.After(d)
	for {
		select {
		case event := <-p.events:
			if event["type"] == "terminal" && event["state"] != "attached" {
				return fmt.Errorf("the terminal left attached: %v", event)
			}
		case <-deadline:
			return nil
		}
	}
}

func (p *e2ePhone) shows(text string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if bytes.Contains(p.screen.Bytes(), []byte(text)) {
		return nil
	}
	return fmt.Errorf("the phone never showed %q; it shows %q", text, lastBytes(p.screen.String(), 400))
}
