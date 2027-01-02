//go:build js && wasm

package browserterminal

import (
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"syscall/js"

	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/protocol"
)

var browserRuntime = struct {
	sync.Mutex
	identities  map[string]*browserIdentity
	connections map[string]*browserTerminal
	typings     map[string]*typing // by the page's key for it and the terminal
}{identities: make(map[string]*browserIdentity), connections: make(map[string]*browserTerminal), typings: make(map[string]*typing)}

// Serve gives the page its terminal API and never returns.
func Serve() {
	api := js.Global().Get("Object").New()
	api.Set("createIdentity", js.FuncOf(apiCreateIdentity))
	api.Set("inspectRoot", js.FuncOf(apiInspectRoot))
	api.Set("discardIdentity", js.FuncOf(apiDiscardIdentity))
	api.Set("connect", js.FuncOf(apiConnect))
	api.Set("sendInput", js.FuncOf(apiSendInput))
	api.Set("resize", js.FuncOf(apiResize))
	api.Set("activity", js.FuncOf(apiActivity))
	api.Set("visible", js.FuncOf(apiVisible))
	api.Set("resync", js.FuncOf(apiResync))
	api.Set("ack", js.FuncOf(apiAck))
	api.Set("cursor", js.FuncOf(apiCursor))
	api.Set("probe", js.FuncOf(apiProbe))
	api.Set("hashFile", js.FuncOf(apiHashFile))
	api.Set("packFolder", js.FuncOf(apiPackFolder))
	api.Set("fileRequest", js.FuncOf(apiFileRequest))
	api.Set("uploadFile", js.FuncOf(apiUploadFile))
	api.Set("inspectorRequest", js.FuncOf(apiInspectorRequest))
	api.Set("recordingControl", js.FuncOf(apiRecordingControl))
	api.Set("recordingRead", js.FuncOf(apiRecordingRead))
	api.Set("history", js.FuncOf(apiHistory))
	api.Set("machineRequest", js.FuncOf(apiMachineRequest))
	api.Set("machineRead", js.FuncOf(apiMachineRead))
	api.Set("leave", js.FuncOf(apiLeave))
	js.Global().Set("paperboatBrowserTerminal", api)
	select {}
}

// browserTerminal is a page's connection.
type browserTerminal struct {
	*client
	callback      js.Value
	fileRequests  map[string]chan protocol.Frame
	calls         map[string]pendingCall
	machineRanges map[uint32]*machineRange // machine mode: the Inbox ranges in flight, by stream
	replay        *replayRange             // recording mode: the paced replay in progress
	upload        *fileUpload              // the file streaming to the machine
	uploadPace    uploadPace
	fileDone      chan struct{}
	fileCloseOnce sync.Once
	emitFailed    atomic.Bool // an event callback threw; reported once per connection (emit)
}

func getConnection(id string) *browserTerminal {
	browserRuntime.Lock()
	defer browserRuntime.Unlock()
	return browserRuntime.connections[id]
}

// typingLimit is how many terminals' typing is kept; past it, those without a connection and with nothing waiting go.
const typingLimit = 64

// pageTyping is the typing that goes on over each connection with this key; connectionID is the newest.
func pageTyping(key, connectionID string) *typing {
	browserRuntime.Lock()
	defer browserRuntime.Unlock()
	kept := browserRuntime.typings[key]
	if kept == nil {
		if len(browserRuntime.typings) >= typingLimit {
			for other, t := range browserRuntime.typings {
				t.mu.Lock()
				waiting := t.waitingLocked()
				t.mu.Unlock()
				if browserRuntime.connections[t.connection] == nil && !waiting {
					delete(browserRuntime.typings, other)
				}
			}
		}
		kept = &typing{}
		browserRuntime.typings[key] = kept
	}
	kept.connection = connectionID
	return kept
}

// endedTyping is the typing of a connection that is over and was the newest of its terminal: a key the page sent before
// it heard of the end waits for the next one.
func endedTyping(connectionID string) *typing {
	browserRuntime.Lock()
	defer browserRuntime.Unlock()
	for _, t := range browserRuntime.typings {
		if t.connection == connectionID {
			return t
		}
	}
	return nil
}

func stringProperty(value js.Value, name string) string {
	property := value.Get(name)
	if property.Type() != js.TypeString {
		return ""
	}
	return property.String()
}

func bytesFromJS(value js.Value) ([]byte, error) {
	if value.Type() == js.TypeString {
		return []byte(value.String()), nil
	}
	if value.Type() != js.TypeObject || value.IsNull() {
		return nil, errors.New("expected byte array or string")
	}
	array := js.Global().Get("Uint8Array").New(value)
	length := array.Get("byteLength").Int()
	if length < 0 || length > 1<<20 {
		return nil, errors.New("byte array is too large")
	}
	data := make([]byte, length)
	if js.CopyBytesToGo(data, array) != length {
		return nil, errors.New("byte array could not be copied")
	}
	return data, nil
}

func jsByteArray(data []byte) js.Value {
	array := js.Global().Get("Uint8Array").New(len(data))
	js.CopyBytesToJS(array, data)
	return array
}

func jsObject(values map[string]any) js.Value {
	result := js.Global().Get("Object").New()
	for name, value := range values {
		switch typed := value.(type) {
		case []byte:
			result.Set(name, jsByteArray(typed))
		case js.Value:
			result.Set(name, typed)
		case json.RawMessage:
			parsed := js.Global().Get("JSON").Call("parse", string(typed))
			result.Set(name, parsed)
		default:
			result.Set(name, js.ValueOf(typed))
		}
	}
	return result
}

func errorObject(code, message string) js.Value {
	return js.ValueOf(map[string]any{"error": code, "message": message})
}
