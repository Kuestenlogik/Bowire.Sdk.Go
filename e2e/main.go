// Command e2e checks the echo example against the real Bowire workbench.
//
//	go run ./e2e --bowire bowire --plugin-dir <dir> --work-dir <dir>
//	go run ./e2e --transport http --sidecar <built example> --bowire bowire --plugin-dir <dir> --work-dir <dir>
//
// `bowire discover` proves a plugin installs and answers, but the CLI has no
// workspace, so it never sends plugin settings, and no command of it drives
// a duplex channel. The workbench does both, behind the endpoints its UI
// calls — bowire.invoke.v1 (Bowire 2.14 and later) for the calls, REST for
// the settings — so this goes through those: a setting declared and read
// back per call (Kuestenlogik/Bowire#693, this repo's #4), and the example's
// Chat method opened over the channel WebSocket, sent over both ways and
// closed from each side (#3).
//
// stdio (the default): the plugin must already be installed into
// --plugin-dir; the CI job does that with `bowire plugin install`, and the
// host spawns it.
//
// http (#8): the sidecar runs on its own. This starts the built example in
// HTTP mode on a port the OS picks, installs a sidecar zip whose manifest
// says "transport": "http" and that "url", asks the CLI to discover, runs
// the same checks as over stdio, and at the end stops the sidecar while the
// host is still connected.
//
// --work-dir is a scratch directory: the logs land there, and it holds the
// workspace's storage root, so the settings this writes stay out of the
// operator's ~/.bowire.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"

	"github.com/coder/websocket"
)

const (
	protocol  = "echo"
	service   = "EchoService"
	serverURL = "echo@http://localhost:1"
)

// Loopback only; a proxy from the runner's environment has no business here.
var client = &http.Client{Transport: &http.Transport{Proxy: nil}}

func main() {
	bowire := flag.String("bowire", "bowire", "the Bowire executable")
	pluginDir := flag.String("plugin-dir", "", "the plugin directory the example is installed in")
	workDir := flag.String("work-dir", "", "a scratch directory")
	transport := flag.String("transport", "stdio", "stdio (the host spawns the sidecar) or http (it runs on its own)")
	sidecar := flag.String("sidecar", "", "the built example, for --transport http")
	flag.Parse()
	if *pluginDir == "" || *workDir == "" {
		fail(errors.New("--plugin-dir and --work-dir are required"))
	}
	switch {
	case *transport == "http" && *sidecar == "":
		fail(errors.New("--transport http needs --sidecar <built example>"))
	case *transport != "stdio" && *transport != "http":
		fail(fmt.Errorf("--transport is stdio or http, not %q", *transport))
	}
	if err := run(*bowire, *pluginDir, *workDir, *transport, *sidecar); err != nil {
		fail(err)
	}
	fmt.Printf("e2e: all %s checks passed\n", *transport)
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "e2e:", err)
	os.Exit(1)
}

func run(bowire, pluginDir, workDir, transport, sidecarBinary string) error {
	storage := filepath.Join(workDir, "workspace")
	if err := os.MkdirAll(storage, 0o755); err != nil {
		return err
	}

	var sidecar *httpSidecar
	if transport == "http" {
		sc, err := installHTTPSidecar(bowire, sidecarBinary, pluginDir, workDir)
		if err != nil {
			return err
		}
		sidecar = sc
		defer func() { _, _ = sidecar.stop() }()
	}

	wb, err := startWorkbench(bowire, pluginDir, workDir)
	if err != nil {
		return err
	}
	defer wb.stop()

	s := &session{base: wb.url, query: url.Values{
		"workspaceId": {"e2e"},
		"storageRoot": {storage},
	}.Encode()}
	if err := checkSettings(s); err != nil {
		return fmt.Errorf("%w (host log: %s)", err, wb.logFile)
	}
	if err := checkChannels(s); err != nil {
		return fmt.Errorf("%w (host log: %s)", err, wb.logFile)
	}
	if err := checkManualEntry(wb.url); err != nil {
		return fmt.Errorf("%w (host log: %s)", err, wb.logFile)
	}
	if sidecar != nil {
		if err := stopHTTPSidecar(sidecar); err != nil {
			return fmt.Errorf("%w (sidecar log: %s)", err, sidecar.logFile)
		}
	}
	return nil
}

// installHTTPSidecar starts the example as an http sidecar and installs it
// the way an operator does: a zip with nothing but the manifest, which
// points at the sidecar.
func installHTTPSidecar(bowire, binary, pluginDir, workDir string) (*httpSidecar, error) {
	sc, err := startHTTPSidecar(binary, workDir)
	if err != nil {
		return nil, err
	}
	fmt.Println("http sidecar at", sc.url)
	zipPath := filepath.Join(workDir, "echo-go-http.zip")
	if err := writeHTTPZip(zipPath, filepath.Join("examples", "echo", "sidecar.json"), sc.url); err != nil {
		_, _ = sc.stop()
		return nil, err
	}
	steps := [][]string{
		{"--plugin-dir", pluginDir, "plugin", "install", "--file", zipPath},
		{"--plugin-dir", pluginDir, "plugin", "list", "--verbose"},
	}
	for _, args := range steps {
		if _, err := bowireCLI(bowire, args...); err != nil {
			_, _ = sc.stop()
			return nil, err
		}
	}
	out, err := bowireCLI(bowire, "--plugin-dir", pluginDir, "discover", "--url", serverURL)
	if err == nil {
		err = expect(strings.Contains(out, service), "the CLI discovers %s over http", service)
	}
	if err != nil {
		_, _ = sc.stop()
		return nil, err
	}
	return sc, nil
}

// stopHTTPSidecar: the host does not own an http sidecar, so it has to stop
// when told to, while the host still holds its SSE stream open. A clean
// exit is required where the platform has a signal for it.
func stopHTTPSidecar(sc *httpSidecar) error {
	code, err := sc.stop()
	if err != nil {
		return err
	}
	if runtime.GOOS != "windows" {
		if err := expect(code == 0, "the http sidecar stopped cleanly, exit %d", code); err != nil {
			return err
		}
	}
	fmt.Printf("http sidecar: stopped with the host still connected (exit %d)\n", code)
	return nil
}

// checkManualEntry: the host serves the form the example declares
// (Kuestenlogik/Bowire#1003). Not workspace-scoped, so no session query.
// Bowire 2.11 is the first release that serves it; a host without the
// ManualEntry service fails here like any other missing contract (#7).
func checkManualEntry(base string) error {
	resp, err := http.Get(base + "/api/v1/manual-entry-forms?pageSize=200")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("manual-entry forms answered %d", resp.StatusCode)
	}
	var body struct {
		Forms []struct {
			Protocol  string `json:"protocol"`
			CallKinds []struct {
				ID         string `json:"id"`
				MethodType string `json:"methodType"`
			} `json:"callKinds"`
		} `json:"forms"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return err
	}
	for _, f := range body.Forms {
		if f.Protocol != protocol {
			continue
		}
		var kinds []string
		for _, k := range f.CallKinds {
			kinds = append(kinds, k.ID+":"+k.MethodType)
		}
		if got := strings.Join(kinds, ","); got != "echo:Unary,watch:ServerStreaming,chat:Duplex" {
			return fmt.Errorf("the echo form carries the wrong call kinds: %s", got)
		}
		fmt.Println("manual entry: the declared form is served")
		return nil
	}
	return errors.New("the host serves no form for echo")
}

// --- the workbench ---------------------------------------------------------

type workbench struct {
	url     string
	logFile string
	cmd     *exec.Cmd
	drained chan struct{}
}

var banner = regexp.MustCompile(`Bowire is running at:\s+(\S+)`)

// startWorkbench launches the workbench on an OS-picked port and returns
// once it listens. The host prints its banner only after Kestrel reports
// the socket bound, so reading stdout up to that line is the readiness
// handshake: no port is guessed and nothing is retried. Everything the host
// prints goes on to host.log in workDir.
func startWorkbench(bowire, pluginDir, workDir string) (*workbench, error) {
	logFile := filepath.Join(workDir, "host.log")
	log, err := os.Create(logFile)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(bowire, "--plugin-dir", pluginDir, "--no-browser", "--port", "0")
	// Outside the checkout: the workbench takes its cwd as its content root.
	cmd.Dir = workDir
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		return nil, err
	}

	lines := bufio.NewScanner(stdout)
	for lines.Scan() {
		fmt.Fprintln(log, lines.Text())
		if m := banner.FindStringSubmatch(lines.Text()); m != nil {
			wb := &workbench{url: strings.TrimRight(m[1], "/"), logFile: logFile, cmd: cmd, drained: make(chan struct{})}
			// Keep draining, or a chatty host blocks on a full pipe.
			go func() {
				defer close(wb.drained)
				defer log.Close()
				_, _ = io.Copy(log, stdout)
			}()
			return wb, nil
		}
	}
	_ = cmd.Wait()
	log.Close()
	return nil, fmt.Errorf("the workbench exited (%v) before it was listening; see %s", cmd.ProcessState, logFile)
}

func (wb *workbench) stop() {
	_ = wb.cmd.Process.Kill()
	<-wb.drained
	_ = wb.cmd.Wait()
}

// --- the endpoints the UI calls ----------------------------------------------

// session is one workspace in the workbench. Every call names it in the
// query; the call itself (serverUrl included) travels in the body, the way
// bowire.invoke.v1 takes it.
type session struct {
	base  string
	query string
}

func (s *session) url(path string) string { return s.base + path + "?" + s.query }

func (s *session) json(method, path string, body, out interface{}) (int, error) {
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		payload = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, s.url(path), payload)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	text, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode/100 != 2 {
		return resp.StatusCode, fmt.Errorf("%s %s -> %d: %s", method, path, resp.StatusCode, text)
	}
	if out != nil {
		if err := json.Unmarshal(text, out); err != nil {
			return resp.StatusCode, fmt.Errorf("%s %s: %w: %s", method, path, err, text)
		}
	}
	return resp.StatusCode, nil
}

// call is a bowire.invoke.v1 InvokeRequest. Proto JSON refuses null, so a
// field with nothing to say is left out rather than sent empty.
func call(method string, messages ...string) map[string]interface{} {
	c := map[string]interface{}{
		"serverUrl": serverURL, "protocol": protocol, "service": service, "method": method,
	}
	if len(messages) > 0 {
		c["messages"] = messages
	}
	return c
}

// rpcStatus is the google.rpc.Status a failed call answers with: over
// HTTP, as the last line of a stream and as the last frame of a channel.
type rpcStatus struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Details []struct {
		Reason string `json:"reason"`
	} `json:"details"`
}

func (st rpcStatus) Error() string {
	reasons := []string{}
	for _, d := range st.Details {
		if d.Reason != "" {
			reasons = append(reasons, d.Reason)
		}
	}
	return fmt.Sprintf("status %d %v: %s", st.Code, reasons, st.Message)
}

// invokeFrame is one InvokeFrame; data is the plugin's JSON as a string.
type invokeFrame struct {
	Index int    `json:"index"`
	Data  string `json:"data"`
}

func (s *session) echo(message string) (string, error) {
	var reply struct {
		Status   string `json:"status"`
		Response string `json:"response"`
	}
	if _, err := s.json("POST", "/api/v1/invoke", call("Echo", message), &reply); err != nil {
		return "", err
	}
	if reply.Status != "OK" {
		return "", fmt.Errorf("Echo status %q", reply.Status)
	}
	var body struct {
		Echoed string `json:"echoed"`
	}
	if err := json.Unmarshal([]byte(reply.Response), &body); err != nil {
		return "", fmt.Errorf("Echo response %q: %w", reply.Response, err)
	}
	return body.Echoed, nil
}

// ticks counts the frames Watch streams. The transcoded server stream is
// one JSON object per line: the trace id first, then a frame per line; a
// clean stream simply ends, a failed one ends with a google.rpc.Status.
func (s *session) ticks() (int, error) {
	b, err := json.Marshal(call("Watch", "{}"))
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequest("POST", s.url("/api/v1/invoke:stream"), bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		text, _ := io.ReadAll(resp.Body)
		return 0, fmt.Errorf("POST /api/v1/invoke:stream -> %d: %s", resp.StatusCode, text)
	}
	dec := json.NewDecoder(resp.Body)
	n, traced := 0, false
	for {
		var line struct {
			TraceID string       `json:"traceId"`
			Frame   *invokeFrame `json:"frame"`
			rpcStatus
		}
		if err := dec.Decode(&line); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return n, fmt.Errorf("the Watch stream: %w", err)
		}
		switch {
		case line.Frame != nil:
			if err := expect(line.Frame.Index == n, "Watch frame %d came as index %d", n, line.Frame.Index); err != nil {
				return n, err
			}
			n++
		case line.TraceID != "":
			traced = true
		default:
			return n, fmt.Errorf("the Watch stream failed after %d frames: %w", n, line.rpcStatus)
		}
	}
	return n, expect(traced, "the Watch stream named its trace")
}

func (s *session) setSetting(key string, value interface{}) error {
	_, err := s.json("PUT", "/api/plugins/settings/"+protocol+"/"+key, map[string]interface{}{"value": value}, nil)
	return err
}

// chat is one channel as the workbench drives it: one WebSocket at
// /api/v1/channel. The client opens, sends and half-closes; the server
// confirms the open, acknowledges each send with its sequence, streams the
// plugin's frames, reports done once the sidecar says $/channel/closed and
// closes the socket: 1000 for OK, otherwise 4000 + the gRPC code after a
// last google.rpc.Status frame.
type chat struct {
	conn      *websocket.Conn
	echoed    []string
	sent      []int
	dones     int
	sentCount int
	ended     chan error
}

type channelMessage struct {
	Opened *struct {
		ClientStreaming bool `json:"clientStreaming"`
		ServerStreaming bool `json:"serverStreaming"`
	} `json:"opened"`
	Frame *invokeFrame `json:"frame"`
	Sent  *struct {
		Sequence int `json:"sequence"`
	} `json:"sent"`
	Done *struct {
		SentCount int `json:"sentCount"`
	} `json:"done"`
	rpcStatus
}

func (s *session) openChat() (*chat, error) {
	conn, _, err := websocket.Dial(context.Background(), "ws"+strings.TrimPrefix(s.url("/api/v1/channel"), "http"),
		&websocket.DialOptions{HTTPClient: client})
	if err != nil {
		return nil, err
	}
	c := &chat{conn: conn, ended: make(chan error, 1)}
	open := map[string]interface{}{"open": map[string]interface{}{"call": call("Chat"), "methodType": "Duplex"}}
	if err := c.write(open); err != nil {
		return nil, err
	}
	// The answer to the open is the handshake: once it is here the plugin
	// channel exists and every frame it sends comes over this socket.
	first, err := c.read()
	if err != nil {
		return nil, err
	}
	if first.Opened == nil {
		return nil, fmt.Errorf("the channel did not open: %w", first.rpcStatus)
	}
	if err := expect(first.Opened.ClientStreaming && first.Opened.ServerStreaming,
		"Chat opened as duplex, got %+v", *first.Opened); err != nil {
		return nil, err
	}
	go func() { c.ended <- c.pump() }()
	return c, nil
}

func (c *chat) write(message interface{}) error {
	b, err := json.Marshal(message)
	if err != nil {
		return err
	}
	return c.conn.Write(context.Background(), websocket.MessageText, b)
}

func (c *chat) read() (channelMessage, error) {
	var m channelMessage
	_, b, err := c.conn.Read(context.Background())
	if err != nil {
		return m, err
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return m, fmt.Errorf("channel message %s: %w", b, err)
	}
	return m, nil
}

// pump reads the server's messages until it closes the socket, and returns
// nil only for a close with 1000 that no google.rpc.Status preceded.
func (c *chat) pump() error {
	var failed error
	for {
		m, err := c.read()
		if err != nil {
			code := websocket.CloseStatus(err)
			switch {
			case code == -1:
				return err
			case failed != nil:
				return fmt.Errorf("the channel closed with %d: %w", code, failed)
			default:
				return expect(code == websocket.StatusNormalClosure, "the channel closed with %d, want 1000", code)
			}
		}
		switch {
		case m.Frame != nil:
			var body struct {
				Echoed string `json:"echoed"`
			}
			if err := json.Unmarshal([]byte(m.Frame.Data), &body); err != nil {
				return fmt.Errorf("frame %q: %w", m.Frame.Data, err)
			}
			c.echoed = append(c.echoed, body.Echoed)
		case m.Sent != nil:
			c.sent = append(c.sent, m.Sent.Sequence)
		case m.Done != nil:
			c.dones++
			c.sentCount = m.Done.SentCount
		case m.Opened != nil:
			return errors.New("the channel opened twice")
		default:
			failed = m.rpcStatus
		}
	}
}

func (c *chat) send(message string) error {
	return c.write(map[string]string{"send": message})
}

func (c *chat) close() error {
	return c.write(map[string]bool{"close": true})
}

// done waits for the server to close the socket: the signal that the
// channel is closed on both sides.
func (c *chat) done() error { return <-c.ended }

// --- the checks ----------------------------------------------------------------

func expect(ok bool, format string, args ...interface{}) error {
	if ok {
		return nil
	}
	return fmt.Errorf("assertion failed: "+format, args...)
}

// Both halves of #693: the declaration reaches the Settings dialog (with
// the options a select needs), and a value set there reaches the plugin
// with the next call, from the same sidecar process.
func checkSettings(s *session) error {
	var protocols []struct {
		ID       string `json:"id"`
		Settings []struct {
			Key     string `json:"key"`
			Type    string `json:"type"`
			Options []struct {
				Value string `json:"value"`
			} `json:"options"`
		} `json:"settings"`
	}
	if _, err := s.json("GET", "/api/protocols", nil, &protocols); err != nil {
		return err
	}
	declared := false
	for _, p := range protocols {
		if p.ID != protocol {
			continue
		}
		for _, setting := range p.Settings {
			if setting.Key != "transform" {
				continue
			}
			values := []string{}
			for _, o := range setting.Options {
				values = append(values, o.Value)
			}
			if err := expect(setting.Type == "select" && strings.Join(values, ",") == "none,upper,lower",
				"transform is a select with its options, got %s %v", setting.Type, values); err != nil {
				return err
			}
			declared = true
		}
	}
	if err := expect(declared, "the echo protocol declares transform"); err != nil {
		return err
	}
	fmt.Println("settings: declared, with options")

	steps := []struct {
		key, value string
		set        bool
		echo       string
		ticks      int
	}{
		{echo: "Hi", ticks: 3},
		{key: "transform", value: "upper", set: true, echo: "HI", ticks: 3},
		{key: "ticks", value: "2", set: true, echo: "HI", ticks: 2},
		{key: "transform", echo: "Hi", ticks: 2},
		{key: "ticks", echo: "Hi", ticks: 3},
	}
	for i, step := range steps {
		if step.key != "" {
			var value interface{}
			if step.set {
				value = step.value
			}
			if err := s.setSetting(step.key, value); err != nil {
				return err
			}
		}
		got, err := s.echo("Hi")
		if err != nil {
			return err
		}
		if err := expect(got == step.echo, "step %d: Echo answered %q, want %q", i, got, step.echo); err != nil {
			return err
		}
		n, err := s.ticks()
		if err != nil {
			return err
		}
		if err := expect(n == step.ticks, "step %d: Watch streamed %d ticks, want %d", i, n, step.ticks); err != nil {
			return err
		}
	}
	fmt.Println("settings: values reach invoke and invokeStream per call, a cleared one falls back")
	return nil
}

// #3: a duplex method end to end, closed once from each side. The setting
// is set first, so this also proves openChannel receives the values.
func checkChannels(s *session) (err error) {
	if err := s.setSetting("transform", "upper"); err != nil {
		return err
	}
	defer func() {
		if clearErr := s.setSetting("transform", nil); err == nil {
			err = clearErr
		}
	}()

	byHost, err := s.openChat()
	if err != nil {
		return err
	}
	for _, text := range []string{"hello", "again"} {
		if err := byHost.send(text); err != nil {
			return err
		}
	}
	if err := byHost.close(); err != nil {
		return err
	}
	if err := byHost.done(); err != nil {
		return err
	}
	if err := expect(fmt.Sprint(byHost.sent) == "[1 2]" && byHost.sentCount == 2,
		"the sidecar accepted both frames in order: acks %v, sentCount %d", byHost.sent, byHost.sentCount); err != nil {
		return err
	}
	if err := expect(strings.Join(byHost.echoed, ",") == "HELLO,AGAIN",
		"frames came back in order, transformed: %v", byHost.echoed); err != nil {
		return err
	}
	if err := expect(byHost.dones == 1, "closed from the host: the stream ended once, got %d", byHost.dones); err != nil {
		return err
	}
	fmt.Println("channels: open, send both ways, close from the host")

	byPlugin, err := s.openChat()
	if err != nil {
		return err
	}
	if err := byPlugin.send("ping"); err != nil {
		return err
	}
	if err := byPlugin.send(`{"close":true}`); err != nil {
		return err
	}
	if err := byPlugin.done(); err != nil {
		return err
	}
	// The ack of the closing frame races the plugin's $/channel/closed, so
	// only the first ack is certain; done counts what the sidecar took.
	if err := expect(len(byPlugin.sent) > 0 && byPlugin.sent[0] == 1 && byPlugin.sentCount >= 1,
		"the sidecar accepted the frames: acks %v, sentCount %d", byPlugin.sent, byPlugin.sentCount); err != nil {
		return err
	}
	if err := expect(strings.Join(byPlugin.echoed, ",") == "PING",
		"the frame before the close came back: %v", byPlugin.echoed); err != nil {
		return err
	}
	if err := expect(byPlugin.dones == 1, "closed from the plugin: the stream ended once, got %d", byPlugin.dones); err != nil {
		return err
	}
	// The server closed the socket after done, so the call is over.
	if err := expect(byPlugin.send("anyone?") != nil, "a send after the plugin closed is refused"); err != nil {
		return err
	}
	fmt.Println("channels: closed from the plugin, a later send refused")
	return nil
}
