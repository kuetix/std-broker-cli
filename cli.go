// Package brokercli is the kqm command-line client for an AMQP 1.0 broker (kqm, ActiveMQ, Artemis...).
//
// Every command is a WSL workflow (workflows/cli/*.wsl) over the std-amqp
// package; this file only parses flags, runs the workflow and prints the
// answer. Exit codes: 0 ok, 1 failed, 2 usage, 3 nothing received in time.
package brokercli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"

	_ "github.com/kuetix/std-broker/modules" // registers the kqm/rest transition (links the broker packages, starts none of them)

	"github.com/kuetix/engine"
	"github.com/kuetix/engine/engine/domain"
	engineModule "github.com/kuetix/engine/modules"
	amqpModules "github.com/kuetix/std-amqp/modules"
)

// Version is shown in the engine banner; the application sets it with Main.
var Version = "dev"

const usage = `kqm - AMQP 1.0 client

usage:
  kqm [global flags] ping
  kqm [global flags] send <address> [body | -] [send flags]
  kqm [global flags] receive <address> [receive flags]
  kqm [global flags] tail <address> [receive flags]
  kqm [global flags] peek <queue> [--max N]
  kqm [global flags] stats [--all] [--filter TEXT] [--top N]

global flags (or env AMQP_URL / AMQP_USER / AMQP_PASSWORD):
  --url       broker URL      (default amqp://127.0.0.1:5672)
  --user      user name
  --password  password; prefer AMQP_PASSWORD, flags show up in 'ps'
  --json      print the raw workflow answer as JSON

peek and stats use the broker's REST API and need an ADMIN user:
  --rest URL        REST base (env KQM_REST_URL, default http://127.0.0.1:8161)
  --admin-user U    (env KQM_ADMIN_USER)      --admin-password P (env KQM_ADMIN_PASSWORD)

addresses are queue://name or topic://name (a bare name is a queue on kqm).
body "-" reads stdin.

send flags:     --subject S  --correlation-id ID  --content-type T  --ttl DURATION_MS
                --persistent (default) | --non-persistent   persistent messages survive a broker restart
                -H key=value (repeatable)
receive flags:  --timeout MS (default 5000)  --count N (receive only, default 1)
                --durable NAME (durable topic subscription)
`

type kv []string

func (k *kv) String() string     { return strings.Join(*k, ",") }
func (k *kv) Set(s string) error { *k = append(*k, s); return nil }

// Main runs one kqm command line (os.Args[1:]) and returns the exit code: 0 ok,
// 1 failed, 2 usage, 3 nothing received in time. The application's main is just
// os.Exit(brokercli.Main(os.Args[1:], version)).
func Main(argv []string, version string) int {
	if version != "" {
		Version = version
	}
	return run(argv)
}

func run(argv []string) int {
	g := flag.NewFlagSet("kqm", flag.ContinueOnError)
	g.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	url := g.String("url", "", "")
	user := g.String("user", "", "")
	pass := g.String("password", "", "")
	asJSON := g.Bool("json", false, "")
	rest0 := g.String("rest", "", "")
	adminUser := g.String("admin-user", "", "")
	adminPass := g.String("admin-password", "", "")
	if err := g.Parse(argv); err != nil {
		return 2
	}
	rest := g.Args()
	if len(rest) == 0 {
		g.Usage()
		return 2
	}
	base := map[string]interface{}{"url": firstNonEmpty(*url, os.Getenv("AMQP_URL"), "amqp://127.0.0.1:5672")}
	if u := firstNonEmpty(*user, os.Getenv("AMQP_USER")); u != "" {
		base["user"] = u
	}
	if p := firstNonEmpty(*pass, os.Getenv("AMQP_PASSWORD")); p != "" {
		base["password"] = p
	}

	rb := map[string]interface{}{"rest": strings.TrimRight(firstNonEmpty(*rest0, os.Getenv("KQM_REST_URL"), "http://127.0.0.1:8161"), "/"),
		"user": firstNonEmpty(*adminUser, os.Getenv("KQM_ADMIN_USER")), "password": firstNonEmpty(*adminPass, os.Getenv("KQM_ADMIN_PASSWORD"))}

	engineModule.Enable()
	amqpModules.Enable()
	defer amqpModules.Shutdown()

	switch cmd, args := rest[0], rest[1:]; cmd {
	case "ping":
		r, err := call("ping", base)
		return show(r, err, *asJSON, func(r map[string]interface{}) string {
			return fmt.Sprintf("ok: connected to %v as %v", r["url"], r["user"])
		})
	case "send":
		return send(base, args, *asJSON)
	case "receive", "tail":
		return receive(base, cmd == "tail", args, *asJSON)
	case "peek":
		return peek(rb, args, *asJSON)
	case "stats":
		return stats(rb, args, *asJSON)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
		g.Usage()
		return 2
	}
}

func send(base map[string]interface{}, argv []string, asJSON bool) int {
	f := flag.NewFlagSet("send", flag.ContinueOnError)
	subject := f.String("subject", "", "")
	corr := f.String("correlation-id", "", "")
	ctype := f.String("content-type", "", "")
	ttl := f.Int("ttl", 0, "")
	persistent := f.Bool("persistent", true, "")
	nonPersistent := f.Bool("non-persistent", false, "")
	var hdr kv
	f.Var(&hdr, "H", "")
	args, err := parse(f, argv)
	if err != nil || len(args) < 1 || len(args) > 2 {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	body := ""
	if len(args) == 2 {
		body = args[1]
	}
	if body == "-" {
		b, err := io.ReadAll(os.Stdin)
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			return 1
		}
		body = string(b)
	}
	a := clone(base)
	a["address"], a["body"] = args[0], body
	if *subject != "" {
		a["subject"] = *subject
	}
	if *corr != "" {
		a["correlationId"] = *corr
	}
	if *ctype != "" {
		a["contentType"] = *ctype
	}
	if *ttl > 0 {
		a["ttlMs"] = *ttl
	}
	if *nonPersistent && flagSet(f, "persistent") {
		fmt.Fprintln(os.Stderr, "--persistent and --non-persistent contradict each other")
		return 2
	}
	// AMQP's "durable" header is what a broker reads as persistent. Say it either way, so a
	// message never depends on a protocol default (AMQP: not durable; STOMP: not persistent; REST: persistent).
	a["durable"] = *persistent && !*nonPersistent
	if len(hdr) > 0 {
		props := map[string]interface{}{}
		for _, h := range hdr {
			k, v, ok := strings.Cut(h, "=")
			if !ok || k == "" {
				fmt.Fprintf(os.Stderr, "bad -H %q (want key=value)\n", h)
				return 2
			}
			props[k] = v
		}
		a["properties"] = props
	}
	r, err := call("send", a)
	return show(r, err, asJSON, func(r map[string]interface{}) string { return fmt.Sprintf("sent to %v", r["address"]) })
}

// flagSet reports whether the flag was given on the command line.
func flagSet(f *flag.FlagSet, name string) bool {
	set := false
	f.Visit(func(x *flag.Flag) { set = set || x.Name == name })
	return set
}

func receive(base map[string]interface{}, forever bool, argv []string, asJSON bool) int {
	f := flag.NewFlagSet("receive", flag.ContinueOnError)
	timeout := f.Int("timeout", 5000, "")
	count := f.Int("count", 1, "")
	durable := f.String("durable", "", "")
	args, err := parse(f, argv)
	if err != nil || len(args) != 1 || *count < 1 {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	a := clone(base)
	a["address"], a["timeoutMs"] = args[0], *timeout
	if *durable != "" {
		a["durable"] = *durable
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	got := 0
	for forever || got < *count {
		select {
		case <-stop:
			return 0
		default:
		}
		res, err := call("receive", a)
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			return 1
		}
		if res["found"] != true {
			if !forever { // a one-shot reports the wait as exit 3; tail keeps listening
				fmt.Fprintln(os.Stderr, "nothing received")
				return 3
			}
			continue
		}
		got++
		printMessage(res, asJSON)
	}
	return 0
}

func needAdmin(rb map[string]interface{}) bool {
	if rb["user"] == "" || rb["password"] == "" {
		fmt.Fprintln(os.Stderr, "peek and stats need an admin user: set KQM_ADMIN_USER and KQM_ADMIN_PASSWORD (or --admin-user / --admin-password)")
		return false
	}
	return true
}

// peek reads the oldest pending messages of a queue. It never consumes,
// acknowledges or counts a delivery attempt.
func peek(rb map[string]interface{}, argv []string, asJSON bool) int {
	f := flag.NewFlagSet("peek", flag.ContinueOnError)
	max := f.Int("max", 10, "")
	args, err := parse(f, argv)
	if err != nil || len(args) != 1 || *max < 1 || *max > 100 {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	if !needAdmin(rb) {
		return 2
	}
	queue := strings.TrimPrefix(args[0], "queue://")
	a := clone(rb)
	a["queue"], a["max"] = url.PathEscape(queue), *max
	r, err := call("peek", a)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	// The broker lists the next message to be delivered LAST; show it first.
	msgs, _ := r["messages"].([]interface{})
	for i, j := 0, len(msgs)-1; i < j; i, j = i+1, j-1 {
		msgs[i], msgs[j] = msgs[j], msgs[i]
	}
	if asJSON {
		b, _ := json.Marshal(r)
		fmt.Println(string(b))
		return 0
	}
	fmt.Printf("queue://%s: next %d to be delivered, read-only\n", queue, len(msgs))
	for i, x := range msgs {
		m, _ := x.(map[string]interface{})
		flags := ""
		if m["persistent"] == false {
			flags = "  [non-persistent]"
		}
		fmt.Printf("\n#%d  %v  %v  by %v%s\n", i+1, m["id"], m["createdIso"], m["producer"], flags)
		if p, ok := m["properties"].(map[string]interface{}); ok && len(p) > 0 {
			keys := make([]string, 0, len(p))
			for k := range p {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				fmt.Printf("    %s: %v\n", k, p[k])
			}
		}
		switch b := m["body"].(type) {
		case string:
			fmt.Println(b)
		default:
			j, _ := json.MarshalIndent(b, "", "  ")
			fmt.Println(string(j))
		}
	}
	return 0
}

// stats prints broker totals and one row per destination, busiest first.
func stats(rb map[string]interface{}, argv []string, asJSON bool) int {
	f := flag.NewFlagSet("stats", flag.ContinueOnError)
	all := f.Bool("all", false, "")
	filter := f.String("filter", "", "")
	top := f.Int("top", 30, "")
	args, err := parse(f, argv)
	if err != nil || len(args) != 0 || *top < 1 {
		fmt.Fprint(os.Stderr, usage)
		return 2
	}
	if !needAdmin(rb) {
		return 2
	}
	r, err := call("stats", rb)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	if asJSON {
		b, _ := json.Marshal(r)
		fmt.Println(string(b))
		return 0
	}
	num := func(m map[string]interface{}, k string) int64 { v, _ := m[k].(float64); return int64(v) }
	var rows []map[string]interface{}
	hidden := 0
	for _, x := range r["destinations"].([]interface{}) {
		m, _ := x.(map[string]interface{})
		name, _ := m["name"].(string)
		switch {
		case !*all && strings.HasPrefix(name, "ActiveMQ.Advisory."):
			hidden++
		case *filter != "" && !strings.Contains(strings.ToLower(name), strings.ToLower(*filter)):
		default:
			rows = append(rows, m)
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if pa, pb := num(a, "pending")+num(a, "dead"), num(b, "pending")+num(b, "dead"); pa != pb {
			return pa > pb
		}
		return fmt.Sprint(a["name"]) < fmt.Sprint(b["name"])
	})
	fmt.Printf("%d connection(s), %d destination(s) as of %v\n\n", int64(r["connections"].(float64)), int64(r["destinationCount"].(float64)), r["time"])
	shown := rows
	if len(shown) > *top {
		shown = shown[:*top]
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "KIND\tNAME\tPENDING\tIN FLIGHT\tDEAD\tSUBSCRIBERS\tENQUEUED\tDEQUEUED")
	for _, m := range shown {
		fmt.Fprintf(w, "%v\t%v\t%d\t%d\t%d\t%d\t%d\t%d\n", m["kind"], m["name"], num(m, "pending"), num(m, "inflight"), num(m, "dead"),
			num(m, "subscribers"), num(m, "enqueued"), num(m, "dequeued"))
	}
	w.Flush()
	if len(rows) > len(shown) {
		fmt.Printf("\n... %d more (raise --top, or narrow with --filter)\n", len(rows)-len(shown))
	}
	if hidden > 0 {
		fmt.Printf("%d advisory topic(s) hidden (--all shows them)\n", hidden)
	}
	return 0
}

func printMessage(r map[string]interface{}, asJSON bool) {
	if asJSON {
		b, _ := json.Marshal(r)
		fmt.Println(string(b))
		return
	}
	fmt.Println(r["body"])
}

// call runs one CLI workflow and returns its answer, or its error.
func call(name string, args map[string]interface{}) (map[string]interface{}, error) {
	res := engine.RunWorkflow("production", &domain.Options{
		Version: Version, EngineName: "kqm", ConfigName: "engine",
		Workflow: "workflows/cli/" + name, Amount: 1, Retry: 1, LogPath: "",
		Quiet: true, RestartPolicy: "stop",
		Context: map[string]interface{}{"args": args}, Config: &domain.Config{},
		EmbedFS: &WorkflowsFS, EmbedFSRootPath: WorkflowsFSPath,
	})
	for _, r := range res {
		m, _ := r.Response.(map[string]interface{})
		if r.StatusCode >= 400 || r.Error != nil {
			msg := ""
			if m != nil {
				msg, _ = m["error"].(string)
			}
			if msg == "" && r.Error != nil {
				msg = r.Error.Error()
			}
			if msg == "" {
				msg = fmt.Sprintf("workflow failed with status %d", r.StatusCode)
			}
			return nil, errors.New(lastLine(msg))
		}
		return m, nil
	}
	return nil, errors.New("workflow returned nothing")
}

func show(r map[string]interface{}, err error, asJSON bool, human func(map[string]interface{}) string) int {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	if asJSON {
		b, _ := json.Marshal(r)
		fmt.Println(string(b))
	} else {
		fmt.Println(human(r))
	}
	return 0
}

// parse lets flags come before or after the positional arguments.
func parse(f *flag.FlagSet, argv []string) ([]string, error) {
	f.SetOutput(io.Discard)
	var pos []string
	for len(argv) > 0 {
		if err := f.Parse(argv); err != nil {
			return nil, err
		}
		argv = f.Args()
		if len(argv) > 0 {
			pos = append(pos, argv[0])
			argv = argv[1:]
		}
	}
	return pos, nil
}

// lastLine keeps the engine's own trace out of what the user sees: the
// underlying error is the final line of its message.
func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return strings.TrimSpace(lines[len(lines)-1])
}

func clone(m map[string]interface{}) map[string]interface{} {
	o := make(map[string]interface{}, len(m)+4)
	for k, v := range m {
		o[k] = v
	}
	return o
}

func firstNonEmpty(s ...string) string {
	for _, v := range s {
		if v != "" {
			return v
		}
	}
	return ""
}
