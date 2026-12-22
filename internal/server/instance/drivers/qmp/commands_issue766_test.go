//go:build linux

package qmp

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// issue766Commands finds the built-in QMP command names in one package.
func issue766Commands(t *testing.T, dir string) map[string]token.Position {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	require.NoError(t, err)

	positions := token.NewFileSet()
	commands := map[string]token.Position{}
	raw := regexp.MustCompile(`"(execute|exec-oob)"\s*:\s*"([^"]+)"`)
	record := func(expr ast.Expr) {
		lit, ok := expr.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			t.Errorf("%s: cannot classify a non-literal QMP command", positions.Position(expr.Pos()))
			return
		}

		name, err := strconv.Unquote(lit.Value)
		require.NoError(t, err)
		commands[name] = positions.Position(lit.Pos())
	}

	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}

		file, err := parser.ParseFile(positions, path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)

		for _, decl := range file.Decls {
			funcName := ""
			fn, ok := decl.(*ast.FuncDecl)
			if ok {
				funcName = fn.Name.Name
			}

			ast.Inspect(decl, func(node ast.Node) bool {
				switch n := node.(type) {
				case *ast.CallExpr:
					sel, ok := n.Fun.(*ast.SelectorExpr)
					if !ok || len(n.Args) == 0 || (sel.Sel.Name != "Run" && sel.Sel.Name != "blockJobEnd") {
						return true
					}

					// The callers of blockJobEnd supply the command it forwards to Run.
					arg, ok := n.Args[0].(*ast.Ident)
					if ok && sel.Sel.Name == "Run" && funcName == "blockJobEnd" && arg.Name == "command" {
						return true
					}

					record(n.Args[0])
				case *ast.KeyValueExpr:
					key, ok := n.Key.(*ast.Ident)
					if !ok || (key.Name != "Execute" && key.Name != "ExecuteOutOfBand") {
						return true
					}

					// Run builds the request from the name supplied by its caller.
					arg, ok := n.Value.(*ast.Ident)
					if ok && key.Name == "Execute" && funcName == "Run" && arg.Name == "cmd" {
						return true
					}

					record(n.Value)
				case *ast.BasicLit:
					if n.Kind != token.STRING {
						return true
					}

					// The monitor ping uses a JSON format string.
					value, err := strconv.Unquote(n.Value)
					require.NoError(t, err)
					for _, match := range raw.FindAllStringSubmatch(value, -1) {
						commands[match[2]] = positions.Position(n.Pos())
					}
				}

				return true
			})
		}
	}

	return commands
}

// TestIssue766CommandTimeouts requires a timeout decision for every built-in QMP command.
func TestIssue766CommandTimeouts(t *testing.T) {
	require.Equal(t, 2*time.Second, defaultCommandTimeout)
	require.Equal(t, blockCommandTimeout, commandTimeouts["job-finalize"])

	commands := issue766Commands(t, ".")
	for _, name := range []string{
		"add-fd", "block-commit", "getfd", "job-complete",
		"job-finalize", "qmp_capabilities", "query-version", "quit",
	} {
		require.Contains(t, commands, name)
	}

	driver := issue766Commands(t, "..")
	require.Contains(t, driver, "job-dismiss")
	maps.Copy(commands, driver)

	short := map[string]string{
		"add-fd":                    "The driver passes an open descriptor.",
		"balloon":                   "The driver polls the guest's progress separately.",
		"block-set-write-threshold": "This arms a notification for a future write.",
		"chardev-add":               "The virtiofs socket is already connected.",
		"chardev-change":            "The console uses a ring buffer or a socket with wait disabled.",
		"chardev-remove":            "The driver handles detach retries.",
		"closefd":                   "Rollback releases a named descriptor.",
		"getfd":                     "This registers a descriptor passed by the driver.",
		"qom-set":                   "This attaches an existing USB device.",
		"quit":                      "A timeout lets the driver force a stop promptly.",
		"ringbuf-read":              "Each poll consumes a bounded chunk of buffered data.",
		"set-action":                "This sets policy for a future event.",
		"set_link":                  "The driver requests a link change without waiting for traffic.",
		"system_powerdown":          "The guest shutdown timer starts after the requests.",
	}

	queries := []string{
		"device-list-properties", "qom-get", "qom-list", "query-balloon",
		"query-block", "query-block-exports", "query-blockstats", "query-chardev",
		"query-cpu-model-expansion", "query-cpus-fast", "query-dump", "query-hotpluggable-cpus",
		"query-iothreads", "query-memdev", "query-memory-devices", "query-memory-size-summary",
		"query-named-block-nodes", "query-pci", "query-sev-capabilities", "query-spice",
		"query-status", "query-version", "x-query-usb",
	}

	for _, name := range queries {
		short[name] = "This query uses the default timeout."
	}

	for name, reason := range short {
		require.Contains(t, commands, name, reason)
		require.NotContains(t, commandTimeouts, name, reason)
	}

	for name, pos := range commands {
		// Connect bounds the handshake separately.
		if name == "qmp_capabilities" {
			continue
		}

		_, listed := commandTimeouts[name]
		if !listed && short[name] == "" {
			t.Errorf("%s: classify the timeout for QMP command %q", pos, name)
		}
	}
}
