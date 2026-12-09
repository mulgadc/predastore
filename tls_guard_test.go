package predastore_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// tlsGuardExempt lists production tls.Config literals, keyed by "path:line",
// that may omit the TLS 1.3 floor or the pinned curves, each with its reason.
var tlsGuardExempt = map[string]string{}

func TestTLSConfigsRequireTLS13(t *testing.T) {
	fset := token.NewFileSet()
	checked := 0
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != "." && tlsGuardSkipDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			lit, ok := n.(*ast.CompositeLit)
			if !ok || !isSelector(lit.Type, "tls", "Config") {
				return true
			}
			checked++
			pos := fset.Position(lit.Pos())
			site := pos.Filename + ":" + strconv.Itoa(pos.Line)
			if _, ok := tlsGuardExempt[site]; ok {
				return true
			}
			if !hasField(lit, "MinVersion", "tls", "VersionTLS13") || !hasField(lit, "CurvePreferences", "tlsconfig", "Curves") {
				t.Errorf("%s: tls.Config must set MinVersion: tls.VersionTLS13 and CurvePreferences: tlsconfig.Curves", site)
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	if checked == 0 {
		t.Fatal("found no tls.Config literal; the walk or the matcher is broken")
	}
}

func tlsGuardSkipDir(name string) bool {
	switch name {
	case "testdata", "tests", "testkit", "scripts", "vendor", ".git":
		return true
	}
	return strings.HasSuffix(name, "test")
}

func isSelector(e ast.Expr, pkg, name string) bool {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	return ok && id.Name == pkg && sel.Sel.Name == name
}

func hasField(lit *ast.CompositeLit, key, pkg, name string) bool {
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if k, ok := kv.Key.(*ast.Ident); ok && k.Name == key {
			return isSelector(kv.Value, pkg, name)
		}
	}
	return false
}
