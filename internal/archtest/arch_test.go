// Package archtest mechanically enforces the architectural invariants
// documented in AGENTS.md. These tests run as part of `go test ./...`
// with zero new dependencies: they parse sources with go/parser and
// walk the live Chi router via router.InspectRoutes.
//
// Invariants covered (see https://github.com/rjallais/ritastar/issues/44):
//
//  1. Package dependency direction (pkg/ must not import internal/,
//     common must not import auth/domain slices, auth must not import
//     domain slices, domain slices must not import sibling slices).
//  2. CQRS handler write isolation: handlers.go files under
//     internal/features/* must not call SQLite write helpers.
//  3. SSE compression invariant: only internal/datastarstream and
//     internal/middleware/compression.go may import
//     github.com/CAFxX/httpcompression.
//  4. Route rate-limit classification: every POST route except the
//     explicitly allowlisted dev-only /reload must classify as
//     non-ClassExempt.
//
// Failure messages name the offending file/package and cite the
// invariant so contributors know how to fix violations.
package archtest_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"

	"ritastar/internal/config"
	"ritastar/internal/features/auth"
	"ritastar/internal/features/board"
	"ritastar/internal/middleware"
	"ritastar/internal/router"

	"github.com/alexedwards/scs/v2"
)

// repoRoot locates the repository root from this test file's path.
// Using runtime.Caller keeps the test working regardless of the
// working directory `go test` runs in. With -trimpath (or
// GOFLAGS=-trimpath) runtime.Caller instead yields a module-relative
// path such as "ritastar/internal/archtest/arch_test.go", whose
// three-fold parent is not the checkout root; in that case (and
// whenever the caller-derived root has no go.mod) fall back to
// walking upward from the test working directory to find go.mod.
func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("archtest: cannot locate test file via runtime.Caller")
	}
	// <root>/internal/archtest/arch_test.go -> <root>
	root := filepath.Dir(filepath.Dir(filepath.Dir(file)))
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
		return root
	}
	if wd, err := os.Getwd(); err == nil {
		if found, ok := findRepoRootUpward(wd); ok {
			return found
		}
	}
	t.Fatalf("archtest: repo root %q does not contain go.mod and no go.mod found walking up from the test working directory", root)
	return ""
}

// findRepoRootUpward walks up from start looking for a directory
// containing go.mod.
func findRepoRootUpward(start string) (string, bool) {
	dir := start
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}

// importPathForFile converts an absolute .go file path under root to its
// module import path (module is "ritastar", see go.mod).
func importPathForFile(root, absPath string) string {
	rel, err := filepath.Rel(root, absPath)
	if err != nil {
		return absPath
	}
	dir := filepath.Dir(rel)
	if dir == "." {
		return "ritastar"
	}
	return "ritastar/" + filepath.ToSlash(dir)
}

// sliceOf returns the feature slice for an import path under
// ritastar/internal/features/<slice>/..., or "" if the path is not in a
// feature slice.
func sliceOf(importPath string) string {
	const prefix = "ritastar/internal/features/"
	rest, ok := strings.CutPrefix(importPath, prefix)
	if !ok {
		return ""
	}
	slice, _, _ := strings.Cut(rest, "/")
	return slice
}

// isPkgImport reports whether path is under ritastar/pkg/.
func isPkgImport(path string) bool {
	return path == "ritastar/pkg" || strings.HasPrefix(path, "ritastar/pkg/")
}

// isInternalImport reports whether path is under ritastar/internal/.
func isInternalImport(path string) bool {
	return path == "ritastar/internal" || strings.HasPrefix(path, "ritastar/internal/")
}

// walkGoFiles visits every .go file under root (excluding .git).
func walkGoFiles(t *testing.T, root string, fn func(absPath string)) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(d.Name(), ".go") {
			fn(path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("archtest: walk repo: %v", err)
	}
}

// parseImports returns the import paths declared in a .go file.
func parseImports(t *testing.T, fset *token.FileSet, absPath string) []string {
	t.Helper()
	f, err := parser.ParseFile(fset, absPath, nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("archtest: parse %s: %v", absPath, err)
	}
	paths := make([]string, 0, len(f.Imports))
	for _, imp := range f.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			t.Fatalf("archtest: unquote import in %s: %v", absPath, err)
		}
		paths = append(paths, p)
	}
	return paths
}

// relDisplay renders absPath relative to root for readable failures.
// Separators are normalized to slashes so comparisons against
// slash-separated allowlist paths work on Windows too.
func relDisplay(root, absPath string) string {
	rel, err := filepath.Rel(root, absPath)
	if err != nil {
		return filepath.ToSlash(absPath)
	}
	return filepath.ToSlash(rel)
}

// TestPkgNeverImportsInternal enforces invariant 1a: ritastar/pkg/...
// never imports ritastar/internal/... (pkg must stay usable without
// reaching into internal implementation details).
func TestPkgNeverImportsInternal(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	fset := token.NewFileSet()
	walkGoFiles(t, root, func(absPath string) {
		importer := importPathForFile(root, absPath)
		if !isPkgImport(importer) {
			return
		}
		for _, imp := range parseImports(t, fset, absPath) {
			if isInternalImport(imp) {
				t.Errorf("%s (%s) imports %q: invariant violated — ritastar/pkg/... must never import ritastar/internal/... (see AGENTS.md, pkg/ vs internal/)",
					relDisplay(root, absPath), importer, imp)
			}
		}
	})
}

// TestPkgInternalImportPredicates pins the base-package coverage of
// the invariant 1a predicates: a file directly under pkg/ has import
// path ritastar/pkg (no trailing slash), and an import of the bare
// ritastar/internal package must be caught too. Lookalike prefixes
// (ritastar/pkgfoo, ritastar/internalfoo) must stay excluded.
func TestPkgInternalImportPredicates(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		path string
		pkg  bool
		in   bool
	}{
		{"ritastar/pkg", true, false},
		{"ritastar/pkg/validate", true, false},
		{"ritastar/pkgfoo", false, false},
		{"ritastar/internal", false, true},
		{"ritastar/internal/config", false, true},
		{"ritastar/internalfoo", false, false},
		{"ritastar", false, false},
	} {
		if got := isPkgImport(tc.path); got != tc.pkg {
			t.Errorf("isPkgImport(%q) = %v, want %v", tc.path, got, tc.pkg)
		}
		if got := isInternalImport(tc.path); got != tc.in {
			t.Errorf("isInternalImport(%q) = %v, want %v", tc.path, got, tc.in)
		}
	}
}

// TestFeatureSliceDependencyDirection enforces invariant 1b–1d:
//
//   - internal/features/common/... never imports features/auth or any
//     domain slice (common is shared layout/theme plumbing only).
//   - internal/features/auth/... never imports a domain slice.
//   - A domain slice (any slice other than common/auth) never imports
//     a sibling domain slice directly. Importing common (and, for
//     board, auth's policy helpers such as RequirePolicy/CanMutate) is
//     allowed: auth is the shared identity slice, not a domain peer.
//     Subpackages of the same slice (e.g. board/pages) are allowed.
//
// Test files (*_test.go) are checked too: a test-only import of a
// sibling slice would still create a compile-time coupling the
// invariant exists to prevent.
func TestFeatureSliceDependencyDirection(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	fset := token.NewFileSet()
	walkGoFiles(t, root, func(absPath string) {
		importer := importPathForFile(root, absPath)
		importerSlice := sliceOf(importer)
		if importerSlice == "" {
			return
		}
		for _, imp := range parseImports(t, fset, absPath) {
			impSlice := sliceOf(imp)
			if impSlice == "" || impSlice == importerSlice {
				continue
			}
			switch importerSlice {
			case "common":
				t.Errorf("%s (%s) imports %q: invariant violated — internal/features/common/... must never import features/auth or domain slices such as board (common is shared plumbing only; see AGENTS.md)",
					relDisplay(root, absPath), importer, imp)
			case "auth":
				// common is shared plumbing (layouts/theme), not a
				// domain slice, so auth -> common is legitimate.
				if impSlice != "common" {
					t.Errorf("%s (%s) imports %q: invariant violated — internal/features/auth/... must never import domain slices (auth is the shared identity slice; domain slices depend on auth, not vice versa; see AGENTS.md)",
						relDisplay(root, absPath), importer, imp)
				}
			default:
				// Domain slice: common and auth are legitimate shared
				// dependencies; any other slice is a sibling domain slice.
				if impSlice != "common" && impSlice != "auth" {
					t.Errorf("%s (%s) imports %q: invariant violated — domain slice %q must not import sibling domain slice %q directly (see AGENTS.md feature-slice layering)",
						relDisplay(root, absPath), importer, imp, importerSlice, impSlice)
				}
			}
		}
	})
}

// writeHelperPrefixes lists zz (sqlc) helper name prefixes that mutate
// SQLite read-model tables. Read-only helpers (OnceGet*, OnceRead*,
// OnceCount*, OnceList*) are deliberately not matched.
var writeHelperPrefixes = []string{
	"OnceApply",
	"OnceCreate",
	"OnceAppend",
	"OnceDelete",
	"OnceReset",
	"OnceUpdate",
	"OnceUpsert",
	"OnceClear",
	"OnceCommit",
	"OnceSave",
	"OnceTrim",
}

// isWriteHelperCall reports whether a selector call name is a SQLite
// write helper forbidden in handlers.go files.
func isWriteHelperCall(sel string) bool {
	if sel == "WriteTX" || sel == "WriteBatchTX" || sel == "WriteWithoutTx" {
		return true
	}
	for _, p := range writeHelperPrefixes {
		if strings.HasPrefix(sel, p) {
			return true
		}
	}
	return false
}

// mutatingVerbs lists the bare (non-Once) zz constructor verb prefixes
// that prepare or execute a mutating statement, e.g.
// zz.ApplyItemDeleted(tx).Run(params) or zz.CreateUser(tx). Read-only
// constructors (Get*, List*, Find*, Count*, Read*) are not matched.
// These are only forbidden when accessed through the zz import (see
// isZZMutatingConstructor): the same verb prefixes on other receivers
// are legitimate in handlers (strings.TrimSpace,
// service.CreateItemWithAccount, ...).
var mutatingVerbs = []string{
	"Apply",
	"Create",
	"Append",
	"Delete",
	"Reset",
	"Update",
	"Upsert",
	"Clear",
	"Commit",
	"Save",
	"Trim",
}

// isZZGeneratedTypeName reports whether sel names a generated zz type
// rather than a generated function: parameter structs (<Helper>Params),
// prepared-statement structs (<Helper>Stmt), and result structs
// (<Helper>Res, e.g. ListActiveSessionsRes). Generated functions never
// carry these suffixes, so a type reference such as
// zz.ApplyItemDeletedParams must not be treated as the mutating
// constructor zz.ApplyItemDeleted even though it shares the verb prefix.
func isZZGeneratedTypeName(sel string) bool {
	return strings.HasSuffix(sel, "Params") || strings.HasSuffix(sel, "Stmt") || strings.HasSuffix(sel, "Res")
}

// isZZMutatingConstructor reports whether sel is a mutating zz
// (sqlc-gen-zombiezen) helper: either a Once<Verb>* one-shot helper
// or a bare <Verb>* prepared-statement constructor (whose Run method
// executes the write, as in zz.ApplyItemDeleted(tx).Run(params),
// equivalent to zz.OnceApplyItemDeleted(tx, params)). Read-only
// constructors (Get*, List*, Find*, Count*, Read*) return false.
// Generated type names (<Helper>Params/<Helper>Stmt/<Helper>Res) are
// never constructors and return false.
func isZZMutatingConstructor(sel string) bool {
	if isZZGeneratedTypeName(sel) {
		return false
	}
	if isWriteHelperCall(sel) {
		return true
	}
	for _, v := range mutatingVerbs {
		if strings.HasPrefix(sel, v) {
			return true
		}
	}
	return false
}

// sqlitexExecNames lists the raw-execution and raw-preparation entry
// points in zombiezen.com/go/sqlite/sqlitex that run (or prepare for
// execution) a caller-supplied SQL string against a *sqlite.Conn:
// PrepareTransientFS reads SQL from a file and passes it to
// Conn.PrepareTransient, returning a *sqlite.Stmt the caller can Step()
// with any DELETE/UPDATE/INSERT. Any of them bypasses the WriteTX and zz
// helper checks, so handlers.go files must not call them at all
// (read-only lookups go through ReadTX + zz helpers).
var sqlitexExecNames = map[string]bool{
	"PrepareTransientFS": true,
	"Exec":               true,
	"Execute":            true,
	"ExecFS":             true,
	"ExecuteFS":          true,
	"ExecTransient":      true,
	"ExecuteTransient":   true,
	"ExecTransientFS":    true,
	"ExecuteTransientFS": true,
	"ExecScript":         true,
	"ExecuteScript":      true,
	"ExecScriptFS":       true,
	"ExecuteScriptFS":    true,
}

// rawPrepNames lists the statement-preparation method names on
// *sqlite.Conn (zombiezen.com/go/sqlite) that turn a caller-supplied
// SQL string into an executable *sqlite.Stmt: Conn.Prep, Conn.Prepare
// and Conn.PrepareTransient. A prepared statement can carry any SQL,
// so handlers.go files must not call them at all — the generated zz
// writers use exactly this preparation-plus-Step() path
// (internal/db/zz/apply_item_deleted.go), and raw preparation in a
// handler would bypass the WriteTX / zz / sqlitex-exec checks above.
// (sqlitex.PrepareTransientFS is a package-level function in sqlitex,
// not a Conn method, and is governed by the sqlitex exec names above.)
var rawPrepNames = map[string]bool{
	"Prep":             true,
	"Prepare":          true,
	"PrepareTransient": true,
}

// isRawPrepName reports whether sel is a raw statement-preparation
// method name (see rawPrepNames).
func isRawPrepName(sel string) bool {
	return rawPrepNames[sel]
}

// isTrueLiteral reports whether expr is the boolean literal true (an
// unresolved predeclared identifier, not a local shadowing it).
func isTrueLiteral(expr ast.Expr) bool {
	id, ok := expr.(*ast.Ident)
	return ok && id.Name == "true" && id.Obj == nil
}

// isWritableOpenBlobCall reports whether call is a writable SQLite
// OpenBlob invocation: Conn.OpenBlob(dbn, table, column string,
// row int64, write bool) with the write argument the literal true
// (the method-expression form ((*sqlite.Conn).OpenBlob(conn, ...))
// passes the receiver as an extra first argument). A writable blob
// handle mutates the read table directly, so handlers.go must not
// open one; a read-only OpenBlob (write=false) stays allowed. Only
// the literal true is flagged — a computed boolean is not statically
// a write, matching the precision-first raw-prep checks below. A bare
// OpenBlob method value carries no write argument, so it is not
// flagged by forbiddenValueName. Tradeoff: the five-argument form
// is receiver-blind — any OpenBlob(a, b, c, d, true) is flagged,
// including a hypothetical non-SQLite Service.OpenBlob with the
// same shape, because telling receivers apart reliably needs
// go/types information this zero-dependency AST check deliberately
// avoids (filtering on receiver variable names such as tx would
// let a renamed *sqlite.Conn bypass it). No current handler calls
// OpenBlob; if a legitimate same-shaped method appears, revisit
// with type information rather than weakening the check.
func isWritableOpenBlobCall(call *ast.CallExpr, sel *ast.SelectorExpr, dotSQLite bool, sqliteAliases map[string]bool) bool {
	if sel.Sel.Name != "OpenBlob" {
		return false
	}
	if len(call.Args) == 5 && isTrueLiteral(call.Args[4]) {
		return true
	}
	return len(call.Args) == 6 && isMethodExpressionReceiver(sel.X, dotSQLite, sqliteAliases) && isTrueLiteral(call.Args[5])
}

// isMutatingZZStmtTypeName reports whether name is a generated zz
// prepared-statement type (<Helper>Stmt) whose constructor
// <Helper> is a mutating zz helper (see isZZMutatingConstructor),
// e.g. ApplyItemDeletedStmt. Read-only statement types
// (GetUserByIdStmt, ListItemsStmt, ...) return false.
func isMutatingZZStmtTypeName(name string) bool {
	base, ok := strings.CutSuffix(name, "Stmt")
	return ok && isZZMutatingConstructor(base)
}

// zzMutatingStmtType reports whether expr names a mutating zz
// prepared-statement type (see isMutatingZZStmtTypeName) accessed
// through the zz import (zz.ApplyItemDeletedStmt, or the bare
// ApplyItemDeletedStmt under a zz dot-import), returning the type
// name as written. The zz qualifier must be unresolved (Obj ==
// nil) so a local shadowing the import name is not attributed.
func zzMutatingStmtType(expr ast.Expr, zzAliases map[string]bool, dotZZ bool) (string, bool) {
	switch x := expr.(type) {
	case *ast.StarExpr:
		return zzMutatingStmtType(x.X, zzAliases, dotZZ)
	case *ast.ParenExpr:
		return zzMutatingStmtType(x.X, zzAliases, dotZZ)
	case *ast.SelectorExpr:
		id, ok := x.X.(*ast.Ident)
		if ok && id.Obj == nil && zzAliases[id.Name] && isMutatingZZStmtTypeName(x.Sel.Name) {
			return id.Name + "." + x.Sel.Name, true
		}
	case *ast.Ident:
		if dotZZ && x.Obj == nil && isMutatingZZStmtTypeName(x.Name) {
			return x.Name, true
		}
	}
	return "", false
}

// mutStmtTracking is the set of values known to be bound to a
// mutating zz prepared-statement type (<Helper>Stmt whose
// constructor <Helper> is mutating, see isMutatingZZStmtTypeName)
// in a handlers.go file. Calling Run on such a value executes the
// write even when the statement was prepared elsewhere
// (internal/db/zz/apply_item_deleted.go), so the handler check
// forbids Run calls (and Run method-value captures) on tracked
// values. Read-only statement types are never tracked, so their
// Run calls stay allowed.
//
// Tracking is declaration-scoped, not name-scoped: byDeclPos is
// keyed by the *ast.Object declaration position of the specific
// variable (parameter, receiver, explicitly typed local, or a
// local assigned from a tracked value), and fieldsByOwner is
// keyed by the declaring struct type. Two struct types may reuse
// a field name with different statement types (Writer.stmt
// mutating, Reader.stmt read-only); matching by name alone would
// flag the read-only call. byName is only a fallback for
// references whose declaration is not visible in the parsed file
// (unresolved identifiers and receivers of unknown type).
type mutStmtTracking struct {
	byDeclPos         map[token.Pos]string
	byName            map[string]string
	fieldsByOwner     map[string]map[string]string
	fieldTypesByOwner map[string]map[string]string
	promotedByOwner   map[string]string
	varTypeByDeclPos  map[token.Pos]string
}

func newMutStmtTracking() *mutStmtTracking {
	return &mutStmtTracking{
		byDeclPos:         map[token.Pos]string{},
		byName:            map[string]string{},
		fieldsByOwner:     map[string]map[string]string{},
		fieldTypesByOwner: map[string]map[string]string{},
		promotedByOwner:   map[string]string{},
		varTypeByDeclPos:  map[token.Pos]string{},
	}
}

// baseZZTypeName returns the unqualified type name denoted by
// expr (*Writer -> Writer, zz.Writer -> Writer, Writer -> Writer,
// *zz.ApplyItemDeletedStmt -> ApplyItemDeletedStmt).
func baseZZTypeName(expr ast.Expr) string {
	switch x := expr.(type) {
	case *ast.StarExpr:
		return baseZZTypeName(x.X)
	case *ast.ParenExpr:
		return baseZZTypeName(x.X)
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return x.Sel.Name
	case *ast.IndexExpr:
		return baseZZTypeName(x.X)
	case *ast.IndexListExpr:
		return baseZZTypeName(x.X)
	}
	return ""
}

func declPosOf(id *ast.Ident) token.Pos {
	if id.Obj != nil {
		return id.Obj.Pos()
	}
	return id.Pos()
}

// recordStructField records one struct field of the named struct
// type owner in trk: its declared type (for resolving nested
// receivers) and, when it is a mutating zz statement field, its
// statement type under fieldsByOwner. Embedded fields have no
// Names; they are recorded under their type name, and a mutating
// embedded statement also registers a promoted Run for owner.
func recordStructField(trk *mutStmtTracking, owner string, field *ast.Field, zzAliases map[string]bool, dotZZ bool) {
	if trk.fieldTypesByOwner[owner] == nil {
		trk.fieldTypesByOwner[owner] = map[string]string{}
	}
	typeName, isMut := zzMutatingStmtType(field.Type, zzAliases, dotZZ)
	base := baseZZTypeName(field.Type)
	if len(field.Names) == 0 {
		if base == "" {
			return
		}
		trk.fieldTypesByOwner[owner][base] = base
		if isMut {
			if trk.fieldsByOwner[owner] == nil {
				trk.fieldsByOwner[owner] = map[string]string{}
			}
			trk.fieldsByOwner[owner][base] = typeName
			trk.promotedByOwner[owner] = typeName
			if _, ok := trk.byName[base]; !ok {
				trk.byName[base] = typeName
			}
		}
		return
	}
	for _, name := range field.Names {
		trk.fieldTypesByOwner[owner][name.Name] = base
		if isMut {
			if trk.fieldsByOwner[owner] == nil {
				trk.fieldsByOwner[owner] = map[string]string{}
			}
			trk.fieldsByOwner[owner][name.Name] = typeName
			if _, ok := trk.byName[name.Name]; !ok {
				trk.byName[name.Name] = typeName
			}
		}
	}
}

// collectStructFields records the fields of every named struct
// type in f under its declaring type, plus a name-only fallback
// for anonymous struct fields.
func collectStructFields(f *ast.File, zzAliases map[string]bool, dotZZ bool, trk *mutStmtTracking) {
	ast.Inspect(f, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.TypeSpec:
			if st, ok := node.Type.(*ast.StructType); ok && st.Fields != nil {
				for _, field := range st.Fields.List {
					recordStructField(trk, node.Name.Name, field, zzAliases, dotZZ)
				}
			}
		case *ast.StructType:
			if node.Fields != nil {
				for _, field := range node.Fields.List {
					typeName, ok := zzMutatingStmtType(field.Type, zzAliases, dotZZ)
					if !ok {
						continue
					}
					if len(field.Names) > 0 {
						for _, nm := range field.Names {
							if _, exists := trk.byName[nm.Name]; !exists {
								trk.byName[nm.Name] = typeName
							}
						}
					} else if base := baseZZTypeName(field.Type); base != "" {
						if _, exists := trk.byName[base]; !exists {
							trk.byName[base] = typeName
						}
					}
				}
			}
		}
		return true
	})
}

// collectParamsReceivers records, per declaration, the declared
// type of every function parameter and method receiver in f, and
// tracks those declared with a mutating zz statement type.
func collectParamsReceivers(f *ast.File, zzAliases map[string]bool, dotZZ bool, trk *mutStmtTracking) {
	record := func(field *ast.Field) {
		base := baseZZTypeName(field.Type)
		typeName, isMut := zzMutatingStmtType(field.Type, zzAliases, dotZZ)
		for _, nm := range field.Names {
			pos := declPosOf(nm)
			if base != "" {
				trk.varTypeByDeclPos[pos] = base
			}
			if isMut {
				trk.byDeclPos[pos] = typeName
			}
		}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.FuncDecl:
			if node.Recv != nil {
				for _, field := range node.Recv.List {
					record(field)
				}
			}
		case *ast.FuncType:
			if node.Params != nil {
				for _, field := range node.Params.List {
					record(field)
				}
			}
		}
		return true
	})
}

// propagateMutStmtAssignment records pos (a variable declaration)
// as bound to a mutating zz statement type when rhs denotes a
// tracked value, and propagates the declared type of rhs for
// receiver resolution. It reports whether trk changed.
func propagateMutStmtAssignment(trk *mutStmtTracking, pos token.Pos, rhs ast.Expr) bool {
	changed := false
	if typeName, ok := mutStmtReceiverName(rhs, trk); ok && trk.byDeclPos[pos] != typeName {
		trk.byDeclPos[pos] = typeName
		changed = true
	}
	if base := ownerTypeOf(rhs, trk); base != "" && trk.varTypeByDeclPos[pos] != base {
		trk.varTypeByDeclPos[pos] = base
		changed = true
	}
	return changed
}

// collectLocals tracks explicitly typed local variables
// (var s *zz.ApplyItemDeletedStmt = prepared()) and propagates
// tracked statement types through simple assignments
// (s := h.del, s2 := s, var s = h.del, ...). It iterates to a
// fixpoint so assignment chains resolve regardless of order.
func collectLocals(f *ast.File, zzAliases map[string]bool, dotZZ bool, trk *mutStmtTracking) {
	for iter := 0; iter < 100; iter++ {
		changed := false
		ast.Inspect(f, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.ValueSpec:
				var mutType string
				var isMut bool
				var base string
				if node.Type != nil {
					mutType, isMut = zzMutatingStmtType(node.Type, zzAliases, dotZZ)
					base = baseZZTypeName(node.Type)
				}
				for i, nm := range node.Names {
					if nm.Name == "_" {
						continue
					}
					pos := declPosOf(nm)
					if isMut && trk.byDeclPos[pos] != mutType {
						trk.byDeclPos[pos] = mutType
						changed = true
					}
					if base != "" && trk.varTypeByDeclPos[pos] != base {
						trk.varTypeByDeclPos[pos] = base
						changed = true
					}
					if node.Type == nil && i < len(node.Values) {
						if propagateMutStmtAssignment(trk, pos, node.Values[i]) {
							changed = true
						}
					}
				}
			case *ast.AssignStmt:
				if node.Tok != token.DEFINE && node.Tok != token.ASSIGN {
					return true
				}
				if len(node.Lhs) != len(node.Rhs) {
					return true
				}
				for i, lhs := range node.Lhs {
					id, ok := lhs.(*ast.Ident)
					if !ok || id.Name == "_" {
						continue
					}
					if propagateMutStmtAssignment(trk, declPosOf(id), node.Rhs[i]) {
						changed = true
					}
				}
			}
			return true
		})
		if !changed {
			break
		}
	}
}

// mutatingZZStmtVars collects the values bound to mutating zz
// prepared-statement types in f: struct fields (keyed by
// declaring type, including embedded fields), function
// parameters and receivers (keyed by declaration), explicitly
// typed locals, and locals assigned from tracked values. A
// mutating statement prepared elsewhere (constructor call in a
// service file) and handed to a handler as a parameter or struct
// field would otherwise pass stmt.Run(p) unchecked: Run is not a
// forbidden name and <Helper>Stmt type references stay allowed,
// yet the generated Run executes the write (see
// internal/db/zz/apply_item_deleted.go). Fields declared in
// sibling files of the same package are added by the caller via
// packageMutatingZZStmtFields. Read-only statement types are
// never tracked, so their Run calls stay allowed.
func mutatingZZStmtVars(f *ast.File, zzAliases map[string]bool, dotZZ bool) *mutStmtTracking {
	trk := newMutStmtTracking()
	collectStructFields(f, zzAliases, dotZZ, trk)
	collectParamsReceivers(f, zzAliases, dotZZ, trk)
	collectLocals(f, zzAliases, dotZZ, trk)
	return trk
}

// packageMutatingZZStmtFields returns the mutating zz
// prepared-statement struct fields declared in the non-test .go
// files in dir (one package), keyed by declaring type, so a
// field declared in e.g. service.go is tracked when handlers.go
// in the same package calls Run on it (h.stmt.Run(p)). Function
// parameters of sibling files are not included: they are not
// reachable from handlers.go.
func packageMutatingZZStmtFields(fset *token.FileSet, dir string) (*mutStmtTracking, error) {
	trk := newMutStmtTracking()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, e.Name()), nil, 0)
		if err != nil {
			return nil, err
		}
		zzAliases, dotZZ := zzImportAliases(f)
		collectStructFields(f, zzAliases, dotZZ, trk)
	}
	return trk, nil
}

// mergeMutStmtTracking merges src into dst (first entry wins).
func mergeMutStmtTracking(dst, src *mutStmtTracking) {
	for k, v := range src.byDeclPos {
		if _, ok := dst.byDeclPos[k]; !ok {
			dst.byDeclPos[k] = v
		}
	}
	for k, v := range src.byName {
		if _, ok := dst.byName[k]; !ok {
			dst.byName[k] = v
		}
	}
	for k, v := range src.varTypeByDeclPos {
		if _, ok := dst.varTypeByDeclPos[k]; !ok {
			dst.varTypeByDeclPos[k] = v
		}
	}
	for k, v := range src.promotedByOwner {
		if _, ok := dst.promotedByOwner[k]; !ok {
			dst.promotedByOwner[k] = v
		}
	}
	for owner, m := range src.fieldsByOwner {
		if dst.fieldsByOwner[owner] == nil {
			dst.fieldsByOwner[owner] = map[string]string{}
		}
		for k, v := range m {
			if _, ok := dst.fieldsByOwner[owner][k]; !ok {
				dst.fieldsByOwner[owner][k] = v
			}
		}
	}
	for owner, m := range src.fieldTypesByOwner {
		if dst.fieldTypesByOwner[owner] == nil {
			dst.fieldTypesByOwner[owner] = map[string]string{}
		}
		for k, v := range m {
			if _, ok := dst.fieldTypesByOwner[owner][k]; !ok {
				dst.fieldTypesByOwner[owner][k] = v
			}
		}
	}
}

// ownerTypeOf returns the declared struct type name of the value
// denoted by expr when it can be determined syntactically from
// tracked declarations (a receiver or parameter of known type, a
// local with a known type, a composite literal, or a field whose
// declaring type is known). It returns "" when unknown.
func ownerTypeOf(expr ast.Expr, trk *mutStmtTracking) string {
	switch x := expr.(type) {
	case *ast.Ident:
		if x.Obj != nil {
			return trk.varTypeByDeclPos[x.Obj.Pos()]
		}
	case *ast.SelectorExpr:
		owner := ownerTypeOf(x.X, trk)
		if owner == "" {
			return ""
		}
		if m, ok := trk.fieldTypesByOwner[owner]; ok {
			return m[x.Sel.Name]
		}
	case *ast.StarExpr:
		return ownerTypeOf(x.X, trk)
	case *ast.ParenExpr:
		return ownerTypeOf(x.X, trk)
	case *ast.CompositeLit:
		return baseZZTypeName(x.Type)
	}
	return ""
}

// mutStmtReceiverName returns the tracked mutating zz statement
// type name if expr denotes a tracked value (a tracked
// identifier, a field access h.stmt on a known mutating field,
// or a parenthesized/pointed form of those). Identifiers are
// matched by declaration, field accesses by the receiver's
// declared type: when the receiver type is known and the field
// is not a tracked mutating field of that type, the result is
// false even if another type has a same-named mutating field.
// The name-only fallback applies only when the declaration or
// receiver type is not visible in the parsed file. Tracking is
// by declared type (see mutatingZZStmtVars), never by receiver
// variable name alone: an undeclared or unrelated stmt.Run stays
// allowed.
func mutStmtReceiverName(expr ast.Expr, trk *mutStmtTracking) (string, bool) {
	switch x := expr.(type) {
	case *ast.Ident:
		if x.Obj != nil {
			name, ok := trk.byDeclPos[x.Obj.Pos()]
			return name, ok
		}
		name, ok := trk.byName[x.Name]
		return name, ok
	case *ast.SelectorExpr:
		if owner := ownerTypeOf(x.X, trk); owner != "" {
			if m, ok := trk.fieldsByOwner[owner]; ok {
				name, ok := m[x.Sel.Name]
				return name, ok
			}
			if _, known := trk.fieldTypesByOwner[owner]; known {
				return "", false
			}
			name, ok := trk.byName[x.Sel.Name]
			return name, ok
		}
		name, ok := trk.byName[x.Sel.Name]
		return name, ok
	case *ast.StarExpr:
		return mutStmtReceiverName(x.X, trk)
	case *ast.ParenExpr:
		return mutStmtReceiverName(x.X, trk)
	}
	return "", false
}

// mutStmtRunReceiverName is mutStmtReceiverName for the receiver
// of a Run call or Run method value: it additionally covers
// promoted calls (h.Run(p)) on a struct with an embedded
// mutating zz statement field.
func mutStmtRunReceiverName(expr ast.Expr, trk *mutStmtTracking) (string, bool) {
	if name, ok := mutStmtReceiverName(expr, trk); ok {
		return name, true
	}
	if owner := ownerTypeOf(expr, trk); owner != "" {
		if name, ok := trk.promotedByOwner[owner]; ok {
			return name, true
		}
	}
	return "", false
}

// sqlitexImportAliases returns the local names bound to
// zombiezen.com/go/sqlite/sqlitex in f (the default "sqlitex" when
// unaliased) and whether sqlitex is dot-imported.
func sqlitexImportAliases(f *ast.File) (map[string]bool, bool) {
	aliases := map[string]bool{}
	dot := false
	for _, imp := range f.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil || path != "zombiezen.com/go/sqlite/sqlitex" {
			continue
		}
		if imp.Name == nil {
			aliases["sqlitex"] = true
		} else if imp.Name.Name == "." {
			dot = true
		} else if imp.Name.Name != "_" {
			aliases[imp.Name.Name] = true
		}
	}
	return aliases, dot
}

// sqliteImportAliases returns the local names bound to
// zombiezen.com/go/sqlite in f (the default "sqlite" when unaliased) and
// whether sqlite is dot-imported.
func sqliteImportAliases(f *ast.File) (map[string]bool, bool) {
	aliases := map[string]bool{}
	dot := false
	for _, imp := range f.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil || path != "zombiezen.com/go/sqlite" {
			continue
		}
		if imp.Name == nil {
			aliases["sqlite"] = true
		} else if imp.Name.Name == "." {
			dot = true
		} else if imp.Name.Name != "_" {
			aliases[imp.Name.Name] = true
		}
	}
	return aliases, dot
}

// zzExportedFuncNames returns the exported top-level function names
// declared in dir (the generated zz package), or nil if dir cannot be
// read. It lets the dot-import check attribute a bare identifier to zz
// only when zz actually exports that name, instead of matching any
// verb-prefixed name from another dot-imported package.
func zzExportedFuncNames(dir string) map[string]bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	names := map[string]bool{}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, e.Name()), nil, 0)
		if err != nil {
			continue
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !fn.Name.IsExported() {
				continue
			}
			names[fn.Name.Name] = true
		}
	}
	if len(names) == 0 {
		return nil
	}
	return names
}

// isDotImportedZZMutating reports whether a bare identifier under a zz
// dot-import is a mutating zz helper. When zzNames is known (loaded
// from the zz package sources) the name must be an actual zz export
// passing the mutating classifier, so lookalikes from other
// dot-imported packages (e.g. strings.TrimSpace next to a dot-imported
// zz) stay allowed. When zzNames is nil (zz sources unavailable, as in
// isolated unit probes) it falls back to the prefix classifier alone.
func isDotImportedZZMutating(name string, zzNames map[string]bool) bool {
	if zzNames != nil && !zzNames[name] {
		return false
	}
	return isZZMutatingConstructor(name)
}

// isSQLiteXExecName reports whether sel is a raw sqlitex execution entry
// point (see sqlitexExecNames).
func isSQLiteXExecName(sel string) bool {
	return sqlitexExecNames[sel]
}

// zzImportAliases returns the local names bound to
// ritastar/internal/db/zz in f (the default "zz" when unaliased) and
// whether zz is dot-imported (calls then appear as plain identifiers).
func zzImportAliases(f *ast.File) (map[string]bool, bool) {
	aliases := map[string]bool{}
	dot := false
	for _, imp := range f.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil || p != "ritastar/internal/db/zz" {
			continue
		}
		if imp.Name == nil {
			aliases["zz"] = true
		} else if imp.Name.Name == "." {
			dot = true
		} else if imp.Name.Name != "_" {
			aliases[imp.Name.Name] = true
		}
	}
	return aliases, dot
}

// isMethodExpressionReceiver reports whether expr has the shape of
// the receiver of a Go method expression: a parenthesized and/or
// pointer type ((*sqlite.Conn), (*Conn)) or a qualified type name
// (sqlite.Conn, where the qualifier must resolve to the imported
// sqlite package). A method-expression call ((*sqlite.Conn).Prep(tx,
// q)) passes the receiver explicitly, so it has one more argument
// than the corresponding method call (tx.Prep(q)). A bare Conn
// identifier counts only when sqlite is dot-imported (dotSQLite) and
// the identifier is unresolved (Obj == nil): with
// . "zombiezen.com/go/sqlite", (*Conn).Prep(tx, q) is the sqlite.Conn
// method expression, while (*Service).Prepare on an unrelated local
// type must not be treated as one.
func isMethodExpressionReceiver(expr ast.Expr, dotSQLite bool, sqliteAliases map[string]bool) bool {
	switch x := expr.(type) {
	case *ast.ParenExpr:
		return isMethodExpressionReceiver(x.X, dotSQLite, sqliteAliases)
	case *ast.StarExpr:
		return isMethodExpressionReceiver(x.X, dotSQLite, sqliteAliases)
	case *ast.SelectorExpr:
		// Qualified type name (sqlite.Conn / alias.Conn): only a
		// selector whose base is the unresolved sqlite import name
		// counts. A nested selector such as h.service (an ordinary
		// value's field) in h.service.Prepare(a, b) must not be
		// treated as a method-expression receiver.
		id, ok := x.X.(*ast.Ident)
		return ok && id.Obj == nil && sqliteAliases[id.Name] && x.Sel.Name == "Conn"
	case *ast.Ident:
		return dotSQLite && x.Name == "Conn" && x.Obj == nil
	}
	return false
}

// forbiddenHandlerCallName returns the offending helper name if call
// is a forbidden SQLite write in a handlers.go file: a WriteTX /
// Once<Verb>* selector call anywhere, or a mutating zz constructor
// accessed through the zz import (including prepared-statement
// constructors whose Run executes the write), or a raw
// statement-preparation call (tx.Prep / tx.Prepare /
// tx.PrepareTransient on a *sqlite.Conn) anywhere. The raw-prep
// check requires exactly one argument (each Conn preparation method
// takes a single query string), so unrelated Prep/Prepare/
// PrepareTransient calls with other argument counts stay allowed.
// The zz/sqlitex receiver checks require an unresolved receiver
// (Obj == nil): a local variable shadowing the import name (e.g.
// zz := new(strings.Builder); zz.Reset()) is not the import.
// The method-expression form ((*sqlite.Conn).Prep(tx, q)) is also
// forbidden: its explicit receiver makes the call take two
// arguments, recognized via isMethodExpressionReceiver. Method-value
// references to raw-prep names remain forbidden via
// forbiddenValueName. A writable OpenBlob call (write argument the
// literal true, see isWritableOpenBlobCall) is likewise forbidden.
// A Run call on a value declared with a mutating zz
// prepared-statement type (parameter or struct field, see
// mutatingZZStmtVars) is likewise forbidden: the generated Run
// executes the write even when the statement was prepared
// elsewhere.
func forbiddenHandlerCallName(call *ast.CallExpr, zzAliases map[string]bool, dotZZ bool, sqlitexAliases map[string]bool, dotSQLiteX bool, dotSQLite bool, sqliteAliases map[string]bool, zzNames map[string]bool, mutStmtVars *mutStmtTracking) (string, bool) {
	switch fun := call.Fun.(type) {
	case *ast.SelectorExpr:
		if isWriteHelperCall(fun.Sel.Name) {
			return fun.Sel.Name, true
		}
		if id, ok := fun.X.(*ast.Ident); ok && id.Obj == nil && zzAliases[id.Name] && isZZMutatingConstructor(fun.Sel.Name) {
			return fun.Sel.Name, true
		}
		if id, ok := fun.X.(*ast.Ident); ok && id.Obj == nil && sqlitexAliases[id.Name] && isSQLiteXExecName(fun.Sel.Name) {
			return "sqlitex." + fun.Sel.Name, true
		}
		if isRawPrepName(fun.Sel.Name) && len(call.Args) == 1 {
			return fun.Sel.Name, true
		}
		if isRawPrepName(fun.Sel.Name) && len(call.Args) == 2 && isMethodExpressionReceiver(fun.X, dotSQLite, sqliteAliases) {
			return fun.Sel.Name, true
		}
		if isWritableOpenBlobCall(call, fun, dotSQLite, sqliteAliases) {
			return "OpenBlob", true
		}
		if fun.Sel.Name == "Run" {
			if name, ok := mutStmtRunReceiverName(fun.X, mutStmtVars); ok {
				return name, true
			}
		}
	case *ast.Ident:
		if fun.Obj != nil {
			return "", false
		}
		if dotZZ && isDotImportedZZMutating(fun.Name, zzNames) {
			return fun.Name, true
		}
		if dotSQLiteX && isSQLiteXExecName(fun.Name) {
			return "sqlitex." + fun.Name, true
		}
	}
	return "", false
}

// declarationNamePos collects the positions of identifiers that
// declare a name rather than reference one: function/method
// declaration names, struct/interface field names and function
// parameter names (*ast.Field), type/var declaration names, and
// struct-literal field keys. A method declaration such as
// func (h *Handlers) CreateItem(...) is not a reference to a
// dot-imported zz helper even when its name matches a mutating
// constructor pattern, and a struct-literal key (T{CreateItem: 1})
// names a field, not a helper. Map/array literal keys are
// expressions (references), so keys in those literals are not
// collected. The bare-identifier pass skips these positions;
// genuine dot-imported captures and calls are still detected.
func declarationNamePos(f *ast.File) map[token.Pos]bool {
	pos := map[token.Pos]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.FuncDecl:
			if node.Name != nil {
				pos[node.Name.Pos()] = true
			}
		case *ast.Field:
			for _, name := range node.Names {
				pos[name.Pos()] = true
			}
		case *ast.TypeSpec:
			if node.Name != nil {
				pos[node.Name.Pos()] = true
			}
		case *ast.ValueSpec:
			for _, name := range node.Names {
				pos[name.Pos()] = true
			}
		case *ast.CompositeLit:
			switch node.Type.(type) {
			case *ast.MapType, *ast.ArrayType:
				// Keys here are index/key expressions, i.e. references.
			default:
				for _, elt := range node.Elts {
					if kv, ok := elt.(*ast.KeyValueExpr); ok {
						if id, ok := kv.Key.(*ast.Ident); ok {
							pos[id.Pos()] = true
						}
					}
				}
			}
		}
		return true
	})
	return pos
}

// forbiddenValueName returns the offending helper name if expr is a
// reference to a forbidden helper used as a value (a method value
// such as store.WriteTX or zz.ApplyItemDeleted, or a bare identifier
// under a dot-import, not a direct call). Read-only references
// (store.ReadTX, zz.GetUserById) and lookalike zz type references
// (zz.ItemModel, <Helper>Params) return false. When sqlitex or zz is
// dot-imported, a captured helper
// (run := Execute; run(tx, ...)) is a plain *ast.Ident, not a selector,
// so the selector pass alone misses it. Identifiers resolving to a
// local declaration (Obj != nil: parameters, := bindings, ...) are
// shadowed locals, not dot-imported helpers, and are skipped. Generated
// zz type names stay allowed via isZZMutatingConstructor.
// The zz/sqlitex selector checks likewise require an unresolved
// receiver (Obj == nil), so a local shadowing the import name
// (reset := zz.Reset on a local zz) is not flagged.
func forbiddenValueName(expr ast.Expr, zzAliases map[string]bool, dotZZ bool, sqlitexAliases map[string]bool, dotSQLiteX bool, zzNames map[string]bool, mutStmtVars *mutStmtTracking) (string, bool) {
	if id, ok := expr.(*ast.Ident); ok {
		if id.Obj != nil {
			return "", false
		}
		if dotZZ && isDotImportedZZMutating(id.Name, zzNames) {
			return id.Name, true
		}
		if dotSQLiteX && isSQLiteXExecName(id.Name) {
			return "sqlitex." + id.Name, true
		}
		return "", false
	}
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	if isWriteHelperCall(sel.Sel.Name) {
		return sel.Sel.Name, true
	}
	if id, ok := sel.X.(*ast.Ident); ok && id.Obj == nil && zzAliases[id.Name] && isZZMutatingConstructor(sel.Sel.Name) {
		return sel.Sel.Name, true
	}
	if id, ok := sel.X.(*ast.Ident); ok && id.Obj == nil && sqlitexAliases[id.Name] && isSQLiteXExecName(sel.Sel.Name) {
		return "sqlitex." + sel.Sel.Name, true
	}
	if isRawPrepName(sel.Sel.Name) {
		return sel.Sel.Name, true
	}
	if sel.Sel.Name == "Run" {
		if name, ok := mutStmtRunReceiverName(sel.X, mutStmtVars); ok {
			return name, true
		}
	}
	return "", false
}

// methodValueAliases collects local names bound to a forbidden helper
// through a method-value assignment in f (write := store.WriteTX,
// var f = zz.ApplyItemDeleted, write, other := store.WriteTX, ...).
// Only straightforward := / var bindings whose right-hand side is a
// single forbidden selector reference are tracked; multi-value calls
// and reassignment after binding are out of scope for this syntactic
// check. A later call through an alias (write(ctx, fn)) is then
// flagged exactly like the direct call.
func methodValueAliases(f *ast.File, zzAliases map[string]bool, sqlitexAliases map[string]bool, dotZZ bool, dotSQLiteX bool, zzNames map[string]bool, mutStmtVars *mutStmtTracking) map[string]string {
	aliases := map[string]string{}
	ast.Inspect(f, func(n ast.Node) bool {
		switch stmt := n.(type) {
		case *ast.AssignStmt:
			if stmt.Tok != token.DEFINE && stmt.Tok != token.ASSIGN {
				return true
			}
			if len(stmt.Lhs) != len(stmt.Rhs) {
				return true
			}
			for i, lhs := range stmt.Lhs {
				id, ok := lhs.(*ast.Ident)
				if !ok || id.Name == "_" {
					continue
				}
				if name, bad := forbiddenValueName(stmt.Rhs[i], zzAliases, dotZZ, sqlitexAliases, dotSQLiteX, zzNames, mutStmtVars); bad {
					aliases[id.Name] = name
				}
			}
		case *ast.ValueSpec:
			if len(stmt.Names) != len(stmt.Values) {
				return true
			}
			for i, nameIdent := range stmt.Names {
				if nameIdent.Name == "_" {
					continue
				}
				if name, bad := forbiddenValueName(stmt.Values[i], zzAliases, dotZZ, sqlitexAliases, dotSQLiteX, zzNames, mutStmtVars); bad {
					aliases[nameIdent.Name] = name
				}
			}
		}
		return true
	})
	return aliases
}

// forbiddenHandlerSelector returns the offending helper name if node
// is a forbidden method-value reference: a bare selector naming a
// forbidden helper (store.WriteTX passed as a value, zz.ApplyItemDeleted
// captured in a closure, ...). Direct calls are handled by
// forbiddenHandlerCallName and are excluded here so each violation is
// reported once. Parent pointers are not available during ast.Inspect,
// so TestHandlersNeverCallSQLiteWrites collects direct-call selector
// positions first and excludes them.
func forbiddenHandlerSelector(expr ast.Expr, zzAliases map[string]bool, sqlitexAliases map[string]bool, dotZZ bool, dotSQLiteX bool, zzNames map[string]bool, mutStmtVars *mutStmtTracking) (string, bool) {
	return forbiddenValueName(expr, zzAliases, dotZZ, sqlitexAliases, dotSQLiteX, zzNames, mutStmtVars)
}

// TestHandlersNeverCallSQLiteWrites enforces invariant 2: handlers.go
// files inside internal/features/* must not call SQLite write helpers
// (WriteTX, WriteBatchTX, zz.OnceApply*/OnceCreate*/OnceAppend*/
// OnceDelete*/OnceReset* and other mutating Once* helpers). Read-only
// lookups such as ReadTX + zz.OnceGetUserById remain allowed. Writes
// belong in service.go behind rita commands (es.Decide) — see AGENTS.md
// invariant 1 (CQRS Write vs. Read Separation).
//
// The check is AST-based: it flags actual selector calls (x.Name(...))
// and method-value references (write := store.WriteTX; write(...), or a
// bare store.WriteTX passed as a value) rather than comments or string
// literals mentioning the helpers.
func TestHandlersNeverCallSQLiteWrites(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	featuresDir := filepath.Join(root, "internal", "features")
	fset := token.NewFileSet()

	var handlerFiles []string
	err := filepath.WalkDir(featuresDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if d.Name() == "handlers.go" {
			handlerFiles = append(handlerFiles, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("archtest: walk features: %v", err)
	}
	sort.Strings(handlerFiles)
	if len(handlerFiles) == 0 {
		t.Fatalf("archtest: no handlers.go files found under %s — invariant 2 would be vacuous", featuresDir)
	}

	for _, absPath := range handlerFiles {
		f, err := parser.ParseFile(fset, absPath, nil, 0)
		if err != nil {
			t.Fatalf("archtest: parse %s: %v", absPath, err)
		}
		zzAliases, dotZZ := zzImportAliases(f)
		sqlitexAliases, dotSQLiteX := sqlitexImportAliases(f)
		sqliteAliases, dotSQLite := sqliteImportAliases(f)
		zzNames := zzExportedFuncNames(filepath.Join(repoRoot(t), "internal", "db", "zz"))
		mutStmtVars := mutatingZZStmtVars(f, zzAliases, dotZZ)
		// Fields declared in sibling files of this package (e.g. a
		// *zz.ApplyItemDeletedStmt field in service.go) are tracked
		// too, so h.stmt.Run(p) in handlers.go is caught.
		pkgFields, err := packageMutatingZZStmtFields(fset, filepath.Dir(absPath))
		if err != nil {
			t.Fatalf("archtest: package zz stmt fields for %s: %v", relDisplay(root, absPath), err)
		}
		mergeMutStmtTracking(mutStmtVars, pkgFields)
		mvAliases := methodValueAliases(f, zzAliases, sqlitexAliases, dotZZ, dotSQLiteX, zzNames, mutStmtVars)
		// Positions of selector expressions already reported as direct
		// calls, so the method-value pass does not double-report them.
		directCallSelPos := map[token.Pos]bool{}
		directCallIdentPos := map[token.Pos]bool{}
		ast.Inspect(f, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
					directCallSelPos[sel.Pos()] = true
				}
				if id, ok := call.Fun.(*ast.Ident); ok {
					directCallIdentPos[id.Pos()] = true
				}
			}
			return true
		})
		// Positions of selector member names (SelectorExpr.Sel): ast.Inspect
		// visits a Sel identifier as a bare *ast.Ident, but it is a qualified
		// member reference (e.g. service.CreateItemWithAccount under a zz
		// dot-import), not an unqualified dot-imported capture, so the
		// bare-identifier pass below must skip it. Actual dot-imported
		// captures are still detected through forbiddenValueName.
		selMemberPos := map[token.Pos]bool{}
		ast.Inspect(f, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				selMemberPos[sel.Sel.Pos()] = true
			}
			return true
		})
		// Declaration names (method declarations such as
		// func (h *Handlers) CreateItem, struct-field keys, ...) are
		// not references to dot-imported helpers, so the
		// bare-identifier pass must skip them as well.
		declNamePos := declarationNamePos(f)
		ast.Inspect(f, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.CallExpr:
				if name, bad := forbiddenHandlerCallName(node, zzAliases, dotZZ, sqlitexAliases, dotSQLiteX, dotSQLite, sqliteAliases, zzNames, mutStmtVars); bad {
					pos := fset.Position(node.Pos())
					t.Errorf("%s:%d: call to %s: invariant violated — handlers.go must not call SQLite write helpers (WriteTX/WriteBatchTX/WriteWithoutTx/zz.OnceApply*/OnceCreate*/OnceAppend*/OnceDelete*/OnceReset*/zz.Apply*/zz.Create* prepared-statement constructors/sqlitex raw execution such as sqlitex.Execute); execute commands via the service (rita es.Decide) instead. Read-only ReadTX lookups remain allowed (AGENTS.md invariant 1)",
						relDisplay(root, absPath), pos.Line, name)
				} else if id, ok := node.Fun.(*ast.Ident); ok {
					if name, aliased := mvAliases[id.Name]; aliased {
						pos := fset.Position(node.Pos())
						t.Errorf("%s:%d: call to %s via method-value alias %q: invariant violated — handlers.go must not call SQLite write helpers (WriteTX/WriteBatchTX/WriteWithoutTx/zz.OnceApply*/OnceCreate*/OnceAppend*/OnceDelete*/OnceReset*/zz.Apply*/zz.Create* prepared-statement constructors/sqlitex raw execution such as sqlitex.Execute); execute commands via the service (rita es.Decide) instead. Read-only ReadTX lookups remain allowed (AGENTS.md invariant 1)",
							relDisplay(root, absPath), pos.Line, name, id.Name)
					}
				}
			case *ast.SelectorExpr:
				if directCallSelPos[node.Pos()] {
					return true
				}
				if name, bad := forbiddenHandlerSelector(node, zzAliases, sqlitexAliases, dotZZ, dotSQLiteX, zzNames, mutStmtVars); bad {
					pos := fset.Position(node.Pos())
					t.Errorf("%s:%d: method-value reference to %s: invariant violated — handlers.go must not reference SQLite write helpers (WriteTX/WriteBatchTX/WriteWithoutTx/zz.OnceApply*/OnceCreate*/OnceAppend*/OnceDelete*/OnceReset*/zz.Apply*/zz.Create* prepared-statement constructors/sqlitex raw execution such as sqlitex.Execute) even as a value; execute commands via the service (rita es.Decide) instead. Read-only ReadTX lookups remain allowed (AGENTS.md invariant 1)",
						relDisplay(root, absPath), pos.Line, name)
				}
			case *ast.Ident:
				if directCallIdentPos[node.Pos()] || selMemberPos[node.Pos()] || declNamePos[node.Pos()] {
					return true
				}
				if name, bad := forbiddenHandlerSelector(node, zzAliases, sqlitexAliases, dotZZ, dotSQLiteX, zzNames, mutStmtVars); bad {
					pos := fset.Position(node.Pos())
					t.Errorf("%s:%d: method-value reference to %s: invariant violated — handlers.go must not reference SQLite write helpers (WriteTX/WriteBatchTX/WriteWithoutTx/zz.OnceApply*/OnceCreate*/OnceAppend*/OnceDelete*/OnceReset*/zz.Apply*/zz.Create* prepared-statement constructors/sqlitex raw execution such as sqlitex.Execute) even as a value; execute commands via the service (rita es.Decide) instead. Read-only ReadTX lookups remain allowed (AGENTS.md invariant 1)",
						relDisplay(root, absPath), pos.Line, name)
				}
			}
			return true
		})
	}
}

// TestCompressionImportAllowlist enforces invariant 3: only
// internal/datastarstream and internal/middleware/compression.go may
// import github.com/CAFxX/httpcompression. SSE handlers must go through
// datastarstream so compression negotiation stays inside the SSE
// stream (wrapping an SSE handler with httpcompression would break
// flushing / double-compress).
func TestCompressionImportAllowlist(t *testing.T) {
	t.Parallel()
	root := repoRoot(t)
	fset := token.NewFileSet()
	const forbidden = "github.com/CAFxX/httpcompression"
	walkGoFiles(t, root, func(absPath string) {
		importer := importPathForFile(root, absPath)
		allowed := importer == "ritastar/internal/datastarstream" ||
			relDisplay(root, absPath) == "internal/middleware/compression.go"
		if allowed {
			return
		}
		for _, imp := range parseImports(t, fset, absPath) {
			if imp == forbidden || strings.HasPrefix(imp, forbidden+"/") {
				t.Errorf("%s (%s) imports %q: invariant violated — only internal/datastarstream and internal/middleware/compression.go may import %q (SSE compression invariant; route SSE through datastarstream.NewSSE instead of wrapping with httpcompression; see AGENTS.md)",
					relDisplay(root, absPath), importer, imp, imp)
			}
		}
	})
}

// TestEveryPOSTRouteHasLimitClass enforces invariant 4: walking
// router.InspectRoutes, every POST route except the explicitly
// allowlisted dev-only POST /reload must have a non-ClassExempt
// LimitPolicy classification (ClassifyRoute). The router is built in
// both dev and prod modes so dev-only routes are covered too; /reload
// only exists in dev mode and is the single allowlisted exception.
func TestEveryPOSTRouteHasLimitClass(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.DiscardHandler)

	build := func(env string) http.Handler {
		t.Helper()
		h, err := router.New(router.Options{
			Config:   config.Config{Env: env},
			BootID:   "boot-archtest",
			Board:    board.NewService(nil, nil, log),
			Auth:     auth.NewService(nil, log, auth.WithHashParams(auth.TestHashParams())),
			Sessions: scs.New(),
			Logger:   log,
		})
		if err != nil {
			t.Fatalf("archtest: router.New(env=%s): %v", env, err)
		}
		return h
	}

	// Explicit allowlist: dev-only routes exempt from limit
	// classification. Keep this list tiny and justified.
	allowlisted := map[string]string{
		"POST /reload": "dev-only hot-reload trigger (mountDevReload); loopback dev tooling, not a production mutation endpoint",
	}

	seenPOST := map[string]bool{}
	seenInProd := map[string]bool{}
	seenInDev := map[string]bool{}
	for _, env := range []string{string(config.EnvProd), string(config.EnvDev)} {
		routes, err := router.InspectRoutes(build(env))
		if err != nil {
			t.Fatalf("archtest: InspectRoutes(env=%s): %v", env, err)
		}
		for _, rt := range routes {
			if rt.Method != http.MethodPost {
				continue
			}
			key := rt.Method + " " + rt.Path
			seenPOST[key] = true
			if env == string(config.EnvProd) {
				seenInProd[key] = true
			} else {
				seenInDev[key] = true
			}
			// The allowlist exemption applies in dev only: a
			// production registration of an allowlisted route is a
			// failure (it would ship an unclassified mutation
			// endpoint), not an exemption.
			if _, ok := allowlisted[key]; ok && env == string(config.EnvDev) {
				continue
			}
			if rt.Class == middleware.ClassExempt {
				t.Errorf("route %s (env=%s) classifies as %v: invariant violated — every POST route except allowlisted dev-only /reload must have a non-ClassExempt limit classification; classify it in middleware.ClassifyRoute (internal/middleware/limits.go) (see AGENTS.md route limit classification)",
					key, env, rt.Class)
			}
		}
	}

	// Guard against a vacuous pass: the real mutation POSTs must have
	// been seen, and the allowlist entry must still exist in dev mode.
	for _, want := range []string{
		"POST /login",
		"POST /register",
		"POST /logout",
		"POST /board/items",
		"POST /board/replay",
		"POST /reload",
	} {
		if !seenPOST[want] {
			t.Errorf("archtest: expected POST route %q was not observed in InspectRoutes output (dev+prod); route table changed — update this guard and ClassifyRoute together", want)
		}
	}
	for key := range allowlisted {
		if seenInProd[key] {
			t.Errorf("archtest: allowlisted dev-only route %q is registered in production; the /reload exemption applies in dev only — remove the production registration or classify it in middleware.ClassifyRoute", key)
		}
		if !seenInDev[key] {
			t.Errorf("archtest: allowlisted route %q no longer exists in dev mode; remove it from the allowlist in internal/archtest/arch_test.go", key)
		}
	}
}

// TestZZWriteHelperClassifier pins the write-helper classifier so a
// future rename cannot silently widen/narrow invariant 2. Read-only
// helpers used by current handlers (OnceGetUserById) must stay allowed.
func TestZZWriteHelperClassifier(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"WriteTX", "WriteBatchTX", "WriteWithoutTx",
		"OnceApplyItemCreated", "OnceCreateUser", "OnceAppendEventLog",
		"OnceDeleteItem", "OnceResetProjectionCheckpoint",
		"OnceUpdateItem", "OnceUpsertItem", "OnceClearItems",
		"OnceCommitSession", "OnceSaveProjectionCheckpoint", "OnceTrimEventLog",
	} {
		if !isWriteHelperCall(name) {
			t.Errorf("isWriteHelperCall(%q) = false, want true (write helper)", name)
		}
	}
	for _, name := range []string{
		"ReadTX",
		"OnceGetUserById", "OnceGetUserByEmail",
		"OnceReadAllItems", "OnceCountUsers", "OnceListItems",
	} {
		if isWriteHelperCall(name) {
			t.Errorf("isWriteHelperCall(%q) = true, want false (read-only helper must remain allowed in handlers.go)", name)
		}
	}
	// Bare prepared-statement constructors accessed through zz are
	// mutating too: zz.ApplyItemDeleted(tx).Run(p) executes the same
	// DELETE as zz.OnceApplyItemDeleted(tx, p). Their read-only
	// counterparts must stay allowed.
	for _, name := range []string{
		"ApplyItemDeleted", "ApplyItemCreated", "CreateUser",
		"AppendEventLog", "DeleteItem", "ResetProjectionCheckpoint",
		"UpdateItem", "UpsertUser", "ClearItems",
		"CommitSession", "SaveProjectionCheckpoint", "TrimEventLog",
	} {
		if !isZZMutatingConstructor(name) {
			t.Errorf("isZZMutatingConstructor(%q) = false, want true (mutating zz constructor)", name)
		}
	}
	for _, name := range []string{
		"GetUserById", "GetUserByEmail", "ListItems",
		"FindSession", "CountUsers", "ReadAllItems",
	} {
		if isZZMutatingConstructor(name) {
			t.Errorf("isZZMutatingConstructor(%q) = true, want false (read-only zz constructor must remain allowed in handlers.go)", name)
		}
	}
	// Generated type names share verb prefixes with their constructors
	// (ApplyItemDeletedParams vs ApplyItemDeleted) but are types, not
	// functions: they must stay allowed so handlers can declare params.
	for _, name := range []string{
		"ApplyItemDeletedParams", "ApplyItemDeletedStmt",
		"OnceApplyItemDeletedParams", "CreateUserStmt", "ListActiveSessionsRes",
	} {
		if isZZMutatingConstructor(name) {
			t.Errorf("isZZMutatingConstructor(%q) = true, want false (generated zz type must remain allowed in handlers.go)", name)
		}
		if !isZZGeneratedTypeName(name) {
			t.Errorf("isZZGeneratedTypeName(%q) = false, want true (generated zz type)", name)
		}
	}
	for _, name := range []string{"ApplyItemDeleted", "OnceApplyItemDeleted", "GetUserById"} {
		if isZZGeneratedTypeName(name) {
			t.Errorf("isZZGeneratedTypeName(%q) = true, want false (generated zz function)", name)
		}
	}
}

// TestForbiddenHandlerMethodValues pins method-value detection for
// invariant 2: a forbidden helper captured as a value
// (write := store.WriteTX; write(ctx, fn)) or referenced bare
// (_ = store.WriteTX) is flagged exactly like the direct call, while
// read-only method values (ReadTX, zz.GetUserById) and zz type
// references (zz.ItemModel) stay allowed.
func TestForbiddenHandlerMethodValues(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		body string
		want []string
	}{
		{"direct WriteTX call", "store.WriteTX(ctx, fn)", []string{"WriteTX"}},
		{"direct WriteWithoutTx call", "store.WriteWithoutTx(ctx, fn)", []string{"WriteWithoutTx"}},
		{"method-value WriteWithoutTx bare reference", "func() { _ = store.WriteWithoutTx }()", []string{"WriteWithoutTx"}},
		{"method-value WriteTX invoked", "func() { write := store.WriteTX; _ = write(ctx, fn) }()", []string{"WriteTX", "WriteTX"}},
		{"method-value WriteTX bare reference", "func() { _ = store.WriteTX }()", []string{"WriteTX"}},
		{"direct ReadTX call", "store.ReadTX(ctx, fn)", nil},
		{"method-value ReadTX invoked", "func() { read := store.ReadTX; _ = read(ctx, fn) }()", nil},
		{"method-value zz mutating invoked", "func() { f := zz.ApplyItemDeleted; _ = f(tx) }()", []string{"ApplyItemDeleted", "ApplyItemDeleted"}},
		{"method-value zz one-shot invoked", "func() { f := zz.OnceApplyItemDeleted; _ = f(tx, p) }()", []string{"OnceApplyItemDeleted", "OnceApplyItemDeleted"}},
		{"method-value zz mutating bare", "func() { _ = zz.ApplyItemDeleted }()", []string{"ApplyItemDeleted"}},
		{"method-value zz read-only invoked", "func() { f := zz.GetUserById; _ = f(tx) }()", nil},
		{"zz type reference", "func() { _ = zz.ItemModel{} }()", nil},
		{"var method-value WriteTX", "func() { var write = store.WriteTX; _ = write(ctx, fn) }()", []string{"WriteTX", "WriteTX"}},
		{"zz Params type reference", "func(p zz.ApplyItemDeletedParams) { _ = p }", nil},
		{"zz Stmt type reference", "func() { var s *zz.ApplyItemDeletedStmt; _ = s }()", nil},
		{"mutating stmt param Run captured", "func(stmt *zz.ApplyItemDeletedStmt) { run := stmt.Run; _ = run(p) }", []string{"zz.ApplyItemDeletedStmt", "zz.ApplyItemDeletedStmt"}},
		{"read-only stmt param Run captured allowed", "func(stmt *zz.GetUserByIdStmt) { run := stmt.Run; _ = run() }", nil},
		{"zz Res type reference", "func() { _ = zz.ListActiveSessionsRes{} }()", nil},
		{"sqlitex Execute DELETE", "sqlitex.Execute(tx, \"DELETE FROM items\", nil)", []string{"sqlitex.Execute"}},
		{"sqlitex Exec DELETE", "sqlitex.Exec(tx, \"DELETE FROM items\", nil)", []string{"sqlitex.Exec"}},
		{"sqlitex method-value invoked", "func() { exec := sqlitex.Execute; _ = exec(tx, \"DELETE FROM items\", nil) }()", []string{"sqlitex.Execute", "sqlitex.Execute"}},
		{"sqlitex method-value bare", "func() { _ = sqlitex.Execute }()", []string{"sqlitex.Execute"}},
		{"raw prep method-value still flagged", "func() { _ = tx.Prep }()", []string{"Prep"}},
		{"method-value OpenBlob bare allowed", "func() { _ = tx.OpenBlob }()", nil},
		{"local zz shadow Reset call allowed", "func() { zz := new(strings.Builder); zz.Reset() }()", nil},
		{"local zz shadow Reset value allowed", "func() { zz := new(strings.Builder); reset := zz.Reset; _ = reset }()", nil},
		{"local sqlitex shadow Execute call allowed", "func() { sqlitex := fakeDB(); sqlitex.Execute(tx, \"DELETE FROM items\", nil) }()", nil},
		{"local sqlitex shadow Execute value allowed", "func() { sqlitex := fakeDB(); _ = sqlitex.Execute }()", nil},
		{"param zz shadow Reset allowed", "func(zz *strings.Builder) { zz.Reset() }", nil},
		{"import zz mutating still flagged control", "func() { _ = zz.ApplyItemDeleted }()", []string{"ApplyItemDeleted"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := "package probe\n\nimport (\n\"ritastar/internal/db/zz\"\n\"zombiezen.com/go/sqlite/sqlitex\"\n)\n\nvar _ = zz.ItemModel{}\n\nfunc probe() { _ = " + tc.body + " }\n"
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, "probe.go", src, 0)
			if err != nil {
				t.Fatalf("parse probe: %v", err)
			}
			zzAliases, dotZZ := zzImportAliases(f)
			sqlitexAliases, dotSQLiteX := sqlitexImportAliases(f)
			sqliteAliases, dotSQLite := sqliteImportAliases(f)
			zzNames := zzExportedFuncNames(filepath.Join(repoRoot(t), "internal", "db", "zz"))
			mutStmtVars := mutatingZZStmtVars(f, zzAliases, dotZZ)
			mvAliases := methodValueAliases(f, zzAliases, sqlitexAliases, dotZZ, dotSQLiteX, zzNames, mutStmtVars)
			directCallSelPos := map[token.Pos]bool{}
			ast.Inspect(f, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						directCallSelPos[sel.Pos()] = true
					}
				}
				return true
			})
			var got []string
			ast.Inspect(f, func(n ast.Node) bool {
				switch node := n.(type) {
				case *ast.CallExpr:
					if name, bad := forbiddenHandlerCallName(node, zzAliases, dotZZ, sqlitexAliases, dotSQLiteX, dotSQLite, sqliteAliases, zzNames, mutStmtVars); bad {
						got = append(got, name)
					} else if id, ok := node.Fun.(*ast.Ident); ok {
						if name, aliased := mvAliases[id.Name]; aliased {
							got = append(got, name)
						}
					}
				case *ast.SelectorExpr:
					if directCallSelPos[node.Pos()] {
						return true
					}
					if name, bad := forbiddenHandlerSelector(node, zzAliases, sqlitexAliases, dotZZ, dotSQLiteX, zzNames, mutStmtVars); bad {
						got = append(got, name)
					}
				}
				return true
			})
			if len(got) != len(tc.want) {
				t.Fatalf("forbidden = %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Errorf("forbidden %d = %q, want %q", i, got[i], tc.want[i])
				}
			}
		})
	}
}

// TestForbiddenHandlerDotImportCaptures covers helpers captured as
// plain identifiers under dot-imports: run := Execute (sqlitex) and
// w := OnceApplyItemDeleted (zz) are *ast.Ident values, not selectors,
// so they need the bare-identifier pass. Direct dot-imported calls
// must be reported once (call pass only), generated zz type names and
// shadowed locals (parameters / := bindings named like a helper) must
// stay allowed, and the same bare names without a dot-import are not
// attributed to sqlitex/zz.
func TestForbiddenHandlerDotImportCaptures(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		body  string
		dot   bool
		want  []string
		extra string
	}{
		{"sqlitex capture invoked", "func() { run := Execute; _ = run(tx, \"DELETE FROM items\", nil) }()", true, []string{"sqlitex.Execute", "sqlitex.Execute"}, ""},
		{"sqlitex bare reference", "func() { _ = Execute }()", true, []string{"sqlitex.Execute"}, ""},
		{"sqlitex direct call once", "Execute(tx, \"DELETE FROM items\", nil)", true, []string{"sqlitex.Execute"}, ""},
		{"zz capture invoked", "func() { w := OnceApplyItemDeleted; _ = w(tx, p) }()", true, []string{"OnceApplyItemDeleted", "OnceApplyItemDeleted"}, ""},
		{"zz bare reference", "func() { _ = ApplyItemDeleted }()", true, []string{"ApplyItemDeleted"}, ""},
		{"zz direct call once", "OnceApplyItemDeleted(tx, p)", true, []string{"OnceApplyItemDeleted"}, ""},
		{"zz Params type reference", "func() { _ = ApplyItemDeletedParams{} }()", true, nil, ""},
		{"local shadow named Execute", "func() { Execute := func() {}; run := Execute; _ = run }()", true, nil, ""},
		{"parameter shadow named Execute", "func(Execute int) int { run := Execute; _ = run; return Execute }", true, nil, ""},
		{"read-only zz capture allowed", "func() { g := GetUserById; _ = g(tx) }()", true, nil, ""},
		{"sqlitex PrepareTransientFS capture invoked", "func() { p := PrepareTransientFS; _ = p(tx) }()", true, []string{"sqlitex.PrepareTransientFS", "sqlitex.PrepareTransientFS"}, ""},
		{"non-dot bare Execute ignored", "func() { run := Execute; _ = run(tx) }()", false, nil, ""},
		{"selector member under dot-import allowed", "func() { _ = service.CreateItemWithAccount() }()", true, nil, ""},
		{"dot-import capture still flagged", "func() { _ = ApplyItemDeleted }()", true, []string{"ApplyItemDeleted"}, ""},
		{"raw Prep flagged", "func() { stmt := tx.Prep(\"DELETE FROM items\"); _, _ = stmt.Step() }()", true, []string{"Prep"}, ""},
		{"local DeleteItem direct allowed", "func() { DeleteItem := func() {}; DeleteItem() }()", true, nil, ""},
		{"local Execute direct allowed", "func() { Execute := func() {}; Execute() }()", true, nil, ""},
		{"parameter DeleteItem direct allowed", "func(DeleteItem func()) { DeleteItem() }", true, nil, ""},
		{"parameter Execute direct allowed", "func(Execute func()) { Execute() }", true, nil, ""},
		{"method declaration CreateItem allowed", "\ntype H struct{}\nfunc (h *H) CreateItem() {}", true, nil, ""},
		{"method declaration DeleteItem allowed", "\ntype H struct{}\nfunc (h *H) DeleteItem() {}", true, nil, ""},
		{"struct literal field key allowed", "func() { _ = T{CreateItem: 1} }()", true, nil, ""},
		{"map literal key reference still flagged", "func() { _ = map[string]int{ApplyItemDeleted: 1} }()", true, []string{"ApplyItemDeleted"}, ""},
		{"strings TrimSpace under zz dot-import allowed", "func() { _ = TrimSpace(\" value \") }()", true, nil, ". \"strings\"\n"},
		{"strings TrimSpace value under zz dot-import allowed", "func() { _ = TrimSpace }()", true, nil, ". \"strings\"\n"},
		{"genuine zz under strings dot-import still flagged", "func() { _ = ApplyItemDeleted(tx); _ = TrimSpace(\" x \") }()", true, []string{"ApplyItemDeleted"}, ". \"strings\"\n"},
		{"genuine zz capture under strings dot-import still flagged", "func() { _ = OnceApplyItemDeleted }()", true, []string{"OnceApplyItemDeleted"}, ". \"strings\"\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			imports := "\"ritastar/internal/db/zz\"\n\"zombiezen.com/go/sqlite/sqlitex\"\n"
			if tc.dot {
				imports = ". \"ritastar/internal/db/zz\"\n. \"zombiezen.com/go/sqlite/sqlitex\"\n"
			}
			if tc.extra != "" {
				imports += tc.extra
			}
			src := "package probe\n\nimport (\n" + imports + ")\n\nfunc probe() { _ = " + tc.body + " }\n"
			if strings.HasPrefix(tc.body, "\n") {
				src = "package probe\n\nimport (\n" + imports + ")\n" + tc.body + "\nfunc probe() { _ = 1 }\n"
			}
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, "probe.go", src, 0)
			if err != nil {
				t.Fatalf("parse probe: %v", err)
			}
			zzAliases, dotZZ := zzImportAliases(f)
			sqlitexAliases, dotSQLiteX := sqlitexImportAliases(f)
			sqliteAliases, dotSQLite := sqliteImportAliases(f)
			zzNames := zzExportedFuncNames(filepath.Join(repoRoot(t), "internal", "db", "zz"))
			mutStmtVars := mutatingZZStmtVars(f, zzAliases, dotZZ)
			mvAliases := methodValueAliases(f, zzAliases, sqlitexAliases, dotZZ, dotSQLiteX, zzNames, mutStmtVars)
			directCallSelPos := map[token.Pos]bool{}
			directCallIdentPos := map[token.Pos]bool{}
			ast.Inspect(f, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						directCallSelPos[sel.Pos()] = true
					}
					if id, ok := call.Fun.(*ast.Ident); ok {
						directCallIdentPos[id.Pos()] = true
					}
				}
				return true
			})
			selMemberPos := map[token.Pos]bool{}
			ast.Inspect(f, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok {
					selMemberPos[sel.Sel.Pos()] = true
				}
				return true
			})
			declNamePos := declarationNamePos(f)
			var got []string
			ast.Inspect(f, func(n ast.Node) bool {
				switch node := n.(type) {
				case *ast.CallExpr:
					if name, bad := forbiddenHandlerCallName(node, zzAliases, dotZZ, sqlitexAliases, dotSQLiteX, dotSQLite, sqliteAliases, zzNames, mutStmtVars); bad {
						got = append(got, name)
					} else if id, ok := node.Fun.(*ast.Ident); ok {
						if name, aliased := mvAliases[id.Name]; aliased {
							got = append(got, name)
						}
					}
				case *ast.SelectorExpr:
					if directCallSelPos[node.Pos()] {
						return true
					}
					if name, bad := forbiddenHandlerSelector(node, zzAliases, sqlitexAliases, dotZZ, dotSQLiteX, zzNames, mutStmtVars); bad {
						got = append(got, name)
					}
				case *ast.Ident:
					if directCallIdentPos[node.Pos()] || selMemberPos[node.Pos()] || declNamePos[node.Pos()] {
						return true
					}
					if name, bad := forbiddenHandlerSelector(node, zzAliases, sqlitexAliases, dotZZ, dotSQLiteX, zzNames, mutStmtVars); bad {
						got = append(got, name)
					}
				}
				return true
			})
			if len(got) != len(tc.want) {
				t.Fatalf("forbidden = %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Errorf("forbidden %d = %q, want %q", i, got[i], tc.want[i])
				}
			}
		})
	}
}

// TestForbiddenHandlerCallZZScoping pins the zz-scoping of the
// prepared-statement check: a mutating constructor reached through
// the zz import (zz.ApplyItemDeleted(tx).Run(p)) is forbidden, its
// read-only counterpart (zz.GetUserById(tx).Run()) is allowed, and
// lookalike verb-prefixed calls on other receivers
// (strings.TrimSpace, service.CreateItemWithAccount) stay allowed.
func TestForbiddenHandlerCallZZScoping(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		body string
		want []string
	}{
		{"prepared mutating zz constructor", "zz.ApplyItemDeleted(tx).Run(p)", []string{"ApplyItemDeleted"}},
		{"prepared read-only zz constructor", "zz.GetUserById(tx).Run()", nil},
		{"one-shot mutating zz helper", "zz.OnceApplyItemDeleted(tx, p)", []string{"OnceApplyItemDeleted"}},
		{"one-shot read-only zz helper", "zz.OnceGetUserById(tx, id)", nil},
		{"verb-prefixed service call", "h.service.CreateItemWithAccount(ctx)", nil},
		{"verb-prefixed strings call", "strings.TrimSpace(s)", nil},
		{"sqlitex Execute call", "sqlitex.Execute(tx, \"DELETE FROM items\", nil)", []string{"sqlitex.Execute"}},
		{"sqlitex ExecScript call", "sqlitex.ExecScript(tx, \"DELETE FROM items\")", []string{"sqlitex.ExecScript"}},
		{"sqlitex PrepareTransientFS flagged", "sqlitex.PrepareTransientFS(tx)", []string{"sqlitex.PrepareTransientFS"}},
		{"raw Prep DELETE flagged", "func() { stmt := tx.Prep(\"DELETE FROM items\"); _, _ = stmt.Step() }()", []string{"Prep"}},
		{"raw Prepare flagged", "tx.Prepare(\"DELETE FROM items\")", []string{"Prepare"}},
		{"raw PrepareTransient flagged", "tx.PrepareTransient(\"DELETE FROM items\")", []string{"PrepareTransient"}},
		{"zz Once control still flagged", "zz.OnceApplyItemDeleted(tx, p)", []string{"OnceApplyItemDeleted"}},
		{"unrelated Prepare no args allowed", "service.Prepare()", nil},
		{"unrelated Prepare two args allowed", "service.Prepare(a, b)", nil},
		{"unrelated Prep two args allowed", "service.Prep(a, b)", nil},
		{"unrelated PrepareTransient no args allowed", "service.PrepareTransient()", nil},
		{"method-expression Prep flagged", "func() { _ = (*sqlite.Conn).Prep(tx, \"DELETE FROM items\") }()", []string{"Prep"}},
		{"method-expression Prepare flagged", "func() { _ = (*sqlite.Conn).Prepare(tx, \"DELETE FROM items\") }()", []string{"Prepare"}},
		{"method-expression PrepareTransient flagged", "func() { _ = (*sqlite.Conn).PrepareTransient(tx, \"DELETE FROM items\") }()", []string{"PrepareTransient"}},
		{"qualified-type method-expression Prep flagged", "func() { _ = sqlite.Conn.Prep(tx, \"DELETE FROM items\") }()", []string{"Prep"}},
		{"unrelated method-expression two args allowed", "func() { _ = (*Service).Prepare(s, a) }()", nil},
		{"nested selector Prepare two args allowed", "h.service.Prepare(a, b)", nil},
		{"nested selector Prep two args allowed", "h.service.Prep(a, b)", nil},
		{"nested selector PrepareTransient two args allowed", "h.service.PrepareTransient(a, b)", nil},
		{"writable OpenBlob flagged", "tx.OpenBlob(\"\", \"items\", \"data\", rowid, true)", []string{"OpenBlob"}},
		{"read-only OpenBlob allowed", "tx.OpenBlob(\"\", \"items\", \"data\", rowid, false)", nil},
		{"method-expression writable OpenBlob flagged", "func() { _ = (*sqlite.Conn).OpenBlob(tx, \"\", \"items\", \"data\", rowid, true) }()", []string{"OpenBlob"}},
		{"method-expression read-only OpenBlob allowed", "func() { _ = (*sqlite.Conn).OpenBlob(tx, \"\", \"items\", \"data\", rowid, false) }()", nil},
		{"non-literal OpenBlob write arg allowed", "tx.OpenBlob(\"\", \"items\", \"data\", rowid, writable)", nil},
		{"unrelated OpenBlob two args allowed", "service.OpenBlob(a, true)", nil},
		{"mutating stmt param Run flagged", "func(stmt *zz.ApplyItemDeletedStmt) { _ = stmt.Run(p) }", []string{"zz.ApplyItemDeletedStmt"}},
		{"mutating stmt value param Run flagged", "func(stmt zz.CreateItemStmt) { _ = stmt.Run(p) }", []string{"zz.CreateItemStmt"}},
		{"read-only stmt param Run allowed", "func(stmt *zz.GetUserByIdStmt) { _ = stmt.Run() }", nil},
		{"mutating stmt field Run flagged", "func() { type H struct { stmt *zz.ApplyItemDeletedStmt }; h := H{}; _ = h.stmt.Run(p) }()", []string{"zz.ApplyItemDeletedStmt"}},
		{"read-only stmt field Run allowed", "func() { type H struct { stmt *zz.ListItemsStmt }; h := H{}; _ = h.stmt.Run() }()", nil},
		{"untracked stmt Run allowed", "func() { _ = stmt.Run(p) }()", nil},
		{"unrelated Run call allowed", "func() { _ = runner.Run(p) }()", nil},
		{"local zz shadow Reset call allowed", "func() { zz := new(strings.Builder); zz.Reset() }()", nil},
		{"local sqlitex shadow Execute call allowed", "func() { sqlitex := fakeDB(); sqlitex.Execute(tx, \"DELETE FROM items\", nil) }()", nil},
		{"param zz shadow Reset call allowed", "func(zz *strings.Builder) { zz.Reset() }", nil},
		{"explicit local mutating stmt Run flagged", "func() { var s *zz.ApplyItemDeletedStmt = prepared(); _ = s.Run(p) }()", []string{"zz.ApplyItemDeletedStmt"}},
		{"explicit local read-only stmt Run allowed", "func() { var s *zz.ListItemsStmt; _ = s.Run() }()", nil},
		{"local assigned from mutating field Run flagged", "func() { type H struct { del *zz.ApplyItemDeletedStmt }; h := H{}; s := h.del; _ = s.Run(p) }()", []string{"zz.ApplyItemDeletedStmt"}},
		{"local assigned from read-only field Run allowed", "func() { type H struct { get *zz.ListItemsStmt }; h := H{}; s := h.get; _ = s.Run() }()", nil},
		{"local assigned from mutating param Run flagged", "func(stmt *zz.ApplyItemDeletedStmt) { s := stmt; _ = s.Run(p) }", []string{"zz.ApplyItemDeletedStmt"}},
		{"embedded mutating stmt explicit Run flagged", "func() { type H struct { *zz.ApplyItemDeletedStmt }; h := H{}; _ = h.ApplyItemDeletedStmt.Run(p) }()", []string{"zz.ApplyItemDeletedStmt"}},
		{"embedded mutating stmt promoted Run flagged", "func() { type H struct { *zz.ApplyItemDeletedStmt }; h := H{}; _ = h.Run(p) }()", []string{"zz.ApplyItemDeletedStmt"}},
		{"embedded read-only stmt explicit Run allowed", "func() { type H struct { *zz.ListItemsStmt }; h := H{}; _ = h.ListItemsStmt.Run() }()", nil},
		{"embedded read-only stmt promoted Run allowed", "func() { type H struct { *zz.ListItemsStmt }; h := H{}; _ = h.Run() }()", nil},
		{"same-named read-only field on Reader allowed", "func() { type Writer struct { stmt *zz.ApplyItemDeletedStmt }; type Reader struct { stmt *zz.ListItemsStmt }; r := Reader{}; _ = r.stmt.Run() }()", nil},
		{"same-named mutating field on Writer flagged", "func() { type Writer struct { stmt *zz.ApplyItemDeletedStmt }; type Reader struct { stmt *zz.ListItemsStmt }; w := Writer{}; _ = w.stmt.Run(p) }()", []string{"zz.ApplyItemDeletedStmt"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := "package probe\n\nimport (\n\"ritastar/internal/db/zz\"\n\"zombiezen.com/go/sqlite/sqlitex\"\n\"zombiezen.com/go/sqlite\"\n)\n\nvar _ = zz.ItemModel{}\n\nfunc probe() { _ = " + tc.body + " }\n"
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, "probe.go", src, 0)
			if err != nil {
				t.Fatalf("parse probe: %v", err)
			}
			zzAliases, dotZZ := zzImportAliases(f)
			sqlitexAliases, dotSQLiteX := sqlitexImportAliases(f)
			sqliteAliases, dotSQLite := sqliteImportAliases(f)
			zzNames := zzExportedFuncNames(filepath.Join(repoRoot(t), "internal", "db", "zz"))
			mutStmtVars := mutatingZZStmtVars(f, zzAliases, dotZZ)
			var got []string
			ast.Inspect(f, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if name, bad := forbiddenHandlerCallName(call, zzAliases, dotZZ, sqlitexAliases, dotSQLiteX, dotSQLite, sqliteAliases, zzNames, mutStmtVars); bad {
					got = append(got, name)
				}
				return true
			})
			if len(got) != len(tc.want) {
				t.Fatalf("forbidden calls = %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Errorf("forbidden call %d = %q, want %q", i, got[i], tc.want[i])
				}
			}
		})
	}
}

// TestForbiddenHandlerDotImportedConnMethodExpression covers the
// dot-imported sqlite form of the raw-prep method expression:
// with . "zombiezen.com/go/sqlite", (*Conn).Prep(tx, q) must be
// flagged like (*sqlite.Conn).Prep, while an unrelated local type
// ((*Service).Prepare) and a locally shadowed Conn stay allowed.
// TestPackageMutatingZZStmtFieldsCrossFile pins the cross-file half
// of the mutating-statement Run check: a *zz.<Mutating>Stmt field
// declared in a sibling file (service.go) is tracked when
// handlers.go in the same package calls Run on it, while read-only
// statement fields stay allowed.
func TestPackageMutatingZZStmtFieldsCrossFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	svc := "package probe\n\nimport \"ritastar/internal/db/zz\"\n\ntype Svc struct {\n\tdel *zz.ApplyItemDeletedStmt\n\tget *zz.GetUserByIdStmt\n}\n\ntype Writer struct {\n\tstmt *zz.ApplyItemDeletedStmt\n}\n\ntype Reader struct {\n\tstmt *zz.ListItemsStmt\n}\n"
	if err := os.WriteFile(filepath.Join(dir, "service.go"), []byte(svc), 0o644); err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	fields, err := packageMutatingZZStmtFields(fset, dir)
	if err != nil {
		t.Fatalf("packageMutatingZZStmtFields: %v", err)
	}
	if got := fields.byName["del"]; got != "zz.ApplyItemDeletedStmt" {
		t.Errorf("fields.byName[del] = %q, want zz.ApplyItemDeletedStmt (all: %v)", got, fields.byName)
	}
	if _, ok := fields.byName["get"]; ok {
		t.Errorf("fields.byName[get] present (%v), want absent for read-only stmt", fields.byName)
	}
	if got := fields.fieldsByOwner["Svc"]["del"]; got != "zz.ApplyItemDeletedStmt" {
		t.Errorf("fields.fieldsByOwner[Svc][del] = %q, want zz.ApplyItemDeletedStmt (all: %v)", got, fields.fieldsByOwner)
	}
	// The handlers.go side: h.del.Run must resolve through the
	// cross-file field set.
	src := "package probe\n\nimport \"ritastar/internal/db/zz\"\n\nfunc probe(h *Svc) { _ = h.del.Run(p); _ = h.get.Run() }\n\nfunc probePair(w *Writer, r *Reader) { _ = w.stmt.Run(p); _ = r.stmt.Run() }\n"
	f, err := parser.ParseFile(token.NewFileSet(), "handlers.go", src, 0)
	if err != nil {
		t.Fatalf("parse probe: %v", err)
	}
	zzAliases, dotZZ := zzImportAliases(f)
	sqlitexAliases, dotSQLiteX := sqlitexImportAliases(f)
	sqliteAliases, dotSQLite := sqliteImportAliases(f)
	handlerTrk := mutatingZZStmtVars(f, zzAliases, dotZZ)
	mergeMutStmtTracking(handlerTrk, fields)
	var got []string
	ast.Inspect(f, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if name, bad := forbiddenHandlerCallName(call, zzAliases, dotZZ, sqlitexAliases, dotSQLiteX, dotSQLite, sqliteAliases, nil, handlerTrk); bad {
			got = append(got, name)
		}
		return true
	})
	if len(got) != 2 || got[0] != "zz.ApplyItemDeletedStmt" || got[1] != "zz.ApplyItemDeletedStmt" {
		t.Errorf("forbidden calls = %v, want [zz.ApplyItemDeletedStmt zz.ApplyItemDeletedStmt] (h.del and w.stmt flagged; h.get and r.stmt allowed)", got)
	}
}

func TestForbiddenHandlerDotImportedConnMethodExpression(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		body string
		dot  bool
		want []string
	}{
		{"dot-imported (*Conn).Prep flagged", "func() { _ = (*Conn).Prep(tx, \"DELETE FROM items\") }()", true, []string{"Prep"}},
		{"dot-imported (*Conn).Prepare flagged", "func() { _ = (*Conn).Prepare(tx, \"DELETE FROM items\") }()", true, []string{"Prepare"}},
		{"dot-imported (*Conn).PrepareTransient flagged", "func() { _ = (*Conn).PrepareTransient(tx, \"DELETE FROM items\") }()", true, []string{"PrepareTransient"}},
		{"non-dot (*Conn).Prep allowed", "func() { _ = (*Conn).Prep(tx, \"DELETE FROM items\") }()", false, nil},
		{"unrelated (*Service).Prepare under sqlite dot-import allowed", "func() { _ = (*Service).Prepare(s, a) }()", true, nil},
		{"local Conn shadow under sqlite dot-import allowed", "func() { Conn := fakeConn(); _ = (*Conn).Prep(tx, \"DELETE FROM items\") }()", true, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sqliteImp := "\"zombiezen.com/go/sqlite\""
			if tc.dot {
				sqliteImp = ". \"zombiezen.com/go/sqlite\""
			}
			src := "package probe\n\nimport (\n" + sqliteImp + "\n)\n\nfunc probe() { _ = " + tc.body + " }\n"
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, "probe.go", src, 0)
			if err != nil {
				t.Fatalf("parse probe: %v", err)
			}
			zzAliases, dotZZ := zzImportAliases(f)
			sqlitexAliases, dotSQLiteX := sqlitexImportAliases(f)
			sqliteAliases, dotSQLite := sqliteImportAliases(f)
			zzNames := zzExportedFuncNames(filepath.Join(repoRoot(t), "internal", "db", "zz"))
			mutStmtVars := mutatingZZStmtVars(f, zzAliases, dotZZ)
			var got []string
			ast.Inspect(f, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if name, bad := forbiddenHandlerCallName(call, zzAliases, dotZZ, sqlitexAliases, dotSQLiteX, dotSQLite, sqliteAliases, zzNames, mutStmtVars); bad {
					got = append(got, name)
				}
				return true
			})
			if len(got) != len(tc.want) {
				t.Fatalf("forbidden calls = %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Errorf("forbidden call %d = %q, want %q", i, got[i], tc.want[i])
				}
			}
		})
	}
}
