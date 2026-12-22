// Copyright 2019 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package lint

import (
	"bytes"
	"go/build"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/ghemawat/stream"
	"github.com/stretchr/testify/require"

	"github.com/quadrant-ch/pebble/v2/internal/buildtags"
)

const (
	staticcheck = "honnef.co/go/tools/cmd/staticcheck"
	gcassert    = "github.com/jordanlewis/gcassert/cmd/gcassert"
	roachvet    = "github.com/quadrant-ch/pebble/v2/internal/devtools/roachvet"
)

// lintCommand runs a tool in the source directory and captures its diagnostics.
func lintCommand(t *testing.T, dir, name string, args ...string) ([]byte, error) {
	//nolint:gosec // The linters run fixed commands on the repository's own packages.
	cmd := exec.CommandContext(t.Context(), name, args...)
	cmd.Dir = dir
	return cmd.CombinedOutput()
}

func dirCmd(t *testing.T, dir, name string, args ...string) stream.Filter {
	out, err := lintCommand(t, dir, name, args...)
	// Non-zero exit is expected.
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		require.NoError(t, err)
	}
	return stream.ReadLines(bytes.NewReader(out))
}

func ignoreGoMod() stream.Filter {
	return stream.GrepNot(`^go: (finding|extracting|downloading)`)
}

func installTool(t *testing.T, path string) {
	//nolint:gosec // The path is one of the tool constants above.
	cmd := exec.CommandContext(t.Context(), "go", "install", "-C", "../devtools", path)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("cannot install %q: %v\n%s\n", path, err, out)
	}
}

// packageDir is a package import path and its source directory.
type packageDir struct {
	path string
	dir  string
}

// importAllFiles reads the package in dir, including files excluded by build
// constraints. It falls back to the current build configuration if the
// constraints separate files into more than one package.
func importAllFiles(dir string) (*build.Package, error) {
	buildContext := build.Default
	buildContext.UseAllFiles = true
	importPkg, err := buildContext.ImportDir(dir, 0)
	var multipleErr *build.MultiplePackageError
	if errors.As(err, &multipleErr) {
		buildContext.UseAllFiles = false
		importPkg, err = buildContext.ImportDir(dir, 0)
	}
	return importPkg, err
}

// TestLint runs static checks over the source code of the module.
func TestLint(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("lint checks skipped on Windows")
	}
	if runtime.GOARCH == "386" {
		// GOARCH=386 messes with the installation of devtools.
		t.Skip("lint checks skipped on GOARCH=386")
	}
	if buildtags.SlowBuild {
		// We are not interested in race-testing the linters themselves.
		t.Skip("lint checks skipped on instrumented builds")
	}

	const root = "github.com/quadrant-ch/pebble/v2"

	pkg, err := build.Import(root, "../..", 0)
	require.NoError(t, err)

	var pkgs []string
	if err := stream.ForEach(
		stream.Sequence(
			dirCmd(t, pkg.Dir, "go", "list", "./..."),
			ignoreGoMod(),
		), func(s string) {
			pkgs = append(pkgs, s)
		}); err != nil {
		require.NoError(t, err)
	}

	// Go 1.27 no longer resolves module import paths when UseAllFiles is set,
	// so look up each package directory and import the directory itself.
	var pkgDirs []packageDir
	if err := stream.ForEach(
		stream.Sequence(
			dirCmd(t, pkg.Dir, "go", "list", "-f", "{{.ImportPath}} {{.Dir}}", "./..."),
			ignoreGoMod(),
		), func(s string) {
			path, dir, ok := strings.Cut(s, " ")
			require.True(t, ok, "unexpected go list output %q", s)
			pkgDirs = append(pkgDirs, packageDir{path: path, dir: dir})
		}); err != nil {
		require.NoError(t, err)
	}
	require.Len(t, pkgDirs, len(pkgs))

	// TestGoVet is the fastest check that verifies that all files build, so we
	// want to run it first (and not in parallel).
	t.Run("TestGoVet", func(t *testing.T) {
		if err := stream.ForEach(
			stream.Sequence(
				dirCmd(t, pkg.Dir, "go", "vet", "./..."),
				stream.GrepNot(`^#`), // ignore comment lines.
				ignoreGoMod(),
			), func(s string) {
				t.Errorf("\n%s", s)
			}); err != nil {
			t.Error(err)
		}
	})

	// In most cases, go vet fails because of a build error; running the rest of
	// the checks would just result in a lot of noise.
	if t.Failed() {
		t.Fatal("go vet failed; skipping other lint checks")
	}

	t.Run("TestGCAssert", func(t *testing.T) {
		installTool(t, gcassert)
		t.Parallel()

		// Build a list of all packages that contain a gcassert directive. Always
		// include the top-level package to reduce pruning of code that isn't used
		// within `packages`.
		packages := []string{"."}
		if err := stream.ForEach(
			dirCmd(
				t, pkg.Dir, "git", "grep", "-nE", `// ?gcassert`,
			), func(s string) {
				// s here is of the form
				//   some/package/file.go:123:// gcassert:inline
				// and we want to extract the package path.
				filePath, _, _ := strings.Cut(s, ":") // up to the line number.
				pkgPath := "."
				if dir := filepath.Dir(filePath); dir != "." {
					pkgPath = "./" + dir
				}
				if !slices.Contains(packages, pkgPath) {
					packages = append(packages, pkgPath)
				}
			}); err != nil {
			t.Error(err)
		}
		slices.Sort(packages)

		if err := stream.ForEach(
			dirCmd(t, pkg.Dir, "gcassert", packages...),
			func(s string) {
				if strings.HasPrefix(s, "See ") && strings.HasSuffix(s, " for full output.") {
					t.Log(s)
					return
				}
				t.Errorf("\n%s", s)
			}); err != nil {
			t.Error(err)
		}
	})

	t.Run("TestStaticcheck", func(t *testing.T) {
		installTool(t, staticcheck)
		t.Parallel()

		if err := stream.ForEach(
			stream.Sequence(
				dirCmd(t, pkg.Dir, "staticcheck", pkgs...),
				ignoreGoMod(),
			), func(s string) {
				t.Errorf("\n%s", s)
			}); err != nil {
			t.Error(err)
		}
	})

	t.Run("TestRoachVet", func(t *testing.T) {
		installTool(t, roachvet)
		out, err := exec.CommandContext(t.Context(), "which", "roachvet").Output()
		if err != nil {
			t.Fatal(err)
		}
		roachVetPath := strings.TrimSpace(string(out))
		t.Parallel()
		if err := stream.ForEach(
			stream.Sequence(
				dirCmd(t, pkg.Dir, "go", "vet", "-vettool="+roachVetPath, "./..."),
				ignoreGoMod(),
			), func(s string) {
				if strings.HasPrefix(s, "#") {
					// Ignore "comments" which show the package before errors. Since we
					// ignore some errors, we don't want these.
					return
				}
				// Ignore unchecked errors in testing code.
				if strings.Contains(s, "_test.go:") && strings.Contains(s, "unchecked error") {
					return
				}
				// We add a "\n" so the file name is printed on its own line (which
				// makes it clickable in Goland),.
				t.Errorf("\n%s", s)
			}); err != nil {
			t.Error(err)
		}
	})

	// Disallow panic("...") with string literals and panic(fmt.Sprintf(...));
	// use panic(errors.AssertionFailedf(...)) instead so that panic messages
	// are not redacted in CockroachDB logs and include proper stack traces.
	t.Run("TestPanicArgs", func(t *testing.T) {
		t.Parallel()

		if err := stream.ForEach(
			stream.Sequence(
				dirCmd(t, pkg.Dir, "git", "grep", "-B1", "-nE",
					`panic\((fmt\.Sprintf\(|"[^"]*"\))`, "--", "*.go"),
				stream.GrepNot(`^--$`),
				stream.GrepNot(`_test\.go[-:]`),
				stream.GrepNot(`^internal/lint/lint_test.go`),
				lintIgnore("lint:ignore PanicArgs"),
			), func(s string) {
				t.Errorf("\n%s <- please use \"panic(errors.AssertionFailedf(...))\" instead; "+
					"wrap non-sensitive args with redact.Safe()", s)
			}); err != nil {
			t.Error(err)
		}
	})

	t.Run("TestFmtErrorf", func(t *testing.T) {
		t.Parallel()

		if err := stream.ForEach(
			dirCmd(t, pkg.Dir, "git", "grep", "fmt\\.Errorf(", "--", "*.go"),
			func(s string) {
				t.Errorf("\n%s <- please use \"errors.Errorf\" instead", s)
			}); err != nil {
			t.Error(err)
		}
	})

	t.Run("TestOSIsErr", func(t *testing.T) {
		t.Parallel()

		if err := stream.ForEach(
			dirCmd(t, pkg.Dir, "git", "grep", "os\\.Is", "--", "*.go"),
			func(s string) {
				t.Errorf("\n%s <- please use the \"oserror\" equivalent instead", s)
			}); err != nil {
			t.Error(err)
		}
	})

	t.Run("TestSetFinalizer", func(t *testing.T) {
		t.Parallel()

		if err := stream.ForEach(
			stream.Sequence(
				dirCmd(t, pkg.Dir, "git", "grep", "-B1", "runtime\\.SetFinalizer(", "--", "*.go"),
				lintIgnore("lint:ignore SetFinalizer"),
				stream.GrepNot(`^internal/invariants/invariants.go`),
			), func(s string) {
				t.Errorf("\n%s <- please use the \"invariants.SetFinalizer\" equivalent instead", s)
			}); err != nil {
			t.Error(err)
		}
	})

	// Disallow "raw" atomics; wrappers like atomic.Int32 provide much better
	// safety and alignment guarantees.
	t.Run("TestRawAtomics", func(t *testing.T) {
		t.Parallel()
		if err := stream.ForEach(
			stream.Sequence(
				dirCmd(t, pkg.Dir, "git", "grep", `atomic\.\(Load\|Store\|Add\|Swap\|Compare\)`, "--", "*.go"),
				lintIgnore("lint:ignore RawAtomics"),
			), func(s string) {
				t.Errorf("\n%s <- please use atomic wrappers (like atomic.Int32) instead", s)
			}); err != nil {
			t.Error(err)
		}
	})

	t.Run("TestForbiddenImports", func(t *testing.T) {
		t.Parallel()

		// Forbidden-import-pkg -> permitted-replacement-pkg.
		forbiddenImports := map[string]string{
			"errors":                  "github.com/cockroachdb/errors",
			"pkg/errors":              "github.com/cockroachdb/errors",
			"golang.org/x/exp/slices": "slices",
			"golang.org/x/exp/rand":   "math/rand/v2",
		}

		// grepBuf creates a grep string that matches any forbidden import pkgs.
		var grepBuf bytes.Buffer
		grepBuf.WriteByte('(')
		for forbiddenPkg := range forbiddenImports {
			grepBuf.WriteByte('|')
			grepBuf.WriteString(regexp.QuoteMeta(forbiddenPkg))
		}
		grepBuf.WriteString(")$")

		filter := stream.FilterFunc(func(arg stream.Arg) error {
			for _, p := range pkgDirs {
				importPkg, err := importAllFiles(p.dir)
				var noGoErr *build.NoGoError
				if errors.As(err, &noGoErr) {
					continue
				}
				if err != nil {
					return errors.Wrapf(err, "error loading package %s", p.path)
				}
				for _, s := range importPkg.Imports {
					arg.Out <- p.path + ": " + s
				}
				for _, s := range importPkg.TestImports {
					arg.Out <- p.path + ": " + s
				}
				for _, s := range importPkg.XTestImports {
					arg.Out <- p.path + ": " + s
				}
			}
			return nil
		})
		if err := stream.ForEach(stream.Sequence(
			filter,
			stream.Sort(),
			stream.Uniq(),
			stream.Grep(grepBuf.String()),
		), func(s string) {
			pkgStr := strings.Split(s, ": ")
			importedPkg := pkgStr[1]

			// Test that a disallowed package is not imported.
			if replPkg, ok := forbiddenImports[importedPkg]; ok {
				t.Errorf("\n%s <- please use %q instead of %q", s, replPkg, importedPkg)
			}
		}); err != nil {
			t.Error(err)
		}
	})

	t.Run("TestGofmt", func(t *testing.T) {
		t.Parallel()

		// A recursive gofmt walk races with metamorphic tests removing their
		// temporary databases. Include tracked and new, non-ignored Go files.
		list := exec.CommandContext(t.Context(), "git", "ls-files", "-z",
			"--cached", "--others", "--exclude-standard", "--", "*.go")
		list.Dir = pkg.Dir
		files, err := list.Output()
		require.NoError(t, err)
		require.NotEmpty(t, files)

		args := append([]string{"-l", "--"}, strings.Split(strings.TrimSuffix(string(files), "\x00"), "\x00")...)
		out, err := lintCommand(t, pkg.Dir, "gofmt", args...)
		require.NoError(t, err, "%s", out)
		require.Empty(t, string(out), "run gofmt -w on these files")
	})
}

// lintIgnore is a stream.FilterFunc that filters out lines that are preceded by
// the given ignore directive. The function assumes the input stream receives a
// sequence of strings that are to be considered as pairs. If the first string
// in the sequence matches the ignore directive, the following string is
// dropped, else it is emitted.
//
// For example, given the sequence "foo", "bar", "baz", "bam", and an ignore
// directive "foo", the sequence "baz", "bam" would be emitted. If the directive
// was "baz", the sequence "foo", "bar" would be emitted.
func lintIgnore(ignore string) stream.FilterFunc {
	return func(arg stream.Arg) error {
		var prev string
		var i int
		for s := range arg.In {
			if i%2 == 0 {
				// Fist string in the pair is used as the filter. Store it.
				prev = s
			} else if !strings.Contains(prev, ignore) {
				// Second string is emitted only if it _does not_ match the directive.
				arg.Out <- s
			}
			i++
		}
		return nil
	}
}

// TestImportAllFiles checks that the forbidden import check sees imports in
// files that the current build configuration excludes.
func TestImportAllFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	write := func(name, contents string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o600))
	}
	write("a.go", "package a\n\nimport _ \"strings\"\n")
	write("b.go", "//go:build pebble_lint_never\n\npackage a\n\nimport _ \"errors\"\n")
	write("a_test.go", "package a_test\n\nimport _ \"pkg/errors\"\n")

	importPkg, err := importAllFiles(dir)
	require.NoError(t, err)
	require.Equal(t, []string{"errors", "strings"}, importPkg.Imports)
	require.Equal(t, []string{"pkg/errors"}, importPkg.XTestImports)

	// Files that declare different packages under separate build constraints
	// fall back to the current configuration.
	write("c.go", "//go:build pebble_lint_never\n\npackage c\n\nimport _ \"bytes\"\n")
	importPkg, err = importAllFiles(dir)
	require.NoError(t, err)
	require.Equal(t, []string{"strings"}, importPkg.Imports)
}
