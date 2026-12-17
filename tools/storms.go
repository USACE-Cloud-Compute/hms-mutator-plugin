//go:build ignore

// Manual Trinity model preparation. Run explicitly with go run tools/storms.go.
package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/usace-cloud-compute/cc-go-sdk"
	"github.com/usace-cloud-compute/hms-mutator/utils"
)

func main() {
	args := os.Args[1:]
	var err error
	switch {
	case len(args) == 2 && args[0] == "rename":
		err = renameStorms(args[1])
	case len(args) == 3 && args[0] == "grid":
		err = updateGrid(args[1], args[2])
	default:
		log.Fatal("usage: storms rename STORM_DIR | storms grid INPUT.grid NEW.grid")
	}
	if err != nil {
		log.Fatal(err)
	}
}

func renameStorms(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !strings.HasSuffix(name, ".dss") {
			continue
		}
		parts := strings.Split(strings.TrimSuffix(name, ".dss"), "_")
		if len(parts) != 3 {
			continue
		}
		dest := filepath.Join(dir, fmt.Sprintf("%s_72hr_%s_%s.dss", parts[0], parts[2], parts[1]))
		if _, err := os.Lstat(dest); err == nil {
			return fmt.Errorf("destination exists: %s", dest)
		} else if !os.IsNotExist(err) {
			return err
		}
		if err := os.Rename(filepath.Join(dir, name), dest); err != nil {
			return err
		}
	}
	return nil
}

func updateGrid(input, output string) error {
	data, err := os.ReadFile(input)
	if err != nil {
		return err
	}
	pm, err := cc.InitPluginManager()
	if err != nil {
		return err
	}
	if len(pm.Actions) == 0 {
		return fmt.Errorf("missing storm action")
	}
	a := pm.Actions[0]
	storms, err := utils.ListAllPaths(a.IOManager, a.Attributes.GetStringOrFail("storms_store"), a.Attributes.GetStringOrFail("storms_directory"), "*.dss")
	if err != nil {
		return err
	}
	grid := string(data)
	for _, storm := range storms {
		name := strings.TrimSuffix(storm, ".dss")
		// Trinity storm names carry a four-character rank starting at byte 18.
		if len(name) < 22 {
			return fmt.Errorf("short storm name %q", name)
		}
		pos := strings.Index(grid, name[18:22])
		if pos < 18 {
			return fmt.Errorf("missing grid entry for %q", name)
		}
		grid = strings.ReplaceAll(grid, grid[pos-18:pos+4], name)
	}
	f, err := os.OpenFile(output, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(grid); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
