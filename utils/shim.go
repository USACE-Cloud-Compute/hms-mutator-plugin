package utils

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/usace-cloud-compute/cc-go-sdk"
)

// Resolve file paths relative to the data store, independently of the SDK payload root.
func openStoreRoot(store *cc.DataStore) (*os.Root, error) {
	root, ok := store.Parameters["root"].(string)
	if !ok || root == "" {
		return nil, errors.New("FS store requires params.root")
	}
	return os.OpenRoot(root)
}

func GetFile(pm cc.PluginManager, datasource cc.DataSource, index string) ([]byte, error) {
	store, err := pm.GetStore(datasource.StoreName)
	if err != nil {
		return nil, err
	}
	if store.StoreType == cc.FSB {
		root, err := openStoreRoot(store)
		if err != nil {
			return nil, err
		}
		defer root.Close()
		return root.ReadFile(datasource.Paths[index])
	}
	s3DataStore, ok := store.Session.(cc.FileDataStore)
	if !ok {
		return nil, errors.New("unsupported file store")
	}
	reader, err := s3DataStore.Get(datasource.Paths[index], "")
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return io.ReadAll(reader)
}

func PutFile(data []byte, pm cc.IOManager, datasource cc.DataSource, index string) error {
	store, err := pm.GetStore(datasource.StoreName)
	if err != nil {
		return err
	}
	if store.StoreType == cc.FSB {
		root, err := openStoreRoot(store)
		if err != nil {
			return err
		}
		defer root.Close()
		name := datasource.Paths[index]
		if err := root.MkdirAll(filepath.Dir(name), 0755); err != nil {
			return err
		}
		return root.WriteFile(name, data, 0644)
	}
	s3DataStore, ok := store.Session.(cc.FileDataStore)
	if !ok {
		return errors.New("session not the right type")
	}
	writer := bytes.NewReader(data)
	_, err = s3DataStore.Put(writer, datasource.Paths[index], "")
	if err != nil {
		return err
	}
	return nil
}
