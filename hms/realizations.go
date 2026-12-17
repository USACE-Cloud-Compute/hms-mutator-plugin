package hms

type Realizations struct {
	Query map[string]int
}

// ReadCsv preserves the original no-op behavior until a realization CSV format is defined.
func ReadCsv(_ []byte) (Realizations, error) {
	return Realizations{}, nil
}
