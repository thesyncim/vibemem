//go:build !unix

package vibemem

func madviseDontNeed(_ []byte) error { return nil }

func madviseFree(_ []byte) error { return nil }
