package test

import (
	"os"
	"testing"
)

// Each test boots its own services and never closes their pools, so keep pools small.
func TestMain(m *testing.M) {
	os.Setenv("DB_CONNS", "8")
	os.Exit(m.Run())
}
