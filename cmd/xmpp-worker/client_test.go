package main

import "testing"

func TestSplitJID(t *testing.T) {
	u, d, err := splitJID("user@example.com/res")
	if err != nil || u != "user" || d != "example.com" {
		t.Fatalf("%s %s %v", u, d, err)
	}
	if _, _, err := splitJID("bad"); err == nil {
		t.Fatal("expected error")
	}
}
