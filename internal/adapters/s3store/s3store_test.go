package s3store

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

// The "GET Object" example of the AWS Signature Version 4 documentation.
func TestSignMatchesAWSExample(t *testing.T) {
	s, err := New(Config{Bucket: "examplebucket", AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.now = func() time.Time { return time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC) }
	r, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Range", "bytes=0-9")
	s.sign(r, emptyHash)
	const want = "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
	if got := r.Header.Get("Authorization"); !strings.HasSuffix(got, want) {
		t.Fatal(got)
	}
}

func TestNewAndPaths(t *testing.T) {
	if _, err := New(Config{Bucket: "b"}); err == nil {
		t.Error("credentials are required")
	}
	if got := escape("a/org=x y", true); got != "a/org%3Dx%20y" {
		t.Error(got)
	}
	s, err := New(Config{Bucket: "b", AccessKey: "a", SecretKey: "s", Prefix: "p"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.key("../x"); err == nil {
		t.Error("traversal accepted")
	}
	if k, err := s.key("a/b"); err != nil || k != "p/a/b" {
		t.Error(k, err)
	}
}
