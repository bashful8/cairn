// Package s3store is the s3:// ArchiveStore: the few S3 calls cairn needs, signed with SigV4.
package s3store

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Config locates and authenticates the bucket.
type Config struct {
	Endpoint  string // e.g. https://s3.eu-west-1.amazonaws.com or http://minio:9000 (path-style)
	Region    string
	Bucket    string
	Prefix    string // optional key prefix, without slashes at either end
	AccessKey string
	SecretKey string
}

// Store implements ports.ArchiveStore. Downloads live in a private temporary
// directory that Close removes, so erased data does not linger on disk.
type Store struct {
	cfg    Config
	cache  string
	client *http.Client
	now    func() time.Time
}

// New creates the store.
func New(cfg Config) (*Store, error) {
	if cfg.Bucket == "" || cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, errors.New("s3: bucket, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are required")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = "https://s3." + cfg.Region + ".amazonaws.com"
	}
	cache, err := os.MkdirTemp("", "cairn-s3-")
	if err != nil {
		return nil, err
	}
	return &Store{cfg: cfg, cache: cache, client: &http.Client{Timeout: 10 * time.Minute}, now: time.Now}, nil
}

// Close removes downloaded objects.
func (s *Store) Close() error { return os.RemoveAll(s.cache) }

// escape is the URI encoding SigV4 requires: everything but unreserved characters.
func escape(v string, keepSlash bool) string {
	var b strings.Builder
	for _, c := range []byte(v) {
		switch {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9',
			c == '-', c == '.', c == '_', c == '~', c == '/' && keepSlash:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func canonicalQuery(q url.Values) string {
	var pairs []string
	for k, values := range q {
		for _, v := range values {
			pairs = append(pairs, escape(k, false)+"="+escape(v, false))
		}
	}
	slices.Sort(pairs)
	return strings.Join(pairs, "&")
}

func mac(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}

// sign adds the SigV4 Authorization header. Every header already set is signed.
func (s *Store) sign(r *http.Request, payloadHash string) {
	at := s.now().UTC()
	date, stamp := at.Format("20060102"), at.Format("20060102T150405Z")
	r.Header.Set("X-Amz-Date", stamp)
	r.Header.Set("X-Amz-Content-Sha256", payloadHash)

	names := []string{"host"}
	for name := range r.Header {
		names = append(names, strings.ToLower(name))
	}
	slices.Sort(names)
	var headers strings.Builder
	for _, name := range names {
		value := r.URL.Host
		if name != "host" {
			value = strings.TrimSpace(r.Header.Get(name))
		}
		headers.WriteString(name + ":" + value + "\n")
	}
	signed := strings.Join(names, ";")
	canonical := strings.Join([]string{
		r.Method, r.URL.EscapedPath(), r.URL.RawQuery, headers.String(), signed, payloadHash,
	}, "\n")
	sum := sha256.Sum256([]byte(canonical))
	scope := date + "/" + s.cfg.Region + "/s3/aws4_request"
	toSign := "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hex.EncodeToString(sum[:])
	key := mac(mac(mac(mac([]byte("AWS4"+s.cfg.SecretKey), date), s.cfg.Region), "s3"), "aws4_request")
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+s.cfg.AccessKey+"/"+scope+
		",SignedHeaders="+signed+",Signature="+hex.EncodeToString(mac(key, toSign)))
}

var emptyHash = hex.EncodeToString(sha256.New().Sum(nil))

// do sends one request for key (empty: the bucket) and fails on a non-2xx status.
func (s *Store) do(ctx context.Context, method, key string, q url.Values, body io.Reader, size int64, hash string) (*http.Response, error) {
	p := "/" + s.cfg.Bucket
	if key != "" {
		p += "/" + key
	}
	u, err := url.Parse(s.cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("s3 endpoint: %w", err)
	}
	u.Path, u.RawPath, u.RawQuery = p, escape(p, true), canonicalQuery(q)
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, err
	}
	req.ContentLength = size
	s.sign(req, hash)
	res, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("s3 %s %s: %w", method, key, err)
	}
	if res.StatusCode >= 300 {
		detail, _ := io.ReadAll(io.LimitReader(res.Body, 2048))
		res.Body.Close()
		return nil, fmt.Errorf("s3 %s %s: %s: %s", method, key, res.Status, detail)
	}
	return res, nil
}

func (s *Store) key(object string) (string, error) {
	if !filepath.IsLocal(filepath.FromSlash(object)) {
		return "", fmt.Errorf("invalid archive path %q", object)
	}
	return path.Join(s.cfg.Prefix, object), nil
}

// Put implements ports.ArchiveStore.
func (s *Store) Put(ctx context.Context, object, local string) error {
	key, err := s.key(object)
	if err != nil {
		return err
	}
	f, err := os.Open(local)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	size, err := io.Copy(h, f)
	if err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	res, err := s.do(ctx, http.MethodPut, key, nil, io.NopCloser(f), size, hex.EncodeToString(h.Sum(nil)))
	if err != nil {
		return err
	}
	return res.Body.Close()
}

// Local downloads a file object and returns its path. A path without an extension
// is a directory: it returns where objects under it are downloaded to.
func (s *Store) Local(ctx context.Context, object string) (string, error) {
	key, err := s.key(object)
	if err != nil {
		return "", err
	}
	local := filepath.Join(s.cache, filepath.FromSlash(object))
	if path.Ext(object) == "" {
		return local, os.MkdirAll(local, 0o700)
	}
	// Parts are named after their content, so a downloaded one stays valid.
	if path.Ext(object) == ".parquet" {
		if _, err := os.Stat(local); err == nil {
			return local, nil
		}
	}
	res, err := s.do(ctx, http.MethodGet, key, nil, nil, 0, emptyHash)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if err := os.MkdirAll(filepath.Dir(local), 0o700); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(filepath.Dir(local), ".tmp-*")
	if err != nil {
		return "", err
	}
	_, err = io.Copy(tmp, res.Body)
	if err = errors.Join(err, tmp.Close()); err != nil {
		_ = os.Remove(tmp.Name())
		return "", err
	}
	return local, os.Rename(tmp.Name(), local)
}

func (s *Store) list(ctx context.Context, q url.Values, into any) error {
	res, err := s.do(ctx, http.MethodGet, "", q, nil, 0, emptyHash)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	return xml.NewDecoder(res.Body).Decode(into)
}

func (s *Store) fullPrefix(prefix string) string {
	if s.cfg.Prefix == "" {
		return prefix
	}
	return s.cfg.Prefix + "/" + prefix
}

// List implements ports.ArchiveStore.
func (s *Store) List(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	q := url.Values{"list-type": {"2"}, "prefix": {s.fullPrefix(prefix)}}
	for {
		var page struct {
			Contents []struct{ Key string }
			Next     string `xml:"NextContinuationToken"`
		}
		if err := s.list(ctx, q, &page); err != nil {
			return nil, err
		}
		for _, c := range page.Contents {
			out = append(out, strings.TrimPrefix(c.Key, s.fullPrefix("")))
		}
		if page.Next == "" {
			slices.Sort(out)
			return out, nil
		}
		q.Set("continuation-token", page.Next)
	}
}

type version struct {
	Key       string
	VersionID string `xml:"VersionId"`
}

// Delete removes every version of the object, so that erasure holds on versioned buckets.
func (s *Store) Delete(ctx context.Context, object string) error {
	key, err := s.key(object)
	if err != nil {
		return err
	}
	var found []version
	q := url.Values{"versions": {""}, "prefix": {key}}
	for {
		var page struct {
			Versions  []version `xml:"Version"`
			Markers   []version `xml:"DeleteMarker"`
			Truncated bool      `xml:"IsTruncated"`
			NextKey   string    `xml:"NextKeyMarker"`
			NextID    string    `xml:"NextVersionIdMarker"`
		}
		if err := s.list(ctx, q, &page); err != nil {
			return err
		}
		found = append(found, page.Versions...)
		found = append(found, page.Markers...)
		if !page.Truncated {
			break
		}
		q.Set("key-marker", page.NextKey)
		q.Set("version-id-marker", page.NextID)
	}
	for _, v := range found {
		if v.Key != key {
			continue
		}
		res, err := s.do(ctx, http.MethodDelete, key, url.Values{"versionId": {v.VersionID}}, nil, 0, emptyHash)
		if err != nil {
			return err
		}
		res.Body.Close()
	}
	if err := os.Remove(filepath.Join(s.cache, filepath.FromSlash(object))); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
