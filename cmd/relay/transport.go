package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	webhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

var denied = errors.New("destination denied")

func ms(v int) time.Duration { return time.Duration(v) * time.Millisecond }
func loadSigner(project, key string) (*webhooks.Webhook, error) {
	if canonical(project) != project || canonical(key) != key || key == "" || project == "" {
		return nil, errors.New("invalid key")
	}
	root, err := os.Open(setting("RELAY_SIGNING_ROOT", "/run/secrets/relay/signing"))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dir, err := syscall.Openat(int(root.Fd()), project, syscall.O_NOFOLLOW|syscall.O_DIRECTORY|syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer syscall.Close(dir)
	fd, err := syscall.Openat(dir, key, syscall.O_NOFOLLOW|syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "signer")
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 256 {
		return nil, errors.New("invalid signing file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 257))
	if err != nil {
		return nil, err
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(strings.TrimSpace(string(raw)), "whsec_"))
	if err != nil || len(decoded) < 32 {
		return nil, errors.New("invalid signing material")
	}
	return webhooks.NewWebhookRaw(decoded)
}

type route struct {
	u       *url.URL
	address string
	pin     netip.Addr
}

func publicIP(ip netip.Addr) bool {
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Is4In6() {
		return false
	}
	if ip.Is6() && !netip.MustParsePrefix("2000::/3").Contains(ip) {
		return false
	}
	for _, cidr := range strings.Fields("0.0.0.0/8 100.64.0.0/10 168.63.129.16/32 192.0.0.0/24 192.0.2.0/24 192.88.99.0/24 198.18.0.0/15 198.51.100.0/24 203.0.113.0/24 240.0.0.0/4 2001::/23 2001:db8::/32 2002::/16 3fff::/20") {
		if netip.MustParsePrefix(cidr).Contains(ip) {
			return false
		}
	}
	return true
}

func approve(raw string) (route, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || u.Fragment != "" || u.Hostname() == "" || len(raw) > 2048 {
		return route{}, denied
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	address := net.JoinHostPort(u.Hostname(), port)
	if u.Scheme == "http" && u.Port() != "" {
		ip, err := netip.ParseAddr(u.Hostname())
		if err == nil && ip.IsLoopback() {
			for _, addr := range strings.Split(setting("RELAY_FIXTURE_PEERS", ""), ",") {
				if address == addr {
					return route{u, address, ip}, nil
				}
			}
		}
	}
	if u.Scheme == "https" {
		for _, entry := range strings.Split(setting("RELAY_HTTPS_PEERS", ""), ",") {
			addr, pin, _ := strings.Cut(entry, "=")
			ip, err := netip.ParseAddr(pin)
			if addr == address && err == nil && publicIP(ip) {
				return route{u, address, ip}, nil
			}
		}
	}
	return route{}, denied
}

func (r route) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	if addr != r.address {
		return nil, denied
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", r.u.Hostname())
	if err != nil {
		return nil, err
	}
	for _, ip := range ips {
		if ip.Unmap() == r.pin {
			_, port, _ := net.SplitHostPort(addr)
			return (&net.Dialer{}).DialContext(ctx, "tcp", net.JoinHostPort(r.pin.String(), port))
		}
	}
	return nil, denied
}

type outcome struct {
	excerpt        string
	bodyReadFailed bool
	state, reason  string
	status         int
	after          time.Time
}

func (e *engine) send(ctx context.Context, j job, s *webhooks.Webhook, r route) outcome {
	ctx, cancel := context.WithDeadline(ctx, minTime(j.deadline, time.Now().Add(ms(e.p.AttemptMS))))
	defer cancel()
	if !time.Now().Before(j.deadline) {
		return outcome{state: "exhausted", reason: "deadline"}
	}
	tr := &http.Transport{DisableKeepAlives: true, DisableCompression: true, MaxConnsPerHost: 1, MaxResponseHeaderBytes: 16 << 10, TLSHandshakeTimeout: ms(e.p.TLSMS), ResponseHeaderTimeout: ms(e.p.HeadersMS), DialContext: func(ctx context.Context, n, a string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, ms(e.p.DialMS))
		defer cancel()
		return r.dial(ctx, n, a)
	}}
	defer tr.CloseIdleConnections()
	client := http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, "POST", r.u.String(), bytes.NewReader(j.body))
	if err != nil {
		return outcome{state: "blocked", reason: "egress_denied"}
	}
	now := time.Now()
	signature, _ := s.Sign(j.event, now, j.body)
	req.Header.Set("Webhook-Id", j.event)
	req.Header.Set("Webhook-Timestamp", strconv.FormatInt(now.Unix(), 10))
	req.Header.Set("Webhook-Signature", signature)
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	defer func() { e.meters.timings.WithLabelValues("http_attempt").Observe(time.Since(start).Seconds()) }()
	resp, err := client.Do(req)
	if err != nil {
		if errors.Is(err, denied) {
			return outcome{state: "blocked", reason: "egress_denied"}
		}
		var cert *tls.CertificateVerificationError
		if errors.As(err, &cert) {
			return outcome{state: "pending", reason: "tls_verification"}
		}
		return outcome{state: "pending", reason: "transport_unknown"}
	}
	defer resp.Body.Close()
	o := outcome{status: resp.StatusCode, state: "exhausted", reason: "terminal_http"}
	switch {
	case o.status >= 200 && o.status < 300:
		o.state = "acknowledged"
		o.reason = "http_ack"
	case o.status == 408 || o.status == 429 || o.status >= 500:
		o.state = "pending"
		o.reason = "retry_http"
		if v := resp.Header.Get("Retry-After"); v != "" {
			if d, err := strconv.ParseUint(v, 10, 64); err == nil {
				if d > 7*86400 {
					o.after = j.deadline
				} else {
					o.after = time.Now().Add(time.Duration(d) * time.Second)
				}
			} else if strings.Trim(v, "0123456789") == "" {
				o.after = j.deadline
			} else if t, err := http.ParseTime(v); err == nil {
				o.after = t
			} else {
				o.reason = "invalid_retry_after"
			}
		}
	}
	if e.p.CaptureBytes > 0 {
		data, err := io.ReadAll(io.LimitReader(resp.Body, int64(e.p.CaptureBytes)))
		o.bodyReadFailed = err != nil
		for i, b := range data {
			if b < 32 || b > 126 {
				data[i] = '.'
			}
		}
		o.excerpt = string(data)
	}
	return o
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
