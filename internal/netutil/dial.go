package netutil

import (
	"fmt"
	"net"
	"net/http"
	"syscall"
	"time"
)

// guardedControl rejects a connection to a restricted address at dial time.
//
// ValidateOutboundURL resolves a hostname once, when the URL is checked. An
// attacker who controls DNS can answer that lookup with a public address and
// the dialer's lookup, microseconds later, with 127.0.0.1 or 169.254.169.254
// (DNS rebinding). net.Dialer.Control runs after resolution with the literal
// IP about to be connected to, so checking it here closes that gap, and it also
// covers every redirect hop.
func guardedControl(network, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("blocked dial: bad address")
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return fmt.Errorf("blocked dial: unresolved address")
	}
	if isCloudMetadataIP(ip) {
		return fmt.Errorf("blocked dial: restricted address")
	}
	if isRestrictedIP(ip) && !allowPrivateOutbound() {
		return fmt.Errorf("blocked dial: restricted address")
	}
	return nil
}

// NewGuardedTransport returns an http.Transport whose connections refuse
// loopback, private, link-local and cloud-metadata addresses at connect time
// (LIBRARR_INSECURE_ALLOW_PRIVATE_URLS=1 still lifts the private-range part;
// metadata addresses are always refused).
//
// Environment proxies are deliberately not used: a proxy's address is usually
// private, and the dial check would otherwise reject every request.
func NewGuardedTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DialContext = (&net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   guardedControl,
	}).DialContext
	return t
}
