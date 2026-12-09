package util

import (
	"net/url"
	"strings"
)

// SchemeAndAddress crudely splits a URL string into scheme and address,
// where the address includes everything after the scheme/authority separator.
func SchemeAndAddress(str string) (string, string) {
	scheme, addr, ok := strings.Cut(str, "://")
	if ok {
		addr, _ = url.PathUnescape(addr)
		return scheme, addr
	}
	return "", scheme
}
