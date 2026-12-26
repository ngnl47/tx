package transport

import (
	"net"
	"net/url"
	"strconv"
	"testing"
)

func TestReservedEndpoint(t *testing.T) {
	for _, scheme := range []string{"oneway", "grpc"} {
		t.Run(scheme, func(t *testing.T) {
			secure := scheme == "grpc"
			ln, endpoint, err := ListenEndpoint(scheme, "127.0.0.1:0", secure)
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			u, err := url.Parse(endpoint)
			if err != nil || u.Scheme != scheme || u.Query().Get("is_secure") != strconv.FormatBool(secure) || u.Host != ln.Addr().String() || u.Port() == "0" {
				t.Fatal(endpoint, err)
			}
			if other, err := net.Listen("tcp", u.Host); err == nil {
				_ = other.Close()
				t.Fatal("登记前实际端口未保留")
			}
			if err = ln.Close(); err != nil {
				t.Fatal(err)
			}
			other, err := net.Listen("tcp", u.Host)
			if err != nil {
				t.Fatal("关闭后未归还端口", err)
			}
			_ = other.Close()
		})
	}
}
