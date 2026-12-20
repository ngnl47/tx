package transport

import (
	"errors"
	"net"
	"net/url"
	"strconv"
)

// ListenEndpoint 按 Due core/net 与 core/endpoint 的内部服务规则建立监听。
// 端口由正式监听器取得，调用方持有监听器并在启动失败或服务退出时关闭。
// 地址写入成员 Endpoint，读取方用 net/url 解析 Host。显式配置的主机名保持原样。
func ListenEndpoint(scheme, address string, secure bool) (*net.TCPListener, string, error) {
	if address == "" {
		address = ":0"
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, "", err
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host, err = privateIP()
		if err != nil {
			return nil, "", err
		}
	}
	addr, err := net.ResolveTCPAddr("tcp", address)
	if err != nil {
		return nil, "", err
	}
	ln, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return nil, "", err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	endpoint := url.URL{Scheme: scheme, Host: net.JoinHostPort(host, strconv.Itoa(port)), RawQuery: "is_secure=" + strconv.FormatBool(secure)}
	return ln, endpoint.String(), nil
}

// 沿用当前内网选择顺序，优先使用已启用的非回环网卡上的 192.168 地址。
func privateIP() (string, error) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return "", err
	}
	var first net.IP
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addresses, err := iface.Addrs()
		if err != nil {
			return "", err
		}
		for _, address := range addresses {
			var ip net.IP
			switch addr := address.(type) {
			case *net.IPNet:
				ip = addr.IP.To4()
			case *net.IPAddr:
				ip = addr.IP.To4()
			}
			if ip == nil || !ip.IsPrivate() {
				continue
			}
			if ip[0] == 192 && ip[1] == 168 {
				return ip.String(), nil
			}
			if first == nil {
				first = ip
			}
		}
	}
	if first == nil {
		return "", errors.New("no private IPv4 address")
	}
	return first.String(), nil
}
