package agent

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
)

// WebSocketOptions 描述Gate WebSocket 入口允许的精确 Origin。
// 空列表沿用同源校验；跨域调试必须显式配置完整的 http/https Origin。
type WebSocketOptions struct {
	// AllowedOrigins 是允许跨域连接的完整 http/https Origin 白名单。
	AllowedOrigins []string
}

// Validate 校验 Origin 白名单只包含完整且无通配符的 http/https Origin。
func (options WebSocketOptions) Validate() error {
	return validateWebSocketOptions(options)
}

// OriginCheck 为 WebSocket 升级器创建同源与精确跨域白名单检查，非浏览器可省略 Origin。
func (options WebSocketOptions) OriginCheck() (func(*http.Request) bool, error) {
	if err := options.Validate(); err != nil {
		return nil, err
	}
	origins := slices.Clone(options.AllowedOrigins)
	return func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if origin == "" {
			return true
		}
		host := originHost(origin)
		if host == "" {
			return false
		}
		if strings.EqualFold(r.Host, host) {
			return true
		}
		return slices.ContainsFunc(origins, func(allowed string) bool { return strings.EqualFold(allowed, origin) })
	}, nil
}

func validateWebSocketOptions(options WebSocketOptions) error {
	for _, origin := range options.AllowedOrigins {
		if strings.Contains(origin, "*") || originHost(origin) == "" {
			return fmt.Errorf("agent: WebSocket origin %q must be an exact http or https origin", origin)
		}
	}
	return nil
}

// originHost 只接受完整的 HTTP(S) Origin，保留显式端口参与比较。
func originHost(origin string) string {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || !strings.EqualFold(origin, u.Scheme+"://"+u.Host) {
		return ""
	}
	return u.Host
}
