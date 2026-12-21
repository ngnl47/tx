package framework

import (
	"fmt"
	"strings"

	"github.com/ngnl47/tx/modules/control"
)

func (server *Server) startControl(endpoint string) error {
	if strings.TrimSpace(endpoint) == "" {
		return nil
	}
	controlServer, err := control.StartServer(server.runtime.lifecycle, endpoint, control.ServerOptions{
		Lifecycle: server,
		OnFailure: server.reportFatal,
	})
	if err != nil {
		return fmt.Errorf("framework: start control endpoint: %w", err)
	}
	server.control = controlServer
	return nil
}
