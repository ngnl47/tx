package actor

import (
	"github.com/ngnl47/tx/internal/cluster/link"
	"github.com/ngnl47/tx/internal/transport/oneway"
)

type Target = link.Target
type Session = oneway.Session
type GateSender = link.GateSender

const (
	Conn         = oneway.Conn
	User         = oneway.User
	Connected    = oneway.Connected
	Disconnected = oneway.Disconnected
)
