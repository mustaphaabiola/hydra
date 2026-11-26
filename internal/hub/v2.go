package hub

import (
	"encoding/json"
	"github.com/mustaphaabiola/hydra/internal/protocol"
)

func (s *Server) broadcastWS(msgType protocol.WSMessageType, payload any) {
	b, _ := json.Marshal(payload)
	s.wsMu.RLock()
	conns := make([]*wsConn, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.wsMu.RUnlock()
	for _, c := range conns {
		_ = c.send(protocol.WSEnvelope{Type: msgType, Payload: b})
	}
}
