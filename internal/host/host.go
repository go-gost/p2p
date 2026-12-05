package host

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net"
	"sync"

	"github.com/go-gost/p2p"
)

// Host is the engine side of a p2p endpoint: the relay engine (when one is
// configured), the tunnel registry, the data planes, and the seam that the
// in-process API and the transports drive. It is internal to the module — a
// caller reaches it through endpoint.Endpoint or through a transport such as
// p2p/grpc, never directly.
type Host struct {
	cfg *p2p.Config
	log *slog.Logger

	engine *engine // nil = stub mode
	server *server

	mu     sync.Mutex
	closed bool

	// listenOnce/listener hold the inbound listener Listen hands the caller
	// (nil until Listen runs).
	listenOnce sync.Once
	listener   net.Listener

	prepareOnce sync.Once
	prepareErr  error
	closeOnce   sync.Once
}

// Option configures a Host.
type Option func(*Host)

// WithLogger sets the logger used by the host and its engine. Defaults to
// slog.Default().
func WithLogger(log *slog.Logger) Option {
	return func(h *Host) {
		if log != nil {
			h.log = log
		}
	}
}

// New builds a Host from cfg. It performs no network I/O: the DERP connection
// is deferred to Connect, and the inbound listener is bound by Listen.
func New(cfg *p2p.Config, opts ...Option) (*Host, error) {
	if cfg == nil {
		cfg = &p2p.Config{}
	}
	h := &Host{cfg: cfg, log: slog.Default()}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	applyDefaults(cfg)

	if err := applyTimeouts(cfg.Timeouts); err != nil {
		return nil, err
	}

	transport, err := resolveTransport(cfg)
	if err != nil {
		return nil, err
	}
	var quicCfg quicSettings
	if transport == transportQUIC {
		// QUIC carries the relay path first, so it cannot run without one.
		if cfg.Derp == "" {
			return nil, fmt.Errorf("p2p: transport quic requires derp mode")
		}
		if quicCfg, err = resolveQUICSettings(cfg.QUIC); err != nil {
			return nil, err
		}
		// QUIC's own keepalive is what crosses the direct underlay when the
		// pair is idle, so the direct heartbeat follows it, not the KCP smux
		// interval applyTimeouts just applied. Idle is two keepalives.
		applyDirectWatchdog(quicCfg.KeepAlive)
	}

	if cfg.Derp != "" {
		priv, _, err := loadKey(cfg.Key)
		if err != nil {
			return nil, err
		}
		// The QUIC identity is generated only in QUIC mode. It is created
		// before newEngine so a crypto failure cannot leave the engine's
		// reconnect goroutine running after New returns an error.
		var quicID *quicIdentity
		if transport == transportQUIC {
			if quicID, err = newQUICIdentity(); err != nil {
				return nil, fmt.Errorf("p2p: quic identity: %w", err)
			}
		}
		h.engine = newEngine(cfg.Derp, "", priv, h.log)
		h.engine.transport = transport
		h.engine.quicCfg = quicCfg
		h.engine.quicID = quicID
		if err := h.engine.addTargets(cfg.TargetList()); err != nil {
			return nil, err
		}
		h.engine.direct = *cfg.Direct
		punch, err := resolvePunch(cfg.Punch)
		if err != nil {
			return nil, err
		}
		h.engine.punch = punch
		h.engine.stunAddr = cfg.Stun
		h.engine.v6Enabled = cfg.IPv6
		h.engine.tlsCfg = buildTLSConfig(*cfg.TLS.Secure, cfg.TLS.CAFile, h.log)
		// Debug-only fault injection (p2p.FaultsConfig). Stub mode has no relay
		// or direct plane to break, so the state lives on the engine alone.
		f := newFaults(cfg.Faults)
		h.engine.faults.Store(f)
		f.warn(h.log)
	} else {
		// Stub mode (no relay) has no engine to hold the fault state, so a
		// faults config cannot take effect. Say so rather than let a user read
		// the silence as "injection is on".
		warnIgnoredFaults(cfg.Faults, h.log)
	}

	h.server = newServer(h.engine)
	h.server.log = h.log
	return h, nil
}

// Connect establishes the DERP engine connection and applies the configured
// static forwards. It is idempotent: only the first call performs work and its
// error is remembered.
//
// A failed DERP connection is not fatal — the engine retries in the background
// and inbound tunnels stay unreachable until it connects — so a caller that
// only wants to serve may log it and continue (cmd/p2p does). Callers that
// need strict startup return the error.
func (h *Host) Connect() error {
	h.prepareOnce.Do(func() {
		if h.engine != nil {
			if *h.cfg.Direct && h.engine.v6Enabled {
				// Probe once so the startup line can report an egress; each
				// punch round re-probes, so a changed egress does not require a
				// restart. resolveV6 keeps the result itself.
				h.engine.resolveV6()
			}
			// The effective direct configuration, once, in a form a reader can
			// copy: every "why is this host not punching" question comes down to
			// these three values, and the engine's own state is otherwise
			// invisible from outside — an embedder that hands p2p an empty Stun
			// (because its own one-shot probe said no) and a host with the switch
			// off look identical on the wire: no punch, no error.
			h.log.Info("direct path: "+h.engine.directReason(),
				"on", *h.cfg.Direct,
				"stun", h.engine.stunAddr,
				"stunFailed", h.engine.stunFailed.Load(),
				"ipv6", h.engine.v6Enabled && h.engine.v6Usable())
			h.prepareErr = h.engine.Connect()
		}
		for _, f := range h.cfg.Forwards {
			if err := h.server.addForwardAddr(f.Listen, f.Peer); err != nil {
				h.prepareErr = fmt.Errorf("%w: %w", p2p.ErrForward, err)
				return
			}
		}
	})
	return h.prepareErr
}

// ReconnectRelay forces a fresh relay registration. A caller that knows the
// local network changed needs it: existing sockets stay bound to the network
// they were created on, so a Wi-Fi <-> cellular switch leaves the old relay
// connection writing into a path that no longer routes, while the process
// still believes it is connected. It reports whether a connection was up.
func (h *Host) ReconnectRelay(cause string) bool {
	if h.engine == nil {
		return false
	}
	return h.engine.reconnectRelay(fmt.Errorf("local network changed: %s", cause))
}

// PublicKey returns the host's base64 DERP public key, or "" in stub mode.
func (h *Host) PublicKey() string {
	if h.engine == nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(h.engine.pub[:])
}

// AddForward binds a static endpoint and bridges it to peer (DERP mode only).
// listen is the local address, peerKey a base64 public key.
func (h *Host) AddForward(listen, peerKey string) error {
	return h.server.addForwardAddr(listen, peerKey)
}

// Warm brings up the peer's data path before any tunnel stream: in KCP mode
// the relay session, without starting a punch; in QUIC mode the QUIC pair,
// whose establishment also kicks the direct punch when the direct path is
// enabled. It is how a caller that only answers its peers — a reverse tunnel —
// gets them into Status' PeerTransports before any traffic. In KCP mode there
// is no speculative punch round that would fail for a peer that has not
// engaged yet; a QUIC caller that must not punch should leave Config.Direct
// off.
//
// Idempotent, and a no-op in stub mode (no relay).
func (h *Host) Warm(peerB64 string) error {
	return h.warm(peerB64, false)
}

// Punch is Warm plus a hole punch for the peer: for a caller that dials out
// (an entrypoint's configured peer), the direct path is then being arranged
// before the first stream needs it. The punch runs in the background and
// retries on its own.
func (h *Host) Punch(peerB64 string) error {
	return h.warm(peerB64, true)
}

// WarmContext is Warm with the caller's action id read from ctx: the seam call
// names it in its log line, so a UI action can be joined with the p2p work it
// started. It is otherwise Warm — the id is a label and changes nothing.
func (h *Host) WarmContext(ctx context.Context, peerB64 string) error {
	h.logAction(ctx, "warm")
	return h.Warm(peerB64)
}

// PunchContext is Punch with the caller's action id read from ctx: the seam
// call names it in its log line, so a UI action can be joined with the p2p work
// it started. It is otherwise Punch — the id is a label and changes nothing.
func (h *Host) PunchContext(ctx context.Context, peerB64 string) error {
	h.logAction(ctx, "punch")
	return h.Punch(peerB64)
}

func (h *Host) warm(peerB64 string, punch bool) error {
	if h.engine == nil {
		return nil // stub mode: peers are host:port, there is no relay session to warm
	}
	peer, err := parsePeerKey(peerB64)
	if err != nil {
		return err
	}
	// Remember the peer: a cold start reaches here before any peer state
	// exists, and this is what lets the relay registration announce itself to
	// the peers it was asked to serve (see ctrlSessionReset).
	h.engine.noteAnnouncedPeer(peer)
	if h.engine.transport == transportQUIC {
		// Warm means "have a data path to this peer ready". In QUIC mode that
		// is the QUIC pair; the KCP warm path would build exactly the session
		// the transport switch forbids. Establishing the pair starts a punch
		// when direct is enabled, so the punch flag needs no separate path.
		_, err := h.engine.ensureTransport(peer)
		return err
	}
	return h.engine.warm(peer, punch)
}

// Status reports transport stats and the live tunnel count.
func (h *Host) Status() p2p.Status {
	return h.server.status()
}

// Close shuts the host down: the inbound listener, the static forward
// listeners, the DERP engine, and the pending-tunnel GC. It is idempotent.
// A transport's own listener is the transport's to close, not the host's.
func (h *Host) Close() error {
	h.closeOnce.Do(func() {
		h.mu.Lock()
		h.closed = true
		ln := h.listener
		h.mu.Unlock()

		if ln != nil {
			ln.Close() // the inbound listener: Accept -> net.ErrClosed
		}
		h.server.close()
		if h.engine != nil {
			h.engine.Close()
		}
	})
	return nil
}

// Closed reports whether Close has run, so callers fail fast instead of
// binding against a stopped engine.
func (h *Host) Closed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed
}

// errClosed is the error a seam call returns after Close: net.ErrClosed, so
// callers can match it the same way they match a closed socket.
var errClosed = net.ErrClosed

// contextErr keeps the ctx check of an allocating call in one place.
func contextErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}
