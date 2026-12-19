package jstest

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"geofleet/internal/bus"
)

type Server struct {
	t    testing.TB
	Dir  string
	Port int
	srv  *server.Server
}

func Start(t testing.TB) *Server {
	s := &Server{t: t, Dir: t.TempDir(), Port: -1}
	s.Up()
	s.Port = s.srv.Addr().(*net.TCPAddr).Port
	t.Cleanup(s.Down)
	return s
}

func (s *Server) Up() {
	srv, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      s.Port,
		JetStream: true,
		StoreDir:  s.Dir,
		NoLog:     true,
		NoSigs:    true,
	})
	if err != nil {
		s.t.Fatal(err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		s.t.Fatal("nats-server did not start")
	}
	s.srv = srv
}

func (s *Server) Down() {
	if s.srv != nil {
		s.srv.Shutdown()
		s.srv.WaitForShutdown()
		s.srv = nil
	}
}

func (s *Server) URL() string { return s.srv.ClientURL() }

func (s *Server) Connect() (*nats.Conn, jetstream.JetStream) {
	nc, err := nats.Connect(s.URL(), nats.MaxReconnects(-1), nats.ReconnectWait(50*time.Millisecond))
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		s.t.Fatal(err)
	}
	return nc, js
}

func Setup(t testing.TB, js jetstream.JetStream) {
	if err := bus.Setup(context.Background(), js, bus.Defaults()); err != nil {
		t.Fatal(err)
	}
}

func Wait(t testing.TB, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
