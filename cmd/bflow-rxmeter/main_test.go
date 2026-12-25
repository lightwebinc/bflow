package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/rxmeter"
)

func freePort(t *testing.T, network string) string {
	t.Helper()
	if network == "tcp" {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		return l.Addr().String()
	}
	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	return c.LocalAddr().String()
}

func TestRelay(t *testing.T) {
	recv, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = recv.Close() }()
	ctr, err := rxmeter.New(rxmeter.Config{ConsumerID: "paid", EdgeID: "e1", ChannelID: "ch", Interval: time.Second, ScaleBP: 5000})
	if err != nil {
		t.Fatal(err)
	}
	listen, tee := freePort(t, "udp"), freePort(t, "tcp")
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- serve(ctx, ctr, listen, recv.LocalAddr().String(), tee, time.Second) }()
	var hc *http.Response
	for i := 0; i < 100; i++ {
		if hc, err = http.Get("http://" + tee + "/healthz"); err == nil {
			_ = hc.Body.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	snd, err := net.Dial("udp", listen)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2000)
	for i := 0; i < 5; i++ {
		if _, err := snd.Write(make([]byte, 1000)); err != nil {
			t.Fatal(err)
		}
		_ = recv.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, _, err := recv.ReadFrom(buf)
		if err != nil || n != 1000 {
			t.Fatalf("forward %d: %d %v", i, n, err)
		}
	}
	time.Sleep(1200 * time.Millisecond)
	r, err := http.Get("http://" + tee + "/v1/usage/tee?since=0")
	if err != nil {
		t.Fatal(err)
	}
	var d struct {
		Usage []rxmeter.Record `json:"usage"`
	}
	_ = json.NewDecoder(r.Body).Decode(&d)
	_ = r.Body.Close()
	if len(d.Usage) == 0 {
		t.Fatal("no records on the tee")
	}
	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	recs, _ := ctr.Records(0, 1000, "")
	last := recs[len(recs)-1]
	if last.BytesTotal != 2500 || last.PacketsTotal != 5 || last.ChannelID != "ch" {
		t.Errorf("last %+v", last)
	}
}

func TestFlags(t *testing.T) {
	for _, a := range [][]string{{}, {"-listen", ":1", "-forward", ":2", "-consumer", "c", "-edge", "e", "-interval", "5s", "-scale-bp", "0"},
		{"-listen", ":1", "-forward", ":2", "-consumer", "c", "-edge", "e"}} {
		if err := run(a); err == nil {
			t.Errorf("accepted %v", a)
		}
	}
}
