package config

import (
	"strings"
	"testing"
)

func TestPreviousSessionKeyFiles(t *testing.T) {
	t.Setenv("QUACKMUX_SESSION_KEY", "")
	for _, tc := range []struct{ cfg, want string }{
		{"server: {previousSessionKeyFiles: [/k/old]}\n", "server.previousSessionKeyFiles needs a current session key"},
		{"server: {sessionKeyFile: /k/key, previousSessionKeyFiles: [\" \"]}\n", "server.previousSessionKeyFiles[0] is empty"},
	} {
		_, err := Parse([]byte("auth: {mode: none}\nprovider: {type: process}\nprofiles: {default: {}}\n" + tc.cfg))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want %q", tc.cfg, err, tc.want)
		}
	}
	c, err := Parse([]byte("auth: {mode: none}\nprovider: {type: process}\nprofiles: {default: {}}\n" +
		"server: {sessionKeyFile: /k/key, previousSessionKeyFiles: [/k/old, /k/older]}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Server.PreviousSessionKeyFiles; len(got) != 2 || got[1] != "/k/older" {
		t.Fatalf("previousSessionKeyFiles = %v", got)
	}
	t.Setenv("QUACKMUX_SESSION_KEY", "from-the-environment-0123456789")
	if _, err := Parse([]byte("auth: {mode: none}\nprovider: {type: process}\nprofiles: {default: {}}\n" +
		"server: {previousSessionKeyFiles: [/k/old]}\n")); err != nil {
		t.Fatalf("with QUACKMUX_SESSION_KEY: %v", err)
	}
}
