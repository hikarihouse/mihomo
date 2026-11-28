package sing_tun

import (
	"errors"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCheckTunInterface(t *testing.T) {
	tests := []struct {
		name      string
		netIf     *net.Interface
		lookupErr error
		wantErr   bool
	}{
		{
			name:      "missing adapter",
			lookupErr: errors.New("not found"),
			wantErr:   true,
		},
		{
			name:    "adapter down",
			netIf:   &net.Interface{Name: "Meta", Flags: net.FlagBroadcast},
			wantErr: true,
		},
		{
			name:  "adapter up",
			netIf: &net.Interface{Name: "Meta", Flags: net.FlagUp | net.FlagBroadcast},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := checkTunInterface("Meta", test.netIf, test.lookupErr)
			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
