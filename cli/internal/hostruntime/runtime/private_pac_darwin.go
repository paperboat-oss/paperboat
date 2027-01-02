package runtime

import (
	"github.com/paperboat-oss/paperboat/cli/internal/hostruntime/privateproxyconfig"
	"github.com/paperboat-oss/paperboat/cli/internal/privatetunnelproxy"
)

func newPlatformPrivatePAC(string) (privatetunnelproxy.PACConfigurator, error) {
	return machineGuardPAC(), nil
}

var nothingToSet = privateproxyconfig.NothingToSet
